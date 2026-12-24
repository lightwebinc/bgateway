package members

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lightwebinc/borg/borgrec"
	"github.com/lightwebinc/borg/nodespend"
	"github.com/lightwebinc/borg/reader"
)

// ErrResting is a spend source passed over: it did not answer a question
// in time a moment ago.
var ErrResting = errors.New("members: the spend source did not answer in time and is passed over for now")

// bounded is a spend source held to a time limit a question.
type bounded struct {
	s           reader.Spends
	limit, rest time.Duration
	now         func() time.Time
	until       atomic.Int64 // passed over until then, unix nanoseconds
}

// Bounded gives a spend source a time limit of its own for each question,
// and passes it over for rest after a question it did not answer in time.
// Several sources are asked one after the other (borg nodespend.Spenders),
// so without it a source that stalls would cost every question of a read
// the read's whole time, and the sources after it would never be asked.
func Bounded(s reader.Spends, limit, rest time.Duration) reader.Spends {
	return &bounded{s: s, limit: limit, rest: rest, now: time.Now}
}

// Spend implements reader.Spends.
func (b *bounded) Spend(ctx context.Context, o [borgrec.OriginLen]byte) (reader.Spend, error) {
	if b.now().UnixNano() < b.until.Load() {
		return reader.Spend{}, ErrResting
	}
	lctx, cancel := context.WithTimeout(ctx, b.limit)
	defer cancel()
	a, err := b.s.Spend(lctx, o)
	if err != nil && lctx.Err() != nil && ctx.Err() == nil {
		b.until.Store(b.now().Add(b.rest).UnixNano())
		return reader.Spend{}, fmt.Errorf("%w: %w", ErrResting, err)
	}
	return a, err
}

// ErrFewSources is an "unspent" that too few spend sources stood behind.
var ErrFewSources = errors.New("members: too few spend sources answered for an \"unspent\" to be taken")

// agreed is several spend sources as one, with a note of the "unspent"
// answers to the question in hand.
type agreed struct {
	all  nodespend.Spenders
	need int
	mu   sync.Mutex // one question at a time
	asOf []uint32   // the height each "unspent" answer was as of
}

// tally is one source of agreed: it notes its "unspent".
type tally struct {
	s reader.Spends
	q *agreed
}

func (t *tally) Spend(ctx context.Context, o [borgrec.OriginLen]byte) (reader.Spend, error) {
	a, err := t.s.Spend(ctx, o)
	// Only an "unspent" stands behind an "unspent". A "spent" does not,
	// proven or not, and a failure is no answer.
	if err == nil && !a.Spent {
		t.q.asOf = append(t.q.asOf, a.AsOfHeight)
	}
	return a, err
}

// Agreed is several spend sources as one. Which answer is taken is borg's
// rule (nodespend.Spenders): a spend that is proven wins, and otherwise
// the "unspent" as of the highest block. On top of it, an "unspent" is
// taken only when at least need sources stand behind it: each said
// "unspent" as of a block no more than borg's freshness bound (3 blocks)
// below the one taken. A source that lags further has not seen what the
// answer taken claims to have seen, and its word adds nothing to it. The
// reader then holds the answer taken to the header tip by the same bound.
//
// A spend needs no second source, since its proof is checked against the
// headers. An "unspent" has no proof: it is the word of the source, and a
// source that hides a spend shows an older state of the group as the
// current one. So with need 2, one source that says "unspent" while the
// other fails, lags or is passed over is no answer, the read fails, and
// the state in use ages.
func Agreed(need int, srcs ...reader.Spends) reader.Spends {
	q := &agreed{need: need}
	for _, s := range srcs {
		q.all = append(q.all, &tally{s: s, q: q})
	}
	return q
}

// Spend implements reader.Spends.
func (q *agreed) Spend(ctx context.Context, o [borgrec.OriginLen]byte) (reader.Spend, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.asOf = q.asOf[:0]
	a, err := q.all.Spend(ctx, o)
	if err != nil || a.Spent {
		return a, err
	}
	n := 0
	for _, h := range q.asOf {
		if borgrec.Fresh(h, a.AsOfHeight) {
			n++
		}
	}
	if n < q.need {
		return reader.Spend{}, fmt.Errorf("%w: %d of %d", ErrFewSources, n, q.need)
	}
	return a, nil
}
