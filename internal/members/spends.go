package members

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/lightwebinc/borg/borgrec"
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
