package site

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/lightwebinc/bgateway/internal/link"
)

// ErrStampBound is an offer, a probe or a handover that was not sent
// because the network had spent more than its stamps a second allow
// (Bounds.StampsPerSecond). No stamp was taken. The link tries again an
// interval later, as after any send that failed.
var ErrStampBound = errors.New("site: the network's stamps a second are spent")

// filled is the bounds with every zero replaced by its default, or why they
// cannot be run by.
func (b Bounds) filled() (Bounds, error) {
	switch {
	case b.Queue < 0 || b.Queue > MaxQueue:
		return b, fmt.Errorf("%w: a queue of %d packets, outside 1 to %d", ErrConfig, b.Queue, MaxQueue)
	case b.Checks < 0 || b.Checks > MaxBatchChecks:
		return b, fmt.Errorf("%w: %d checks at once, outside 1 to %d", ErrConfig, b.Checks, MaxBatchChecks)
	case b.Inbox < 0 || b.Inbox > MaxInbox:
		return b, fmt.Errorf("%w: %d delivery records waiting, outside 1 to %d", ErrConfig, b.Inbox, MaxInbox)
	case b.StampsPerSecond < 0 || b.StampsPerSecond != b.StampsPerSecond || b.StampsPerSecond > 1e9:
		return b, fmt.Errorf("%w: %v stamps a second", ErrConfig, b.StampsPerSecond)
	}
	if b.Queue == 0 {
		b.Queue = DefaultQueue
	}
	if b.Checks == 0 {
		b.Checks = MaxChecks
	}
	if b.Inbox == 0 {
		b.Inbox = MaxChecksWaiting
	}
	return b, nil
}

// Check reports why the bounds cannot be run by, or nil.
func (b Bounds) Check() error {
	_, err := b.filled()
	return err
}

// Bounds are the bounds the network runs by, defaults filled in.
func (n *Network) Bounds() Bounds { return n.bounds }

// budget is a network's stamps a second: a bucket that fills at rate and
// holds a second's worth, at least one stamp. A batch takes a stamp only
// from what the bucket holds. An offer, a probe or a handover may also
// take one the bucket does not hold yet, up to a second's worth ahead: the
// batches then wait until that is paid back, so a flood of packets cannot
// keep the network's own links from being kept up. Over any time T the
// network spends at most rate*T and two seconds' worth.
//
// The bucket runs on the monotonic clock, whatever clock the network is
// given: a step of the wall clock must neither grant stamps nor stop them.
// maxStampWait is the longest one wait for a stamp is said to be.
const maxStampWait = time.Hour

type budget struct {
	mu   sync.Mutex
	rate float64 // stamps a second
	room float64 // the most held, and the most spent ahead
	have float64
	at   time.Time
}

func newBudget(rate float64) *budget {
	if rate <= 0 {
		return nil
	}
	room := max(rate, 1)
	return &budget{rate: rate, room: room, have: room, at: time.Now()}
}

// fill adds what has come since the last look. The caller holds mu.
func (b *budget) fill() {
	now := time.Now()
	b.have = min(b.room, b.have+now.Sub(b.at).Seconds()*b.rate)
	b.at = now
}

// data takes a stamp for a batch, or says how long until one is there.
func (b *budget) data() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.fill()
	if b.have >= 1 {
		b.have--
		return 0
	}
	// The wait is bounded: at a rate close to nothing it would not fit
	// in a duration. The caller asks again when it is over.
	wait := min((1-b.have)/b.rate, maxStampWait.Seconds())
	return max(time.Duration(wait*float64(time.Second)), time.Millisecond)
}

// control takes a stamp for an offer, a probe or a handover, ahead of the
// bucket if need be, and reports whether it could.
func (b *budget) control() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.fill()
	if b.have-1 < -b.room {
		return false
	}
	b.have--
	return true
}

// back returns a stamp that was taken and not spent.
func (b *budget) back() {
	b.mu.Lock()
	b.have = min(b.room, b.have+1)
	b.mu.Unlock()
}

// paid is the stamp a batch took from the budget before it was sent; used
// says the home was asked for it.
type paid struct{ used bool }

type paidKey struct{}

// stampTurn waits until the network's budget has a stamp for a batch and
// takes it. The context it returns carries it to where the stamp is
// spent; stampBack returns it if it was not. It reports false when ctx
// ended first. With no bound it returns ctx at once.
//
// The wait is here, on the send loop and before the link is asked, not
// where the stamp is taken from the home: there the link's writer is held,
// and an offer or a probe would wait behind the batch.
func (n *Network) stampTurn(ctx context.Context) (context.Context, *paid, bool) {
	if n.budget == nil {
		return ctx, nil, true
	}
	var began time.Time
	for {
		d := n.budget.data()
		if d == 0 {
			break
		}
		if began.IsZero() {
			began = time.Now()
			n.Counters.StampWaits.Add(1)
		}
		t := time.NewTimer(d)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx, nil, false
		case <-t.C:
		}
	}
	if !began.IsZero() {
		n.Counters.StampWaitMillis.Add(uint64(time.Since(began) / time.Millisecond)) //nolint:gosec // not negative
	}
	pd := &paid{}
	return context.WithValue(ctx, paidKey{}, pd), pd, true
}

// stampBack returns to the budget a stamp that stampTurn took and the
// send did not spend: the link was down, or the batch was not built.
func (n *Network) stampBack(pd *paid) {
	if pd != nil && !pd.used {
		n.budget.back()
	}
}

// spender is the network's stamps as its links and its topic publisher
// take them: every stamp the network spends passes here, is held to the
// budget and is counted.
type spender struct {
	n    *Network
	from link.Stamps
}

func (s spender) Next(ctx context.Context) (link.Stamp, error) {
	n := s.n
	if b := n.budget; b != nil {
		if pd, _ := ctx.Value(paidKey{}).(*paid); pd != nil && !pd.used {
			pd.used = true // a batch: its stamp was taken before it was sent
		} else if !b.control() {
			n.Counters.StampRefused.Add(1)
			return link.Stamp{}, ErrStampBound
		}
	}
	st, err := s.from.Next(ctx)
	if err != nil {
		if n.budget != nil {
			n.budget.back()
		}
		return st, err
	}
	n.Counters.StampsSpent.Add(1)
	return st, nil
}

// turn waits for one of the network's checks at once (Bounds.Checks) and
// returns what gives it back. A check that had to wait is counted. When
// ctx ends first the check goes on without one: the network is stopping.
func (n *Network) turn(ctx context.Context) (done func()) {
	select {
	case n.slots <- struct{}{}:
		return n.turnDone
	default:
	}
	n.Counters.CheckWaits.Add(1)
	began := time.Now()
	defer func() {
		n.Counters.CheckWaitMillis.Add(uint64(time.Since(began) / time.Millisecond)) //nolint:gosec // not negative
	}()
	select {
	case n.slots <- struct{}{}:
		return n.turnDone
	case <-ctx.Done():
		return func() {}
	}
}

func (n *Network) turnDone() { <-n.slots }

// handed checks what a shared listener handed the network, one record at
// a time and in the order it came, until ctx ends. A record of the control
// topic goes before a batch that waits.
func (n *Network) handed(ctx context.Context) {
	for {
		select {
		case rec := <-n.inboxCtl:
			n.Delivery(ctx, rec)
			continue
		default:
		}
		select {
		case <-ctx.Done():
			return
		case rec := <-n.inboxCtl:
			n.Delivery(ctx, rec)
		case rec := <-n.inbox:
			n.Delivery(ctx, rec)
		}
	}
}

// queuedNow is the packets waiting to be sent now, in all, and in the fullest
// of the network's queues.
func (n *Network) queuedNow() (all, most int) {
	for _, p := range n.view.Load().peers {
		k := len(p.q)
		all, most = all+k, max(most, k)
	}
	k := len(n.topicQ)
	return all + k, max(most, k)
}
