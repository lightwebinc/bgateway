package site

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/link"
)

// home is a source of stamps that fails when told to.
type home struct {
	fail  error
	taken int
}

func (h *home) Next(context.Context) (link.Stamp, error) {
	if h.fail != nil {
		return link.Stamp{}, h.fail
	}
	h.taken++
	return link.Stamp{}, nil
}

// A stamp the home did not give is not spent: it goes back to the budget,
// whether a batch had taken it or an offer did. A stamp a batch took and
// did not ask the home for goes back too, and one it did ask for does not.
func TestStampsReturned(t *testing.T) {
	h := &home{fail: errors.New("the home does not answer")}
	n := &Network{budget: newBudget(0.001)} // one stamp held, one ahead; nothing comes back while the test runs
	s := spender{n: n, from: h}
	ctx := context.Background()
	for range 5 {
		if _, err := s.Next(ctx); err == nil || errors.Is(err, ErrStampBound) {
			t.Fatalf("a home that fails: %v", err)
		}
	}
	h.fail = nil
	for i := range 2 {
		if _, err := s.Next(ctx); err != nil {
			t.Fatalf("stamp %d after the home failed five times: %v", i, err)
		}
	}
	if _, err := s.Next(ctx); !errors.Is(err, ErrStampBound) || n.Counters.StampsSpent.Load() != 2 || n.Counters.StampRefused.Load() != 1 || h.taken != 2 {
		t.Fatalf("a third stamp: %v; %d spent", err, n.Counters.StampsSpent.Load())
	}

	// A batch takes its stamp before it is sent. The link is down: the
	// home is never asked, and the stamp goes back.
	n = &Network{budget: newBudget(0.001)}
	s = spender{n: n, from: h}
	for i := range 3 {
		short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		_, pd, ok := n.stampTurn(short)
		cancel()
		if !ok || n.Counters.StampWaits.Load() != 0 {
			t.Fatalf("batch %d waited for a stamp that was given back", i)
		}
		n.stampBack(pd)
	}
	// One that was spent does not go back, and neither does it twice when
	// the home fails.
	sctx, pd, ok := n.stampTurn(ctx)
	if _, err := s.Next(sctx); !ok || err != nil || !pd.used {
		t.Fatalf("a batch's stamp: %v", err)
	}
	n.stampBack(pd)
	if n.budget.data() == 0 {
		t.Fatal("a stamp that was spent went back to the budget")
	}
	n = &Network{budget: newBudget(0.001)}
	s = spender{n: n, from: h}
	h.fail = errors.New("the home does not answer")
	sctx, pd, _ = n.stampTurn(ctx)
	if _, err := s.Next(sctx); err == nil {
		t.Fatal("the home answered")
	}
	n.stampBack(pd)
	if n.budget.data() != 0 || n.budget.data() == 0 {
		t.Fatal("a stamp the home did not give went back once, not twice")
	}
	// A wait at a rate close to nothing is a duration all the same.
	slow := newBudget(1e-300)
	if slow.data() != 0 || slow.data() != maxStampWait {
		t.Fatal("the wait for a stamp at a rate close to nothing")
	}
}

// A network that could not go on before it ran does not run.
func TestFailedBeforeRun(t *testing.T) {
	w, a, _, _, tab := three(t, "tm_site_forwarder", true, 0xc8)
	n := w.network(a, tab, true)
	t.Cleanup(n.Close)
	why := errors.New("it cannot go on")
	n.fail(why)
	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { done <- n.Run(ctx) }()
	select {
	case err := <-done:
		if !errors.Is(err, why) {
			t.Fatalf("run: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a network that had failed ran")
	}
}

// A record of the control topic has a line of its own at the shared
// listener, so the network's batches cannot crowd it out, and it is taken
// before a batch that waits.
func TestControlRecordsFirst(t *testing.T) {
	w, a, _, _, tab := three(t, "tm_site_forwarder", true, 0xcc)
	var mu sync.Mutex
	var waiting []int
	var n *Network
	w.shared, w.bounds = true, Bounds{Inbox: 8}
	w.take = func(context.Context, []byte) {
		mu.Lock()
		waiting = append(waiting, len(n.inbox))
		mu.Unlock()
	}
	n = w.network(a, tab, true)
	t.Cleanup(n.Close)
	l, err := NewLane(0, n)
	if err != nil {
		t.Fatal(err)
	}
	record := func(carry string) []byte {
		sub, err := objfmt.EncodeBEEFRecord([]string{carry}, []byte("a record"))
		if err != nil {
			t.Fatal(err)
		}
		return objfmt.EncodeBEEFDelivery(objfmt.TopicID(carry), sub)
	}
	batch, control := record(a.network), record("ctl_"+a.network)
	ctx := context.Background()
	for range 20 {
		// The line of batches is full, and one more is dropped.
		full := n.Counters.InQueueFull.Load()
		for range 9 {
			l.take(ctx, batch)
		}
		l.take(ctx, control)
		if len(n.inbox) != 8 || len(n.inboxCtl) != 1 || n.Counters.InQueueFull.Load() != full+1 {
			t.Fatalf("%d batches and %d control records wait; %d dropped", len(n.inbox), len(n.inboxCtl), n.Counters.InQueueFull.Load()-full)
		}
		// The control record is taken while every batch still waits.
		rctx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { n.handed(rctx); close(done) }()
		wait(t, "the records to be taken", func() bool { return len(n.inbox) == 0 && len(n.inboxCtl) == 0 })
		cancel()
		<-done
	}
	mu.Lock()
	defer mu.Unlock()
	for i, k := range waiting {
		if k != 8 {
			t.Fatalf("round %d: the control record was taken with %d of 8 batches still waiting", i, k)
		}
	}
	if len(waiting) != 20 {
		t.Fatalf("%d control records taken", len(waiting))
	}
}

// A fault in the gateway's own code while it works for one network stops
// that network, and says where it was. The process goes on.
func TestPanicStopsTheNetwork(t *testing.T) {
	w, a, _, _, tab := three(t, "tm_site_forwarder", true, 0xd0)
	var mu sync.Mutex
	var said []string
	w.logf = func(format string, args ...any) {
		mu.Lock()
		said = append(said, fmt.Sprintf(format, args...))
		mu.Unlock()
	}
	w.take = func(context.Context, []byte) { panic("a fault while a record is checked") }
	w.start(a, tab, true)
	carry := "ctl_" + a.network
	sub, err := objfmt.EncodeBEEFRecord([]string{carry}, []byte("a record"))
	if err != nil {
		t.Fatal(err)
	}
	c := from(t, a.dl, "127.0.0.1")
	defer func() { _ = c.Close() }()
	if _, err := c.Write(objfmt.EncodeBEEFDelivery(objfmt.TopicID(carry), sub)); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-a.done:
		a.done <- err
		if !errors.Is(err, ErrPanic) || !strings.Contains(err.Error(), "a fault while a record is checked") {
			t.Fatalf("run: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the network ran on after a fault")
	}
	mu.Lock()
	defer mu.Unlock()
	if a.n.Counters.Panics.Load() != 1 || !strings.Contains(strings.Join(said, "\n"), "PANIC") || !strings.Contains(strings.Join(said, "\n"), "bounds_test.go") {
		t.Fatalf("panics %d; said: %v", a.n.Counters.Panics.Load(), said)
	}
}
