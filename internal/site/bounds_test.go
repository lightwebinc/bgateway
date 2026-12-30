package site

import (
	"context"
	"errors"
	"fmt"
	"net"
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
	w, a, _, _, tab := three(t, "tm_site_gateways", true, 0xc8)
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
	w, a, _, _, tab := three(t, "tm_site_gateways", true, 0xcc)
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
	w, a, _, _, tab := three(t, "tm_site_gateways", true, 0xd0)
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

// ran waits for g's run to end and gives how it ended.
func ran(t *testing.T, g *gw) error {
	t.Helper()
	select {
	case err := <-g.done:
		g.done <- err
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("the network ran on after a fault")
		return nil
	}
}

// A fault in a goroutine a link runs for its stream stops the network, not
// the process: here the home panics when the link's housekeeping takes the
// stamp of a probe.
func TestFaultInLinkGoroutine(t *testing.T) {
	w, a, b1, _, tab := three(t, "tm_site_gateways", true, 0xd8)
	tab.Grants, tab.Routes = tab.Grants[:2], tab.Routes[:2]
	clk := &fake{}
	clk.ns.Store(time.Now().UnixNano())
	w.now, w.probe = clk.now, link.MinProbe
	w.start(a, tab, true)
	w.start(b1, tab, true)
	linked(t, a, b1)
	b1.st.mu.Lock()
	b1.st.fault = true
	b1.st.mu.Unlock()
	clk.add(link.MinProbe + time.Second)
	if err := ran(t, b1); !errors.Is(err, ErrPanic) || !b1.n.Dead() || b1.n.Counters.Panics.Load() == 0 {
		t.Fatalf("run: %v", err)
	}
	if a.n.Dead() {
		t.Fatal("the fault stopped another network")
	}
}

// A fault while the device is closed at a stop is recovered too.
func TestFaultAtDeviceClose(t *testing.T) {
	w, a, _, _, tab := three(t, "tm_site_gateways", true, 0xdc)
	a.dev.faulty.Store(true)
	w.start(a, tab, true)
	time.Sleep(5 * sealEvery)
	a.cancel()
	wait(t, "the fault to be taken in", func() bool { return a.n.Dead() && a.n.Counters.Panics.Load() == 1 })
	_ = ran(t, a)
}

// A fault can leave a lock held for ever. The network's run still ends,
// and reading its counters and closing it wait for nothing.
func TestFaultLeavesLockHeld(t *testing.T) {
	was := deadWait
	deadWait = 200 * time.Millisecond
	t.Cleanup(func() { deadWait = was })
	w, a, _, _, tab := three(t, "tm_site_gateways", true, 0xe4)
	var n *Network
	w.take = func(context.Context, []byte) {
		n.statMu.Lock()
		n.runMu.Lock()
		n.life.Lock()
		n.send.mu.Lock()
		panic("a fault with locks held")
	}
	n = w.network(a, tab, true)
	a.n = n
	l, err := NewLane(0, n)
	if err != nil {
		t.Fatal(err)
	}
	// Run here, with nothing that waits for it when the test ends: a
	// lock is held for good.
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	a.done = make(chan error, 1)
	go func() { a.done <- n.Run(ctx) }()
	carry := "ctl_" + a.network
	sub, err := objfmt.EncodeBEEFRecord([]string{carry}, []byte("a record"))
	if err != nil {
		t.Fatal(err)
	}
	rec := objfmt.EncodeBEEFDelivery(objfmt.TopicID(carry), sub)
	c := from(t, a.dl, "127.0.0.1")
	if _, err := c.Write(rec); err != nil {
		t.Fatal(err)
	}
	if err := ran(t, a); !errors.Is(err, ErrPanic) {
		t.Fatalf("run: %v", err)
	}
	free := make(chan uint64, 1)
	go func() {
		sn := n.Snapshot()
		n.Close()
		l.take(context.Background(), rec) // a shared listener is not held up either
		free <- sn["panics"]
	}()
	select {
	case k := <-free:
		if k != 1 || !n.Dead() || l.Counters.Stopped.Load() != 1 {
			t.Fatalf("panics %d", k)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the counters or the close of a network that a fault stopped waited for a lock")
	}
}

// A fault while the shared listener hands one network a record stops that
// network. The listener reads on, and the other networks get theirs.
func TestFaultAtSharedListener(t *testing.T) {
	capR, capB := newCapture(t), newCapture(t)
	h := shared(t, true, false, map[string]*capture{"red": capR, "blue": capB}, nil)
	blue, red := h.ts["blue"], h.ts["red"]
	for _, x := range []struct {
		t *tenant
		c *capture
		k int
	}{{red, capR, 2}, {blue, capB, 3}} {
		for i := range x.k {
			x.t.far.n.Out(udp(atB, "ff15::97", uint16(i), 100)) //nolint:gosec // a small count
			wait(t, "a record", func() bool { return len(x.c.records(t)) == i+1 })
		}
	}
	// Handing red a record now panics: its line is closed.
	close(red.g.n.inbox)
	c := from(t, h.ln, "127.0.0.1")
	rr, br := capR.records(t), capB.records(t)
	for _, r := range [][]byte{rr[0], br[0], rr[1], br[1], br[2]} {
		if _, err := c.Write(r); err != nil {
			t.Fatal(err)
		}
	}
	wait(t, "blue's records, behind red's on the connection", func() bool { return blue.g.n.Counters.InDelivered.Load() == 3 })
	if err := ran(t, red.g); !errors.Is(err, ErrPanic) || !red.g.n.Dead() || blue.g.n.Dead() {
		t.Fatalf("red's run: %v", err)
	}
	if h.lane.Counters.Records.Load() != 5 || h.lane.Counters.Stopped.Load() != 1 {
		t.Fatalf("the listener read %d records, %d for a network that had stopped", h.lane.Counters.Records.Load(), h.lane.Counters.Stopped.Load())
	}
}

// closeFaulty is a connection whose Close panics. closed, when set, is
// closed at the first Close.
type closeFaulty struct {
	net.Conn
	closed chan struct{}
	once   *sync.Once
}

func (c closeFaulty) Close() error {
	if c.closed != nil {
		c.once.Do(func() { close(c.closed) })
	}
	panic("a fault at a connection's close")
}

// oneConn is a listener that gives one connection, and then waits to be
// closed.
type oneConn struct {
	c    chan net.Conn
	done chan struct{}
	once sync.Once
}

func (l *oneConn) Accept() (net.Conn, error) {
	select {
	case c := <-l.c:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}
func (l *oneConn) Close() error   { l.once.Do(func() { close(l.done) }); return nil }
func (l *oneConn) Addr() net.Addr { return nil }

// A fault where the shared accept path closes a connection, at a stop and
// after it was served, is recovered by the guard it was given: here the
// shared listener's, which counts it.
func TestFaultAtAcceptClose(t *testing.T) {
	x, y := net.Pipe()
	t.Cleanup(func() { _ = x.Close(); _ = y.Close() })
	ln := &oneConn{c: make(chan net.Conn, 1), done: make(chan struct{})}
	closed := make(chan struct{})
	ln.c <- closeFaulty{Conn: x, closed: closed, once: new(sync.Once)}
	l := &Lane{}
	ctx, cancel := context.WithCancel(context.Background())
	served, ended := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(ended)
		accept(ctx, ln, l.guard, func(net.Conn) func() { return func() {} }, func(net.Conn, func()) {
			close(served)
			<-ctx.Done()
			// The close at the stop runs on its own: wait for it, or the
			// serve may return first and cancel it.
			<-closed
		})
	}()
	<-served
	cancel()
	_ = ln.Close()
	select {
	case <-ended:
	case <-time.After(10 * time.Second):
		t.Fatal("the accept loop did not end")
	}
	wait(t, "both faults to be taken in", func() bool { return l.Counters.Panics.Load() == 2 })
	if l.Snapshot()["deliver_panics"] != 2 {
		t.Fatalf("counters by name: %v", l.Snapshot())
	}
}

// A burst past the shared listener's line waits for room while the network
// checks, and nothing is dropped: the burst a carrier writes after a cut.
// A line that stays full drops, and then drops at once while it is stuck.
func TestLaneBurstWaits(t *testing.T) {
	w, a, _, _, tab := three(t, "tm_site_gateways", true, 0xcd)
	w.shared, w.bounds = true, Bounds{Inbox: 8}
	n := w.network(a, tab, true)
	t.Cleanup(n.Close)
	l, err := NewLane(0, n)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := objfmt.EncodeBEEFRecord([]string{a.network}, []byte("a record"))
	if err != nil {
		t.Fatal(err)
	}
	rec := objfmt.EncodeBEEFDelivery(objfmt.TopicID(a.network), sub)
	ctx := context.Background()
	go func() { // a slow check: one record every 5 ms
		for range 40 {
			time.Sleep(5 * time.Millisecond)
			<-n.inbox
		}
	}()
	for range 40 {
		l.take(ctx, rec)
	}
	if f, w := n.Counters.InQueueFull.Load(), n.Counters.InQueueWaits.Load(); f != 0 || w == 0 {
		t.Fatalf("a burst into a busy line: %d dropped, %d waited; want none dropped", f, w)
	}
	for range 8 {
		l.take(ctx, rec)
	}
	began := time.Now()
	l.take(ctx, rec) // nobody checks: dropped after one wait
	l.take(ctx, rec) // stuck: dropped at once
	if f := n.Counters.InQueueFull.Load(); f != 2 || time.Since(began) > inboxWait+200*time.Millisecond {
		t.Fatalf("a stuck line: %d dropped in %v", f, time.Since(began))
	}
}
