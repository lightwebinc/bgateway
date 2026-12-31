package site

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lightwebinc/bgateway/internal/fabric"
	"github.com/lightwebinc/bgateway/internal/fwd"
	"github.com/lightwebinc/bgateway/internal/link"
	"github.com/lightwebinc/bgateway/internal/linksock"
)

// TestRaceSilentLocator: a locator whose connection never opens (its SYNs
// go nowhere) does not hold up the try: the next one is started a race
// delay later and kept.
func TestRaceSilentLocator(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer func() { _ = c.Close() }()
		}
	}()
	silent := netip.MustParseAddrPort("[2001:db8::1]:8750")
	good := netip.MustParseAddrPort(ln.Addr().String())
	was := dialTCP
	t.Cleanup(func() { dialTCP = was })
	dialTCP = func(ctx context.Context, addr string, mss int) (net.Conn, error) {
		if addr == silent.String() {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return was(ctx, addr, mss)
	}
	n := &Network{}
	ls := []fwd.Locator{{Addr: silent, Priority: 1, Weight: 1}, {Addr: good, Priority: 1, Weight: 1}}
	order, k := []int{0, 1}, 0
	pick := func() (int, bool) {
		if k == len(order) {
			return 0, false
		}
		k++
		return order[k-1], true
	}
	began := time.Now()
	i, c, ok := n.race(context.Background(), nil, ls, pick)
	took := time.Since(began)
	if !ok || i != 1 {
		t.Fatalf("race gave %d %v, want the second locator", i, ok)
	}
	_ = c.Close()
	if took < raceDelay || took > raceDelay+time.Second {
		t.Fatalf("connected after %v, want about the race delay %v", took, raceDelay)
	}
}

// TestPathEnded: what counts as a failed path, and the silence it had.
func TestPathEnded(t *testing.T) {
	op := func(e error) error { return &net.OpError{Op: "read", Net: "tcp", Err: os.NewSyscallError("read", e)} }
	for _, c := range []struct {
		err    error
		dead   bool
		silent time.Duration
	}{
		{&link.DeadError{Silent: 900 * time.Millisecond}, true, 900 * time.Millisecond},
		{fmt.Errorf("x: %w", link.ErrDead), true, time.Minute},
		{op(syscall.ETIMEDOUT), true, linksock.Dead},
		{op(syscall.ECONNRESET), true, 0},
		{op(syscall.EHOSTUNREACH), true, 0},
		{os.ErrDeadlineExceeded, false, 0},
		{io.EOF, false, 0},
		{context.Canceled, false, 0},
		{errors.New("link: bad frame"), false, 0},
	} {
		dead, silent := pathEnded(c.err, time.Minute)
		if dead != c.dead || silent != c.silent {
			t.Errorf("%v: %v %v, want %v %v", c.err, dead, silent, c.dead, c.silent)
		}
	}
}

// TestOutletResends: records the peer did not acknowledge before a
// connection failed are written again, first and once, on the next one;
// those it did are not.
func TestOutletResends(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	conns := make(chan net.Conn, 4)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			conns <- c
		}
	}()
	rec := func(i int) []byte {
		b := make([]byte, 8)
		binary.BigEndian.PutUint64(b, uint64(i)) //nolint:gosec // a test count
		return b
	}
	// The kernel's count is stood in for: the first connection
	// acknowledges its first two records only.
	var mu sync.Mutex
	acks := map[net.Conn]uint64{}
	first := true
	wasAcked, wasRetry := ackedOf, outletRetry
	t.Cleanup(func() { ackedOf, outletRetry = wasAcked, wasRetry })
	outletRetry = 10 * time.Millisecond
	ackedOf = func(c net.Conn) (uint64, bool) {
		mu.Lock()
		defer mu.Unlock()
		if a, ok := acks[c]; ok {
			return a, true
		}
		return 1 << 62, true
	}
	wasDial := dialOutlet
	t.Cleanup(func() { dialOutlet = wasDial })
	dialOutlet = func(ctx context.Context, addr string, mss int) (net.Conn, error) {
		c, err := wasDial(ctx, addr, mss)
		if err == nil {
			mu.Lock()
			if first {
				acks[c], first = 16, false
			}
			mu.Unlock()
		}
		return c, err
	}
	n := &Network{}
	o := &outlet{addr: ln.Addr().String(), q: make(chan []byte, 16)}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); n.outletLoop(ctx, o) }()
	// Runs before the hooks are put back: the loop reads them.
	t.Cleanup(func() { cancel(); <-done })
	for i := range 4 {
		o.q <- rec(i)
	}
	c1 := <-conns
	got := read(t, c1, 4)
	if fmt.Sprint(got) != "[0 1 2 3]" {
		t.Fatalf("first connection read %v", got)
	}
	_ = c1.(*net.TCPConn).SetLinger(0)
	_ = c1.Close() // the path fails: the next write finds it
	time.Sleep(50 * time.Millisecond)
	o.q <- rec(4)
	var c2 net.Conn
	select {
	case c2 = <-conns:
	case <-time.After(5 * time.Second):
		t.Fatal("no new connection")
	}
	defer func() { _ = c2.Close() }()
	got = read(t, c2, 3)
	if fmt.Sprint(got) != "[2 3 4]" {
		t.Fatalf("second connection read %v, want the two unacknowledged and the new one: [2 3 4]", got)
	}
	if r, l := n.Counters.TopicResent.Load(), n.Counters.TopicRelinks.Load(); r < 2 || l != 1 {
		t.Fatalf("resent %d relinks %d", r, l)
	}
}

func read(t *testing.T, c net.Conn, k int) []uint64 {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	br := bufio.NewReader(c)
	var out []uint64
	for range k {
		var b [8]byte
		if _, err := io.ReadFull(br, b[:]); err != nil {
			t.Fatalf("after %v: %v", out, err)
		}
		out = append(out, binary.BigEndian.Uint64(b[:]))
	}
	return out
}

// TestOutletClosesGracefully: an outlet that gives a connection up closes
// it without a reset, so what the peer's kernel took is still read there.
func TestOutletClosesGracefully(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	conns := make(chan net.Conn, 4)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			conns <- c
		}
	}()
	wasAcked, wasIdle := ackedOf, deliverIdle
	t.Cleanup(func() { ackedOf, deliverIdle = wasAcked, wasIdle })
	ackedOf = func(net.Conn) (uint64, bool) { return 0, true } // nothing acknowledged: all held
	deliverIdle = 200 * time.Millisecond                       // given up when idle
	n := &Network{}
	o := &outlet{addr: ln.Addr().String(), q: make(chan []byte, 16)}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); n.outletLoop(ctx, o) }()
	t.Cleanup(func() { cancel(); <-done })
	for i := range 4 {
		b := make([]byte, 8)
		binary.BigEndian.PutUint64(b, uint64(i)) //nolint:gosec // a test count
		if _, ok := o.offer(b); !ok {
			t.Fatal("refused")
		}
	}
	c1 := <-conns
	defer func() { _ = c1.Close() }()
	time.Sleep(400 * time.Millisecond) // the outlet gave it up unread
	if got := read(t, c1, 4); fmt.Sprint(got) != "[0 1 2 3]" {
		t.Fatalf("read %v from the given-up connection", got)
	}
	var b [1]byte
	if _, err := c1.Read(b[:]); !errors.Is(err, io.EOF) {
		t.Fatalf("the given-up connection ended with %v, want EOF (no reset)", err)
	}
}

// TestOutletByteCap: past outletMaxBytes an outlet drops its oldest
// records to take a new one, and gives back what it held when it ends.
func TestOutletByteCap(t *testing.T) {
	was := outletMaxBytes
	t.Cleanup(func() { outletMaxBytes = was })
	outletMaxBytes = 20
	o := &outlet{q: make(chan []byte, 16)}
	for i := range 3 {
		b := make([]byte, 10)
		b[0] = byte(i)
		d, ok := o.offer(b)
		if !ok || d != max(0, i-1) {
			t.Fatalf("record %d: dropped %d, queued %v", i, d, ok)
		}
	}
	if o.bytes.Load() != 20 || len(o.q) != 2 {
		t.Fatalf("bytes %d, queued %d: want 20 and 2", o.bytes.Load(), len(o.q))
	}
	if first := <-o.q; first[0] != 1 {
		t.Fatalf("the oldest left is %d, want 1: the oldest is dropped", first[0])
	}
	o.bytes.Add(-10)

	// The loop's own: what it holds counts, and is given back at its end.
	wasDial := dialOutlet
	t.Cleanup(func() { dialOutlet = wasDial })
	dialOutlet = func(context.Context, string, int) (net.Conn, error) { return nil, errors.New("no path") }
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); (&Network{}).outletLoop(ctx, o) }()
	wait(t, "the loop to take the queued record and hold it, unwritten", func() bool {
		o.mu.Lock()
		defer o.mu.Unlock()
		return len(o.held) == 1 && len(o.q) == 0
	})
	cancel()
	<-done
	if got := o.bytes.Load(); got != 0 {
		t.Fatalf("bytes %d after the loop ended, want 0", got)
	}
}

// TestOutletCapHoldsWithoutTheLoop: the bound counts what is held too, so a
// record offered while the loop takes nothing makes its own room at once.
// What is let go unwritten is lost and counted; what was written is not.
func TestOutletCapHoldsWithoutTheLoop(t *testing.T) {
	was := outletMaxBytes
	t.Cleanup(func() { outletMaxBytes = was })
	outletMaxBytes = 30
	o := &outlet{q: make(chan []byte, 16)}
	offer := func(size, dropped int, ok bool) {
		t.Helper()
		if d, got := o.offer(make([]byte, size)); d != dropped || got != ok {
			t.Fatalf("dropped %d, queued %v; want %d, %v", d, got, dropped, ok)
		}
		n := int64(0)
		for _, p := range o.held {
			n += int64(len(p.b))
		}
		if got := o.bytes.Load(); got > outletMaxBytes || got < n {
			t.Fatalf("%d bytes held, bound %d, %d with the loop", got, outletMaxBytes, n)
		}
	}
	held := func() *pending {
		p, lost := o.hold(<-o.q, 16)
		if lost != 0 {
			t.Fatalf("%d lost under the bound of records", lost)
		}
		return p
	}
	offer(10, 0, true)
	offer(10, 0, true)
	offer(10, 0, true)
	written, unwritten := held(), held()
	written.end = 10
	offer(10, 0, true) // the oldest was written: let go, not lost
	if !written.gone || unwritten.gone {
		t.Fatal("not the oldest was let go")
	}
	offer(10, 1, true) // the next was not
	if !unwritten.gone || len(o.held) != 0 || len(o.q) != 3 {
		t.Fatalf("%d held, %d queued", len(o.held), len(o.q))
	}
	offer(31, 3, false) // no room for it at all
	if o.bytes.Load() != 0 {
		t.Fatalf("bytes %d", o.bytes.Load())
	}
}

// TestOutletLetGoWhileWriting: a record let go while it is being written is
// counted once if the write then fails, and not if it does not.
func TestOutletLetGoWhileWriting(t *testing.T) {
	was, wasDial := outletMaxBytes, dialOutlet
	t.Cleanup(func() { outletMaxBytes, dialOutlet = was, wasDial })
	outletMaxBytes = 10
	for _, fails := range []bool{true, false} {
		near, far := net.Pipe() // a write blocks until the far end reads
		dials := 0
		dialOutlet = func(context.Context, string, int) (net.Conn, error) {
			if dials++; dials > 1 {
				return nil, errors.New("no path")
			}
			return near, nil
		}
		o := &outlet{q: make(chan []byte, 4)}
		n := &Network{}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { defer close(done); n.outletLoop(ctx, o) }()
		o.offer(make([]byte, 10))
		wait(t, "the write", func() bool {
			o.mu.Lock()
			defer o.mu.Unlock()
			return len(o.held) == 1 && o.held[0].writing
		})
		if d, ok := o.offer(make([]byte, 10)); d != 0 || !ok {
			t.Fatalf("dropped %d, queued %v", d, ok)
		}
		if fails {
			_ = far.Close()
			wait(t, "the lost record to be counted", func() bool { return n.Counters.TopicWriteErrs.Load() == 1 })
		} else {
			if _, err := io.ReadFull(far, make([]byte, 20)); err != nil { // both, whole
				t.Fatal(err)
			}
		}
		cancel()
		_ = far.Close()
		<-done
		if got := n.Counters.TopicWriteErrs.Load(); (got == 1) != fails || o.bytes.Load() != 0 {
			t.Fatalf("fails %v: %d counted, %d bytes left", fails, got, o.bytes.Load())
		}
	}
}

// TestOutletLetGoBeforeWriting: a record let go after the loop took it and
// before it began to write it is counted as lost, so it is not written.
func TestOutletLetGoBeforeWriting(t *testing.T) {
	was := outletMaxBytes
	t.Cleanup(func() { outletMaxBytes = was })
	outletMaxBytes = 10
	o := &outlet{q: make(chan []byte, 4)}
	o.offer(make([]byte, 10))
	o.hold(<-o.q, 4)
	p := o.next()
	if d, ok := o.offer(make([]byte, 10)); d != 1 || !ok {
		t.Fatalf("dropped %d, queued %v", d, ok)
	}
	if o.begin(p) {
		t.Fatal("a record counted as lost is written")
	}
	o.hold(<-o.q, 4)
	if !o.begin(o.next()) {
		t.Fatal("the record after it is not written")
	}
}

// TestResetNotSound: a stream ended by a reset, with no silence before it,
// does not start the count of deaths again, so resets cannot buy a move
// at once each time; one ended after a silence it lived sound before does.
func TestResetNotSound(t *testing.T) {
	a := fwd.Place{}
	now := time.Now()
	tr := &tries{retry: time.Second, at: map[fwd.Place]*tried{}}
	tr.ended(a, now, true, true, time.Minute, time.Second, 0) // a reset after a minute
	tr.ended(a, now, true, true, time.Minute, time.Second, 0) // and again
	if tr.failed != 2 {
		t.Fatalf("after two resets %d failed, want 2: the second is no first death", tr.failed)
	}
	tr.ended(a, now, true, true, time.Minute, time.Second, time.Second) // a silent death
	if tr.failed != 1 {
		t.Fatalf("after a death by silence %d failed, want 1", tr.failed)
	}
}

// TestLaneDuplicateRefused: a topic record that arrives twice through a
// shared delivery listener (an outlet wrote it again after a failed
// connection the peer had taken it on) is refused by its stamp, used
// once, and delivered once.
func TestLaneDuplicateRefused(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	w, a, b, _, tab := three(t, "tm_site_dup", true, 0xa8)
	cap := newCapture(t)
	w.start(a, tab, true)
	w.start(b, tab, true, ln.Addr().String(), cap.ln.Addr().String())
	lane, err := NewLane(0, a.n)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan struct{})
	go func() { lane.Serve(ctx, ln); close(served) }()
	t.Cleanup(func() { cancel(); <-served })
	b.n.Out(udp("2001:db8:b::10", "ff15::97", 1, 10))
	wait(t, "the group", func() bool { return a.n.Counters.InDelivered.Load() == 1 })
	wait(t, "the capture", func() bool { return len(cap.records(t)) == 1 })
	c := from(t, ln, "127.0.0.1")
	if _, err := c.Write(cap.records(t)[0]); err != nil {
		t.Fatal(err)
	}
	wait(t, "the second copy", func() bool { return a.n.chk.Counters.Refused[fabric.Duplicate].Load() == 1 })
	if a.n.Counters.InDelivered.Load() != 1 || a.n.Counters.TopicRecords.Load() != 2 {
		t.Fatalf("delivered %d of %d records", a.n.Counters.InDelivered.Load(), a.n.Counters.TopicRecords.Load())
	}
}
