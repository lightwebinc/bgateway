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
		if !o.offer(b) {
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

// TestOutletByteCap: an outlet's queue refuses records past
// outletMaxBytes.
func TestOutletByteCap(t *testing.T) {
	was := outletMaxBytes
	t.Cleanup(func() { outletMaxBytes = was })
	outletMaxBytes = 20
	o := &outlet{q: make(chan []byte, 16)}
	if !o.offer(make([]byte, 10)) || !o.offer(make([]byte, 10)) {
		t.Fatal("refused under the cap")
	}
	if o.offer(make([]byte, 1)) {
		t.Fatal("took a record past the cap")
	}
	if o.bytes.Load() != 20 {
		t.Fatalf("bytes %d", o.bytes.Load())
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
