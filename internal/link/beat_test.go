package link

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// cutPath is a TCP relay between two ends that can stop carrying: while
// cut, what either end writes is read and thrown away, so each end's
// kernel sees its data taken and nothing comes back, as on a path that
// went silent.
type cutPath struct {
	cut atomic.Bool
}

func (p *cutPath) pipe(dst, src net.Conn) {
	b := make([]byte, 32<<10)
	for {
		n, err := src.Read(b)
		if n > 0 && !p.cut.Load() {
			if _, werr := dst.Write(b[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// beatPair runs two ends over a cutPath, each tuned by its own function,
// and returns once both have taken an offer.
func beatPair(t *testing.T, ta, tb func(*Config)) (a, b *end, path *cutPath, ra, rb chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := newChain()
	a, b = newEnd(t, c, 0x81, 40), newEnd(t, c, 0x82, 40)
	a.tune, b.tune = ta, tb
	network := sha256.Sum256([]byte("tm_lab_beat"))
	a.start(t, b.id, network, &clock{t: time.Now()}, false)
	b.start(t, a.id, network, &clock{t: time.Now()}, false)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	bl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bl.Close() })
	path = &cutPath{}
	go func() {
		in, err := ln.Accept()
		if err != nil {
			return
		}
		out, err := net.Dial("tcp", bl.Addr().String())
		if err != nil {
			return
		}
		t.Cleanup(func() { _, _ = in.Close(), out.Close() })
		go path.pipe(out, in)
		path.pipe(in, out)
	}()
	accepted := make(chan net.Conn, 1)
	go func() { c, _ := bl.Accept(); accepted <- c }()
	ca, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	cb := <-accepted
	t.Cleanup(func() { _, _ = ca.Close(), cb.Close() })
	ra, rb = make(chan error, 1), make(chan error, 1)
	go func() { ra <- a.g.Run(ctx, ca) }()
	go func() { rb <- b.g.Run(ctx, cb) }()
	wait(t, "both offers", func() bool { return a.g.Counters.Offers.Load() == 1 && b.g.Counters.Offers.Load() == 1 })
	return a, b, path, ra, rb
}

func beats(every time.Duration) func(*Config) {
	return func(c *Config) { c.Beat, c.BeatMult, c.keepEvery = every, 3, time.Hour }
}

// TestBeatDead: a path that stops carrying ends the stream at both ends
// by beats, the end that answers later, long before any probe interval,
// with a DeadError that is ErrDead.
func TestBeatDead(t *testing.T) {
	was := kernelHeard
	t.Cleanup(func() { kernelHeard = was })
	kernelHeard = func(net.Conn) (time.Duration, bool) { return 0, false } // the relay's kernel acknowledges all
	a, b, path, ra, rb := beatPair(t, beats(50*time.Millisecond), func(c *Config) {
		beats(50 * time.Millisecond)(c)
		c.Answer = true
	})
	wait(t, "beats each way", func() bool { return a.g.Counters.BeatsTaken.Load() > 3 && b.g.Counters.BeatsTaken.Load() > 3 })
	path.cut.Store(true)
	cut := time.Now()
	var errA error
	select {
	case errA = <-ra:
	case <-time.After(5 * time.Second):
		t.Fatal("the end that opens did not find the cut path dead in 5 s")
	}
	tookA := time.Since(cut)
	var de *DeadError
	if !errors.Is(errA, ErrDead) || !errors.As(errA, &de) {
		t.Fatalf("the end that opens ended with %v, want a DeadError", errA)
	}
	errB := <-rb
	tookB := time.Since(cut)
	if !errors.Is(errB, ErrDead) {
		t.Fatalf("the end that answers ended with %v, want ErrDead", errB)
	}
	if tookA > 2*time.Second || tookB < tookA {
		t.Fatalf("dead after %v (opens) and %v (answers): want the opener first, within 2 s", tookA, tookB)
	}
	if a.g.Counters.BeatDead.Load() != 1 || a.g.Counters.ProbesSent.Load() != 0 {
		t.Fatalf("beat_dead %d, probes %d: want 1 and 0", a.g.Counters.BeatDead.Load(), a.g.Counters.ProbesSent.Load())
	}
	t.Logf("dead after %v at the end that opens, %v at the end that answers (silent %v)", tookA, tookB, de.Silent)
}

// TestBeatQuietLives: a link that carries nothing but beats stays up.
func TestBeatQuietLives(t *testing.T) {
	a, b, _, ra, rb := beatPair(t, beats(50*time.Millisecond), beats(50*time.Millisecond))
	select {
	case err := <-ra:
		t.Fatalf("a quiet link ended: %v", err)
	case err := <-rb:
		t.Fatalf("a quiet link ended: %v", err)
	case <-time.After(1500 * time.Millisecond):
	}
	if a.g.Counters.BeatsTaken.Load() < 10 || b.g.Counters.BeatsTaken.Load() < 10 {
		t.Fatalf("beats taken %d and %d in 1.5 s at 50 ms", a.g.Counters.BeatsTaken.Load(), b.g.Counters.BeatsTaken.Load())
	}
}

// TestBeatPeerWithout: a peer that sends no beats is never judged by them.
func TestBeatPeerWithout(t *testing.T) {
	a, _, path, ra, _ := beatPair(t, beats(50*time.Millisecond), func(c *Config) { c.Beat, c.keepEvery = -1, time.Hour })
	path.cut.Store(true)
	select {
	case err := <-ra:
		t.Fatalf("ended by beats without the peer's: %v", err)
	case <-time.After(time.Second):
	}
	if a.g.Counters.BeatDead.Load() != 0 || a.g.Counters.BeatsTaken.Load() != 0 {
		t.Fatal("beats counted from a peer that sends none")
	}
}

// TestBeatKernelHeard: a stream whose reader hears nothing while its kernel
// still takes segments from the peer (a lost segment holds the rest back)
// is not dead.
func TestBeatKernelHeard(t *testing.T) {
	was := kernelHeard
	t.Cleanup(func() { kernelHeard = was })
	kernelHeard = func(net.Conn) (time.Duration, bool) { return 10 * time.Millisecond, true }
	a, _, path, ra, _ := beatPair(t, beats(50*time.Millisecond), beats(50*time.Millisecond))
	wait(t, "beats", func() bool { return a.g.Counters.BeatsTaken.Load() > 3 })
	path.cut.Store(true)
	select {
	case err := <-ra:
		t.Fatalf("ended though the kernel heard the peer: %v", err)
	case <-time.After(time.Second):
	}
}

// TestBeatBusyReaderLives: an end whose read loop is held busy (checks
// saturated, the record of stamps) for many detection times is not taken
// for a dead path by either end: silence counts only while a Read waits.
func TestBeatBusyReaderLives(t *testing.T) {
	was := kernelHeard
	t.Cleanup(func() { kernelHeard = was })
	kernelHeard = func(net.Conn) (time.Duration, bool) { return 0, false } // no help from the kernel
	var busy atomic.Bool
	a, b, _, ra, rb := beatPair(t, func(c *Config) {
		beats(50 * time.Millisecond)(c)
		c.taken = func(byte) {
			if busy.CompareAndSwap(true, false) {
				time.Sleep(2 * time.Second)
			}
		}
	}, beats(50*time.Millisecond))
	wait(t, "beats each way", func() bool { return a.g.Counters.BeatsTaken.Load() > 3 && b.g.Counters.BeatsTaken.Load() > 3 })
	busy.Store(true)
	select {
	case err := <-ra:
		t.Fatalf("the busy end ended: %v", err)
	case err := <-rb:
		t.Fatalf("the busy end's peer ended: %v", err)
	case <-time.After(3 * time.Second):
	}
	if busy.Load() {
		t.Fatal("the read loop was never held")
	}
	if a.g.Counters.BeatDead.Load() != 0 || b.g.Counters.BeatDead.Load() != 0 {
		t.Fatal("a beat death while the reader was busy")
	}
}

// TestBeatNotBeforeOpening: the end that answers writes no beat to a
// connection that has made no offer.
func TestBeatNotBeforeOpening(t *testing.T) {
	c := newChain()
	a, peer := newEnd(t, c, 0x83, 40), newEnd(t, c, 0x84, 40)
	a.tune = func(c *Config) { beats(50 * time.Millisecond)(c); c.Answer = true; c.FirstFrame = 10 * time.Second }
	network := sha256.Sum256([]byte("tm_lab_beat"))
	a.start(t, peer.id, network, &clock{t: time.Now()}, false)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() {
		s, err := ln.Accept()
		if err == nil {
			_ = a.g.Run(ctx, s)
		}
	}()
	cl, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	_ = cl.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	var buf [64]byte
	if n, _ := cl.Read(buf[:]); n > 0 {
		t.Fatalf("%d bytes written before any offer", n)
	}
	if s := a.g.Counters.BeatsSent.Load(); s != 0 {
		t.Fatalf("%d beats before the opening", s)
	}
}

// TestBeatNotOnPipes: a stream that is no kernel connection (a transit
// station's end-to-end stream) carries no beats.
func TestBeatNotOnPipes(t *testing.T) {
	if socket(struct{ io.ReadWriter }{}) {
		t.Fatal("a stream with no SyscallConn taken for a socket")
	}
	p, q := net.Pipe()
	defer func() { _, _ = p.Close(), q.Close() }()
	if socket(p) {
		t.Fatal("a pipe taken for a socket")
	}
}

// TestBeatLateOfferNoStart: an offer taken for an older stream does not
// start the beats of the stream that runs now.
func TestBeatLateOfferNoStart(t *testing.T) {
	g := &Gateway{cfg: Config{Answer: true}}
	g.gen, g.beatGo = 2, make(chan struct{})
	ch := g.beatGo
	g.offerBeats(1)
	select {
	case <-ch:
		t.Fatal("a late offer started a newer stream's beats")
	default:
	}
	g.offerBeats(2)
	select {
	case <-ch:
	default:
		t.Fatal("the stream's own offer did not start its beats")
	}
}
