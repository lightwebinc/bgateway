package link

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/seal"
)

const probeEvery = 10 * time.Second

// probing is a link up between two ends, each with its own clock and its
// own probe interval (zero is none), and where each end's Run reports.
type probing struct {
	a, b     *end
	cka, ckb *clock
	network  [32]byte
	ctx      context.Context
	ra, rb   chan error
	ca, cb   net.Conn
	logMu    sync.Mutex
	logs     []string // what a's link was told
}

// said counts the lines a's link was told that hold what.
func (p *probing) said(what string) int {
	p.logMu.Lock()
	defer p.logMu.Unlock()
	n := 0
	for _, l := range p.logs {
		if strings.Contains(l, what) {
			n++
		}
	}
	return n
}

// link runs both ends over a new stream, and returns when both have taken
// an offer more.
func (p *probing) link(t *testing.T) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	accepted := make(chan net.Conn, 1)
	go func() { c, _ := ln.Accept(); accepted <- c }()
	if p.ca, err = net.Dial("tcp", ln.Addr().String()); err != nil {
		t.Fatal(err)
	}
	p.cb = <-accepted
	ca, cb := p.ca, p.cb
	t.Cleanup(func() { _, _ = ca.Close(), cb.Close() })
	a, b := p.a.g.Counters.Offers.Load(), p.b.g.Counters.Offers.Load()
	go func() { p.ra <- p.a.g.Run(p.ctx, ca) }()
	go func() { p.rb <- p.b.g.Run(p.ctx, cb) }()
	wait(t, "both offers", func() bool { return p.a.g.Counters.Offers.Load() == a+1 && p.b.g.Counters.Offers.Load() == b+1 })
}

// unlink ends the stream and waits for both ends to leave it.
func (p *probing) unlink() {
	_, _ = p.ca.Close(), p.cb.Close()
	_, _ = <-p.ra, <-p.rb
}

func probePair(t *testing.T, ia, ib time.Duration) *probing {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := newChain()
	p := &probing{a: newEnd(t, c, 0x71, 40), b: newEnd(t, c, 0x72, 40), ctx: ctx,
		network: sha256.Sum256([]byte("tm_lab_net")), ra: make(chan error, 1), rb: make(chan error, 1),
		cka: &clock{t: time.Unix(1_800_000_000, 0)}, ckb: &clock{t: time.Unix(1_800_000_000, 0)}}
	p.a.tune = func(c *Config) {
		c.keepEvery = time.Hour
		c.Probe, c.Logf = ia, func(f string, a ...any) {
			p.logMu.Lock()
			p.logs = append(p.logs, fmt.Sprintf(f, a...))
			p.logMu.Unlock()
		}
	}
	p.b.tune = func(c *Config) { c.Probe, c.keepEvery = ib, time.Hour }
	p.a.start(t, p.b.id, p.network, p.cka, false)
	p.b.start(t, p.a.id, p.network, p.ckb, false)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	accepted := make(chan net.Conn, 1)
	go func() { c, _ := ln.Accept(); accepted <- c }()
	ca, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	cb := <-accepted
	p.ca, p.cb = ca, cb
	t.Cleanup(func() { _, _ = ca.Close(), cb.Close() })
	go func() { p.ra <- p.a.g.Run(ctx, ca) }()
	go func() { p.rb <- p.b.g.Run(ctx, cb) }()
	wait(t, "both offers", func() bool { return p.a.g.Counters.Offers.Load() == 1 && p.b.g.Counters.Offers.Load() == 1 })
	return p
}

// add moves both clocks on, once neither end has housekeeping asked for
// that would otherwise run at the new time and find its end quiet.
func (p *probing) add(d time.Duration) {
	for _, e := range []*end{p.a, p.b} {
		for len(e.g.kick) > 0 {
			time.Sleep(time.Millisecond)
		}
	}
	time.Sleep(20 * time.Millisecond)
	p.cka.Add(d)
	p.ckb.Add(d)
}

func (e *end) spent() uint32 { e.st.mu.Lock(); defer e.st.mu.Unlock(); return e.st.next }

func (e *end) life() time.Time { e.g.mu.Lock(); defer e.g.mu.Unlock(); return e.g.life }

func (e *end) liveness() uint64 {
	return e.g.Counters.ProbesSent.Load() + e.g.Counters.AnswersSent.Load()
}

// TestProbeQuiet: on a link nothing else crosses, each end spends one stamp
// an interval, a probe or an answer and never both, and each end has a sign
// of life from the other in every interval, so neither ends the stream.
func TestProbeQuiet(t *testing.T) {
	p := probePair(t, probeEvery, probeEvery)
	const rounds = 6
	for i := 1; i <= rounds; i++ {
		p.add(probeEvery)
		now := p.cka.Now()
		if err := p.a.g.keep(p.ctx); err != nil {
			t.Fatal(err)
		}
		wait(t, "a sign of life each way", func() bool { return p.a.life().Equal(now) && p.b.life().Equal(now) })
		// Further turns of the housekeeping in the same interval send nothing.
		for range 3 {
			if err := errors.Join(p.a.g.keep(p.ctx), p.b.g.keep(p.ctx)); err != nil {
				t.Fatal(err)
			}
		}
		if a, b := p.a.liveness(), p.b.liveness(); a != uint64(i) || b != uint64(i) { //nolint:gosec // a test count
			t.Fatalf("after %d intervals the ends sent %d and %d probes and answers, want %d each", i, a, b, i)
		}
	}
	// One stamp for each end's offer, and one an interval.
	if a, b := p.a.spent(), p.b.spent(); a != 1+rounds || b != 1+rounds {
		t.Fatalf("stamps spent: %d and %d, want %d each", a, b, 1+rounds)
	}
	if p.a.delivered() != 0 || p.b.delivered() != 0 {
		t.Fatal("a probe was delivered")
	}
	if n := p.a.g.Counters.ProbesAnswered.Load() + p.b.g.Counters.ProbesAnswered.Load(); n == 0 {
		t.Fatal("no probe was answered")
	}
}

// TestProbeBusy: while both ends send batches in every interval, neither
// sends a probe or an answer: the only stamps spent are the batches'.
func TestProbeBusy(t *testing.T) {
	p := probePair(t, probeEvery, probeEvery)
	const rounds = 5
	pk := [][]byte{{0x45, 1}}
	for i := 1; i <= rounds; i++ {
		p.add(probeEvery - time.Second)
		if err := errors.Join(p.a.g.Send(p.ctx, pk, 0), p.b.g.Send(p.ctx, pk, 0)); err != nil {
			t.Fatal(err)
		}
		wait(t, "the batches", func() bool { return p.a.delivered() == i && p.b.delivered() == i })
		p.add(time.Second)
		if err := errors.Join(p.a.g.keep(p.ctx), p.b.g.keep(p.ctx)); err != nil {
			t.Fatal(err)
		}
	}
	if a, b := p.a.liveness(), p.b.liveness(); a != 0 || b != 0 {
		t.Fatalf("a busy link sent %d and %d probes and answers", a, b)
	}
	if a, b := p.a.spent(), p.b.spent(); a != 1+rounds || b != 1+rounds {
		t.Fatalf("stamps spent: %d and %d, want %d each", a, b, 1+rounds)
	}
}

// TestProbeOneWay: an end that sends batches answers no probe, since its
// batches are the sign of life; the silent end probes once an interval.
func TestProbeOneWay(t *testing.T) {
	p := probePair(t, probeEvery, probeEvery)
	const rounds = 4
	for i := 1; i <= rounds; i++ {
		p.add(probeEvery)
		if err := p.a.g.Send(p.ctx, [][]byte{{0x45, 1}}, 0); err != nil {
			t.Fatal(err)
		}
		if err := p.b.g.keep(p.ctx); err != nil {
			t.Fatal(err)
		}
		wait(t, "the probe", func() bool { return p.a.g.Counters.ProbesTaken.Load() == uint64(i) }) //nolint:gosec // a test count
		if err := p.a.g.keep(p.ctx); err != nil {
			t.Fatalf("the sending end ended the stream: %v", err)
		}
	}
	if n := p.a.liveness(); n != 0 {
		t.Fatalf("the busy end sent %d probes and answers", n)
	}
	if n := p.b.g.Counters.ProbesSent.Load(); n != rounds {
		t.Fatalf("the silent end sent %d probes, want %d", n, rounds)
	}
	if a := p.a.spent(); a != 1+rounds {
		t.Fatalf("the busy end spent %d stamps, want %d", a, 1+rounds)
	}
}

// TestProbeAnswerRate: however many probes the peer sends, a quiet end
// answers one an interval.
func TestProbeAnswerRate(t *testing.T) {
	p := probePair(t, probeEvery, probeEvery)
	before := p.a.spent()
	taken := uint64(0)
	burst := func() {
		for range 5 {
			if err := p.b.g.probe(p.ctx, record.ProbeAsk); err != nil {
				t.Fatal(err)
			}
		}
		taken += 5
		wait(t, "the probes", func() bool { return p.a.g.Counters.ProbesTaken.Load() == taken })
		for range 3 {
			if err := p.a.g.keep(p.ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
	p.add(probeEvery)
	burst()
	wait(t, "the answer", func() bool { return p.a.g.Counters.AnswersSent.Load() == 1 })
	p.add(probeEvery / 2)
	burst()
	if n, s := p.a.liveness(), p.a.spent()-before; n != 1 || s != 1 {
		t.Fatalf("10 probes in one interval: %d probes and answers sent, %d stamps, want 1 and 1", n, s)
	}
	p.add(probeEvery / 2)
	burst()
	wait(t, "the next answer", func() bool { return p.a.liveness() == 2 })
	if s := p.a.spent() - before; s != 2 {
		t.Fatalf("15 probes in two intervals cost %d stamps, want 2", s)
	}
}

// TestProbeDead: a peer that sends nothing for two intervals ends the
// stream with ErrDead, and not sooner; a peer whose batches arrive is live.
func TestProbeDead(t *testing.T) {
	p := probePair(t, probeEvery, probeEvery)
	for i := 1; i <= 4; i++ {
		p.add(probeEvery)
		if err := p.b.g.Send(p.ctx, [][]byte{{0x45, 1}}, 0); err != nil {
			t.Fatal(err)
		}
		wait(t, "the batch", func() bool { return p.a.delivered() == i })
		if err := p.a.g.keep(p.ctx); err != nil {
			t.Fatalf("live from traffic, and ended: %v", err)
		}
	}
	// From here b's clock stands still: b has just sent, so it neither
	// probes nor answers.
	sent := p.a.g.Counters.ProbesSent.Load()
	p.cka.Add(2*probeEvery - time.Second)
	if err := p.a.g.keep(p.ctx); err != nil {
		t.Fatalf("ended a second before two intervals: %v", err)
	}
	if n := p.a.g.Counters.ProbesSent.Load(); n != sent+1 {
		t.Fatalf("the quiet end sent %d probes, want 1", n-sent)
	}
	p.cka.Add(time.Second)
	if err := p.a.g.keep(p.ctx); !errors.Is(err, ErrDead) {
		t.Fatalf("two intervals of silence: %v, want ErrDead", err)
	}
	select {
	case p.a.g.kick <- struct{}{}:
	default:
	}
	select {
	case err := <-p.ra:
		if !errors.Is(err, ErrDead) {
			t.Fatalf("Run returned %v, want ErrDead", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not end")
	}
}

// TestProbeDeadAnswering: the end that answers gives the peer an interval
// more, so that the end that opens, which can move the link, ends a dead
// stream first.
func TestProbeDeadAnswering(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := newChain()
	a, b := newEnd(t, c, 0x74, 8), newEnd(t, c, 0x75, 8)
	network := sha256.Sum256([]byte("tm_lab_net"))
	cka, ckb := &clock{t: time.Unix(1_800_000_000, 0)}, &clock{t: time.Unix(1_800_000_000, 0)}
	a.tune = func(c *Config) { c.Probe = probeEvery }
	b.tune = func(c *Config) { c.Answer, c.Probe = true, probeEvery }
	a.start(t, b.id, network, cka, false)
	b.start(t, a.id, network, ckb, false)
	connect(t, ctx, a.g, b.g)
	wait(t, "both offers", func() bool { return a.g.Counters.Offers.Load() == 1 && b.g.Counters.Offers.Load() == 1 })
	// Only b's clock moves: a is not due to send anything.
	ckb.Add(3*probeEvery - time.Second)
	if err := b.g.keep(ctx); err != nil {
		t.Fatalf("the answering end ended a second before three intervals: %v", err)
	}
	ckb.Add(time.Second)
	if err := b.g.keep(ctx); !errors.Is(err, ErrDead) {
		t.Fatalf("three intervals of silence at the answering end: %v, want ErrDead", err)
	}
}

// TestProbeNoInterval: a peer whose offers state no probe interval is sent
// no probe and is never judged dead, and this end is told so once.
func TestProbeNoInterval(t *testing.T) {
	p := probePair(t, probeEvery, 0)
	before := p.a.spent()
	for range 5 {
		p.add(probeEvery)
		if err := p.a.g.keep(p.ctx); err != nil {
			t.Fatalf("a peer without probes was judged: %v", err)
		}
	}
	if n, s := p.a.liveness(), p.a.spent()-before; n != 0 || s != 0 {
		t.Fatalf("%d probes and answers sent, %d stamps spent, to a peer without probes", n, s)
	}
	if n, told, iv := p.a.g.Counters.NoProbe.Load(), p.said("no probe interval"), p.a.g.Interval(); n != 1 || told != 1 || iv != 0 {
		t.Fatalf("counted %d, told %d times, interval %s: want 1, 1 and none", n, told, iv)
	}
	// An offer of the same peer's later on the link is not told again.
	if err := p.b.g.Offer(p.ctx); err != nil {
		t.Fatal(err)
	}
	wait(t, "the next offer", func() bool { return p.a.g.Counters.Offers.Load()+p.a.g.Counters.OfferKept.Load() == 2 })
	if n, told := p.a.g.Counters.NoProbe.Load(), p.said("no probe interval"); n != 1 || told != 1 {
		t.Fatalf("after a second offer: counted %d, told %d times", n, told)
	}
	// The next stream is counted again, and the link is told once in all.
	p.unlink()
	p.link(t)
	if n, told := p.a.g.Counters.NoProbe.Load(), p.said("no probe interval"); n != 2 || told != 1 {
		t.Fatalf("after a second stream: counted %d, told %d times, want 2 and 1", n, told)
	}
}

// TestProbeLongerInterval: two ends with different intervals both go by
// the longer one, for sending and for judging.
func TestProbeLongerInterval(t *testing.T) {
	p := probePair(t, probeEvery, 2*probeEvery)
	if a, b := p.a.g.Interval(), p.b.g.Interval(); a != 2*probeEvery || b != 2*probeEvery {
		t.Fatalf("intervals in force: %s and %s, want %s at both", a, b, 2*probeEvery)
	}
	// The end whose own interval is not the one in force is told, once,
	// with both and with when a dead path is noticed.
	if err := p.b.g.Offer(p.ctx); err != nil {
		t.Fatal(err)
	}
	wait(t, "the next offer", func() bool { return p.a.g.Counters.Offers.Load()+p.a.g.Counters.OfferKept.Load() == 2 })
	if n := p.said("probe interval of 20s is in force, not this gateway's 10s: a dead path is noticed after 40s"); n != 1 || len(p.logs) != 1 {
		t.Fatalf("told of the longer interval %d times: %q", n, p.logs)
	}
	p.cka.Add(2*probeEvery - time.Second)
	if err := p.a.g.keep(p.ctx); err != nil || p.a.liveness() != 0 {
		t.Fatalf("before the longer interval passed: %v, %d probes sent", err, p.a.liveness())
	}
	p.cka.Add(time.Second)
	if err := p.a.g.keep(p.ctx); err != nil || p.a.g.Counters.ProbesSent.Load() != 1 {
		t.Fatalf("at the longer interval: %v, %d probes sent", err, p.a.g.Counters.ProbesSent.Load())
	}
	// b's clock stands still, so b has just sent and answers nothing.
	p.cka.Add(2*probeEvery - time.Second)
	if err := p.a.g.keep(p.ctx); err != nil {
		t.Fatalf("ended before two of the longer intervals: %v", err)
	}
	p.cka.Add(time.Second)
	if err := p.a.g.keep(p.ctx); !errors.Is(err, ErrDead) {
		t.Fatalf("two of the longer intervals of silence: %v, want ErrDead", err)
	}
}

// TestProbeIntervalBounds: an interval outside the bounds is taken as none.
func TestProbeIntervalBounds(t *testing.T) {
	for name, d := range map[string]time.Duration{"too short": MinProbe - time.Millisecond, "too long": MaxProbe + time.Millisecond} {
		p := probePair(t, probeEvery, d)
		if bad, none, iv := p.a.g.Counters.ProbeBad.Load(), p.a.g.Counters.NoProbe.Load(), p.a.g.Interval(); bad != 1 || none != 1 || iv != 0 {
			t.Fatalf("%s: %d counted out of bounds, %d streams without probes, interval %s", name, bad, none, iv)
		}
		if err := p.b.g.Offer(p.ctx); err != nil {
			t.Fatal(err)
		}
		wait(t, "the next offer", func() bool { return p.a.g.Counters.ProbeBad.Load() == 2 })
		if n := p.said("outside 5s to 1h0m0s"); n != 1 {
			t.Fatalf("%s: told of the interval out of bounds %d times: %q", name, n, p.logs)
		}
	}
	for name, d := range map[string]time.Duration{"shortest": MinProbe, "longest": MaxProbe} {
		p := probePair(t, probeEvery, d)
		if bad, iv := p.a.g.Counters.ProbeBad.Load(), p.a.g.Interval(); bad != 0 || iv != max(d, probeEvery) {
			t.Fatalf("%s: %d counted out of bounds, interval %s", name, bad, iv)
		}
	}
}

// unanswering makes a's offers ones no offer of b's answers on this stream,
// so that an offer of b's is no sign of life at a.
func (p *probing) unanswering() {
	p.a.g.mu.Lock()
	for _, o := range p.a.g.offers {
		o.gen--
	}
	p.a.g.mu.Unlock()
}

// reoffer has b offer again, stating the interval d, and waits for a to
// have checked the offer.
func (p *probing) reoffer(t *testing.T, d time.Duration) {
	t.Helper()
	p.b.g.stating.Store(&d)
	n := p.a.g.Counters.Offers.Load() + p.a.g.Counters.OfferKept.Load()
	if err := p.b.g.Offer(p.ctx); err != nil {
		t.Fatal(err)
	}
	wait(t, "the next offer", func() bool { return p.a.g.Counters.Offers.Load()+p.a.g.Counters.OfferKept.Load() == n+1 })
}

// TestOfferIsSignOnlyWhenItAnswers: an offer of the peer's that answers no
// offer made on this stream could be shown by anyone who read it: it is no
// sign of life.
func TestOfferIsSignOnlyWhenItAnswers(t *testing.T) {
	p := probePair(t, probeEvery, probeEvery)
	p.unanswering()
	was := p.a.life()
	p.add(time.Second)
	p.reoffer(t, probeEvery)
	if !p.a.life().Equal(was) {
		t.Fatal("an offer that answers none of this stream's counted as a sign of life")
	}
}

// TestProbeIntervalComesAndGoes: the interval in force follows the peer's
// last offer. When one comes where there was none, silence is counted from
// then; when a later offer states none, probing stops.
func TestProbeIntervalComesAndGoes(t *testing.T) {
	p := probePair(t, probeEvery, 0)
	p.unanswering()
	p.add(5 * probeEvery)
	p.reoffer(t, probeEvery)
	if iv := p.a.g.Interval(); iv != probeEvery {
		t.Fatalf("interval in force %s, want %s", iv, probeEvery)
	}
	p.cka.Add(2*probeEvery - time.Second)
	if err := p.a.g.keep(p.ctx); err != nil {
		t.Fatalf("judged by silence from before there was an interval: %v", err)
	}
	p.reoffer(t, 0)
	if iv := p.a.g.Interval(); iv != 0 {
		t.Fatalf("interval in force %s after an offer that states none", iv)
	}
	p.cka.Add(5 * probeEvery)
	if err := p.a.g.keep(p.ctx); err != nil {
		t.Fatalf("judged after the peer stated no interval: %v", err)
	}
}

// TestProbeIntervalIsOfTheStream: a new stream starts with no interval in
// force until the peer's offer on it says one.
func TestProbeIntervalIsOfTheStream(t *testing.T) {
	p := probePair(t, probeEvery, probeEvery)
	p.unlink()
	near, far := net.Pipe()
	t.Cleanup(func() { _, _ = near.Close(), far.Close() })
	go func() { _, _ = io.Copy(io.Discard, far) }() // a peer that says nothing
	go func() { _ = p.a.g.Run(p.ctx, near) }()
	wait(t, "the second stream", func() bool { p.a.g.mu.Lock(); defer p.a.g.mu.Unlock(); return p.a.g.gen == 2 && p.a.g.running })
	if iv := p.a.g.Interval(); iv != 0 {
		t.Fatalf("interval in force %s on a stream the peer has offered nothing on", iv)
	}
}

// TestProbeWithoutOfferCostsNoWait: a probe that could not be made for want
// of an offer of the peer's spent nothing, so the next one does not wait.
func TestProbeWithoutOfferCostsNoWait(t *testing.T) {
	p := probePair(t, probeEvery, probeEvery)
	p.a.g.mu.Lock()
	p.a.g.dropPeer()
	p.a.g.mu.Unlock()
	before := p.a.spent()
	p.cka.Add(probeEvery)
	if err := p.a.g.keep(p.ctx); err != nil || p.a.spent() != before {
		t.Fatalf("with no offer to seal to: %v, %d stamps spent", err, p.a.spent()-before)
	}
	p.reoffer(t, probeEvery)
	if err := p.a.g.keep(p.ctx); err != nil || p.a.g.Counters.ProbesSent.Load() != 1 {
		t.Fatalf("with an offer again: %v, %d probes sent, want 1 at once", err, p.a.g.Counters.ProbesSent.Load())
	}
}

// TestOfferFailedWaits: an offer whose stamp was taken and that was then
// not sent is not tried again at every turn: the next try waits an interval.
func TestOfferFailedWaits(t *testing.T) {
	p := probePair(t, probeEvery, probeEvery)
	p.a.g.wmu.Lock()
	wire := p.a.g.w
	p.a.g.w = failing{}
	p.a.g.wmu.Unlock()
	p.a.g.mu.Lock()
	p.a.g.offered = time.Time{} // an offer is due
	p.a.g.mu.Unlock()
	before := p.a.spent()
	for range 5 {
		if err := p.a.g.keep(p.ctx); err != nil {
			t.Fatal(err)
		}
	}
	if s := p.a.spent() - before; s != 1 {
		t.Fatalf("an offer that cannot be written cost %d stamps in five turns, want 1", s)
	}
	p.cka.Add(probeEvery - time.Second)
	if err := p.a.g.keep(p.ctx); err != nil || p.a.spent()-before != 1 {
		t.Fatalf("tried again before an interval passed: %v, %d stamps", err, p.a.spent()-before)
	}
	p.a.g.wmu.Lock()
	p.a.g.w = wire
	p.a.g.wmu.Unlock()
	p.cka.Add(time.Second)
	offers := p.b.g.Counters.Offers.Load() + p.b.g.Counters.OfferKept.Load()
	if err := p.a.g.keep(p.ctx); err != nil {
		t.Fatal(err)
	}
	wait(t, "the offer, an interval later", func() bool { return p.b.g.Counters.Offers.Load()+p.b.g.Counters.OfferKept.Load() == offers+1 })
}

// failing refuses every write.
type failing struct{}

func (failing) Write([]byte) (int, error) { return 0, errors.New("no write") }

// TestProbeFailedWaits: a probe whose stamp was taken and that was then not
// sent is not tried again at every turn: the next try waits an interval.
func TestProbeFailedWaits(t *testing.T) {
	p := probePair(t, probeEvery, probeEvery)
	p.a.g.wmu.Lock()
	p.a.g.w = failing{}
	p.a.g.wmu.Unlock()
	before := p.a.spent()
	p.cka.Add(probeEvery)
	for range 5 {
		if err := p.a.g.keep(p.ctx); err != nil {
			t.Fatal(err)
		}
	}
	if s := p.a.spent() - before; s != 1 {
		t.Fatalf("a probe that cannot be written cost %d stamps in one interval, want 1", s)
	}
	p.cka.Add(probeEvery - time.Second)
	if err := p.a.g.keep(p.ctx); err != nil || p.a.spent()-before != 1 {
		t.Fatalf("tried again before an interval passed: %v, %d stamps", err, p.a.spent()-before)
	}
	p.cka.Add(time.Second)
	p.ckb.Add(2 * probeEvery)
	if err := p.b.g.Send(p.ctx, [][]byte{{0x45, 1}}, 0); err != nil { // a sign of life, so the stream goes on
		t.Fatal(err)
	}
	wait(t, "the batch", func() bool { return p.a.delivered() == 1 })
	if err := p.a.g.keep(p.ctx); err != nil || p.a.spent()-before != 2 {
		t.Fatalf("an interval later: %v, %d stamps, want 2", err, p.a.spent()-before)
	}
}

// TestProbeAnswerNotOwedLater: an answer not sent because this end was
// busy is not sent later: when this end falls quiet it asks.
func TestProbeAnswerNotOwedLater(t *testing.T) {
	p := probePair(t, probeEvery, probeEvery)
	p.add(probeEvery)
	if err := p.a.g.Send(p.ctx, [][]byte{{0x45, 1}}, 0); err != nil {
		t.Fatal(err)
	}
	if err := p.b.g.probe(p.ctx, record.ProbeAsk); err != nil {
		t.Fatal(err)
	}
	wait(t, "the probe", func() bool { return p.a.g.Counters.ProbesTaken.Load() == 1 })
	if err := p.a.g.keep(p.ctx); err != nil || p.a.liveness() != 0 {
		t.Fatalf("the busy end: %v, %d probes and answers", err, p.a.liveness())
	}
	p.cka.Add(probeEvery) // b's clock stands still: b sends nothing more
	if err := p.a.g.keep(p.ctx); err != nil {
		t.Fatal(err)
	}
	if asked, answered := p.a.g.Counters.ProbesSent.Load(), p.a.g.Counters.AnswersSent.Load(); asked != 1 || answered != 0 {
		t.Fatalf("quiet an interval later: %d probes and %d answers sent, want 1 and 0", asked, answered)
	}
}

// TestSignOfLifeIsOfThisStream: a batch sealed to an offer made on an
// earlier stream is delivered and is no sign of life on this one.
func TestSignOfLifeIsOfThisStream(t *testing.T) {
	p := probePair(t, probeEvery, probeEvery)
	p.b.g.mu.Lock()
	for _, o := range p.b.g.offers {
		o.gen-- // as if made on the stream before
	}
	p.b.g.mu.Unlock()
	was := p.b.life()
	p.add(time.Second)
	if err := p.a.g.Send(p.ctx, [][]byte{{0x45, 1}}, 0); err != nil {
		t.Fatal(err)
	}
	wait(t, "the batch", func() bool { return p.b.delivered() == 1 })
	if !p.b.life().Equal(was) {
		t.Fatal("a batch sealed to an earlier stream's offer counted as a sign of life")
	}
}

// TestProbeNotPeer: a probe signed by another gateway, with good postage
// and sealed to this gateway's own offer, is refused before it is opened:
// it is no sign of life and gets no answer.
func TestProbeNotPeer(t *testing.T) {
	p := probePair(t, probeEvery, probeEvery)
	p.add(probeEvery) // b is quiet: it would answer a probe of its peer's
	was := p.b.life()
	c := newEnd(t, p.a.chain, 0x73, 2)
	c.start(t, p.b.id, p.network, p.cka, false)
	var offer [33]byte
	p.b.g.mu.Lock()
	for _, o := range p.b.g.offers {
		offer = o.pub
	}
	p.b.g.mu.Unlock()
	e, ePub, err := seal.OneTime()
	if err != nil {
		t.Fatal(err)
	}
	key, err := seal.Derive(e, offer, seal.Names{SenderOneTime: ePub, ReceiverOneTime: offer, Sender: c.id, Receiver: p.b.id, Network: p.network})
	if err != nil {
		t.Fatal(err)
	}
	ref := seal.KeyRef(ePub, offer)
	body, err := key.Seal(nil, 1, seal.AAD(record.Magic2, c.id, p.network, record.TypeProbe, seal.Suite, ref), record.Probe(record.ProbeAsk))
	if err != nil {
		t.Fatal(err)
	}
	p.a.g.wmu.Lock()
	c.g.w = p.a.g.w
	p.a.g.wmu.Unlock()
	if err := c.g.mint(p.ctx, &record.Batch{Seq: 1, Type: record.TypeProbe, Suite: record.SuiteOneTime, KeyRef: ref, Body: body}, 0); err != nil {
		t.Fatal(err)
	}
	wait(t, "the stranger's probe", func() bool {
		return p.b.g.Counters.NotAllowed.Load()+p.b.g.Counters.ProbesTaken.Load()+p.b.g.Counters.Unopened.Load() == 1
	})
	if err := p.b.g.keep(p.ctx); err != nil {
		t.Fatal(err)
	}
	if n := p.b.g.Counters.NotAllowed.Load(); n != 1 || p.b.g.Counters.ProbesTaken.Load() != 0 || p.b.g.Counters.AnswersSent.Load() != 0 || !p.b.life().Equal(was) {
		t.Fatalf("a probe of another gateway's: %d refused, %d taken, %d answered, life moved %v", n,
			p.b.g.Counters.ProbesTaken.Load(), p.b.g.Counters.AnswersSent.Load(), !p.b.life().Equal(was))
	}
}

// TestProbeReplay: the same probe shown again is a duplicate: no second
// sign of life, no second answer.
func TestProbeReplay(t *testing.T) {
	p := probePair(t, probeEvery, probeEvery)
	rec := &tap{}
	p.a.g.wmu.Lock()
	rec.w = p.a.g.w
	p.a.g.w = rec
	p.a.g.wmu.Unlock()
	p.add(probeEvery)
	if err := p.a.g.keep(p.ctx); err != nil {
		t.Fatal(err)
	}
	wait(t, "the probe and its answer", func() bool {
		return p.b.g.Counters.ProbesTaken.Load() == 1 && p.b.g.Counters.AnswersSent.Load() == 1
	})
	was := p.b.life()
	p.add(probeEvery)
	p.a.g.wmu.Lock()
	_, err := rec.w.Write(rec.last)
	p.a.g.wmu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	wait(t, "the copy", func() bool {
		return p.b.g.Counters.Duplicates.Load()+p.b.g.Counters.ProbesTaken.Load() == 2
	})
	if d := p.b.g.Counters.Duplicates.Load(); d != 1 || p.b.g.Counters.ProbesTaken.Load() != 1 || !p.b.life().Equal(was) {
		t.Fatalf("a probe shown twice: %d duplicates, %d taken, life moved %v", d, p.b.g.Counters.ProbesTaken.Load(), !p.b.life().Equal(was))
	}
}

// held keeps what is written to it.
type held struct{ frames [][]byte }

func (h *held) Write(b []byte) (int, error) {
	h.frames = append(h.frames, bytes.Clone(b))
	return len(b), nil
}

// TestProbeLate: a probe made more than an interval and Skew ago, as one
// held back on its way would be, is no sign of life and is not answered.
func TestProbeLate(t *testing.T) {
	p := probePair(t, probeEvery, probeEvery)
	p.add(probeEvery)
	// a's probe is held back on its way.
	hold := &held{}
	p.a.g.wmu.Lock()
	wire := p.a.g.w
	p.a.g.w = hold
	p.a.g.wmu.Unlock()
	if err := p.a.g.keep(p.ctx); err != nil || p.a.g.Counters.ProbesSent.Load() != 1 {
		t.Fatalf("the probe: %v", err)
	}
	p.a.g.wmu.Lock()
	p.a.g.w = wire
	p.a.g.wmu.Unlock()
	p.add(probeEvery + Skew + time.Second)
	// A batch made now is a sign of life, so b's stream goes on.
	if err := p.a.g.Send(p.ctx, [][]byte{{0x45, 1}}, 0); err != nil {
		t.Fatal(err)
	}
	wait(t, "the batch", func() bool { return p.b.delivered() == 1 })
	was := p.b.life()
	p.add(time.Second)
	p.a.g.wmu.Lock()
	for _, f := range hold.frames {
		if _, err := wire.Write(f); err != nil {
			t.Fatal(err)
		}
	}
	p.a.g.wmu.Unlock()
	wait(t, "the old probe", func() bool { return p.b.g.Counters.ProbesTaken.Load() == 1 })
	if err := p.b.g.keep(p.ctx); err != nil {
		t.Fatal(err)
	}
	if late, ans := p.b.g.Counters.Late.Load(), p.b.g.Counters.AnswersSent.Load(); late != 1 || ans != 0 || !p.b.life().Equal(was) {
		t.Fatalf("an old probe: %d counted late, %d answers sent, life moved %v", late, ans, !p.b.life().Equal(was))
	}
}

// TestProbeNotDelivered: a record of the probe's payload type is never
// packets, even when what it holds reads as packets; and a probe is never
// made in the clear.
func TestProbeNotDelivered(t *testing.T) {
	p := probePair(t, probeEvery, probeEvery)
	plain, err := record.EncodePackets([][]byte{{0x45, 1}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	r, gen, err := p.a.g.seal(record.TypeProbe, plain)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.a.g.mint(p.ctx, r, gen); err != nil {
		t.Fatal(err)
	}
	wait(t, "the record", func() bool { return p.b.g.Counters.Skipped.Load()+p.b.g.Counters.Forwarded.Load() == 1 })
	if p.b.delivered() != 0 || p.b.g.Counters.Packets.Load() != 0 {
		t.Fatal("a probe was delivered as packets")
	}
	p.a.g.mu.Lock()
	seq := p.a.g.next()
	p.a.g.mu.Unlock()
	if err := p.a.g.mint(p.ctx, &record.Batch{Seq: seq, Type: record.TypeProbe, Body: record.Probe(record.ProbeAsk)}, gen); err == nil {
		t.Fatal("a probe in the clear was sent")
	}
}

// TestSiteState: a site state crosses the link sealed, on a proven stream
// only, and is handed on once. One shown again is a duplicate; one made too
// long ago, or ahead of the clock, is not handed on; one that does not
// parse is counted; an end that takes none skips it.
func TestSiteState(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := newChain()
	a, b := newEnd(t, c, 0x75, 24), newEnd(t, c, 0x76, 24)
	network := sha256.Sum256([]byte("tm_lab_net"))
	cka, ckb := &clock{t: time.Unix(1_800_000_000, 0)}, &clock{t: time.Unix(1_800_000_000, 0)}
	var mu sync.Mutex
	var got []record.SiteState
	a.tune = func(cfg *Config) { cfg.Confirm, cfg.Probe, cfg.keepEvery = true, probeEvery, time.Hour }
	b.tune = func(cfg *Config) {
		cfg.Answer, cfg.Probe, cfg.keepEvery = true, probeEvery, time.Hour
		cfg.State = func(s *record.SiteState, _ time.Time) {
			mu.Lock()
			defer mu.Unlock()
			got = append(got, *s)
		}
	}
	a.start(t, b.id, network, cka, false)
	b.start(t, a.id, network, ckb, false)
	st := &record.SiteState{Period: 3600, Tags: [][record.SiteStateTag]byte{{1}, {2}}}
	if sent, err := a.g.Tell(ctx, st); sent || err != nil || a.spent() != 0 {
		t.Fatalf("a site state with no stream: %v %v", sent, err)
	}
	connect(t, ctx, a.g, b.g)
	wait(t, "the link proven", func() bool { return a.g.Proven() && b.g.Proven() })
	spent := a.spent()
	rec := &tap{}
	a.g.wmu.Lock()
	rec.w = a.g.w
	a.g.w = rec
	a.g.wmu.Unlock()
	if sent, err := a.g.Tell(ctx, st); !sent || err != nil || a.spent() != spent+1 {
		t.Fatalf("tell: %v %v", sent, err)
	}
	wait(t, "the site state", func() bool { return b.g.Counters.SiteStates.Load() == 1 })
	a.g.wmu.Lock()
	_, err := rec.w.Write(rec.last)
	a.g.w = rec.w
	a.g.wmu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	wait(t, "the site state shown again", func() bool { return b.g.Counters.Duplicates.Load() == 1 })
	mu.Lock()
	if len(got) != 1 || got[0].Period != 3600 || len(got[0].Tags) != 2 || got[0].Tags[1] != st.Tags[1] {
		t.Fatalf("what arrived is not what was said, once: %+v", got)
	}
	mu.Unlock()
	// It is a batch like any other: the probe it takes the place of waits
	// an interval from it.
	if out := time.Unix(0, a.g.out.Load()); !out.Equal(cka.Now()) {
		t.Fatalf("a site state did not count as sent: %v", out)
	}
	// Not on a stream that is not proven.
	a.g.mu.Lock()
	a.g.proven = false
	a.g.mu.Unlock()
	if sent, err := a.g.Tell(ctx, st); sent || err != nil || a.spent() != spent+1 {
		t.Fatalf("a site state on a stream that is not proven: %v %v", sent, err)
	}
	a.g.mu.Lock()
	a.g.proven = true
	a.g.mu.Unlock()
	// One made ahead of the receiver's clock by more than an interval and
	// the skew allowed says nothing of now.
	late := b.g.Counters.Late.Load()
	cka.Add(probeEvery + Skew + time.Second)
	if sent, err := a.g.Tell(ctx, st); !sent || err != nil {
		t.Fatalf("tell: %v %v", sent, err)
	}
	wait(t, "the site state out of time", func() bool { return b.g.Counters.Late.Load() == late+1 })
	cka.Add(-(probeEvery + Skew + time.Second))
	// A body that is no site state.
	r, gen, err := a.g.seal(record.TypeSiteState, []byte{9})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.g.mint(ctx, r, gen); err != nil {
		t.Fatal(err)
	}
	wait(t, "a bad site state", func() bool { return b.g.Counters.BadSiteState.Load() == 1 })
	if b.g.Counters.SiteStates.Load() != 1 {
		t.Fatalf("%d site states handed on", b.g.Counters.SiteStates.Load())
	}
	// One made no later than the last one taken says nothing: it would
	// put back what the peer has since taken back.
	cka.Add(-time.Second)
	if sent, err := a.g.Tell(ctx, st); !sent || err != nil {
		t.Fatalf("tell: %v %v", sent, err)
	}
	wait(t, "an older site state", func() bool { return b.g.Counters.OldSiteState.Load() == 1 })
	cka.Add(time.Second)
	// Nor does one sealed to an offer of an earlier stream.
	b.g.mu.Lock()
	for _, o := range b.g.offers {
		o.gen--
	}
	b.g.mu.Unlock()
	cka.Add(time.Millisecond)
	if sent, err := a.g.Tell(ctx, st); !sent || err != nil {
		t.Fatalf("tell: %v %v", sent, err)
	}
	wait(t, "a site state of an earlier stream", func() bool { return b.g.Counters.OldSiteState.Load() == 2 })
	b.g.mu.Lock()
	for _, o := range b.g.offers {
		o.gen++
	}
	b.g.mu.Unlock()
	cka.Add(time.Millisecond)
	if b.g.Counters.SiteStates.Load() != 1 {
		t.Fatalf("%d site states handed on", b.g.Counters.SiteStates.Load())
	}
	// One under a suite the link does not know is skipped.
	a.g.mu.Lock()
	seq, gen := a.g.next(), a.g.gen
	a.g.mu.Unlock()
	ref := make([]byte, record.KeyRefSuite2)
	ref[19] = 1
	body, _ := st.Bytes()
	if err := a.g.mint(ctx, &record.Batch{Seq: seq, Type: record.TypeSiteState, Suite: record.SuiteTopic, KeyRef: ref, Body: append(body, make([]byte, 16)...)}, gen); err != nil {
		t.Fatal(err)
	}
	wait(t, "a site state under another suite", func() bool { return b.g.Counters.Skipped.Load() == 1 })
	// The largest there is goes through whole.
	full := &record.SiteState{Period: 1, Tags: make([][record.SiteStateTag]byte, record.MaxSiteStateTags)}
	for i := range full.Tags {
		full.Tags[i][0], full.Tags[i][1] = byte(i>>8), byte(i)
	}
	if sent, err := a.g.Tell(ctx, full); !sent || err != nil {
		t.Fatalf("tell: %v %v", sent, err)
	}
	wait(t, "the largest site state", func() bool { return b.g.Counters.SiteStates.Load() == 2 })
	mu.Lock()
	if len(got) != 2 || len(got[1].Tags) != record.MaxSiteStateTags {
		t.Fatalf("%d site states", len(got))
	}
	mu.Unlock()
	// An end that takes none skips it.
	skipped := a.g.Counters.Skipped.Load()
	if sent, err := b.g.Tell(ctx, st); !sent || err != nil {
		t.Fatalf("tell: %v %v", sent, err)
	}
	wait(t, "a skipped site state", func() bool { return a.g.Counters.Skipped.Load() == skipped+1 })
}
