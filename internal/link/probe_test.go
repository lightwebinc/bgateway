package link

import (
	"context"
	"crypto/sha256"
	"errors"
	"net"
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
}

func probePair(t *testing.T, ia, ib time.Duration) *probing {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := newChain()
	p := &probing{a: newEnd(t, c, 0x71, 40), b: newEnd(t, c, 0x72, 40), ctx: ctx,
		network: sha256.Sum256([]byte("tm_lab_net")), ra: make(chan error, 1), rb: make(chan error, 1),
		cka: &clock{t: time.Unix(1_800_000_000, 0)}, ckb: &clock{t: time.Unix(1_800_000_000, 0)}}
	p.a.tune = func(c *Config) { c.Probe = ia }
	p.b.tune = func(c *Config) { c.Probe = ib }
	p.a.start(t, p.b.id, p.network, p.cka, false)
	p.b.start(t, p.a.id, p.network, p.ckb, false)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	accepted := make(chan net.Conn, 1)
	go func() { c, _ := ln.Accept(); accepted <- c }()
	ca, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	cb := <-accepted
	t.Cleanup(func() { ca.Close(); cb.Close() })
	go func() { p.ra <- p.a.g.Run(ctx, ca) }()
	go func() { p.rb <- p.b.g.Run(ctx, cb) }()
	wait(t, "both offers", func() bool { return p.a.g.Counters.Offers.Load() == 1 && p.b.g.Counters.Offers.Load() == 1 })
	return p
}

// add moves both clocks on.
func (p *probing) add(d time.Duration) { p.cka.Add(d); p.ckb.Add(d) }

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
// stream with ErrDead, and not sooner; a peer whose batches arrive is live
// though it answers no probe.
func TestProbeDead(t *testing.T) {
	p := probePair(t, probeEvery, 0) // b sends and answers no probe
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
	p.add(2*probeEvery - time.Second)
	if err := p.a.g.keep(p.ctx); err != nil {
		t.Fatalf("ended a second before two intervals: %v", err)
	}
	if n := p.b.g.Counters.ProbesTaken.Load(); n == 0 {
		t.Fatal("the quiet end sent no probe")
	}
	p.add(time.Second)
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
	ck := &clock{t: time.Unix(1_800_000_000, 0)}
	b.tune = func(c *Config) { c.Answer, c.Probe = true, probeEvery }
	a.start(t, b.id, network, ck, false)
	b.start(t, a.id, network, ck, false)
	connect(t, ctx, a.g, b.g)
	wait(t, "both offers", func() bool { return a.g.Counters.Offers.Load() == 1 && b.g.Counters.Offers.Load() == 1 })
	ck.Add(3*probeEvery - time.Second)
	if err := b.g.keep(ctx); err != nil {
		t.Fatalf("the answering end ended a second before three intervals: %v", err)
	}
	ck.Add(time.Second)
	if err := b.g.keep(ctx); !errors.Is(err, ErrDead) {
		t.Fatalf("three intervals of silence at the answering end: %v, want ErrDead", err)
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

// TestProbeLate: a probe made more than an interval and Skew ago, as one
// held back on its way would be, is no sign of life and is not answered.
func TestProbeLate(t *testing.T) {
	p := probePair(t, probeEvery, probeEvery)
	p.add(probeEvery)
	was := p.b.life()
	p.ckb.Add(probeEvery + Skew + time.Second) // b reads it that much later
	if err := p.a.g.keep(p.ctx); err != nil {
		t.Fatal(err)
	}
	wait(t, "the probe", func() bool { return p.b.g.Counters.ProbesTaken.Load() == 1 })
	p.b.g.mu.Lock()
	owed := p.b.g.answer
	p.b.g.mu.Unlock()
	if n := p.b.g.Counters.Late.Load(); n != 1 || owed || !p.b.life().Equal(was) {
		t.Fatalf("an old probe: %d counted late, answer owed %v, life moved %v", n, owed, !p.b.life().Equal(was))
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
