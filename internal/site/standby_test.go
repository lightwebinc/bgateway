package site

import (
	"context"
	"encoding/hex"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/fwd"
	"github.com/lightwebinc/bgateway/internal/link"
	"github.com/lightwebinc/bgateway/internal/record"
)

// The tag of a site state, as docs/site.md gives it: the values here were
// computed outside this package.
func TestStateTagVector(t *testing.T) {
	network := objfmt.TopicID("tm_site_forwarder")
	var pub [33]byte
	var sheet chainhash.Hash
	var ref [record.KeyRefSuite2]byte
	pub[0] = 2
	for i := range 32 {
		pub[1+i], sheet[i] = 0x11, 0x33
	}
	for i := range 16 {
		ref[i] = 0x44
	}
	ref[19] = 7
	sealed, inClear := tagOf(network, pub, sheet, ref), tagOf(network, pub, sheet, [record.KeyRefSuite2]byte{})
	if hex.EncodeToString(sealed[:]) != "4835d4530f84f04648d2de1588687857" || hex.EncodeToString(inClear[:]) != "a81db9491a3d18a156a756c1a9d72524" {
		t.Fatalf("tags %x %x", sealed, inClear)
	}
}

// A gateway stands back only for one that has said it can open the batch.
// The gateway that ranks lowest holds no key of the sender's: the other
// delivers everything. Once it holds the key and has said so, the other
// stands back. A statement that is two probe intervals old is not believed,
// and neither is one made under another period length.
func TestForwarderCannotOpen(t *testing.T) {
	const topic = "tm_site_forwarder"
	w, a, b1, b2, tab := three(t, topic, false, 0xa4)
	network := objfmt.TopicID(topic)
	// A period in which b2 ranks below b1.
	clk := clockIn(time.Hour, 10*time.Minute, func(p uint64) bool { return lower(network, b2.id, b1.id, p) })
	w.now, w.probe = clk.now, link.MaxProbe
	grp := &group{in: map[[33]byte]bool{a.id: true, b1.id: true}}
	w.group = grp
	w.start(a, tab, false, b1.dl.Addr().String(), b2.dl.Addr().String())
	at1 := &group{in: map[[33]byte]bool{a.id: true, b1.id: true, b2.id: true}}
	w.group = at1
	w.start(b1, tab, false)
	w.group = nil
	w.start(b2, tab, false)
	linked(t, a, b1, b2)
	wait(t, "the handover to b1", func() bool { return holds(b1.n, a.id, 1) != nil })
	time.Sleep(10 * sealEvery)
	if f, _ := forwarderOf(t, clk.now(), b1, b2); f != b2 || b2.n.keys.len() != 0 {
		t.Fatal("b2 does not rank lowest, or holds a key")
	}
	in := func(g *gw) uint64 { return g.n.Counters.InDelivered.Load() }
	left := func(g *gw) uint64 { return g.n.Counters.TopicNotForwarder.Load() }
	sent := 0
	send := func(k int) {
		sendGroup(a, "2001:db8:a::10", sent, sent+k, 0)
		sent += k
	}
	// b2 cannot open a's batches and has not said it can: b1 delivers all.
	send(5)
	wait(t, "five datagrams", func() bool { return in(b1) == 5 && noKey(b2) > 0 })
	if left(b1) != 0 || in(b2) != 0 || b1.says(b2) {
		t.Fatalf("b1 left %d to a gateway that holds no key", left(b1))
	}
	// b2 is handed the key. Its first batch both deliver; then it has said
	// so, and b1 stands back.
	grp.set(b2.id, true)
	wait(t, "the handover to b2", func() bool { return holds(b2.n, a.id, 1) != nil })
	send(1)
	wait(t, "b2's first batch", func() bool { return in(b2) == 1 && in(b1) == 6 })
	wait(t, "b2 to say it can open a's batches", func() bool { return b1.says(b2) })
	if b2.n.Counters.SiteStatesSent.Load() == 0 || b1.mate(t, b2).g.Counters.SiteStates.Load() == 0 {
		t.Fatal("no statement was counted")
	}
	send(1)
	wait(t, "a batch left to b2", func() bool { return in(b2) == 2 && left(b1) == 1 })
	if in(b1) != 6 || b1.n.Snapshot()["standby_bytes"] == 0 {
		t.Fatalf("b1 delivered %d and keeps %d bytes", in(b1), b1.n.Snapshot()["standby_bytes"])
	}
	// The statement grows old: what b1 kept is delivered (the site sees
	// that datagram twice), and b1 delivers what comes.
	p := b1.mate(t, b2)
	fresh := *p.state.Load()
	old := fresh
	old.at = old.at.Add(-2 * link.MaxProbe)
	p.state.Store(&old)
	wait(t, "what was kept", func() bool { return b1.n.Counters.StandbyDelivered.Load() == 1 && in(b1) == 7 })
	send(1)
	wait(t, "a batch under a stale statement", func() bool { return in(b1) == 8 && in(b2) == 3 })
	if left(b1) != 1 {
		t.Fatal("b1 stood back for a statement two probe intervals old")
	}
	p.state.Store(&fresh)
	send(1)
	wait(t, "a batch under a fresh statement", func() bool { return left(b1) == 2 && in(b2) == 4 })
	// b2 takes another period length: its statement says so, and b1 does
	// not stand back for it while the two differ.
	if err := b2.n.Apply(Settings{SizeLimit: 1280, Period: 2 * time.Hour}); err != nil {
		t.Fatal(err)
	}
	// What b1 kept for b2 it delivers: b2 no longer says, in b1's terms,
	// that it can open it.
	wait(t, "b2's statement under the new period", func() bool { return p.state.Load().period == 7200 && in(b1) == 9 })
	if b1.n.Counters.StandbyDelivered.Load() != 2 {
		t.Fatalf("%d kept packets delivered", b1.n.Counters.StandbyDelivered.Load())
	}
	send(1)
	wait(t, "a batch while the periods differ", func() bool { return in(b1) == 10 && in(b2) == 5 })
	if left(b1) != 2 {
		t.Fatal("b1 stood back for a statement made under another period length")
	}
	// What b1 says: one tag, for a's sheet and the one key of a's it
	// holds. A sheet it does not hold adds none, a key that has ended is
	// not counted, and nothing is said of a gateway that is no member.
	now := clk.now()
	if tags := b1.n.openTags(now, time.Hour, time.Hour); len(tags) != 1 || len(b1.n.keys.refs(a.id, now)) != 1 {
		t.Fatalf("b1 says %d tags", len(tags))
	}
	b1.n.can.note(a.id, chainhash.Hash{9}, now)
	if tags := b1.n.openTags(now, time.Hour, time.Hour); len(tags) != 1 {
		t.Fatalf("b1 says %d tags with a sheet it does not hold", len(tags))
	}
	if refs := b1.n.keys.refs(a.id, now.Add(100*time.Hour)); len(refs) != 0 {
		t.Fatal("a key that has ended is said")
	}
	at1.set(a.id, false)
	wait(t, "a to leave the group at b1", func() bool { return !b1.n.Member(a.id, now) })
	if tags := b1.n.openTags(now, time.Hour, time.Hour); len(tags) != 0 {
		t.Fatal("b1 says it can open the batches of a gateway that is no member")
	}
}

// What a gateway can open is heard only from a gateway of its own site, on
// the link with it: a statement on a link that carries packets is skipped,
// and one shown on a new stream takes no link.
func TestSiteStateOnlyOnSiteLink(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_forwarder", true, 0xa8)
	for _, g := range []*gw{a, b1, b2} {
		w.start(g, tab, true)
	}
	linked(t, a, b1, b2)
	st := &record.SiteState{Period: 3600, Tags: [][record.SiteStateTag]byte{{1}}}
	st0 := st
	pa, pb := b1.n.view.Load().peers[a.id], a.n.view.Load().peers[b1.id]
	if sent, err := pa.g.Tell(context.Background(), st); !sent || err != nil {
		t.Fatalf("tell: %v %v", sent, err)
	}
	wait(t, "the statement at site a", func() bool { return pb.g.Counters.Skipped.Load() == 1 })
	if pb.state.Load() != nil || pb.g.Counters.SiteStates.Load() != 0 {
		t.Fatal("a gateway of another site was heard on what it can open")
	}
	// b2 is of b1's site. A statement of its on a stream that opens with
	// no offer is a stranger's.
	strangers := b1.n.Counters.LinkStrangers.Load()
	body, _ := st.Bytes()
	sheet, car := b2.frames(t, &record.Batch{Network: objfmt.TopicID("tm_site_forwarder"), Seq: 1 << 40, Type: record.TypeSiteState,
		Suite: record.SuiteOneTime, KeyRef: append(b2.id[:], make([]byte, 16)...), Body: append(body, make([]byte, record.SealOverhead)...)})
	show(t, b1, sheet, car)
	wait(t, "the stranger", func() bool { return b1.n.Counters.LinkStrangers.Load() == strangers+1 })
	// b2's own statements go on meanwhile: none of them names this tag.
	time.Sleep(5 * sealEvery)
	if st := b1.mate(t, b2).state.Load(); st != nil && slices.Contains(st.tags, st0.Tags[0]) {
		t.Fatal("a statement on a stream that took no link was heard")
	}
}

// The forwarder goes quiet. What the other gateway left to it in the last
// probe intervals is delivered when its statement is two intervals old, so
// a silent end loses nothing; here the forwarder had delivered it too, and
// the site sees each of those datagrams twice.
func TestStandbyAfterSilence(t *testing.T) {
	const topic = "tm_site_forwarder"
	w, a, b1, b2, tab := three(t, topic, true, 0xac)
	network := objfmt.TopicID(topic)
	clk := clockIn(time.Hour, 10*time.Minute, func(p uint64) bool { return lower(network, b2.id, b1.id, p) })
	c1 := &fake{} // b1's own clock
	c1.ns.Store(clk.ns.Load())
	w.now, w.probe = clk.now, link.MinProbe
	w.start(a, tab, true, b1.dl.Addr().String(), b2.dl.Addr().String())
	w.start(b2, tab, true)
	w.now = c1.now
	w.start(b1, tab, true)
	linked(t, a, b1, b2)
	warm(t, a, b1, b2)
	sendGroup(a, "2001:db8:a::10", 0, 50, 0)
	wait(t, "50 datagrams left to b2", func() bool {
		return b1.n.Counters.TopicNotForwarder.Load() == 50 && b2.n.Counters.InDelivered.Load() == 50
	})
	if s := b1.n.Snapshot(); s["standby_bytes"] < 50*48 || b1.n.Counters.InDelivered.Load() != 0 {
		t.Fatalf("b1 keeps %d bytes", s["standby_bytes"])
	}
	// Two probe intervals pass at b1 with nothing more said by b2.
	c1.add(2*link.MinProbe + time.Second)
	wait(t, "what was kept", func() bool { return b1.n.Counters.StandbyDelivered.Load() == 50 })
	seen := map[uint16]int{}
	total := received(t, seen, b1, b2)
	t.Logf("the forwarder said nothing for two probe intervals: gap %d, duplicates %d of 50 kept", 50-len(seen), total-len(seen))
	if total != 100 || len(seen) != 50 || b1.n.Snapshot()["standby_bytes"] != 0 {
		t.Fatalf("50 sent: %d delivered, %d distinct", total, len(seen))
	}
	// And from then on b1 delivers what comes.
	sendGroup(a, "2001:db8:a::10", 50, 60, 0)
	wait(t, "ten more", func() bool { return b1.n.Counters.InDelivered.Load() == 60 })
}

// The packets kept for a forwarder are bounded by bytes, the newest staying.
// A kept batch is destroyed only when the forwarder has since said again
// that it can open it; it is delivered when the forwarder no longer names
// it, when its time is up, and when the forwarder's stream ends.
func TestStandbyBounds(t *testing.T) {
	const topic = "tm_site_forwarder"
	w, a, b1, b2, tab := three(t, topic, true, 0xb0)
	network := objfmt.TopicID(topic)
	clk := clockIn(time.Hour, 10*time.Minute, func(p uint64) bool { return lower(network, b2.id, b1.id, p) })
	w.now, w.probe = clk.now, link.MinProbe
	w.start(a, tab, true, b1.dl.Addr().String(), b2.dl.Addr().String())
	w.standby = 3000
	w.start(b1, tab, true)
	w.standby = 0
	w.start(b2, tab, true)
	linked(t, a, b1, b2)
	warm(t, a, b1, b2)
	if a.n.standby.max != DefaultStandby || DefaultStandby != 3*1024*1280 {
		t.Fatalf("the default bound: %d", a.n.standby.max)
	}
	n, c := b1.n, &b1.n.Counters
	p := b1.mate(t, b2)
	said := *p.state.Load() // the clock stands still: b2 says nothing more
	tag := said.tags[0]
	pkt := func(port uint16) []byte { return udp("2001:db8:a::10", "ff15::97", port, 952) } // 1,000 bytes
	held := func() uint64 { return n.Snapshot()["standby_bytes"] }
	now := clk.now()
	made := uint64(now.Unix()) //nolint:gosec // a test time
	first := pkt(1)
	for _, b := range [][]byte{first, pkt(2), pkt(3)} {
		if !n.hold(b2.id, a.id, tag, made, [][]byte{b}, now) {
			t.Fatal("a batch that fits was not kept")
		}
	}
	if held() != 3000 || c.StandbyForced.Load() != 0 {
		t.Fatalf("three batches: %d bytes, %d forced out", held(), c.StandbyForced.Load())
	}
	// One more pushes the oldest out: nothing says b2 delivered it, so it
	// is delivered here, and then its bytes are cleared.
	n.hold(b2.id, a.id, tag, made, [][]byte{pkt(4)}, now)
	if held() != 3000 || c.StandbyForced.Load() != 1 || c.InDelivered.Load() != 1 || first[0] != 0 || first[999] != 0 {
		t.Fatalf("past the bound: %d bytes, %d forced out, %d delivered", held(), c.StandbyForced.Load(), c.InDelivered.Load())
	}
	if got := <-b1.dev.out; len(got) != 1000 || got[0] != 0x60 {
		t.Fatalf("what was forced out was not delivered whole: %d bytes", len(got))
	}
	// A batch larger than the bound is not kept: the caller delivers it.
	if n.hold(b2.id, a.id, tag, made, [][]byte{pkt(5), pkt(6), pkt(7), pkt(8)}, now) || held() != 3000 || c.StandbyForced.Load() != 1 {
		t.Fatalf("a batch over the bound: %d bytes, %d forced out", held(), c.StandbyForced.Load())
	}
	// A statement that b2 made before the batches came, or that arrived
	// before, proves nothing about them: they stay.
	early, late := said, said
	early.at = now.Add(time.Millisecond)
	late.made = now.Add(time.Millisecond)
	for _, st := range []*told{&early, &late} {
		p.state.Store(st)
		time.Sleep(5 * sealEvery)
		if held() != 3000 || c.StandbyDelivered.Load() != 0 {
			t.Fatalf("a statement that proves nothing: %d bytes kept, %d delivered", held(), c.StandbyDelivered.Load())
		}
	}
	// Time: what is older than three probe intervals and the slack is
	// delivered, for nothing b2 said shows it took it.
	before := said // b2's clock is behind: by it, made before any of them came
	before.made = now.Add(-time.Hour)
	p.state.Store(&before)
	n.standby.mu.Lock()
	n.standby.q[0].at = now.Add(-3*link.MinProbe - standbySlack - time.Millisecond)
	n.standby.mu.Unlock()
	wait(t, "the oldest", func() bool { return held() == 2000 && c.StandbyDelivered.Load() == 1 })
	time.Sleep(5 * sealEvery)
	if held() != 2000 || c.InDelivered.Load() != 2 {
		t.Fatalf("after the time bound: %d bytes, %d delivered", held(), c.InDelivered.Load())
	}
	// A batch whose tag b2 does not name is delivered at once.
	n.hold(b2.id, a.id, [record.SiteStateTag]byte{0xff}, made, [][]byte{pkt(10)}, now)
	wait(t, "a batch b2 does not name", func() bool { return held() == 2000 && c.StandbyDelivered.Load() == 2 })
	// b2 says again that it can open them, after they came: destroyed.
	again := said
	again.at, again.made = now.Add(time.Millisecond), now.Add(time.Millisecond)
	kept := n.standby.q[0].pkts[0]
	p.state.Store(&again)
	wait(t, "what b2 has since confirmed", func() bool { return held() == 0 })
	if c.StandbyDelivered.Load() != 2 || c.StandbyForced.Load() != 1 || c.InDelivered.Load() != 3 || kept[0] != 0 || kept[999] != 0 {
		t.Fatalf("confirmed: %d delivered, %d forced out", c.StandbyDelivered.Load(), c.StandbyForced.Load())
	}
	// b2's stream ends, however it ends: everything kept is delivered.
	n.hold(b2.id, a.id, tag, made, [][]byte{pkt(11)}, now.Add(-time.Minute))
	n.hold(b2.id, a.id, tag, made, [][]byte{pkt(12)}, now.Add(time.Second))
	p.state.Store(nil)
	wait(t, "what was kept for a forwarder that left", func() bool { return held() == 0 })
	if c.StandbyDelivered.Load() != 4 || c.InDelivered.Load() != 5 {
		t.Fatalf("a forwarder's stream ended: %d delivered", c.StandbyDelivered.Load())
	}
}

// unhear closes every delivery connection of g and its listener: the
// topic no longer reaches it, and it can tell.
func unhear(g *gw) {
	_ = g.dl.Close()
	g.n.feeds.mu.Lock()
	for c := range g.n.feeds.m {
		_ = c.Close()
	}
	g.n.feeds.mu.Unlock()
}

// The forwarder stops hearing the topic while its link stays up. It says so
// by naming nothing, and the other gateway delivers what it had left to it
// and what comes: nothing is lost.
func TestForwarderStopsHearing(t *testing.T) {
	const topic = "tm_site_forwarder"
	w, a, b1, b2, tab := three(t, topic, true, 0xbc)
	network := objfmt.TopicID(topic)
	clk := clockIn(time.Hour, 10*time.Minute, func(p uint64) bool { return lower(network, b2.id, b1.id, p) })
	w.now, w.probe = clk.now, link.MaxProbe
	w.start(a, tab, true, b1.dl.Addr().String(), b2.dl.Addr().String())
	w.start(b1, tab, true)
	w.start(b2, tab, true)
	linked(t, a, b1, b2)
	warm(t, a, b1, b2)
	// A record of b2's is dropped for want of room: for that turn it
	// names nothing, and b1 delivers the five it had left to it.
	sendGroup(a, "2001:db8:a::10", 0, 5, 0)
	wait(t, "five left to b2", func() bool {
		return b1.n.Counters.TopicNotForwarder.Load() == 5 && b2.n.Counters.InDelivered.Load() == 5
	})
	deaf := b2.n.Counters.SiteStateDeaf.Load()
	b2.n.Counters.InQueueFull.Add(1)
	wait(t, "what b1 kept", func() bool { return b1.n.Counters.StandbyDelivered.Load() == 5 })
	wait(t, "b2 to say again what it can open", func() bool { return b1.says(b2) })
	if got := b2.n.Counters.SiteStateDeaf.Load() - deaf; got != 1 {
		t.Fatalf("%d turns not hearing", got)
	}
	// The topic no longer reaches b2: it has no delivery connection, and
	// for as long as that is so it names nothing.
	unhear(b2)
	deaf = b2.n.Counters.SiteStateDeaf.Load()
	wait(t, "b2 to name nothing", func() bool { return !b1.says(b2) && b2.n.Counters.SiteStateDeaf.Load() >= deaf+5 })
	sendGroup(a, "2001:db8:a::10", 5, 55, 0)
	wait(t, "50 datagrams at b1", func() bool { return b1.n.Counters.InDelivered.Load() == 55 })
	seen := map[uint16]int{}
	total := received(t, seen, b1, b2)
	t.Logf("the forwarder stopped hearing: of 55 sent %d distinct delivered, %d duplicates", len(seen), total-len(seen))
	for i := 5; i < 55; i++ {
		if seen[uint16(i+1)] != 1 { //nolint:gosec // a small count
			t.Fatalf("datagram %d, sent when the forwarder no longer heard, was delivered %d times", i, seen[uint16(i+1)]) //nolint:gosec // a small count
		}
	}
	if len(seen) != 55 || b1.says(b2) || !b2.mate(t, b1).up() {
		t.Fatalf("%d of 55 delivered", len(seen))
	}
}

// Statements that changes cause are bounded: four at once, then one a probe
// interval. A gateway that was not hearing while a statement of its waits
// owes the others one that names nothing, and that is what it says next,
// so what they kept meanwhile is delivered. A statement that could not be
// sent is not tried again before a probe interval has passed.
func TestSiteStateChangesBounded(t *testing.T) {
	const topic = "tm_site_forwarder"
	w, a, b1, b2, tab := three(t, topic, true, 0xc0)
	network := objfmt.TopicID(topic)
	clk := clockIn(time.Hour, 10*time.Minute, func(p uint64) bool { return lower(network, b2.id, b1.id, p) })
	w.now, w.probe = clk.now, link.MinProbe
	w.start(a, tab, true, b1.dl.Addr().String(), b2.dl.Addr().String())
	w.start(b1, tab, true)
	w.start(b2, tab, true)
	linked(t, a, b1, b2)
	warm(t, a, b1, b2)
	c := &b2.n.Counters
	deaf, first := c.SiteStateDeaf.Load(), c.SiteStatesSent.Load()
	// tick moves the clock on a probe interval and waits for the
	// statement each of the two then owes the other.
	p12, p21 := b1.mate(t, b2), b2.mate(t, b1)
	tick := func() {
		t.Helper()
		s12, s21 := p12.g.Counters.SiteStates.Load(), p21.g.Counters.SiteStates.Load()
		clk.add(link.MinProbe)
		wait(t, "the statements that are due", func() bool {
			return p12.g.Counters.SiteStates.Load() > s12 && p21.g.Counters.SiteStates.Load() > s21
		})
	}
	// spend makes b2 drop a record every few turns, until a change of its
	// statement has to wait: each time it names nothing and then names its
	// tags again, a change each.
	spend := func() (bumps uint64) {
		t.Helper()
		held := c.SiteStatesHeld.Load()
		for c.SiteStatesHeld.Load() == held {
			if bumps++; bumps > 8 {
				t.Fatal("changes were never held back")
			}
			c.InQueueFull.Add(1)
			quiet := c.SiteStateDeaf.Load()
			wait(t, "b2 to see the record dropped", func() bool { return c.SiteStateDeaf.Load() > quiet })
			time.Sleep(4 * sealEvery)
		}
		return bumps
	}
	bumps := spend()
	sent := c.SiteStatesSent.Load()
	if c.SiteStateDeaf.Load() != deaf+bumps {
		t.Fatalf("%d turns not hearing after %d records dropped", c.SiteStateDeaf.Load()-deaf, bumps)
	}
	// The first statement and what it took to warm up are sent; from
	// there no more than the changes left, and the clock stands still.
	time.Sleep(10 * sealEvery)
	if got := c.SiteStatesSent.Load(); got != sent || sent >= first+stateBurst {
		t.Fatalf("%d statements sent, then %d", sent-first, got-first)
	}
	if !b1.says(b2) {
		// The changes ran out on a statement that names nothing, and
		// the one that names the tags again waits. Two probe intervals
		// give two changes back: the next record dropped spends them,
		// and the one after leaves the statement that names nothing
		// waiting.
		tick()
		tick()
		spend()
		if !b1.says(b2) {
			t.Fatal("the statement that waits is not the one that names nothing")
		}
	}
	// b1 still holds b2's last full statement and leaves batches to it.
	b1.n.Counters.TopicNotForwarder.Store(0)
	sendGroup(a, "2001:db8:a::10", 0, 5, 0)
	wait(t, "five left to b2", func() bool { return b1.n.Counters.TopicNotForwarder.Load() == 5 })
	// A probe interval on, b2's statement is due. It names nothing, for
	// that is owed: b1 delivers what it kept.
	tick()
	wait(t, "what b1 kept", func() bool { return b1.n.Counters.StandbyDelivered.Load() == 5 })

	// A statement that cannot be sent: tried once, then again an interval
	// later, not every turn.
	for range 3 {
		tick()
	}
	// a was quiet for three probe intervals, so b2 names it no longer:
	// its next batch is delivered by both, and b2 names it again.
	if b1.says(b2) {
		t.Fatal("a publisher that was quiet for three probe intervals is still named")
	}
	sendGroup(a, "2001:db8:a::10", 5, 6, 0)
	wait(t, "b2 to say again what it can open", func() bool { return b1.says(b2) })
	time.Sleep(3 * sealEvery)
	errs := c.SiteStateErrors.Load()
	b2.st.mu.Lock()
	b2.st.fail = errors.New("the home does not answer")
	b2.st.mu.Unlock()
	c.InQueueFull.Add(1)
	wait(t, "a statement that failed", func() bool { return c.SiteStateErrors.Load() == errs+1 })
	time.Sleep(10 * sealEvery)
	if got := c.SiteStateErrors.Load(); got != errs+1 {
		t.Fatalf("a statement that failed was tried %d times within one probe interval", got-errs)
	}
	b2.st.mu.Lock()
	b2.st.fail = nil
	b2.st.mu.Unlock()
}

// The clocks of a site's two gateways differ, and the sender's is in another
// period altogether. The time in the batch picks the period at both, so the
// same gateway forwards at both, and it is the one the batch's period gives.
func TestForwarderSkewedClocks(t *testing.T) {
	const topic = "tm_site_forwarder"
	const length = 2 * time.Minute
	w, a, b1, b2, tab := three(t, topic, true, 0xb4)
	network := objfmt.TopicID(topic)
	// b2 ranks lowest in the periods the two gateways' clocks are in, and
	// in the period a count of milliseconds would give; b1 ranks lowest in
	// the period the batch was made in.
	p := uint64(16_000_000)
	for ; ; p++ {
		q := p - 3
		if lower(network, b2.id, b1.id, p) && lower(network, b2.id, b1.id, p+1) && lower(network, b1.id, b2.id, q) &&
			lower(network, b2.id, b1.id, (q*120+60)*1000/120) {
			break
		}
	}
	at := func(sec uint64) *fake {
		c := &fake{}
		c.ns.Store(int64(sec) * int64(time.Second)) //nolint:gosec // a test time
		return c
	}
	turn := (p + 1) * 120
	ca, c1, c2 := at((p-3)*120+60), at(turn-10), at(turn+10)
	if fwd.PeriodNumber(uint64(c1.now().Unix()), length) != p || fwd.PeriodNumber(uint64(c2.now().Unix()), length) != p+1 { //nolint:gosec // test times
		t.Fatal("the clocks are not in the periods meant")
	}
	w.period, w.probe = length, link.MaxProbe
	w.now = ca.now
	w.start(a, tab, true, b1.dl.Addr().String(), b2.dl.Addr().String())
	w.now = c1.now
	w.start(b1, tab, true)
	w.now = c2.now
	w.start(b2, tab, true)
	// The sender's clock is too far off for its links to open: the topic
	// needs none.
	wait(t, "the link between the site's gateways", func() bool {
		return b1.n.view.Load().peers[b2.id].up() && b2.n.view.Load().peers[b1.id].up()
	})
	in := func(g *gw) uint64 { return g.n.Counters.InDelivered.Load() }
	sent := 0
	send := func() (d1, d2 uint64) {
		t.Helper()
		i1, i2 := in(b1), in(b2)
		sendGroup(a, "2001:db8:a::10", sent, sent+1, 0)
		sent++
		wait(t, "a datagram at both gateways", func() bool { return took(b1)+took(b2) == 2*uint64(sent) }) //nolint:gosec // a small count
		return in(b1) - i1, in(b2) - i2
	}
	// Until b1 has said it can open a's batches, both deliver.
	wait(t, "b1 to forward alone", func() bool {
		d1, d2 := send()
		if d1 != 1 {
			t.Fatalf("the gateway the batch's period gives did not deliver: b1 %d, b2 %d", d1, d2)
		}
		return d2 == 0
	})
	for range 20 {
		if d1, d2 := send(); d1 != 1 || d2 != 0 {
			t.Fatalf("delivered by b1 %d times and by b2 %d times", d1, d2)
		}
	}
}

// A link that ends does not destroy keys the gateway handed on a newer
// link: only when no link with the gateway is left do its keys go.
func TestRetireKeepsNewKeys(t *testing.T) {
	w, a, b1, _, tab := three(t, "tm_site_forwarder", false, 0xb8)
	n := w.network(b1, tab, false)
	t.Cleanup(n.Close)
	now := time.Now()
	h := &record.Handover{Period: 1, NotAfter: uint32(now.Add(time.Hour).Unix())} //nolint:gosec // a test time
	h.Hand[0], h.Run[0] = 7, 9
	if v := n.keys.take(a.id, n.network, h, now); v != link.HandoverTaken {
		t.Fatalf("the key was not taken: %d", v)
	}
	// An older link with a ends while the table still names a.
	old, err := n.newPeer(fwd.Peer{Key: a.id})
	if err != nil {
		t.Fatal(err)
	}
	n.runMu.Lock()
	n.retire(old)
	n.runMu.Unlock()
	if n.keys.len() != 1 {
		t.Fatal("a link that ended destroyed a key handed on the link that replaced it")
	}
	// The table no longer names a: its keys go.
	less := *tab
	less.Grants, less.Routes = tab.Grants[1:], tab.Routes[1:]
	n.Swap(tableFor(t, b1, &less))
	if n.keys.len() != 0 {
		t.Fatal("the keys of a gateway the table no longer names were kept")
	}
}

// A gateway remembers eight sheets of one publisher's: a ninth takes the
// place of the one used longest ago.
func TestSheetsRemembered(t *testing.T) {
	var c canOpen
	pub, t0 := [33]byte{2}, time.Unix(1_800_000_000, 0)
	for i := range stateSheets {
		c.note(pub, chainhash.Hash{byte(i + 1)}, t0.Add(time.Duration(i)*time.Second))
	}
	c.note(pub, chainhash.Hash{1}, t0.Add(time.Minute)) // the first again
	c.note(pub, chainhash.Hash{99}, t0.Add(2*time.Minute))
	has := func(b byte) bool {
		return slices.ContainsFunc(c.m[pub], func(s sheetSeen) bool { return s.sheet == chainhash.Hash{b} })
	}
	if len(c.m[pub]) != stateSheets || stateSheets != 8 || !has(1) || has(2) || !has(3) || !has(99) {
		t.Fatalf("remembered: %v", c.m[pub])
	}
}

// Standing back is off unless a network is given bytes to keep. A site with
// two gateways then has no link between them, says nothing, spends no
// stamp on it, and both deliver every batch.
func TestStandingBackOffByDefault(t *testing.T) {
	const topic = "tm_site_forwarder"
	w, a, b1, b2, tab := three(t, topic, true, 0xc4)
	clk := &fake{}
	clk.ns.Store(time.Now().UnixNano())
	w.now, w.probe, w.standby = clk.now, link.MaxProbe, -1
	w.start(a, tab, true, b1.dl.Addr().String(), b2.dl.Addr().String())
	w.start(b1, tab, true)
	w.start(b2, tab, true)
	linked(t, a, b1, b2)
	if b1.n.cfg.Standby > 0 || b1.n.StandbyBound() > 0 {
		t.Fatal("standing back is on")
	}
	time.Sleep(10 * sealEvery)
	spent := func(g *gw) uint32 { g.st.mu.Lock(); defer g.st.mu.Unlock(); return g.st.next }
	s1, s2 := spent(b1), spent(b2)
	sendGroup(a, "2001:db8:a::10", 0, 20, 0)
	wait(t, "20 datagrams at both gateways", func() bool {
		return b1.n.Counters.InDelivered.Load() == 20 && b2.n.Counters.InDelivered.Load() == 20
	})
	time.Sleep(10 * sealEvery)
	for _, g := range []*gw{b1, b2} {
		v, sn := g.n.view.Load(), g.n.Snapshot()
		if len(v.mates) != 0 || len(v.peers) != 1 || sn["site_links"] != 0 || sn["site_states_sent"] != 0 || sn["link_site_states"] != 0 ||
			sn["topic_not_forwarder"] != 0 || sn["standby_bytes"] != 0 {
			t.Fatalf("a gateway that does not stand back: %d site links, %d statements, %d left to another", sn["site_links"], sn["site_states_sent"], sn["topic_not_forwarder"])
		}
	}
	// One link each, with a: its stamps are all they spent, and they
	// spend none while the clock stands still.
	if spent(b1) != s1 || spent(b2) != s2 || s1 > 2 || s2 > 2 {
		t.Fatalf("stamps spent: %d then %d, and %d then %d", s1, spent(b1), s2, spent(b2))
	}
}

// A gateway that stops delivers what it kept for the forwarder before its
// device closes: when it is stopped, when it cannot go on, and after a
// fault.
func TestStandbyDeliveredAtStop(t *testing.T) {
	const topic = "tm_site_forwarder"
	for i, how := range []string{"stopped", "cannot go on", "a fault"} {
		w, a, b1, b2, tab := three(t, topic, true, byte(0xe0+4*i))
		network := objfmt.TopicID(topic)
		clk := clockIn(time.Hour, 10*time.Minute, func(p uint64) bool { return lower(network, b2.id, b1.id, p) })
		w.now, w.probe = clk.now, link.MaxProbe
		w.start(a, tab, true, b1.dl.Addr().String(), b2.dl.Addr().String())
		w.start(b1, tab, true)
		w.start(b2, tab, true)
		linked(t, a, b1, b2)
		warm(t, a, b1, b2)
		sendGroup(a, "2001:db8:a::10", 0, 7, 0)
		wait(t, "seven left to b2", func() bool { return b1.n.Counters.TopicNotForwarder.Load() == 7 })
		b1.dev.slow.Store(true) // the device must stay open for as long as it takes
		switch how {
		case "stopped":
			b1.stop()
		case "cannot go on":
			b1.n.fail(errors.New("it cannot go on"))
		default:
			go func() { defer b1.n.Guard(); panic("a fault") }()
		}
		wait(t, how+": what b1 kept", func() bool {
			return b1.n.Counters.StandbyDelivered.Load() == 7 && b1.n.Counters.InDelivered.Load()+b1.n.Counters.InEmitErrors.Load() == 7
		})
		got := 0
		for len(b1.dev.out) > 0 {
			<-b1.dev.out
			got++
		}
		if got != 7 || b1.n.Counters.InDelivered.Load() != 7 || b1.n.Counters.InEmitErrors.Load() != 0 {
			t.Fatalf("%s: %d of 7 kept packets written to the device, %d refused by it", how, got, b1.n.Counters.InEmitErrors.Load())
		}
		// And nothing more is kept from then on.
		if b1.n.hold(b2.id, a.id, [record.SiteStateTag]byte{1}, 0, [][]byte{{1}}, clk.now()) {
			t.Fatalf("%s: a batch was kept by a network that has stopped", how)
		}
	}
}

// A gateway names a sender only for a batch its device took. The gateway
// that ranks lowest has a device that takes nothing: it names nothing, and
// the other delivers every batch.
func TestNamedOnlyWhenEmitted(t *testing.T) {
	const topic = "tm_site_forwarder"
	w, a, b1, b2, tab := three(t, topic, true, 0xf0)
	network := objfmt.TopicID(topic)
	clk := clockIn(time.Hour, 10*time.Minute, func(p uint64) bool { return lower(network, b2.id, b1.id, p) })
	w.now, w.probe = clk.now, link.MaxProbe
	b2.dev.refuse.Store(true)
	w.start(a, tab, true, b1.dl.Addr().String(), b2.dl.Addr().String())
	w.start(b1, tab, true)
	w.start(b2, tab, true)
	linked(t, a, b1, b2)
	for i := range 10 {
		sendGroup(a, "2001:db8:a::10", i, i+1, 0)
		time.Sleep(3 * sealEvery)
	}
	wait(t, "ten datagrams", func() bool {
		return b1.n.Counters.InDelivered.Load() == 10 && b2.n.Counters.InEmitErrors.Load() == 10
	})
	if b1.says(b2) || b1.n.Counters.TopicNotForwarder.Load() != 0 || !b2.says(b1) {
		t.Fatalf("b1 left %d packets to a gateway whose device takes nothing", b1.n.Counters.TopicNotForwarder.Load())
	}
}

// Three gateways of one site rank x, y, z for a batch. y stands back for x
// and only keeps; z does not hear x. y names nothing it only keeps, so z
// does not rely on it and delivers: were y and x to go, nothing is lost.
// And z destroys what it kept for y when x, which ranks below both, says
// it delivers such batches.
func TestForwarderChain(t *testing.T) {
	const topic = "tm_site_forwarder"
	w, a, x, y, tab := three(t, topic, true, 0xd4)
	z := w.gateway(0xd4+4, topic)
	network := objfmt.TopicID(topic)
	tab.Grants = append(tab.Grants, grantOf(network, z, "2001:db8:b::/48"))
	tab.Routes = append(tab.Routes, routeOf(network, z, "b", "2001:db8:b::/64"))
	clk := clockIn(time.Hour, 10*time.Minute, func(p uint64) bool { return lower(network, x.id, y.id, p) && lower(network, y.id, z.id, p) })
	w.now, w.probe = clk.now, link.MaxProbe
	w.start(a, tab, true, x.dl.Addr().String(), y.dl.Addr().String(), z.dl.Addr().String())
	for _, g := range []*gw{x, y, z} {
		w.start(g, tab, true)
	}
	linked(t, a, x, y, z)
	sent := 0
	send := func(k int) {
		sendGroup(a, "2001:db8:a::10", sent, sent+k, 0)
		sent += k
	}
	wait(t, "y and z to leave a's batches to x", func() bool {
		send(1)
		time.Sleep(2 * sealEvery)
		return y.says(x) && z.says(x)
	})
	time.Sleep(3 * sealEvery)
	// y last delivered a batch of a's long ago: it names a no longer.
	y.n.can.mu.Lock()
	clear(y.n.can.m)
	y.n.can.mu.Unlock()
	wait(t, "y to name nothing", func() bool { return !z.says(y) && !x.says(y) })
	// z no longer hears x.
	px := z.mate(t, x)
	said := *px.state.Load()
	px.state.Store(nil)
	z.n.standby.drop()
	in := func(g *gw) uint64 { return g.n.Counters.InDelivered.Load() }
	x0, y0, z0, left := in(x), in(y), in(z), y.n.Counters.TopicNotForwarder.Load()
	for range 5 {
		send(1)
		time.Sleep(3 * sealEvery)
	}
	wait(t, "five datagrams", func() bool {
		return in(x) == x0+5 && in(z) == z0+5 && y.n.Counters.TopicNotForwarder.Load() == left+5
	})
	if in(y) != y0 || z.says(y) || z.n.Snapshot()["standby_bytes"] != 0 {
		t.Fatalf("y delivered %d and says it can open a's batches: %v; z keeps %d bytes", in(y)-y0, z.says(y), z.n.Snapshot()["standby_bytes"])
	}
	// z kept a batch for y. x, which ranks below both, says after it came
	// that it delivers such batches: z destroys it. A statement of x's
	// made before it came leaves it.
	now := clk.now()
	if !z.n.hold(y.id, a.id, said.tags[0], uint64(now.Unix()), [][]byte{udp("2001:db8:a::10", "ff15::97", 9, 100)}, now) { //nolint:gosec // a test time
		t.Fatal("not kept")
	}
	py := z.mate(t, y)
	py.state.Store(&told{at: now, made: now, period: said.period, tags: said.tags})
	px.state.Store(&said)
	time.Sleep(5 * sealEvery)
	if z.n.Snapshot()["standby_bytes"] == 0 {
		t.Fatal("a batch was destroyed on a statement made before it came")
	}
	said.at, said.made = now.Add(time.Millisecond), now.Add(time.Millisecond)
	px.state.Store(&said)
	wait(t, "what x confirmed", func() bool { return z.n.Snapshot()["standby_bytes"] == 0 })
	if in(z) != z0+5 {
		t.Fatal("a batch that a lower gateway confirmed was delivered")
	}
	// What z says proves nothing to y, which ranks below it: y keeps what
	// it left to x.
	y.n.standby.drop()
	y.n.hold(x.id, a.id, said.tags[0], uint64(now.Unix()), [][]byte{udp("2001:db8:a::10", "ff15::97", 9, 100)}, now) //nolint:gosec // a test time
	y.mate(t, z).state.Store(&said)
	time.Sleep(5 * sealEvery)
	if y.n.Snapshot()["standby_bytes"] == 0 || in(y) != y0 {
		t.Fatal("a batch was destroyed on the word of a gateway that ranks above")
	}
}
