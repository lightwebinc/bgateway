package site

import (
	"context"
	"encoding/hex"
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
	wait(t, "b2's statement under the new period", func() bool { return p.state.Load().period == 7200 })
	send(1)
	wait(t, "a batch while the periods differ", func() bool { return in(b1) == 9 && in(b2) == 5 })
	if left(b1) != 2 {
		t.Fatal("b1 stood back for a statement made under another period length")
	}
	// What b1 says: one tag, for a's sheet and the one key of a's it
	// holds. A sheet it does not hold adds none, a key that has ended is
	// not counted, and nothing is said of a gateway that is no member.
	now := clk.now()
	if tags := b1.n.openTags(now); len(tags) != 1 || len(b1.n.keys.refs(a.id, now)) != 1 {
		t.Fatalf("b1 says %d tags", len(tags))
	}
	b1.n.can.note(a.id, chainhash.Hash{9}, now)
	if tags := b1.n.openTags(now); len(tags) != 1 {
		t.Fatalf("b1 says %d tags with a sheet it does not hold", len(tags))
	}
	if refs := b1.n.keys.refs(a.id, now.Add(100*time.Hour)); len(refs) != 0 {
		t.Fatal("a key that has ended is said")
	}
	at1.set(a.id, false)
	wait(t, "a to leave the group at b1", func() bool { return !b1.n.Member(a.id, now) })
	if tags := b1.n.openTags(now); len(tags) != 0 {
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
	before := b1.mate(t, b2).state.Load()
	strangers := b1.n.Counters.LinkStrangers.Load()
	body, _ := st.Bytes()
	sheet, car := b2.frames(t, &record.Batch{Network: objfmt.TopicID("tm_site_forwarder"), Seq: 1 << 40, Type: record.TypeSiteState,
		Suite: record.SuiteOneTime, KeyRef: append(b2.id[:], make([]byte, 16)...), Body: append(body, make([]byte, record.SealOverhead)...)})
	show(t, b1, sheet, car)
	wait(t, "the stranger", func() bool { return b1.n.Counters.LinkStrangers.Load() == strangers+1 })
	if b1.mate(t, b2).state.Load() != before {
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

// The packets kept for a forwarder are bounded by bytes, the newest staying,
// and by time. A forwarder declared dead has them delivered; one whose
// stream ended some other way has the last two seconds of them delivered.
func TestStandbyBounds(t *testing.T) {
	const topic = "tm_site_forwarder"
	w, a, b1, b2, tab := three(t, topic, true, 0xb0)
	network := objfmt.TopicID(topic)
	clk := clockIn(time.Hour, 10*time.Minute, func(p uint64) bool { return lower(network, b2.id, b1.id, p) })
	w.now, w.probe = clk.now, link.MinProbe
	w.start(a, tab, true, b1.dl.Addr().String(), b2.dl.Addr().String())
	w.standby = 3000
	w.start(b1, tab, true)
	w.standby = -1
	w.start(b2, tab, true)
	linked(t, a, b1, b2)
	warm(t, a, b1, b2)
	if a.n.standby.max != DefaultStandby || DefaultStandby != 3*1024*1280 {
		t.Fatalf("the default bound: %d", a.n.standby.max)
	}
	n, c := b1.n, &b1.n.Counters
	pkt := func(port uint16) []byte { return udp("2001:db8:a::10", "ff15::97", port, 952) } // 1,000 bytes
	held := func() uint64 { return n.Snapshot()["standby_bytes"] }
	now := clk.now()
	first := pkt(1)
	n.hold(b2.id, a.id, [][]byte{first}, now)
	n.hold(b2.id, a.id, [][]byte{pkt(2)}, now)
	n.hold(b2.id, a.id, [][]byte{pkt(3)}, now)
	if held() != 3000 || c.StandbyDropped.Load() != 0 {
		t.Fatalf("three batches: %d bytes, %d dropped", held(), c.StandbyDropped.Load())
	}
	// One more pushes the oldest out, and its bytes are cleared.
	n.hold(b2.id, a.id, [][]byte{pkt(4)}, now)
	if held() != 3000 || c.StandbyDropped.Load() != 1 || first[0] != 0 || first[999] != 0 {
		t.Fatalf("past the bound: %d bytes, %d dropped", held(), c.StandbyDropped.Load())
	}
	// A batch larger than the bound is not kept.
	n.hold(b2.id, a.id, [][]byte{pkt(5), pkt(6), pkt(7), pkt(8)}, now)
	if held() != 3000 || c.StandbyDropped.Load() != 5 {
		t.Fatalf("a batch over the bound: %d bytes, %d dropped", held(), c.StandbyDropped.Load())
	}
	// A network that keeps none.
	b2.n.hold(b1.id, a.id, [][]byte{pkt(9)}, now)
	if b2.n.Snapshot()["standby_bytes"] != 0 || b2.n.Counters.StandbyDropped.Load() != 0 {
		t.Fatal("a network that keeps nothing kept a batch")
	}
	// Time: what is older than three probe intervals and the slack goes,
	// undelivered, while the forwarder's statement is fresh.
	n.standby.mu.Lock()
	n.standby.q[0].at = now.Add(-3*link.MinProbe - standbySlack - time.Millisecond)
	n.standby.q[1].at = now.Add(-3 * link.MinProbe)
	n.standby.mu.Unlock()
	wait(t, "the oldest to go", func() bool { return held() == 2000 })
	time.Sleep(5 * sealEvery)
	if held() != 2000 || c.StandbyDelivered.Load() != 0 {
		t.Fatalf("after the time bound: %d bytes, %d delivered", held(), c.StandbyDelivered.Load())
	}
	// The forwarder's stream ended for silence: delivered.
	p := b1.mate(t, b2)
	fresh := p.state.Load()
	p.state.Store(nil)
	p.dead.Store(true)
	wait(t, "what was kept for a dead forwarder", func() bool { return c.StandbyDelivered.Load() == 2 && held() == 0 })
	if c.InDelivered.Load() != 2 {
		t.Fatalf("%d delivered", c.InDelivered.Load())
	}
	// Its stream ended some other way: what was kept in the last two
	// seconds is delivered, and what is older is destroyed.
	p.dead.Store(false)
	p.state.Store(fresh)
	n.hold(b2.id, a.id, [][]byte{pkt(10)}, now.Add(-standbySlack-time.Millisecond))
	n.hold(b2.id, a.id, [][]byte{pkt(11)}, now.Add(-standbySlack))
	p.state.Store(nil)
	wait(t, "what was kept for a forwarder that left", func() bool { return held() == 0 })
	if c.StandbyDelivered.Load() != 3 || c.InDelivered.Load() != 3 {
		t.Fatalf("a forwarder's stream ended: %d delivered", c.StandbyDelivered.Load())
	}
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
