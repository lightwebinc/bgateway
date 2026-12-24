package site

import (
	"bytes"
	"context"
	"fmt"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"net"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/fabric"
	"github.com/lightwebinc/bgateway/internal/fwd"
	"github.com/lightwebinc/bgateway/internal/grants"
	"github.com/lightwebinc/bgateway/internal/link"
	"github.com/lightwebinc/bgateway/internal/record"
)

// lower reports whether x ranks below y for the network in a period.
func lower(network [32]byte, x, y [33]byte, period uint64) bool {
	rx, ry := fwd.Rank(network, x, period), fwd.Rank(network, y, period)
	return bytes.Compare(rx[:], ry[:]) < 0
}

// clockIn is a clock set off into the first period of the given length,
// after the one the wall clock is in, for which ok holds.
func clockIn(length, off time.Duration, ok func(period uint64) bool) *fake {
	p := fwd.PeriodNumber(uint64(time.Now().Unix()), length) + 1 //nolint:gosec // a test time
	for !ok(p) {
		p++
	}
	c := &fake{}
	c.ns.Store(int64(p)*int64(length) + int64(off)) //nolint:gosec // a test time
	return c
}

// sendGroup sends the datagrams lo to hi-1 for a group from g's site, each
// with its number as its source port.
func sendGroup(g *gw, src string, lo, hi int, gap time.Duration) {
	for i := lo; i < hi; i++ {
		g.n.Out(udp(src, "ff15::97", uint16(i+1), 10)) //nolint:gosec // a small count
		if gap > 0 {
			time.Sleep(gap)
		}
	}
}

// received is what a receiver behind every one of gs was delivered: how
// many datagrams in all, and which.
func received(t *testing.T, seen map[uint16]int, gs ...*gw) (total int) {
	t.Helper()
	for _, g := range gs {
		for _, p := range drain(g.dev) {
			seen[mustParse(t, p).SrcPort]++
		}
	}
	for _, k := range seen {
		total += k
	}
	return total
}

// mate is g's link with a gateway of its own site.
func (g *gw) mate(t *testing.T, of *gw) *peer {
	t.Helper()
	p := g.n.view.Load().peers[of.id]
	if p == nil || !p.control {
		t.Fatalf("no link of its own site with %x: %+v", of.id[:4], p)
	}
	return p
}

// says reports whether g holds a statement of what of can open that names
// at least one batch.
func (g *gw) says(of *gw) bool {
	p := g.n.view.Load().peers[of.id]
	if p == nil {
		return false
	}
	st := p.state.Load()
	return st != nil && len(st.tags) > 0
}

// warm sends datagrams for a group from a until the two gateways of site b
// have told each other that they can open a's batches and one datagram is
// delivered to the site once. It then sets their counters to zero.
func warm(t *testing.T, a, x, y *gw) {
	t.Helper()
	in := func() uint64 { return x.n.Counters.InDelivered.Load() + y.n.Counters.InDelivered.Load() }
	for try := range 500 {
		before, all := in(), took(x)+took(y)
		a.n.Out(udp("2001:db8:a::10", "ff15::97", uint16(60000+try), 10)) //nolint:gosec // a small count
		wait(t, "a datagram at both gateways", func() bool { return took(x)+took(y) == all+2 })
		if in() == before+1 && x.says(y) && y.says(x) {
			for _, g := range []*gw{x, y} {
				c := &g.n.Counters
				c.InDelivered.Store(0)
				c.TopicNotForwarder.Store(0)
				c.InPackets.Store(0)
				g.n.standby.drop()
				drain(g.dev)
			}
			return
		}
		// One of them may have held the other's statement before its
		// first batch came: it left every batch, so it delivered none
		// and names none. It is given what the other delivered, as
		// though it had delivered one before.
		if x.says(y) != y.says(x) {
			from, to := x, y
			if x.says(y) {
				from, to = y, x
			}
			from.n.can.mu.Lock()
			type one struct {
				pub   [33]byte
				sheet chainhash.Hash
			}
			var all []one
			for pub, o := range from.n.can.m {
				for _, s := range o {
					all = append(all, one{pub, s.sheet})
				}
			}
			from.n.can.mu.Unlock()
			for _, o := range all {
				to.n.can.note(o.pub, o.sheet, to.n.cfg.Now())
			}
		}
		time.Sleep(sealEvery)
	}
	for _, g := range []*gw{x, y} {
		sn := g.n.Snapshot()
		t.Logf("deaf %d sent %d held %d errors %d conns %d delivered %d", sn["site_state_deaf"], sn["site_states_sent"], sn["site_states_held"], sn["site_state_errors"], sn["topic_conns"], sn["in_delivered"])
	}
	t.Fatal("the gateways of a site never left a batch to one of them")
}

// forwarderOf names, of two gateways of a site, the one that forwards a
// batch made now, and the other.
func forwarderOf(t *testing.T, now time.Time, x, y *gw) (f, other *gw) {
	t.Helper()
	made := uint64(now.Unix()) //nolint:gosec // a test time
	fx, fy := x.n.forwards(made, now), y.n.forwards(made, now)
	switch {
	case fx && !fy:
		return x, y
	case fy && !fx:
		return y, x
	}
	t.Fatalf("the two gateways of a site do not agree on one forwarder: %v %v", fx, fy)
	return nil, nil
}

// Two gateways of one site and a receiver behind both: of 800 datagrams for
// a group, 800 are delivered and 800 are distinct. The gateway that is not
// the forwarder checks every batch and records its stamp, and delivers
// nothing. A site with one gateway has no link of its own site.
func TestOneForwarder(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_forwarder", true, 0x80)
	clk := &fake{}
	clk.ns.Store(time.Now().UnixNano())
	w.now, w.probe = clk.now, link.MaxProbe
	cap := newCapture(t)
	w.start(a, tab, true, b1.dl.Addr().String(), b2.dl.Addr().String(), cap.ln.Addr().String())
	w.start(b1, tab, true)
	w.start(b2, tab, true)
	linked(t, a, b1, b2)
	b1.mate(t, b2)
	b2.mate(t, b1)
	f, other := forwarderOf(t, clk.now(), b1, b2)
	warm(t, a, b1, b2)

	sendGroup(a, "2001:db8:a::10", 0, 800, 0)
	wait(t, "800 datagrams at both gateways", func() bool { return took(b1) == 800 && took(b2) == 800 })
	seen := map[uint16]int{}
	if total := received(t, seen, b1, b2); total != 800 || len(seen) != 800 {
		t.Fatalf("800 sent: %d delivered, %d distinct", total, len(seen))
	}
	if f.n.Counters.InDelivered.Load() != 800 || other.n.Counters.TopicNotForwarder.Load() != 800 || other.n.Counters.InPackets.Load() != 0 {
		t.Fatalf("the forwarder delivered %d, the other left %d to it", f.n.Counters.InDelivered.Load(), other.n.Counters.TopicNotForwarder.Load())
	}
	// The other checked each batch as the forwarder did: as many accepted,
	// and one shown again is a duplicate, since its stamp is recorded.
	if fa, oa := f.n.chk.Counters.Accepted.Load(), other.n.chk.Counters.Accepted.Load(); fa == 0 || fa != oa {
		t.Fatalf("the forwarder accepted %d batches and the other %d", fa, oa)
	}
	wait(t, "the capture", func() bool { return len(cap.records(t)) > 0 })
	other.n.Delivery(context.Background(), cap.records(t)[0])
	if other.n.chk.Counters.Refused[fabric.Duplicate].Load() != 1 {
		t.Fatal("the gateway that does not forward did not record a batch's stamp")
	}
	// Counters by name; site a has one gateway, and so no such link.
	sf, so, sa := f.n.Snapshot(), other.n.Snapshot(), a.n.Snapshot()
	if sf["forwarder"] != 1 || so["forwarder"] != 0 || sf["site_links"] != 1 || so["site_links_up"] != 1 || sf["links"] != 1 || so["topic_not_forwarder"] != 800 {
		t.Fatalf("the forwarder: %v\nthe other: %v", sf, so)
	}
	if sa["site_links"] != 0 || sa["forwarder"] != 1 || sa["links"] != 2 || len(a.n.view.Load().mates) != 0 {
		t.Fatalf("a site with one gateway: %v", sa)
	}
}

// The forwarder stops in the middle of a run. The other gateway sees the
// link with it go down and forwards from then on, in the same period. What
// was sent while the link was going down is the gap, and it is counted.
func TestForwarderDies(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_forwarder", true, 0x84)
	clk := &fake{}
	clk.ns.Store(time.Now().UnixNano())
	w.now, w.probe = clk.now, link.MaxProbe
	w.start(a, tab, true, b1.dl.Addr().String(), b2.dl.Addr().String())
	w.start(b1, tab, true)
	w.start(b2, tab, true)
	linked(t, a, b1, b2)
	f, other := forwarderOf(t, clk.now(), b1, b2)
	warm(t, a, b1, b2)
	seen := map[uint16]int{}

	sendGroup(a, "2001:db8:a::10", 0, 300, 0)
	wait(t, "the first 300", func() bool { return took(b1) == 300 && took(b2) == 300 })
	// 200 more, one every 200 microseconds, and the forwarder is stopped
	// while they are sent.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); sendGroup(a, "2001:db8:a::10", 300, 500, 200*time.Microsecond) }()
	time.Sleep(10 * time.Millisecond)
	stopped := time.Now()
	f.stop()
	wait(t, "the other gateway to see the link down", func() bool { return !other.mate(t, f).up() })
	saw := time.Since(stopped)
	wg.Wait()
	// Every datagram reaches the gateway left, delivered there or not.
	wait(t, "the run at the other gateway", func() bool {
		c := &other.n.Counters
		return c.InDelivered.Load()-c.StandbyDelivered.Load()+c.TopicNotForwarder.Load() == 500 && other.n.Snapshot()["standby_bytes"] == 0
	})
	total := received(t, seen, b1, b2)
	gap, dups := 500-len(seen), total-len(seen)
	t.Logf("the forwarder stopped during 200 datagrams at 5,000 a second: gap %d, duplicates %d; the other gateway saw the link down within %s", gap, dups, saw.Round(time.Millisecond))
	// The other gateway delivers what it left to the forwarder in its last
	// two seconds, so nothing is lost and all of that is seen twice.
	if gap != 0 || dups > 500 || other.n.Counters.StandbyDelivered.Load() == 0 {
		t.Fatalf("gap %d, duplicates %d", gap, dups)
	}
	// From the moment the link is down the other forwards everything: the
	// clock has not moved, so no period has turned.
	base := other.n.Counters.InDelivered.Load()
	sendGroup(a, "2001:db8:a::10", 500, 800, 0)
	wait(t, "the last 300", func() bool { return other.n.Counters.InDelivered.Load() == base+300 })
	after := map[uint16]int{}
	received(t, after, other)
	for i := 500; i < 800; i++ {
		if after[uint16(i+1)] != 1 { //nolint:gosec // a small count
			t.Fatalf("datagram %d, sent after the link went down, was delivered %d times", i, after[uint16(i+1)]) //nolint:gosec // a small count
		}
	}
	if s := other.n.Snapshot(); s["forwarder"] != 1 || s["site_links_up"] != 0 {
		t.Fatalf("the gateway left: %v", s)
	}
}

// closedPort is an address nothing listens on.
func closedPort(t *testing.T) netip.AddrPort {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := netip.MustParseAddrPort(ln.Addr().String())
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

// Two gateways of one site that cannot reach each other both forward: the
// receiver behind both sees every datagram twice, and misses none.
func TestForwardersApart(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_forwarder", true, 0x88)
	// b1 and b2 each hold a locator of the other's that nothing answers.
	apart := *tab
	apart.Routes = append([]grants.Route(nil), tab.Routes...)
	for i := 1; i <= 2; i++ {
		apart.Routes[i].Locators = []grants.Locator{{Addr: closedPort(t), Priority: 1, Weight: 1, Transport: grants.TransportLink}}
	}
	w.start(a, tab, true, b1.dl.Addr().String(), b2.dl.Addr().String())
	w.start(b1, &apart, true)
	w.start(b2, &apart, true)
	linked(t, a)
	sendGroup(a, "2001:db8:a::10", 0, 800, 0)
	wait(t, "800 datagrams at both gateways", func() bool {
		return b1.n.Counters.InDelivered.Load() == 800 && b2.n.Counters.InDelivered.Load() == 800
	})
	seen := map[uint16]int{}
	total := received(t, seen, b1, b2)
	if total != 1600 || len(seen) != 800 {
		t.Fatalf("800 sent: %d delivered, %d distinct", total, len(seen))
	}
	t.Logf("the two gateways cannot see each other: gap %d, duplicates %d", 800-len(seen), total-len(seen))
	for _, g := range []*gw{b1, b2} {
		if s := g.n.Snapshot(); s["site_links"] != 1 || s["site_links_up"] != 0 || s["forwarder"] != 1 || s["topic_not_forwarder"] != 0 {
			t.Fatalf("a gateway that cannot see the other: %v", s)
		}
	}
}

// stampsOf counts the stamps of from's sheet that g has recorded as used.
func stampsOf(g, from *gw) int {
	id := from.st.sheet.TxID()
	g.seen.mu.Lock()
	defer g.seen.mu.Unlock()
	k := 0
	for o := range g.seen.m {
		if bytes.Equal(o[:32], id[:]) {
			k++
		}
	}
	return k
}

// A topic batch signed by a gateway of the receiver's own site is dropped
// before anything of it is checked: it is counted, nothing is delivered and
// its stamp is not recorded. Another site takes the same batch.
func TestOwnSiteBatchDropped(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_forwarder", true, 0x8c)
	w.start(a, tab, true)
	w.start(b1, tab, true, a.dl.Addr().String(), b2.dl.Addr().String())
	w.start(b2, tab, true)
	linked(t, a, b1, b2)
	time.Sleep(100 * time.Millisecond) // the links' own offers are in
	before := stampsOf(b2, b1)
	b1.n.Out(udp("2001:db8:b::10", "ff15::97", 1, 10))
	wait(t, "the batch at site a and at b2", func() bool {
		return a.n.Counters.InDelivered.Load() == 1 && b2.n.Counters.TopicOwnSite.Load() == 1
	})
	c := &b2.n.chk.Counters
	if b2.n.Counters.InDelivered.Load() != 0 || took(b2) != 0 || len(drain(b2.dev)) != 0 || c.Accepted.Load() != 0 {
		t.Fatal("a batch of the site's own gateway was taken")
	}
	if stampsOf(b2, b1) != before {
		t.Fatalf("its stamp was recorded: %d, were %d", stampsOf(b2, b1), before)
	}
	if s := b2.n.Snapshot(); s["topic_own_site"] != 1 || s["topic_refused_not_allowed"] != 1 {
		t.Fatalf("counters by name: %v", s)
	}
}

// The link between two gateways of one site carries nothing: the other is
// never a next hop, is handed no topic key and holds none, and packets and
// a key sent on the link all the same are dropped and counted.
func TestSiteLinkCarriesNothing(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_forwarder", false, 0x90)
	w.start(a, tab, false, b1.dl.Addr().String(), b2.dl.Addr().String())
	w.start(b1, tab, false, a.dl.Addr().String(), b2.dl.Addr().String())
	w.start(b2, tab, false, a.dl.Addr().String(), b1.dl.Addr().String())
	linked(t, a, b1, b2)
	p12, p21 := b1.mate(t, b2), b2.mate(t, b1)
	for k, p := range a.n.view.Load().peers {
		if p.control {
			t.Fatalf("site a holds a link of its own site with %x", k[:4])
		}
	}
	for _, g := range []*gw{a, b1, b2} {
		if len(g.n.table().Mates())+len(g.n.table().Peers()) != 2 {
			t.Fatalf("links: %v %v", g.n.table().Mates(), g.n.table().Peers())
		}
	}
	// Never a next hop: what is for the site stays in the site.
	b1.n.Out(udp("2001:db8:b::10", "2001:db8:b::20", 1, 10))
	if b1.n.Counters.OutLocal.Load() != 1 || len(p12.q) != 0 {
		t.Fatal("a packet for the site was queued for the site's other gateway")
	}
	// Every gateway is handed the keys of the other site's senders, and
	// none those of its own site's.
	wait(t, "the handovers", func() bool {
		return holds(a.n, b1.id, 1) != nil && holds(a.n, b2.id, 1) != nil && holds(b1.n, a.id, 1) != nil && holds(b2.n, a.id, 1) != nil
	})
	time.Sleep(10 * sealEvery)
	if b1.n.Counters.HandoversSent.Load() != 1 || b2.n.Counters.HandoversSent.Load() != 1 || a.n.Counters.HandoversSent.Load() != 2 {
		t.Fatalf("handed: a %d, b1 %d, b2 %d", a.n.Counters.HandoversSent.Load(), b1.n.Counters.HandoversSent.Load(), b2.n.Counters.HandoversSent.Load())
	}
	if holds(b2.n, b1.id, 1) != nil || holds(b1.n, b2.id, 1) != nil || b1.n.keys.len() != 1 {
		t.Fatal("a gateway holds a key of its own site's sender")
	}
	// b1's own sealed batch: site a opens it, b2 drops it unopened.
	b1.n.Out(udp("2001:db8:b::10", "ff15::97", 1, 10))
	wait(t, "b1's batch", func() bool { return a.n.Counters.InDelivered.Load() == 1 && b2.n.Counters.TopicOwnSite.Load() == 1 })
	// A key handed on the link all the same is not held.
	var h record.Handover
	b1.n.send.mu.Lock()
	period, ok := b1.n.send.run.Current(&h.Hand)
	h.Run, h.Period, h.NotAfter = b1.n.send.run.Run(), period, unixCeil(b1.n.send.end)
	b1.n.send.mu.Unlock()
	if sent, err := p12.g.Hand(context.Background(), &h); !ok || !sent || err != nil {
		t.Fatalf("the handover was not sent: %v %v %v", ok, sent, err)
	}
	wait(t, "the handover at b2", func() bool { return p21.g.Counters.Skipped.Load() == 1 })
	if holds(b2.n, b1.id, 1) != nil || b2.n.keys.len() != 1 {
		t.Fatal("a key that came on the site's link is held")
	}
	// Packets sent on the link all the same are not delivered.
	if err := p12.g.Send(context.Background(), [][]byte{udp("2001:db8:b::10", "ff15::97", 2, 10), udp("2001:db8:b::10", "2001:db8:b::20", 2, 10)}, 0); err != nil {
		t.Fatal(err)
	}
	wait(t, "the packets at b2", func() bool { return b2.n.Counters.SiteLinkPackets.Load() == 2 })
	if b2.n.Counters.InDelivered.Load() != 0 || b2.n.Counters.InPackets.Load() != 0 || len(drain(b2.dev)) != 0 {
		t.Fatal("packets that came on the site's link were delivered")
	}
}

// At a period's turn the forwarder may change. A batch's own time picks its
// period at every gateway, so the turn loses nothing and doubles nothing.
func TestForwarderTurn(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_forwarder", true, 0x94)
	network := objfmt.TopicID("tm_site_forwarder")
	const length = 2 * time.Minute
	// One second before a turn that changes the forwarder.
	clk := clockIn(length, length-time.Second, func(p uint64) bool {
		return lower(network, b1.id, b2.id, p) != lower(network, b1.id, b2.id, p+1)
	})
	w.now, w.period, w.probe = clk.now, length, link.MaxProbe
	w.start(a, tab, true, b1.dl.Addr().String(), b2.dl.Addr().String())
	w.start(b1, tab, true)
	w.start(b2, tab, true)
	linked(t, a, b1, b2)
	before := clk.now()
	first, _ := forwarderOf(t, before, b1, b2)
	warm(t, a, b1, b2)
	sendGroup(a, "2001:db8:a::10", 0, 400, 0)
	wait(t, "the first 400", func() bool { return took(b1) == 400 && took(b2) == 400 })
	clk.add(2 * time.Second)
	second, _ := forwarderOf(t, clk.now(), b1, b2)
	if first == second {
		t.Fatal("the turn did not change the forwarder")
	}
	sendGroup(a, "2001:db8:a::10", 400, 800, 0)
	wait(t, "the last 400", func() bool { return took(b1) == 800 && took(b2) == 800 })
	seen := map[uint16]int{}
	if total := received(t, seen, b1, b2); total != 800 || len(seen) != 800 {
		t.Fatalf("800 sent across a turn: %d delivered, %d distinct", total, len(seen))
	}
	if first.n.Counters.InDelivered.Load() != 400 || second.n.Counters.InDelivered.Load() != 400 {
		t.Fatalf("delivered: %d before the turn, %d after", first.n.Counters.InDelivered.Load(), second.n.Counters.InDelivered.Load())
	}
	// A batch made before the turn and judged after it is still the first
	// forwarder's: the clock here does not enter.
	made := uint64(before.Unix()) //nolint:gosec // a test time
	if !first.n.forwards(made, clk.now()) || second.n.forwards(made, clk.now()) {
		t.Fatal("a batch made before the turn changed forwarders when the clock passed it")
	}
}

// Who counts for the forwarder. A gateway of the site that is not a member
// does not, and counts again once it is one. One whose grant no longer
// overlaps this gateway's does not, though its link is up.
func TestForwarderCounts(t *testing.T) {
	const topic = "tm_site_forwarder"
	w, a, b1, b2, tab := three(t, topic, true, 0x98)
	network := objfmt.TopicID(topic)
	// A period in which b2 ranks below b1, and ten minutes into it.
	clk := clockIn(time.Hour, 10*time.Minute, func(p uint64) bool { return lower(network, b2.id, b1.id, p) })
	// b2's grant for the site's prefix ends in three minutes; it holds
	// another, and a route under it that names the site.
	ends := uint64(clk.now().Add(3 * time.Minute).Unix()) //nolint:gosec // a test time
	tab.Grants[2].Expiry = ends
	other := grantOf(network, b2, "2001:db8:d::/48")
	tab.Grants = append(tab.Grants, other)
	tab.Routes = append(tab.Routes, routeOf(network, b2, "b", "2001:db8:d::/64"))
	w.now, w.probe = clk.now, link.MaxProbe
	w.start(a, tab, true, b1.dl.Addr().String(), b2.dl.Addr().String())
	grp := &group{in: map[[33]byte]bool{a.id: true, b1.id: true}}
	w.group = grp
	w.start(b1, tab, true)
	w.group = nil
	w.start(b2, tab, true)
	linked(t, a, b1, b2)
	sent := 0
	send := func() (delivered, left uint64) {
		t.Helper()
		d, l := b1.n.Counters.InDelivered.Load(), b1.n.Counters.TopicNotForwarder.Load()
		sent++
		sendGroup(a, "2001:db8:a::10", sent, sent+1, 0)
		wait(t, "a batch at b1", func() bool { return took(b1) == uint64(sent) }) //nolint:gosec // a small count
		return b1.n.Counters.InDelivered.Load() - d, b1.n.Counters.TopicNotForwarder.Load() - l
	}
	// b2 ranks lower and its link is up, and it is not in the group as b1
	// reads it: b1 forwards.
	if !b1.mate(t, b2).up() {
		t.Fatal("the link is not up")
	}
	if d, l := send(); d != 1 || l != 0 {
		t.Fatalf("the other gateway is no member: delivered %d, left %d", d, l)
	}
	wait(t, "b2 to say it can open a's batches", func() bool { return b1.says(b2) })
	grp.set(b2.id, true)
	if d, l := send(); d != 0 || l != 1 {
		t.Fatalf("the other gateway is a member and ranks lower: delivered %d, left %d", d, l)
	}
	// b2's grant for the site's prefix ends. It still names the site, holds
	// a grant, is a member, and its link is up: it no longer counts.
	clk.add(4 * time.Minute)
	now := clk.now()
	if !b1.n.Member(b2.id, now) || !b1.n.table().SameSite(b2.id, now) || !b1.mate(t, b2).up() || b1.n.table().Mate(b2.id, now) {
		t.Fatal("b2 after its grant for the site's prefix ended")
	}
	if d, l := send(); d != 1 || l != 0 {
		t.Fatalf("the other gateway's grant no longer overlaps: delivered %d, left %d", d, l)
	}
}

// A site's name is the word of the gateway that signs the route. A gateway
// that names another site as its own, and holds no grant that overlaps a
// prefix of that site's gateways, gets no link there and does not count for
// its forwarder: the site's traffic is delivered all the same.
func TestSiteNameClaimed(t *testing.T) {
	const topic = "tm_site_forwarder"
	w := &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 990}
	network := objfmt.TopicID(topic)
	a, b, m := w.gateway(0x9c, topic), w.gateway(0x9d, topic), w.gateway(0x9e, topic)
	tab := &grants.Table{Network: network, Sequence: 1, Issued: 1, Expiry: 1 << 40,
		Grants: []grants.Grant{grantOf(network, a, "2001:db8:a::/48"), grantOf(network, b, "2001:db8:b::/48"), grantOf(network, m, "2001:db8:c::/48")},
		Routes: []grants.Route{routeOf(network, a, "a", "2001:db8:a::/64"), routeOf(network, b, "b", "2001:db8:b::/64"), routeOf(network, m, "b", "2001:db8:c::/64")}}
	// A period in which the claimant ranks below the site's gateway.
	clk := clockIn(time.Hour, 10*time.Minute, func(p uint64) bool { return lower(network, m.id, b.id, p) })
	w.now, w.probe = clk.now, link.MaxProbe
	var mu sync.Mutex
	var logged strings.Builder
	w.logf = func(format string, args ...any) {
		mu.Lock()
		defer mu.Unlock()
		fmt.Fprintf(&logged, format+"\n", args...)
	}
	w.start(a, tab, true, b.dl.Addr().String())
	w.start(b, tab, true)
	// The claimant runs at an address inside its own grant.
	mt := tableFor(t, m, tab)
	cfg := b.n.cfg
	cfg.Wallet, cfg.Identity, cfg.Table, cfg.Stamps, cfg.Device = m.w, m.id, mt, m.st, m.dev
	cfg.Verifier, cfg.Address, cfg.LinkListener, cfg.DeliverListener = w.verifier(m), mustAddr("2001:db8:c::2"), m.ll, m.dl
	cfg.Plane.Copies = []string{b.dl.Addr().String()}
	var err error
	if m.n, err = New(cfg); err != nil {
		t.Fatal(err)
	}
	w.run(m)
	linked(t, a, b, m)
	time.Sleep(300 * time.Millisecond) // long enough for a link with the claimant to come up, were one made
	bt := b.n.table()
	if len(bt.Mates()) != 0 || len(bt.Unbound()) != 1 || bt.Unbound()[0] != m.id || b.n.view.Load().peers[m.id] != nil {
		t.Fatalf("the claimant at the site's gateway: mates %v, unbound %x", bt.Mates(), bt.Unbound())
	}
	sendGroup(a, "2001:db8:a::10", 0, 1, 0)
	wait(t, "the batch at the site", func() bool { return took(b) == 1 })
	if b.n.Counters.InDelivered.Load() != 1 {
		t.Fatal("a gateway that only named the site took its forwarding")
	}
	// The claimant's own topic traffic is refused at the site it names:
	// naming a site costs the gateway that does it, and no one else.
	m.n.Out(udp("2001:db8:c::10", "ff15::97", 1, 10))
	wait(t, "the claimant's batch", func() bool { return b.n.Counters.TopicOwnSite.Load() == 1 })
	if s := b.n.Snapshot(); s["site_unbound"] != 1 || s["site_links"] != 0 || s["forwarder"] != 1 || s["links"] != 1 {
		t.Fatalf("counters by name: %v", s)
	}
	mu.Lock()
	defer mu.Unlock()
	if !strings.Contains(logged.String(), fmt.Sprintf("%x names this site and holds no grant that overlaps", m.id[:8])) {
		t.Fatalf("the operator was not told:\n%s", logged.String())
	}
}

// A gateway that moves to another site keeps no link of the old kind: the
// link of its old site ends, and after the retry time a link that carries
// packets is made. Gateways whose routes name no site hold no such link
// and each delivers what the topic brings, as the operator is told.
func TestSiteLinkKindChanges(t *testing.T) {
	const topic = "tm_site_forwarder"
	w, a, b1, b2, tab := three(t, topic, true, 0xa0)
	var mu sync.Mutex
	var logged strings.Builder
	w.logf = func(format string, args ...any) {
		mu.Lock()
		defer mu.Unlock()
		fmt.Fprintf(&logged, format+"\n", args...)
	}
	w.start(a, tab, true, b1.dl.Addr().String(), b2.dl.Addr().String())
	w.start(b1, tab, true)
	w.start(b2, tab, true)
	linked(t, a, b1, b2)
	old := b1.mate(t, b2)
	// Neither gateway of site b names a site any more.
	moved := *tab
	moved.Routes = append([]grants.Route(nil), tab.Routes...)
	moved.Routes[1].Site, moved.Routes[2].Site = nil, nil
	moved.Routes[2].Prefixes = []grants.Prefix{{Prefix: netip.MustParsePrefix("2001:db8:b:1::/64")}}
	for _, g := range []*gw{a, b1, b2} {
		g.n.Swap(tableFor(t, g, &moved))
	}
	wait(t, "a link that carries packets", func() bool {
		p := b1.n.view.Load().peers[b2.id]
		return p != nil && !p.control && p != old && p.up() && !old.up()
	})
	linked(t, a, b1, b2)
	if len(b1.n.view.Load().mates) != 0 || b1.n.Snapshot()["site_links"] != 0 || b1.n.Snapshot()["links"] != 2 {
		t.Fatalf("after the move: %v", b1.n.Snapshot())
	}
	sendGroup(a, "2001:db8:a::10", 0, 1, 0)
	wait(t, "the group at both", func() bool {
		return b1.n.Counters.InDelivered.Load() == 1 && b2.n.Counters.InDelivered.Load() == 1
	})
	mu.Lock()
	defer mu.Unlock()
	if !strings.Contains(logged.String(), "name no one site") {
		t.Fatalf("the operator was not told:\n%s", logged.String())
	}
}
