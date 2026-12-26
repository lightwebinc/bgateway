package site

import (
	"bytes"
	"context"
	"fmt"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/fabric"
	"github.com/lightwebinc/bgateway/internal/grants"
)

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

// Two gateways of one site and a receiver behind both: each delivers every
// datagram for a group, so the receiver sees each twice and misses none.
// The two hold no link with each other, and what is for the site stays in
// the site.
func TestEveryGatewayDelivers(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_gateways", true, 0x80)
	cap := newCapture(t)
	w.start(a, tab, true, b1.dl.Addr().String(), b2.dl.Addr().String(), cap.ln.Addr().String())
	w.start(b1, tab, true)
	w.start(b2, tab, true)
	linked(t, a, b1, b2)
	sendGroup(a, "2001:db8:a::10", 0, 800, 0)
	wait(t, "800 datagrams at both gateways", func() bool {
		return b1.n.Counters.InDelivered.Load() == 800 && b2.n.Counters.InDelivered.Load() == 800
	})
	seen := map[uint16]int{}
	if total := received(t, seen, b1, b2); total != 1600 || len(seen) != 800 {
		t.Fatalf("800 sent: %d delivered, %d distinct", total, len(seen))
	}
	// Each checked every batch and recorded its stamp: one shown again is
	// a duplicate.
	if x, y := b1.n.chk.Counters.Accepted.Load(), b2.n.chk.Counters.Accepted.Load(); x == 0 || x != y {
		t.Fatalf("one gateway accepted %d batches and the other %d", x, y)
	}
	wait(t, "the capture", func() bool { return len(cap.records(t)) > 0 })
	b2.n.Delivery(context.Background(), cap.records(t)[0])
	if b2.n.chk.Counters.Refused[fabric.Duplicate].Load() != 1 {
		t.Fatal("a batch shown again was not a duplicate")
	}
	// No link inside the site, and never a next hop there.
	for _, g := range []*gw{b1, b2} {
		if s := g.n.Snapshot(); s["links"] != 1 || s["links_up"] != 1 || len(g.n.table().Peers()) != 1 || g.n.table().Peers()[0].Key != a.id {
			t.Fatalf("a gateway of a site with two: %v", s)
		}
	}
	if s := a.n.Snapshot(); s["links"] != 2 {
		t.Fatalf("a site with one gateway: %v", s)
	}
	b1.n.Out(udp("2001:db8:b::10", "2001:db8:b::20", 1, 10))
	if b1.n.Counters.OutLocal.Load() != 1 {
		t.Fatal("a packet for the site left the site")
	}
}

// stampsOf counts the stamps of from's sheets that g has recorded as used.
func stampsOf(g, from *gw) int {
	g.seen.mu.Lock()
	defer g.seen.mu.Unlock()
	k := 0
	for _, sheet := range append([]*transaction.Transaction{from.st.sheet}, from.st.more...) {
		id := sheet.TxID()
		for o := range g.seen.m {
			if bytes.Equal(o[:32], id[:]) {
				k++
			}
		}
	}
	return k
}

// A topic batch signed by a gateway of the receiver's own site is dropped
// before anything of it is checked: it is counted, nothing is delivered and
// its stamp is not recorded. Another site takes the same batch.
func TestOwnSiteBatchDropped(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_gateways", true, 0x8c)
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

// A site's name is the word of the gateway that signs the route. A gateway
// that names another site as its own, and holds no grant that overlaps a
// prefix of that site's gateways, gets no link there and is named to the
// operator: the site's traffic is delivered all the same.
func TestSiteNameClaimed(t *testing.T) {
	const topic = "tm_site_gateways"
	w := &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 990}
	network := objfmt.TopicID(topic)
	a, b, m := w.gateway(0x9c, topic), w.gateway(0x9d, topic), w.gateway(0x9e, topic)
	tab := &grants.Table{Network: network, Sequence: 1, Issued: 1, Expiry: 1 << 40,
		Grants: []grants.Grant{grantOf(network, a, "2001:db8:a::/48"), grantOf(network, b, "2001:db8:b::/48"), grantOf(network, m, "2001:db8:c::/48")},
		Routes: []grants.Route{routeOf(network, a, "a", "2001:db8:a::/64"), routeOf(network, b, "b", "2001:db8:b::/64"), routeOf(network, m, "b", "2001:db8:c::/64")}}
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
	if len(bt.Unbound()) != 1 || bt.Unbound()[0] != m.id || b.n.view.Load().peers[m.id] != nil {
		t.Fatalf("the claimant at the site's gateway: unbound %x", bt.Unbound())
	}
	sendGroup(a, "2001:db8:a::10", 0, 1, 0)
	wait(t, "the batch at the site", func() bool { return b.n.Counters.InDelivered.Load() == 1 })
	// The claimant's own topic traffic is refused at the site it names:
	// naming a site costs the gateway that does it, and no one else.
	m.n.Out(udp("2001:db8:c::10", "ff15::97", 1, 10))
	wait(t, "the claimant's batch", func() bool { return b.n.Counters.TopicOwnSite.Load() == 1 })
	if s := b.n.Snapshot(); s["site_unbound"] != 1 || s["links"] != 1 {
		t.Fatalf("counters by name: %v", s)
	}
	mu.Lock()
	defer mu.Unlock()
	if !strings.Contains(logged.String(), fmt.Sprintf("%x names this site and holds no grant that overlaps", m.id[:8])) {
		t.Fatalf("the operator was not told:\n%s", logged.String())
	}
}

// Gateways whose routes no longer name a site are gateways like any other:
// a link is made between them, each delivers what the topic brings, and the
// operator is told.
func TestSiteNameDropped(t *testing.T) {
	const topic = "tm_site_gateways"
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
	if b1.n.view.Load().peers[b2.id] != nil || b1.n.Snapshot()["links"] != 1 {
		t.Fatalf("a link inside the site: %v", b1.n.Snapshot())
	}
	// Neither gateway of site b names a site any more.
	moved := *tab
	moved.Routes = append([]grants.Route(nil), tab.Routes...)
	moved.Routes[1].Site, moved.Routes[2].Site = nil, nil
	moved.Routes[2].Prefixes = []grants.Prefix{{Prefix: netip.MustParsePrefix("2001:db8:b:1::/64")}}
	for _, g := range []*gw{a, b1, b2} {
		g.n.Swap(tableFor(t, g, &moved))
	}
	wait(t, "a link between the two", func() bool {
		p := b1.n.view.Load().peers[b2.id]
		return p != nil && p.up()
	})
	linked(t, a, b1, b2)
	if b1.n.Snapshot()["links"] != 2 {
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
