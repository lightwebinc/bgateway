package site

import (
	"context"
	"errors"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/fwd"
	"github.com/lightwebinc/bgateway/internal/grants"
	"github.com/lightwebinc/bgateway/internal/record"
)

func tableFor(t *testing.T, g *gw, tab *grants.Table) *fwd.Table {
	t.Helper()
	ft, err := fwd.New(tab, g.id, 7, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return ft
}

func (s *stamps) used() uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.next
}

// Settings a gateway cannot run by still close the topic when the owner
// closes it in them, and never open it.
func TestApplyRefusedBarsTopic(t *testing.T) {
	const topic = "tm_site_bar"
	w := &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 930}
	net := objfmt.TopicID(topic)
	a := w.gateway(0x7a, topic)
	tab := &grants.Table{Network: net, Sequence: 1, Issued: 1, Expiry: 1 << 40,
		Grants: []grants.Grant{grantOf(net, a, "2001:db8:a::/48")}, Routes: []grants.Route{routeOf(net, a, "a", "2001:db8:a::/64")}}
	out := newCapture(t)
	w.start(a, tab, true, out.ln.Addr().String())
	group := func() { a.n.Out(udp("2001:db8:a::10", "ff15::97", 1, 10)) }
	group()
	wait(t, "a batch on the topic", func() bool { return len(out.records(t)) == 1 })

	// The owner closes the topic in a record whose period is under the least.
	if err := a.n.Apply(Settings{SizeLimit: 1400, Period: time.Second}); !errors.Is(err, ErrConfig) {
		t.Fatalf("settings that cannot be run by: %v", err)
	}
	if a.n.mtu.Load() != 1280 || time.Duration(a.n.period.Load()) != defaultPeriod(a.n) {
		t.Fatal("settings that were refused changed the size limit or the period")
	}
	// From the next packet nothing goes out in the clear: it is sealed.
	suite := func(i int) uint8 { r, _ := batchOf(t, out.records(t)[i]); return r.Suite }
	group()
	wait(t, "a sealed batch", func() bool { return len(out.records(t)) == 2 })
	// A refused record does not open it again.
	if err := a.n.Apply(Settings{SizeLimit: 1400, Period: time.Second, ClearTopic: true}); !errors.Is(err, ErrConfig) {
		t.Fatalf("settings that cannot be run by: %v", err)
	}
	group()
	wait(t, "a second sealed batch", func() bool { return len(out.records(t)) == 3 })
	if suite(0) != record.SuiteNone || suite(1) != record.SuiteTopic || suite(2) != record.SuiteTopic || a.n.Counters.RunsStarted.Load() != 1 {
		t.Fatal("a packet went out in the clear on a topic its owner closed")
	}
	if err := a.n.Apply(Settings{SizeLimit: 1280, Period: time.Hour, ClearTopic: true}); err != nil {
		t.Fatal(err)
	}
	group()
	wait(t, "a batch on the topic the owner opened", func() bool { return len(out.records(t)) == 4 })
	if suite(3) != record.SuiteNone {
		t.Fatal("a batch went out sealed in clear mode")
	}
}

// A batch on the topic is taken from a member of the table in force, not
// of the table the network started on.
func TestSwapTopicMembers(t *testing.T) {
	const topic = "tm_site_members"
	w := &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 920}
	net := objfmt.TopicID(topic)
	a, b := w.gateway(0x7c, topic), w.gateway(0x7d, topic)
	table := func(with ...*gw) *grants.Table {
		tab := &grants.Table{Network: net, Sequence: 1, Issued: 1, Expiry: 1 << 40}
		for _, g := range with {
			site := map[*gw]string{a: "a", b: "b"}[g]
			tab.Grants = append(tab.Grants, grantOf(net, g, "2001:db8:"+site+"::/48"))
			tab.Routes = append(tab.Routes, routeOf(net, g, site, "2001:db8:"+site+"::/64"))
		}
		return tab
	}
	out := newCapture(t)
	w.start(a, table(a, b), true, out.ln.Addr().String())
	// b starts on a table that does not name a.
	w.start(b, table(b), true)
	batch := func(k int) []byte {
		t.Helper()
		a.n.Out(udp("2001:db8:a::10", "ff15::97", uint16(k), 10))
		wait(t, "a's batch", func() bool { return len(out.records(t)) == k })
		return out.records(t)[k-1]
	}
	ctx := context.Background()
	b.n.Delivery(ctx, batch(1))
	if got := b.n.Counters.InDelivered.Load(); got != 0 {
		t.Fatalf("%d packets taken from a gateway the table does not name", got)
	}
	// The same batch again, under a table that names a: it was refused
	// before anything of it was checked, so it is new here.
	first := out.records(t)[0]
	b.n.Swap(tableFor(t, b, table(a, b)))
	b.n.Delivery(ctx, first)
	if got := b.n.Counters.InDelivered.Load(); got != 1 {
		t.Fatalf("%d packets taken from a member of the table swapped in, want 1: %v", got, b.n.Snapshot())
	}
	b.n.Swap(tableFor(t, b, table(b)))
	b.n.Delivery(ctx, batch(2))
	if got, refused := b.n.Counters.InDelivered.Load(), b.n.Snapshot()["topic_refused_not_allowed"]; got != 1 || refused != 2 {
		t.Fatalf("%d packets delivered and %d batches refused, want 1 and 2: a batch was taken from a gateway the table no longer names", got, refused)
	}
}

// A gateway whose link ended because the table no longer named it gets no
// new link, and costs no stamp, for Retry after, however often the table
// names it again in that time.
func TestSwapHoldDown(t *testing.T) {
	const topic = "tm_site_hold"
	const retry = 3 * time.Second
	w := &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 910, retry: retry}
	net := objfmt.TopicID(topic)
	a, b := w.gateway(0x7e, topic), w.gateway(0x7f, topic)
	table := func(with ...*gw) *grants.Table {
		tab := &grants.Table{Network: net, Sequence: 1, Issued: 1, Expiry: 1 << 40}
		for _, g := range with {
			site := map[*gw]string{a: "a", b: "b"}[g]
			tab.Grants = append(tab.Grants, grantOf(net, g, "2001:db8:"+site+"::/48"))
			tab.Routes = append(tab.Routes, routeOf(net, g, site, "2001:db8:"+site+"::/64"))
		}
		return tab
	}
	both := table(a, b)
	w.start(a, both, false)
	w.start(b, both, false)
	linked(t, a, b)
	swap := func(with bool) {
		ta, tb := table(a), table(b)
		if with {
			ta, tb = both, both
		}
		a.n.Swap(tableFor(t, a, ta))
		b.n.Swap(tableFor(t, b, tb))
	}
	ended := time.Now()
	swap(false)
	swap(true)
	if a.n.view.Load().peers[b.id] != nil || b.n.view.Load().peers[a.id] != nil {
		t.Fatal("a link that had just ended was made again at once")
	}
	spent := a.st.used() + b.st.used()
	// The route goes and comes back again and again.
	for range 3 {
		swap(false)
		swap(true)
	}
	if a.n.view.Load().peers[b.id] != nil || a.n.Counters.LinksAdded.Load() != 0 || a.n.Counters.LinksHeld.Load() != 4 || a.n.Counters.LinksRemoved.Load() != 1 {
		t.Fatalf("a: %d links added, %d held, %d removed", a.n.Counters.LinksAdded.Load(), a.n.Counters.LinksHeld.Load(), a.n.Counters.LinksRemoved.Load())
	}
	// Named and without a link: nothing for it is sent in the clear.
	a.n.Out(udp("2001:db8:a::10", "2001:db8:b::10", 1, 100))
	if a.n.Counters.OutNoPath.Load() != 1 {
		t.Fatalf("a packet for the gateway whose link waits: %v", a.n.Snapshot())
	}
	time.Sleep(retry / 2)
	if got := a.st.used() + b.st.used(); got != spent {
		t.Fatalf("%d stamps spent while the link waited", got-spent)
	}
	wait(t, "the link to be made again", func() bool {
		pa, pb := a.n.view.Load().peers[b.id], b.n.view.Load().peers[a.id]
		return pa != nil && pb != nil && pa.up() && pb.up()
	})
	if d := time.Since(ended); d < retry {
		t.Fatalf("the link was made again %s after it ended, sooner than %s", d, retry)
	}
	if a.n.Counters.LinksAdded.Load() != 1 || a.n.Counters.TableSwaps.Load() != 8 {
		t.Fatalf("a: %d links added, %d swaps", a.n.Counters.LinksAdded.Load(), a.n.Counters.TableSwaps.Load())
	}
	a.n.Out(udp("2001:db8:a::10", "2001:db8:b::10", 1, 100))
	wait(t, "a packet over the new link", func() bool { return b.n.Counters.InDelivered.Load() == 1 })
}

// A gateway that stays in the table with fewer routes is not sent the
// packets that were queued for a route it no longer holds.
func TestSwapDropsQueuedForEndedRoute(t *testing.T) {
	const topic = "tm_site_shrink"
	w := &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 905}
	net := objfmt.TopicID(topic)
	a, b := w.gateway(0x4a, topic), w.gateway(0x4b, topic)
	table := func(more bool) *grants.Table {
		rb := routeOf(net, b, "b", "2001:db8:b::/64")
		if more {
			rb.Prefixes = append(rb.Prefixes, grants.Prefix{Prefix: netip.MustParsePrefix("2001:db8:b:1::/64")})
		}
		return &grants.Table{Network: net, Sequence: 1, Issued: 1, Expiry: 1 << 40,
			Grants: []grants.Grant{grantOf(net, a, "2001:db8:a::/48"), grantOf(net, b, "2001:db8:b::/48")},
			Routes: []grants.Route{routeOf(net, a, "a", "2001:db8:a::/64"), rb}}
	}
	w.start(a, table(true), false)
	w.start(b, table(true), false)
	linked(t, a, b)
	pb := a.n.view.Load().peers[b.id]
	const burst = 400
	sent := uint64(0)
	// A burst for the second prefix is queued, and the table that ends
	// that prefix is swapped in before the link has sent it all. On a host
	// that is slow to get here the burst may have left already: again then.
	for round := 0; round < 5 && a.n.Counters.OutRouteEnded.Load() == 0; round++ {
		a.n.Swap(tableFor(t, a, table(true)))
		for i := range burst {
			pb.q <- udp("2001:db8:a::10", "2001:db8:b:1::10", uint16(i), 100)
		}
		a.n.Swap(tableFor(t, a, table(false)))
		sent += burst
		wait(t, "the burst to be sent or dropped", func() bool {
			return a.n.Counters.OutRouteEnded.Load()+a.n.Counters.OutUnicast.Load() == sent
		})
	}
	if a.n.Counters.OutRouteEnded.Load() == 0 {
		t.Fatalf("every queued packet went to a gateway that no longer routes it: %v", a.n.Snapshot())
	}
	if a.n.view.Load().peers[b.id] != pb {
		t.Fatal("the link was made again")
	}
	// What the gateway still routes is sent.
	wait(t, "what was sent to arrive", func() bool { return b.n.Counters.InDelivered.Load() == a.n.Counters.OutUnicast.Load() })
	before := b.n.Counters.InDelivered.Load()
	a.n.Out(udp("2001:db8:a::10", "2001:db8:b::10", 1, 100))
	wait(t, "a packet for the route that stayed", func() bool { return b.n.Counters.InDelivered.Load() == before+1 })
}

// TestRunRechecksSheets: a network that runs drops a sheet of the topic
// whose block has left the chain.
func TestRunRechecksSheets(t *testing.T) {
	was := recheckEvery
	t.Cleanup(func() { recheckEvery = was })
	recheckEvery = 5 * time.Millisecond
	const topic = "tm_site_recheck"
	w := &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 940}
	net := objfmt.TopicID(topic)
	a := w.gateway(0x7e, topic)
	a.n = w.network(a, &grants.Table{Network: net, Sequence: 1, Issued: 1, Expiry: 1 << 40,
		Grants: []grants.Grant{grantOf(net, a, "2001:db8:a::/48")}, Routes: []grants.Route{routeOf(net, a, "a", "2001:db8:a::/64")}}, true)
	proof, err := a.st.sheet.AtomicBEEF(false)
	if err != nil {
		t.Fatal(err)
	}
	id, rf := a.n.chk.AddSheet(context.Background(), proof)
	if rf != nil {
		t.Fatal(rf)
	}
	w.tr.Roots[a.st.sheet.MerklePath.BlockHeight] = strings.Repeat("ee", 32) // before it runs
	w.run(a)
	wait(t, "the sheet to be dropped", func() bool { return !a.n.chk.Holds(id) && a.n.chk.Counters.Reorged.Load() == 1 })
}
