package site

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/fwd"
	"github.com/lightwebinc/bgateway/internal/grants"
)

// A table is swapped in whole while the network runs. The link to a
// gateway both tables name is not touched: the same link, the same stream,
// the same keys, counters that go on, and no packet of a stream that
// crosses it is lost. A gateway only the new table names gets a link; one
// only the old table named loses its link and its routes.
func TestSwap(t *testing.T) {
	const topic = "tm_site_swap"
	w := &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 940}
	a, b, c, d := w.gateway(0x51, topic), w.gateway(0x52, topic), w.gateway(0x53, topic), w.gateway(0x54, topic)
	net := objfmt.TopicID(topic)
	table := func(with ...*gw) *grants.Table {
		tab := &grants.Table{Network: net, Sequence: 1, Issued: 1, Expiry: 1 << 40}
		for _, g := range with {
			site := map[*gw]string{a: "a", b: "b", c: "c", d: "d"}[g]
			tab.Grants = append(tab.Grants, grantOf(net, g, "2001:db8:"+site+"::/48"))
			tab.Routes = append(tab.Routes, routeOf(net, g, site, "2001:db8:"+site+"::/64"))
		}
		return tab
	}
	// c and d share the test's second address, so each is given its own.
	first, second := table(a, b, d), table(a, b, c)
	for _, g := range []*gw{a, b} {
		w.start(g, first, false)
	}
	startAt := func(g *gw, tab *grants.Table, addr string) {
		t.Helper()
		ft, err := fwd.New(tab, g.id, 7, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		n := w.network(a, first, false) // a throwaway, for its configuration
		cfg := n.cfg
		n.Close()
		cfg.Wallet, cfg.Identity, cfg.Table, cfg.Stamps, cfg.Device = g.w, g.id, ft, g.st, g.dev
		cfg.Verifier = w.verifier(g)
		cfg.Address, cfg.LinkListener, cfg.DeliverListener = mustAddr(addr), g.ll, g.dl
		if g.n, err = New(cfg); err != nil {
			t.Fatal(err)
		}
		w.run(g)
	}
	startAt(d, first, "2001:db8:d::2")
	linked(t, a, b, d)

	pb := a.n.view.Load().peers[b.id]
	session, link := pb.cur.Load(), pb.g
	if session == nil || a.n.view.Load().peers[d.id] == nil {
		t.Fatal("no link with b, or none with d, before the swap")
	}
	streams, offers := a.n.Counters.LinkStreams.Load(), pb.g.Counters.Offers.Load()
	before := a.n.Snapshot()

	// A steady stream from a to b, across the swaps: one batch at a time
	// (a batch costs the test's sheet a stamp), each sent when the one
	// before it has arrived, so the stream goes as fast as the link does
	// and a packet that is lost stops it.
	var sent atomic.Uint64
	var lost atomic.Bool
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			for range DefaultBatch {
				a.n.Out(udp("2001:db8:a::10", "2001:db8:b::10", uint16(2000+i%16), 100))
				sent.Add(1)
			}
			for end := time.Now().Add(20 * time.Second); b.n.Counters.InDelivered.Load() < sent.Load(); time.Sleep(time.Millisecond) {
				if time.Now().After(end) {
					lost.Store(true)
					return
				}
			}
		}
	}()
	wait(t, "the stream to cross", func() bool { return b.n.Counters.InDelivered.Load() >= 5*DefaultBatch })

	newTable := func(g *gw) *fwd.Table {
		ft, err := fwd.New(second, g.id, 7, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		return ft
	}
	startAt(c, second, "2001:db8:c::2")
	a.n.Swap(newTable(a))
	b.n.Swap(newTable(b))
	wait(t, "the links with the new gateway", func() bool {
		va, vb := a.n.view.Load(), b.n.view.Load()
		return va.peers[c.id] != nil && va.peers[c.id].up() && vb.peers[c.id] != nil && vb.peers[c.id].up()
	})
	// Swapped again with nothing changed, as a record issued again does.
	a.n.Swap(newTable(a))
	crossed := sent.Load()
	wait(t, "the stream to cross after the swaps", func() bool { return lost.Load() || sent.Load() >= crossed+10*DefaultBatch })
	close(stop)
	<-done
	// The sender counts a batch once its send has returned, which may be
	// after b delivered it.
	wait(t, "a to count its last batch", func() bool { return a.n.Counters.OutUnicast.Load() >= sent.Load() })
	if got, want := b.n.Counters.InDelivered.Load(), sent.Load(); lost.Load() || got != want || a.n.Counters.OutUnicast.Load() != want {
		t.Fatalf("the stream lost packets across the swap: sent %d, sealed %d, delivered %d\na: %v\nb: %v",
			want, a.n.Counters.OutUnicast.Load(), got, a.n.Snapshot(), b.n.Snapshot())
	}

	// The link with b is the one it was.
	va := a.n.view.Load()
	switch {
	case va.peers[b.id] != pb || pb.g != link:
		t.Fatal("the link with b was made again")
	case pb.cur.Load() != session:
		t.Fatal("the link with b changed streams")
	case pb.g.Counters.Offers.Load() != offers:
		t.Fatalf("the link with b took new offers: %d, was %d", pb.g.Counters.Offers.Load(), offers)
	case pb.gone.Load() || !pb.up():
		t.Fatal("the link with b is not up")
	case a.n.Counters.LinkStreams.Load() != streams+1:
		t.Fatalf("a served %d streams, want one more than %d: the new gateway's only", a.n.Counters.LinkStreams.Load(), streams)
	case a.n.Counters.TableSwaps.Load() != 2 || a.n.Counters.LinksAdded.Load() != 1 || a.n.Counters.LinksRemoved.Load() != 1:
		t.Fatalf("a: %d swaps, %d links added, %d removed", a.n.Counters.TableSwaps.Load(), a.n.Counters.LinksAdded.Load(), a.n.Counters.LinksRemoved.Load())
	}

	// The new gateway is reached.
	a.n.Out(udp("2001:db8:a::10", "2001:db8:c::10", 1, 100))
	wait(t, "a packet at the new gateway", func() bool { return c.n.Counters.InDelivered.Load() == 1 })

	// The gateway the new table does not name: no link, no route, and what
	// it sends is not taken.
	if va.peers[d.id] != nil {
		t.Fatal("a still holds a link with d")
	}
	wait(t, "d to lose its link with a", func() bool { return !d.n.view.Load().peers[a.id].up() })
	a.n.Out(udp("2001:db8:a::10", "2001:db8:d::10", 1, 100))
	if a.n.Counters.OutNoRoute.Load() != 1 || d.n.Counters.InDelivered.Load() != 0 {
		t.Fatalf("a packet for the gateway that left: %d with no route, %d delivered", a.n.Counters.OutNoRoute.Load(), d.n.Counters.InDelivered.Load())
	}
	// A sum over links never falls when a link ends.
	wait(t, "the ended link's counters to be kept", func() bool {
		a.n.statMu.Lock()
		defer a.n.statMu.Unlock()
		return len(a.n.leaving) == 0
	})
	after := a.n.Snapshot()
	for _, k := range []string{"link_offers", "link_forwarded", "link_packets"} {
		if after[k] < before[k] {
			t.Fatalf("%s fell from %d to %d when a link ended", k, before[k], after[k])
		}
	}
	if after["links"] != 2 || after["links_up"] != 2 {
		t.Fatalf("a has %d links, %d up, want 2 and 2", after["links"], after["links_up"])
	}
}
