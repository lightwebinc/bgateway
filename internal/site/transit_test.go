package site

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/grants"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/stamp"
	"github.com/lightwebinc/bgateway/internal/transit"
)

const transitTopic = "tm_site_transit"

// station runs a transit station on g's link listener, with a and b its
// neighbors that open the hop links to it.
func (w *world) station(g *gw, reach map[[33]byte][][33]byte, ns ...*gw) *transit.Station {
	return w.tapped(g, reach, nil, ns...)
}

func (w *world) tapped(g *gw, reach map[[33]byte][][33]byte, tap func(record.Hop), ns ...*gw) *transit.Station {
	w.t.Helper()
	id := objfmt.TopicID(transitTopic)
	var sn []transit.StationNeighbor
	for _, n := range ns {
		sn = append(sn, transit.StationNeighbor{Neighbor: transit.Neighbor{Key: n.id, Network: id}, Reach: reach[n.id]})
	}
	originSeen := &memSeen{m: map[postage.Outpoint][32]byte{}}
	s, err := transit.NewStation(transit.StationConfig{
		Links: transit.Config{Wallet: g.w, Originator: orig, Identity: g.id, Verifier: w.verifier(g), Stamps: g.st, Retry: time.Second},
		Origin: &postage.Verifier{Headers: w.tr, MaxBytes: stamp.MaxProof,
			Policy: postage.Policy{MinValue: 1, MaxAge: 144, MinConf: 1, Seen: originSeen}},
		Neighbors: sn, Tap: tap})
	if err != nil {
		w.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go s.Run(ctx, g.ll)
	w.t.Cleanup(func() { cancel(); s.Close() })
	return s
}

// viaRoutes is a network of a and b reached only through the station t.
func viaRoutes(a, b, t *gw, topic string) *grants.Table {
	id := objfmt.TopicID(topic)
	tab := &grants.Table{Network: id, Sequence: 1, Issued: 1, Expiry: 1 << 40,
		Grants: []grants.Grant{grantOf(id, a, "2001:db8:a::/48"), grantOf(id, b, "2001:db8:b::/48")},
		Routes: []grants.Route{routeOf(id, a, "a", "2001:db8:a::/64"), routeOf(id, b, "b", "2001:db8:b::/64")}}
	for i := range tab.Routes {
		tab.Routes[i].Locators = []grants.Locator{{Addr: t.locator(), Priority: 1, Weight: 1, Transport: grants.TransportLink, Via: t.id}}
	}
	return tab
}

func transitWorld(t *testing.T, seed byte) (w *world, a, b, st *gw, tab *grants.Table) {
	t.Helper()
	w = &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 900}
	a, b, st = w.gateway(seed+1, "tm_site_e2e"), w.gateway(seed+2, "tm_site_e2e"), w.gateway(seed+3, transitTopic)
	return w, a, b, st, viaRoutes(a, b, st, "tm_site_e2e")
}

func (w *world) startVia(g *gw, tab *grants.Table, st *gw, limit uint8) {
	w.t.Helper()
	g.n = w.network(g, tab, false)
	g.n.cfg.Transit = []TransitStation{{Key: st.id, Network: objfmt.TopicID(transitTopic)}}
	g.n.cfg.HopLimit = limit
	if err := g.n.newHops(); err != nil {
		w.t.Fatal(err)
	}
	w.run(g)
}

// A reaches B through the station only: packets cross, sealed end to end,
// and the station forwards hop carriers whose objects it cannot open.
func TestTransitCarries(t *testing.T) {
	w, a, b, st, tab := transitWorld(t, 0x80)
	marker := bytes.Repeat([]byte{0x5a}, 32)
	var mu sync.Mutex
	var seen, clear int
	s := w.tapped(st, nil, func(h record.Hop) {
		mu.Lock()
		defer mu.Unlock()
		seen++
		if bytes.Contains(h.Object, marker) {
			clear++
		}
	}, a, b)
	w.startVia(a, tab, st, 0)
	w.startVia(b, tab, st, 0)
	wait(t, "the hop links", func() bool { return s.Up(a.id) && s.Up(b.id) })
	linked(t, a, b)
	payload := bytes.Repeat([]byte{0x5a}, 200)
	pkt := udp("2001:db8:a::1", "2001:db8:b::10", 1000, len(payload))
	copy(pkt[len(pkt)-len(payload):], payload)
	a.dev.in <- pkt
	got := one(t, "the packet at b", b.dev)
	if !bytes.Equal(got, pkt) {
		t.Fatal("the packet changed on the way")
	}
	mu.Lock()
	if seen == 0 || clear != 0 {
		t.Fatalf("the station read %d hop carriers, %d with the packet in the clear", seen, clear)
	}
	mu.Unlock()
	c := s.Snapshot()
	if c["transit_forwarded"] == 0 || c["transit_refused_origin"] != 0 || c["transit_refused_hops"] != 0 {
		t.Fatalf("the station's counters: %v", c)
	}
	if a.n.Counters.TransitStreams.Load()+b.n.Counters.TransitStreams.Load() == 0 {
		t.Fatal("no stream through transit")
	}
	for _, g := range []*gw{a, b} {
		if g.n.Counters.TransitOrigin.Load() != 0 || g.n.Counters.TransitLoop.Load() != 0 {
			t.Fatalf("refusals at a gateway: %v", g.n.Snapshot())
		}
	}
}

// A hop limit of 1 lets a frame cross the first link only: the station
// refuses every one and nothing reaches b.
func TestTransitHopLimit(t *testing.T) {
	w, a, b, st, tab := transitWorld(t, 0x90)
	s := w.station(st, nil, a, b)
	w.startVia(a, tab, st, 1)
	w.startVia(b, tab, st, 1)
	wait(t, "the hop links", func() bool { return s.Up(a.id) && s.Up(b.id) })
	wait(t, "a refusal", func() bool { return s.Counters.RefusedHops.Load() > 0 })
	if s.Counters.Forwarded.Load() != 0 {
		t.Fatal("the station forwarded past the hop limit")
	}
	for _, p := range a.n.view.Load().peers {
		if p.up() {
			t.Fatal("the link opened past the hop limit")
		}
	}
}

// A neighbor that sends a carrier of its own as another gateway's is
// refused at the station, and the same body at the destination is refused
// there: each checks that the carrier's publisher is the origin.
func TestTransitForgedOrigin(t *testing.T) {
	w, a, b, st, tab := transitWorld(t, 0xb0)
	s := w.station(st, nil, a, b)
	w.startVia(a, tab, st, 0)
	w.startVia(b, tab, st, 0)
	wait(t, "the hop links", func() bool { return a.n.hops.Up(st.id) && s.Up(b.id) })
	other := w.gateway(0xbf, "tm_site_e2e")
	_, car := a.frames(t, offer(a, b.id, time.Now()))
	forged := hopBody(t, &record.Hop{Limit: 4, Origin: other.id, Destination: b.id, Previous: other.id, Stream: 7, Kind: record.HopCarrier, Object: car})
	if err := a.n.hops.Send(context.Background(), st.id, forged); err != nil {
		t.Fatal(err)
	}
	wait(t, "the station's refusal", func() bool { return s.Counters.RefusedOrigin.Load() == 1 })
	b.n.hopIn(st.id, forged)
	if b.n.Counters.TransitOrigin.Load() != 1 {
		t.Fatalf("the destination took a forged origin: %v", b.n.Snapshot())
	}
	if s.Counters.Forwarded.Load() != 0 {
		t.Fatal("the station forwarded a forged origin")
	}
}

// A frame the station would send back where it came from is refused as a
// loop, and one a gateway sent or passed on is refused when it comes back.
func TestTransitLoop(t *testing.T) {
	w, a, b, st, tab := transitWorld(t, 0xc0)
	// The station reaches b "through" a: b's frames would go back to a.
	s := w.station(st, map[[33]byte][][33]byte{a.id: {b.id}}, a)
	w.startVia(a, tab, st, 0)
	wait(t, "the hop link", func() bool { return a.n.hops.Up(st.id) })
	sheet, car := a.frames(t, offer(a, b.id, time.Now()))
	first := hopBody(t, &record.Hop{Limit: 4, Origin: a.id, Destination: b.id, Previous: a.id, Stream: 9, Kind: record.HopSheet, Object: sheet})
	if err := a.n.hops.Send(context.Background(), st.id, first); err != nil {
		t.Fatal(err)
	}
	body := hopBody(t, &record.Hop{Limit: 4, Origin: a.id, Destination: b.id, Previous: a.id, Stream: 9, Kind: record.HopCarrier, Object: car})
	if err := a.n.hops.Send(context.Background(), st.id, body); err != nil {
		t.Fatal(err)
	}
	wait(t, "the station's refusal", func() bool { return s.Counters.RefusedLoop.Load() >= 1 })
	t.Logf("station: %v", s.Snapshot())
	if s.Counters.Forwarded.Load() != 0 {
		t.Fatal("the station forwarded a loop")
	}
	back := hopBody(t, &record.Hop{Limit: 3, Origin: b.id, Destination: a.id, Previous: a.id, Stream: 9, Kind: record.HopCarrier, Object: car})
	a.n.hopIn(st.id, back)
	if a.n.Counters.TransitLoop.Load() != 1 {
		t.Fatalf("a gateway took back a frame it passed on: %v", a.n.Snapshot())
	}
}

func hopBody(t *testing.T, h *record.Hop) []byte {
	t.Helper()
	b, err := h.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	return b
}
