package site

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	bcarrier "github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/flowtap"
	"github.com/lightwebinc/bgateway/internal/fwd"
	"github.com/lightwebinc/bgateway/internal/grants"
	"github.com/lightwebinc/bgateway/internal/link"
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
	g.n.cfg.Meter = w.meters[g]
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
	// Every gateway is made before anything runs: making one adds a root
	// to the headers the others read.
	other := w.gateway(0xbf, "tm_site_e2e")
	s := w.station(st, nil, a, b)
	w.startVia(a, tab, st, 0)
	w.startVia(b, tab, st, 0)
	wait(t, "the hop links", func() bool { return a.n.hops.Up(st.id) && s.Up(b.id) })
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

// stationOf runs a station on g's link listener with the neighbors given.
func (w *world) stationOf(g *gw, ns ...transit.StationNeighbor) *transit.Station {
	w.t.Helper()
	return w.runStation(g, nil, ns...)
}

func (w *world) runStation(g *gw, meter *flowtap.Tap, ns ...transit.StationNeighbor) *transit.Station {
	w.t.Helper()
	s, err := transit.NewStation(transit.StationConfig{
		Links: transit.Config{Wallet: g.w, Originator: orig, Identity: g.id, Verifier: w.verifier(g), Stamps: g.st, Retry: time.Second},
		Origin: &postage.Verifier{Headers: w.tr, MaxBytes: stamp.MaxProof,
			Policy: postage.Policy{MinValue: 1, MaxAge: 144, MinConf: 1, Seen: &memSeen{m: map[postage.Outpoint][32]byte{}}}},
		Neighbors: ns, Meter: meter})
	if err != nil {
		w.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go s.Run(ctx, g.ll)
	w.t.Cleanup(func() { cancel(); s.Close() })
	return s
}

// neighbor is g as a station's neighbor that opens the hop link itself.
func neighbor(g *gw, reach ...*gw) transit.StationNeighbor {
	n := transit.StationNeighbor{Neighbor: transit.Neighbor{Key: g.id, Network: objfmt.TopicID(transitTopic)}}
	for _, r := range reach {
		n.Reach = append(n.Reach, r.id)
	}
	return n
}

// dialed is the station st as a neighbor another station opens the hop
// link to.
func dialed(st *gw, reach ...*gw) transit.StationNeighbor {
	n := neighbor(st, reach...)
	n.Locators = []fwd.Locator{{Addr: st.locator(), Priority: 1, Weight: 1}}
	return n
}

// raw is an end with hop links of its own and no network: it sends what a
// test makes and keeps what it is sent.
type raw struct {
	g   *gw
	ls  *transit.Links
	mu  sync.Mutex
	got []record.Hop
}

func (w *world) raw(g *gw, stations ...*gw) *raw {
	w.t.Helper()
	r := &raw{g: g}
	ls, err := transit.New(transit.Config{Wallet: g.w, Originator: orig, Identity: g.id, Verifier: w.verifier(g), Stamps: g.st, Retry: time.Second,
		Hop: func(_ [33]byte, body []byte) {
			h, err := record.ParseHop(body)
			if err != nil {
				return
			}
			h.Object = bytes.Clone(h.Object)
			r.mu.Lock()
			r.got = append(r.got, h)
			r.mu.Unlock()
		}})
	if err != nil {
		w.t.Fatal(err)
	}
	var ns []transit.Neighbor
	for _, st := range stations {
		ns = append(ns, transit.Neighbor{Key: st.id, Network: objfmt.TopicID(transitTopic), Locators: []fwd.Locator{{Addr: st.locator(), Priority: 1, Weight: 1}}})
	}
	if err := ls.Set(ns); err != nil {
		w.t.Fatal(err)
	}
	r.ls = ls
	ctx, cancel := context.WithCancel(context.Background())
	go ls.Run(ctx, nil)
	w.t.Cleanup(func() { cancel(); ls.Close() })
	return r
}

func (r *raw) send(t *testing.T, to *gw, h record.Hop) {
	t.Helper()
	if err := r.ls.Send(context.Background(), to.id, hopBody(t, &h)); err != nil {
		t.Fatal(err)
	}
}

func (r *raw) took() []record.Hop {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]record.Hop(nil), r.got...)
}

// mint is a carrier of signer's wallet, naming pub as its publisher, on
// the stamp st: what a link mints when signer and pub are one.
func mint(t *testing.T, signer *gw, pub [33]byte, st link.Stamp, r *record.Batch) []byte {
	t.Helper()
	r.Publisher, r.SheetKey = pub, st.Key
	r.Created = uint64(time.Now().UnixMicro()) //nolint:gosec // a test time
	payload, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	c, err := bcarrier.Mint(context.Background(), signer.w, orig, stamp.Params(st.Key), payload, st.Sheet, st.Vout)
	if err != nil {
		t.Fatal(err)
	}
	return c.Bytes()
}

func nextStamp(t *testing.T, g *gw) (link.Stamp, []byte) {
	t.Helper()
	st, err := g.st.Next(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	sheet, err := st.Sheet.AtomicBEEF(false)
	if err != nil {
		t.Fatal(err)
	}
	return st, sheet
}

// The station checks the origin's carrier in full on a sheet shown as the
// origin's: a carrier signed by another key, one on another key's stamp, a
// duplicate and a second carrier on one stamp are refused; a sheet goes on
// only just before the first carrier on it that verifies, never alone; the
// frames that go on are the station's own, one hop limit lower.
func TestStationChecksOrigin(t *testing.T) {
	w := &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 900}
	a, b, x, st := w.gateway(0xd1, "tm_site_e2e"), w.gateway(0xd2, "tm_site_e2e"), w.gateway(0xd3, "tm_site_e2e"), w.gateway(0xd4, transitTopic)
	// y's sheet is in a block the headers do not hold.
	y := w.gateway(0xd5, "tm_site_e2e")
	delete(w.tr.Roots, w.height)
	s := w.stationOf(st, neighbor(a), neighbor(b))
	ra, rb := w.raw(a, st), w.raw(b, st)
	wait(t, "the hop links", func() bool { return s.Up(a.id) && s.Up(b.id) })
	hop := func(stream uint64, kind uint8, obj []byte) record.Hop {
		return record.Hop{Limit: 4, Origin: a.id, Destination: b.id, Previous: a.id, Stream: stream, Kind: kind, Object: obj}
	}
	stA, sheetA := nextStamp(t, a)
	stX, sheetX := nextStamp(t, x)
	_, sheetY := nextStamp(t, y)
	ra.send(t, st, hop(1, record.HopSheet, sheetY))
	wait(t, "a sheet not in the headers refused", func() bool { return s.Counters.RefusedOrigin.Load() == 1 })
	if s.Counters.Sheets.Load() != 0 {
		t.Fatal("a sheet not in the headers was held")
	}
	// A sheet alone goes nowhere.
	ra.send(t, st, hop(1, record.HopSheet, sheetA))
	ra.send(t, st, hop(1, record.HopSheet, sheetX)) // x's, shown as a's
	wait(t, "the sheets held", func() bool { return s.Counters.Sheets.Load() == 2 })
	time.Sleep(200 * time.Millisecond)
	if len(rb.took()) != 0 {
		t.Fatal("a sheet went on alone")
	}
	refused := func(what string, c interface{ Load() uint64 }, want uint64) {
		t.Helper()
		wait(t, what, func() bool { return c.Load() == want })
	}
	// Signed by x on x's own stamp, naming a, with x's sheet shown as a's:
	// everything a station can see says a, but for the signature and the
	// stamp's key.
	ra.send(t, st, hop(1, record.HopCarrier, mint(t, x, a.id, stX, offer(a, b.id, time.Now()))))
	refused("a carrier signed by another key, on its stamp", &s.Counters.RefusedOrigin, 2)
	// Bytes of a good carrier of a's changed in its signed part.
	bent := mint(t, a, a.id, stA, offer(a, b.id, time.Now()))
	for i := len(bent) - 40; i < len(bent); i++ {
		bent[i] ^= 0x01
	}
	ra.send(t, st, hop(1, record.HopCarrier, bent))
	refused("a carrier whose signature does not verify", &s.Counters.RefusedOrigin, 3)
	if s.Counters.Forwarded.Load() != 0 || len(rb.took()) != 0 {
		t.Fatal("the station forwarded a carrier that does not verify")
	}
	// The good one: the sheet, then the carrier.
	stA, _ = nextStamp(t, a)
	good := mint(t, a, a.id, stA, offer(a, b.id, time.Now()))
	ra.send(t, st, hop(1, record.HopCarrier, good))
	wait(t, "the sheet and the carrier at b", func() bool { return len(rb.took()) == 2 })
	got := rb.took()
	if got[0].Kind != record.HopSheet || !bytes.Equal(got[0].Object, sheetA) || got[1].Kind != record.HopCarrier || !bytes.Equal(got[1].Object, good) {
		t.Fatalf("b took %+v", got)
	}
	for _, h := range got {
		if h.Limit != 3 || h.Previous != a.id || h.Origin != a.id || h.Stream != 1 {
			t.Fatalf("a frame sent on: limit %d, previous %x, stream %d", h.Limit, h.Previous[:4], h.Stream)
		}
	}
	// Again: a duplicate. Another carrier on that stamp: a double use.
	ra.send(t, st, hop(1, record.HopCarrier, good))
	refused("a duplicate", &s.Counters.RefusedDuplicate, 1)
	ra.send(t, st, hop(1, record.HopCarrier, mint(t, a, a.id, stA, offer(a, b.id, time.Now().Add(time.Second)))))
	refused("a double use", &s.Counters.RefusedDoubleUse, 1)
	if len(rb.took()) != 2 {
		t.Fatalf("b took %d frames", len(rb.took()))
	}
	// The next good carrier on that sheet goes alone: the stream had it.
	stA, _ = nextStamp(t, a)
	ra.send(t, st, hop(1, record.HopCarrier, mint(t, a, a.id, stA, offer(a, b.id, time.Now()))))
	wait(t, "the next carrier at b", func() bool { return len(rb.took()) >= 3 })
	time.Sleep(100 * time.Millisecond)
	if got := rb.took(); len(got) != 3 || got[2].Kind != record.HopCarrier {
		t.Fatalf("b took %d frames after the next carrier", len(got))
	}
	// A carrier of the origin's own hop link that names a station before
	// it; one for the station itself; one naming the station before.
	bad := hop(2, record.HopCarrier, good)
	bad.Previous = x.id
	ra.send(t, st, bad)
	refused("an origin naming a station before it", &s.Counters.RefusedMalformed, 1)
	self := hop(2, record.HopCarrier, good)
	self.Destination = st.id
	ra.send(t, st, self)
	refused("a frame for the station", &s.Counters.RefusedLoop, 1)
	if s.Counters.Forwarded.Load() != 3 {
		t.Fatalf("forwarded %d", s.Counters.Forwarded.Load())
	}
}

// Two stations in a row: each sends on a hop carrier of its own, the hop
// limit one lower each time, naming the one it came from; a station whose
// way on leads back to the one it came from refuses it as a loop.
func TestStationPath(t *testing.T) {
	w := &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 900}
	a, b, t1, t2 := w.gateway(0xe1, "tm_site_e2e"), w.gateway(0xe2, "tm_site_e2e"), w.gateway(0xe3, transitTopic), w.gateway(0xe4, transitTopic)
	t3, t4 := w.gateway(0xe5, transitTopic), w.gateway(0xe6, transitTopic)
	// a - t1 - t2 - b.
	s2 := w.stationOf(t2, neighbor(t1), neighbor(b))
	s1 := w.stationOf(t1, neighbor(a), dialed(t2, b))
	ra, rb := w.raw(a, t1), w.raw(b, t2)
	// t4, a station played by the test, is t3's neighbor, and t3 reaches b
	// through it.
	s3 := w.stationOf(t3, neighbor(t4, b))
	r4 := w.raw(t4, t3)
	wait(t, "the hop links", func() bool { return s1.Up(a.id) && s1.Up(t2.id) && s2.Up(b.id) && s3.Up(t4.id) })
	stA, sheet := nextStamp(t, a)
	car := mint(t, a, a.id, stA, offer(a, b.id, time.Now()))
	for _, k := range []uint8{record.HopSheet, record.HopCarrier} {
		obj := sheet
		if k == record.HopCarrier {
			obj = car
		}
		ra.send(t, t1, record.Hop{Limit: 4, Origin: a.id, Destination: b.id, Previous: a.id, Stream: 1, Kind: k, Object: obj})
	}
	wait(t, "both frames at b", func() bool { return len(rb.took()) == 2 })
	for _, h := range rb.took() {
		if h.Limit != 2 || h.Previous != t1.id {
			t.Fatalf("at b: limit %d, previous %x; want 2 and t1's", h.Limit, h.Previous[:4])
		}
	}
	// Limit 2 from a crosses t1 and is refused at t2.
	stB, sheetB := nextStamp(t, a)
	car2 := mint(t, a, a.id, stB, offer(a, b.id, time.Now()))
	ra.send(t, t1, record.Hop{Limit: 2, Origin: a.id, Destination: b.id, Previous: a.id, Stream: 2, Kind: record.HopSheet, Object: sheetB})
	ra.send(t, t1, record.Hop{Limit: 2, Origin: a.id, Destination: b.id, Previous: a.id, Stream: 2, Kind: record.HopCarrier, Object: car2})
	wait(t, "t2's refusal", func() bool { return s2.Counters.RefusedHops.Load() == 2 })
	// From t4, as passed on by it, for b: t3's way on is back to t4.
	r4.send(t, t3, record.Hop{Limit: 3, Origin: a.id, Destination: b.id, Previous: a.id, Stream: 3, Kind: record.HopCarrier, Object: car})
	wait(t, "t3's refusal", func() bool { return s3.Counters.RefusedLoop.Load() == 1 })
	if s3.Counters.Forwarded.Load() != 0 {
		t.Fatal("t3 sent a frame back where it came from")
	}
}

// ends of a pair: lo opens their link, hi answers it.
func loHi(a, b *gw) (lo, hi *gw) {
	if bytes.Compare(a.id[:], b.id[:]) < 0 {
		return a, b
	}
	return b, a
}

// What a gateway refuses of hop carriers itself, and that a stream through
// transit holds an origin's slot only once its opening verified.
func TestTransitDestination(t *testing.T) {
	w, a, b, st, tab := transitWorld(t, 0x60)
	other := w.gateway(0x6f, "tm_site_e2e")
	unused := w.gateway(0x6e, transitTopic)
	s := w.station(st, nil, a, b)
	w.startVia(a, tab, st, 0)
	w.startVia(b, tab, st, 0)
	wait(t, "the hop links", func() bool { return s.Up(a.id) && s.Up(b.id) })
	linked(t, a, b)
	lo, hi := loHi(a, b)
	sheet, car := lo.frames(t, offer(lo, hi.id, time.Now()))
	in := func(g *gw, h record.Hop) { g.n.hopIn(st.id, hopBody(t, &h)) }
	c := &hi.n.Counters
	in(hi, record.Hop{Limit: 3, Origin: lo.id, Destination: other.id, Previous: lo.id, Stream: 5, Kind: record.HopSheet, Object: sheet})
	if c.TransitNotOurs.Load() != 1 {
		t.Fatal("a gateway took a frame for another")
	}
	in(hi, record.Hop{Limit: 3, Origin: other.id, Destination: hi.id, Previous: other.id, Stream: 5, Kind: record.HopSheet, Object: sheet})
	if c.TransitStranger.Load() != 1 {
		t.Fatal("a gateway took a frame of an origin with no route")
	}
	in(hi, record.Hop{Limit: 3, Origin: lo.id, Destination: hi.id, Previous: lo.id, Stream: 5, Kind: record.HopNeedSheet, Object: make([]byte, 32)})
	if c.TransitStream.Load() != 1 {
		t.Fatal("a request for a sheet opened a stream")
	}
	if lo.n.hopIn(st.id, hopBody(t, &record.Hop{Limit: 3, Origin: hi.id, Destination: lo.id, Previous: hi.id, Stream: 5, Kind: record.HopSheet, Object: sheet})); lo.n.Counters.TransitStream.Load() != 1 {
		t.Fatal("the end that opens took a stream the other end started")
	}
	// A sheet alone opens nothing: it waits for its carrier.
	hi.n.vmu.Lock()
	streams := len(hi.n.vconns)
	hi.n.vmu.Unlock()
	in(hi, record.Hop{Limit: 3, Origin: lo.id, Destination: hi.id, Previous: lo.id, Stream: 6, Kind: record.HopSheet, Object: sheet})
	hi.n.vmu.Lock()
	if len(hi.n.vconns) != streams || len(hi.n.vpend) != 1 {
		hi.n.vmu.Unlock()
		t.Fatalf("a sheet alone: %d streams, %d waiting", len(hi.n.vconns), len(hi.n.vpend))
	}
	// The origin's slots full: a carrier opens no stream.
	for i := hi.n.verifiedVia(lo.id); i < MaxStreamsVia; i++ {
		k := streamKey{station: [33]byte{byte(i + 1)}, peer: lo.id, id: 1}
		vc := hi.n.newVconn(k)
		vc.verified = true
		hi.n.vconns[k] = vc
	}
	streams = len(hi.n.vconns)
	hi.n.vmu.Unlock()
	before := c.TransitStream.Load()
	in(hi, record.Hop{Limit: 3, Origin: lo.id, Destination: hi.id, Previous: lo.id, Stream: 6, Kind: record.HopCarrier, Object: car})
	hi.n.vmu.Lock()
	n := len(hi.n.vconns)
	hi.n.vmu.Unlock()
	if n != streams || c.TransitStream.Load() != before+1 {
		t.Fatalf("past the origin's slots: %d streams, was %d", n, streams)
	}
	// Streams being checked full: a carrier opens no stream.
	hi.n.vmu.Lock()
	for k := range hi.n.vconns {
		if k.id == 1 && k.peer == lo.id {
			delete(hi.n.vconns, k) // the slots filled above
		}
	}
	for i := range MaxPendingVia {
		k := streamKey{station: st.id, peer: [33]byte{2, byte(i)}, id: 1}
		hi.n.vconns[k] = hi.n.newVconn(k)
	}
	streams = len(hi.n.vconns)
	hi.n.vmu.Unlock()
	before = c.TransitStream.Load()
	_, car2 := lo.frames(t, offer(lo, hi.id, time.Now()))
	in(hi, record.Hop{Limit: 3, Origin: lo.id, Destination: hi.id, Previous: lo.id, Stream: 7, Kind: record.HopCarrier, Object: car2})
	hi.n.vmu.Lock()
	n = len(hi.n.vconns)
	hi.n.vmu.Unlock()
	if n != streams || c.TransitStream.Load() != before+1 {
		t.Fatalf("past the streams being checked: %d streams, was %d", n, streams)
	}
	// No hop link to a station: no stream.
	if _, err := lo.n.openVia(lo.peer(t), unused.id); err == nil {
		t.Fatal("a stream through a station with no hop link up")
	}
}

// One opening sent through two stations: the destination checks the
// origin's stamp, so it takes the stream once and refuses the copy.
func TestTransitTwoPaths(t *testing.T) {
	w := &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 900}
	a, b := loHi(w.gateway(0x71, "tm_site_e2e"), w.gateway(0x72, "tm_site_e2e"))
	t1, t2 := w.gateway(0x73, transitTopic), w.gateway(0x74, transitTopic)
	tab := viaRoutes(a, b, t1, "tm_site_e2e")
	for i := range tab.Routes {
		tab.Routes[i].Locators = append(tab.Routes[i].Locators,
			grants.Locator{Addr: t2.locator(), Priority: 2, Weight: 1, Transport: grants.TransportLink, Via: t2.id})
	}
	s1, s2 := w.station(t1, nil, a, b), w.station(t2, nil, a, b)
	ra := w.raw(a, t1, t2)
	b.n = w.network(b, tab, false)
	b.n.cfg.Transit = []TransitStation{{Key: t1.id, Network: objfmt.TopicID(transitTopic)}, {Key: t2.id, Network: objfmt.TopicID(transitTopic)}}
	if err := b.n.newHops(); err != nil {
		t.Fatal(err)
	}
	w.run(b)
	wait(t, "the hop links", func() bool { return s1.Up(a.id) && s1.Up(b.id) && s2.Up(a.id) && s2.Up(b.id) })
	sheet, car := a.frames(t, offer(a, b.id, time.Now()))
	for _, st := range []*gw{t1, t2} {
		ra.send(t, st, record.Hop{Limit: 4, Origin: a.id, Destination: b.id, Previous: a.id, Stream: 9, Kind: record.HopSheet, Object: sheet})
		ra.send(t, st, record.Hop{Limit: 4, Origin: a.id, Destination: b.id, Previous: a.id, Stream: 9, Kind: record.HopCarrier, Object: car})
	}
	wait(t, "both copies judged", func() bool {
		return b.n.Counters.TransitStreams.Load()+b.n.Counters.TransitUnverified.Load() == 2
	})
	if b.n.Counters.TransitStreams.Load() != 1 {
		t.Fatalf("%d streams from one opening", b.n.Counters.TransitStreams.Load())
	}
	// A station counts a frame sent once its send has returned, which may
	// be after the destination took it; and the station of the copy taken
	// also carries the destination's answers back, so it may count more.
	wait(t, "both stations to send the opening on", func() bool {
		return s1.Counters.Forwarded.Load() >= 2 && s2.Counters.Forwarded.Load() >= 2
	})
}

// A sheet is held for the neighbor that brought it: an origin's carrier
// from another neighbor does not find it.
func TestStationSheetPerNeighbor(t *testing.T) {
	w := &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 900}
	a, b, x, st := w.gateway(0xf1, "tm_site_e2e"), w.gateway(0xf2, "tm_site_e2e"), w.gateway(0xf3, transitTopic), w.gateway(0xf4, transitTopic)
	s := w.stationOf(st, neighbor(a), neighbor(b), neighbor(x))
	ra, rx := w.raw(a, st), w.raw(x, st)
	_ = w.raw(b, st)
	wait(t, "the hop links", func() bool { return s.Up(a.id) && s.Up(b.id) && s.Up(x.id) })
	stA, sheet := nextStamp(t, a)
	rx.send(t, st, record.Hop{Limit: 3, Origin: a.id, Destination: b.id, Previous: a.id, Stream: 1, Kind: record.HopSheet, Object: sheet})
	wait(t, "x's sheet held", func() bool { return s.Counters.Sheets.Load() == 1 })
	// The same bytes again: held once, not checked again.
	rx.send(t, st, record.Hop{Limit: 3, Origin: a.id, Destination: b.id, Previous: a.id, Stream: 2, Kind: record.HopSheet, Object: sheet})
	ra.send(t, st, record.Hop{Limit: 4, Origin: a.id, Destination: b.id, Previous: a.id, Stream: 1, Kind: record.HopCarrier, Object: mint(t, a, a.id, stA, offer(a, b.id, time.Now()))})
	wait(t, "the carrier refused", func() bool { return s.Counters.RefusedSheet.Load() == 1 })
	wait(t, "all taken", func() bool { return s.Counters.Taken.Load() == 3 })
	time.Sleep(200 * time.Millisecond)
	if s.Counters.Sheets.Load() != 1 {
		t.Fatalf("one sheet checked %d times", s.Counters.Sheets.Load())
	}
	if s.Counters.Forwarded.Load() != 0 {
		t.Fatal("a carrier went on with a sheet another neighbor brought")
	}
}

// Sheets that wait for their carrier: at most 3 a stream, and a share of
// MaxPendingVia for each station, so one station cannot take every place.
func TestTransitPendingPerStation(t *testing.T) {
	w, a, b, st, tab := transitWorld(t, 0x50)
	st2 := w.gateway(0x5f, transitTopic)
	s := w.station(st, nil, a, b)
	for _, g := range []*gw{a, b} {
		g.n = w.network(g, tab, false)
		g.n.cfg.Transit = []TransitStation{{Key: st.id, Network: objfmt.TopicID(transitTopic)}, {Key: st2.id, Network: objfmt.TopicID(transitTopic)}}
		if err := g.n.newHops(); err != nil {
			t.Fatal(err)
		}
		w.run(g)
	}
	wait(t, "the hop links", func() bool { return s.Up(a.id) && s.Up(b.id) })
	lo, hi := loHi(a, b)
	sheet, _ := lo.frames(t, offer(lo, hi.id, time.Now()))
	c := &hi.n.Counters
	in := func(station *gw, stream uint64) {
		hi.n.hopIn(station.id, hopBody(t, &record.Hop{Limit: 3, Origin: lo.id, Destination: hi.id, Previous: lo.id, Stream: stream, Kind: record.HopSheet, Object: sheet}))
	}
	if share := hi.n.pendingShare(); share != MaxPendingVia/2 {
		t.Fatalf("share %d", share)
	}
	for range maxOpeningSheets {
		in(st, 100)
	}
	if c.TransitStream.Load() != 0 {
		t.Fatal("an opening's sheets refused")
	}
	in(st, 100)
	if c.TransitStream.Load() != 1 {
		t.Fatal("a fourth sheet for one opening was held")
	}
	for i := range MaxPendingVia/2 - 1 {
		in(st, uint64(200+i))
	}
	before := c.TransitStream.Load()
	in(st, 300)
	if c.TransitStream.Load() != before+1 {
		t.Fatal("one station took more than its share")
	}
	in(st2, 300)
	hi.n.vmu.Lock()
	n := len(hi.n.vpend)
	hi.n.vmu.Unlock()
	if c.TransitStream.Load() != before+1 || n != MaxPendingVia/2+1 {
		t.Fatalf("another station's opening: %d waiting", n)
	}
}

// An opening that verified takes a slot only if one is left when it is
// done: others may have verified meanwhile.
func TestTransitClaim(t *testing.T) {
	w, a, b, st, tab := transitWorld(t, 0x40)
	w.startVia(a, tab, st, 0)
	n := a.n
	peer := b.id
	n.vmu.Lock()
	defer n.vmu.Unlock()
	k := streamKey{station: st.id, peer: peer, id: 9}
	vc := n.newVconn(k)
	n.vconns[k] = vc
	for i := range MaxStreamsVia {
		f := streamKey{station: st.id, peer: peer, id: uint64(100 + i)}
		fv := n.newVconn(f)
		fv.verified = true
		n.vconns[f] = fv
	}
	if n.claim(k, vc) || vc.verified {
		t.Fatal("a slot claimed past MaxStreamsVia")
	}
	delete(n.vconns, streamKey{station: st.id, peer: peer, id: 100})
	if !n.claim(k, vc) || !vc.verified {
		t.Fatal("a free slot not claimed")
	}
	other := n.newVconn(streamKey{station: st.id, peer: peer, id: 11})
	if n.claim(streamKey{station: st.id, peer: peer, id: 11}, other) {
		t.Fatal("a stream no longer held claimed a slot")
	}
}

// A packet's batch shown again, through the same station and through
// another, is delivered once: the destination checks the origin's stamp.
func TestTransitDataOnce(t *testing.T) {
	w, a, b, t1, tab := transitWorld(t, 0x20)
	t2 := w.gateway(0x2f, transitTopic)
	for i := range tab.Routes {
		tab.Routes[i].Locators = append(tab.Routes[i].Locators,
			grants.Locator{Addr: t2.locator(), Priority: 2, Weight: 1, Transport: grants.TransportLink, Via: t2.id})
	}
	// Each station's taps of a's hop carriers. The link opens through t1,
	// the first locator, unless a try through it fails while the stations'
	// own links come up; then it opens through t2: the copies are judged by
	// which station carried the packet.
	var mu sync.Mutex
	seen := map[*gw][]record.Hop{}
	tap := func(st *gw) func(record.Hop) {
		return func(h record.Hop) {
			if h.Origin != a.id {
				return
			}
			h.Object = bytes.Clone(h.Object)
			mu.Lock()
			seen[st] = append(seen[st], h)
			mu.Unlock()
		}
	}
	s1 := w.tapped(t1, nil, tap(t1), a, b)
	s2 := w.tapped(t2, nil, tap(t2), a, b)
	for _, g := range []*gw{a, b} {
		g.n = w.network(g, tab, false)
		g.n.cfg.Transit = []TransitStation{{Key: t1.id, Network: objfmt.TopicID(transitTopic)}, {Key: t2.id, Network: objfmt.TopicID(transitTopic)}}
		if err := g.n.newHops(); err != nil {
			t.Fatal(err)
		}
		w.run(g)
	}
	wait(t, "the hop links", func() bool { return s1.Up(a.id) && s1.Up(b.id) && s2.Up(a.id) && s2.Up(b.id) })
	linked(t, a, b)
	mu.Lock()
	before := map[*gw]int{t1: len(seen[t1]), t2: len(seen[t2])}
	mu.Unlock()
	a.dev.in <- udp("2001:db8:a::1", "2001:db8:b::10", 1000, 100)
	one(t, "the packet at b", b.dev)
	mu.Lock()
	var via, other *gw
	var sheets, cars []record.Hop
	for _, st := range []*gw{t1, t2} {
		var c []record.Hop
		for _, h := range seen[st][before[st]:] {
			if h.Kind == record.HopCarrier {
				c = append(c, h)
			}
		}
		if len(c) == 0 {
			continue
		}
		if via != nil {
			mu.Unlock()
			t.Fatal("the packet's carriers crossed both stations")
		}
		via, cars = st, c
		for _, h := range seen[st] {
			if h.Kind == record.HopSheet {
				sheets = append(sheets, h)
			}
		}
	}
	mu.Unlock()
	if via == nil {
		t.Fatal("no carrier of a's seen")
	}
	sv, so := s1, s2
	if other = t2; via == t2 {
		sv, so, other = s2, s1, t1
	}
	dups, fwd := sv.Counters.RefusedDuplicate.Load(), so.Counters.Forwarded.Load()
	last := cars[len(cars)-1]
	for _, st := range []*gw{other, via} {
		for _, h := range append(sheets, last) {
			if err := a.n.hops.Send(context.Background(), st.id, hopBody(t, &h)); err != nil {
				t.Fatal(err)
			}
		}
	}
	wait(t, "the copies refused", func() bool {
		return sv.Counters.RefusedDuplicate.Load() > dups && so.Counters.Forwarded.Load() > fwd
	})
	time.Sleep(500 * time.Millisecond)
	if got := drain(b.dev); len(got) != 0 {
		t.Fatalf("the packet was delivered %d times more", len(got))
	}
}

// A capped neighbor is sent no more than its send cap in a meter period,
// and one sender no more than its share: a sender that floods is refused
// past it before its stamp is used, while another still gets through. What
// does not verify uses none of the cap.
func TestStationSendCap(t *testing.T) {
	w := &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 900}
	a, b, x, st := w.gateway(0xe1, "tm_site_e2e"), w.gateway(0xe2, "tm_site_e2e"), w.gateway(0xe3, "tm_site_e2e"), w.gateway(0xe4, transitTopic)
	var clock atomic.Int64
	clock.Store(1_800_000_000)
	tap, err := flowtap.New(flowtap.Config{Period: time.Hour, Now: func() time.Time { return time.Unix(clock.Load(), 0) }})
	if err != nil {
		t.Fatal(err)
	}
	paid := func(g *gw) transit.StationNeighbor {
		n := neighbor(g)
		n.Networks = [][record.NetworkSize]byte{objfmt.TopicID("tm_site_e2e")}
		return n
	}
	nb := paid(b)
	nb.Cap = &transit.Cap{Bytes: 256 << 10, Share: 50}
	down := w.gateway(0xe5, "tm_site_e2e") // never connects
	nd := paid(down)
	nd.Cap = &transit.Cap{Bytes: 256 << 10, Share: 50}
	s := w.runStation(st, tap, paid(a), nb, paid(x), nd)
	ra, rx, rb := w.raw(a, st), w.raw(x, st), w.raw(b, st)
	wait(t, "the hop links", func() bool { return s.Up(a.id) && s.Up(b.id) && s.Up(x.id) })
	// A sealed batch of 40,000 bytes: three fit a share of 131,072.
	batch := func(g *gw) []byte {
		stamp, _ := nextStamp(t, g)
		ref := make([]byte, record.KeyRefSuite1)
		copy(ref, g.id[:])
		return mint(t, g, g.id, stamp, &record.Batch{Network: objfmt.TopicID("tm_site_e2e"), Seq: uint64(stamp.Vout) + 1,
			Type: record.TypeIPPackets, Suite: record.SuiteOneTime, KeyRef: ref, Body: bytes.Repeat([]byte{7}, 40_000)})
	}
	hop := func(g *gw, kind uint8, obj []byte) record.Hop {
		return record.Hop{Limit: 4, Origin: g.id, Destination: b.id, Previous: g.id, Stream: 1, Kind: kind, Object: obj}
	}
	for _, r := range []*raw{ra, rx} {
		_, sheet := nextStamp(t, r.g)
		r.send(t, st, hop(r.g, record.HopSheet, sheet))
	}
	wait(t, "the sheets held", func() bool { return s.Counters.Sheets.Load() == 2 })
	for i := range 4 { // forged: a whole share and more, none of it used
		bent := batch(a)
		bent[len(bent)-40] ^= 1
		ra.send(t, st, hop(a, record.HopCarrier, bent))
		wait(t, "a forged carrier refused", func() bool { return s.Counters.RefusedOrigin.Load() == uint64(i+1) })
	}
	carriers := func() (n int) {
		for _, h := range rb.took() {
			if h.Kind == record.HopCarrier {
				n++
			}
		}
		return n
	}
	var last []byte
	for range 5 {
		last = batch(a)
		ra.send(t, st, hop(a, record.HopCarrier, last))
	}
	wait(t, "a held to its share", func() bool { return s.Counters.RefusedCap.Load() == 2 && carriers() == 3 })
	// The refused carrier's stamp is not used: the cap again, not a
	// duplicate.
	ra.send(t, st, hop(a, record.HopCarrier, last))
	wait(t, "the same carrier refused for the cap again", func() bool { return s.Counters.RefusedCap.Load() == 3 })
	for range 3 {
		rx.send(t, st, hop(x, record.HopCarrier, batch(x)))
	}
	wait(t, "x gets through", func() bool { return carriers() == 6 && s.Counters.MeteredOut.Load() == 6 })
	if n := s.Counters.MeteredOutBytes.Load(); n > 256<<10 || s.Counters.RefusedDuplicate.Load() != 0 {
		t.Fatalf("%d bytes metered out, %d duplicates", n, s.Counters.RefusedDuplicate.Load())
	}
	if in, out := s.Counters.MeteredInBytes.Load(), s.Counters.MeteredOutBytes.Load(); in != out {
		t.Fatalf("metered in %d, out %d: a refused carrier was billed", in, out)
	}
	// What could not be sent uses none of the cap: more than a share of it.
	for i := range 5 {
		h := hop(a, record.HopCarrier, batch(a))
		h.Destination = down.id
		ra.send(t, st, h)
		wait(t, "a carrier with no path", func() bool { return s.Counters.RefusedNoPath.Load() == uint64(i+1) })
	}
	if n := s.Counters.RefusedCap.Load(); n != 3 {
		t.Fatalf("refused for the cap %d times: a carrier not sent used it", n)
	}
	// A new period: a has its whole share again, and no more.
	clock.Add(3600)
	for range 4 {
		ra.send(t, st, hop(a, record.HopCarrier, batch(a)))
	}
	wait(t, "a's share in the next period", func() bool { return carriers() == 9 && s.Counters.RefusedCap.Load() == 4 })
}
