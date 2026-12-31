package site

import (
	"context"
	"encoding/hex"
	"fmt"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/flowtap"
	"github.com/lightwebinc/bgateway/internal/grants"
	"github.com/lightwebinc/bgateway/internal/policy"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/stamp"
	"github.com/lightwebinc/bgateway/internal/transit"
)

// paidFeed is a funded-state feed listing each neighbor's channel in the
// state given, as bflow's station serves it.
func paidFeed(t *testing.T, states map[*gw]string, chans map[*gw][32]byte) *policy.Feed {
	t.Helper()
	doc := fmt.Sprintf(`{"v":1,"generated_at":%q,"credit_window_ms":60000,"throttle":{"bytes_per_second":65536,"packets_per_second":1},"publishers":{},"channels":{`,
		time.Now().UTC().Format("2006-01-02T15:04:05Z"))
	sep := ""
	for g, st := range states {
		ch := chans[g]
		doc += fmt.Sprintf(`%s%q:{"payer":%q,"schema":"flow5-v1","state":%q}`, sep, hex.EncodeToString(ch[:]), hex.EncodeToString(g.id[:]), st)
		sep = ","
	}
	f, err := policy.ParseFeed([]byte(doc + "}}"))
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// paidStation runs a transit station on g with a door over f and a meter.
func (w *world) paidStation(g *gw, d *transit.Door, tap *flowtap.Tap, ns ...*gw) *transit.Station {
	w.t.Helper()
	nets := map[*gw][]string{}
	for _, n := range ns {
		nets[n] = []string{"tm_site_e2e"}
	}
	return w.paidStationOn(g, d, tap, nets, ns...)
}

// paidStationOn is paidStation with the networks carried for each neighbor.
func (w *world) paidStationOn(g *gw, d *transit.Door, tap *flowtap.Tap, nets map[*gw][]string, ns ...*gw) *transit.Station {
	w.t.Helper()
	id := objfmt.TopicID(transitTopic)
	var sn []transit.StationNeighbor
	for _, n := range ns {
		var ids [][32]byte
		for _, name := range nets[n] {
			ids = append(ids, objfmt.TopicID(name))
		}
		sn = append(sn, transit.StationNeighbor{Neighbor: transit.Neighbor{Key: n.id, Network: id}, Networks: ids, Uncapped: true})
	}
	s, err := transit.NewStation(transit.StationConfig{
		Links: transit.Config{Wallet: g.w, Originator: orig, Identity: g.id, Verifier: w.verifier(g), Stamps: g.st, Retry: time.Second},
		Origin: &postage.Verifier{Headers: w.tr, MaxBytes: stamp.MaxProof,
			Policy: postage.Policy{MinValue: 1, MaxAge: 144, MinConf: 1, Seen: &memSeen{m: map[postage.Outpoint][32]byte{}}}},
		Neighbors: sn, Door: d, Meter: tap})
	if err != nil {
		w.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go s.Run(ctx, g.ll)
	w.t.Cleanup(func() { cancel(); s.Close() })
	return s
}

// Transit paid: a, b and c reach each other only through the station,
// each on a channel of its own with it. All funded, every batch crosses and
// is metered on its directed links, per network, and the leaves sum to the
// station's counters. a's channel lapses: a is slowed (one batch a second
// on the feed's bucket). a's channel is stopped: nothing from or to a
// crosses, and b and c go on.
func TestTransitPaid(t *testing.T) {
	w := &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 900}
	const e2e = "tm_site_e2e"
	a, b, c, st := w.gateway(0x91, e2e), w.gateway(0x92, e2e), w.gateway(0x93, e2e), w.gateway(0x94, transitTopic)
	c.addr = "2001:db8:c::2"
	net := objfmt.TopicID(e2e)
	tab := &grants.Table{Network: net, Sequence: 1, Issued: 1, Expiry: 1 << 40}
	for i, g := range []*gw{a, b, c} {
		tag := string(rune('a' + i))
		tab.Grants = append(tab.Grants, grantOf(net, g, "2001:db8:"+tag+"::/48"))
		r := routeOf(net, g, tag, "2001:db8:"+tag+"::/64")
		r.Locators = []grants.Locator{{Addr: st.locator(), Priority: 1, Weight: 1, Transport: grants.TransportLink, Via: st.id}}
		tab.Routes = append(tab.Routes, r)
	}
	chans := map[*gw][32]byte{a: {0xa1}, b: {0xb1}, c: {0xc1}}
	f, err := policy.NewFunded(policy.FundedRule{}, 1<<16)
	if err != nil {
		t.Fatal(err)
	}
	apply := func(states map[*gw]string) {
		t.Helper()
		if err := f.Apply(paidFeed(t, states, chans), time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	apply(map[*gw]string{a: "funded", b: "funded", c: "funded"})
	reg := map[[33]byte][32]byte{}
	for g, ch := range chans {
		reg[g.id] = ch
	}
	door, err := transit.NewDoor(f, reg, nil)
	if err != nil {
		t.Fatal(err)
	}
	tap, err := flowtap.New(flowtap.Config{Period: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	s := w.paidStation(st, door, tap, a, b, c)
	w.meters = map[*gw]*flowtap.Tap{}
	for _, g := range []*gw{a, b, c} {
		if w.meters[g], err = flowtap.New(flowtap.Config{Period: time.Second}); err != nil {
			t.Fatal(err)
		}
	}
	for _, g := range []*gw{a, b, c} {
		w.startVia(g, tab, st, 0)
	}
	wait(t, "the hop links", func() bool { return s.Up(a.id) && s.Up(b.id) && s.Up(c.id) })
	linked(t, a, b, c)
	send := func(from, to *gw, n int) {
		for range n {
			from.dev.in <- udp(addrOf(from, a, b, c)+"1", addrOf(to, a, b, c)+"10", 1000, 100)
		}
	}
	send(a, b, 1)
	one(t, "a to b", b.dev)
	send(b, c, 1)
	one(t, "b to c", c.dev)
	send(c, a, 1)
	one(t, "c to a", a.dev)

	// The leaves sum to the counters, per directed link and per network.
	sums := func() (in, out uint64) {
		for _, l := range tap.Links() {
			if flowtap.LinkID(net, l.From, l.To) != l.ID {
				t.Fatalf("link %s is not on the network", l.ID)
			}
			tot := tap.Totals(&l)
			switch {
			case l.To == st.id:
				in += tot.Bytes
			case l.From == st.id:
				out += tot.Bytes
			default:
				t.Fatalf("link %s passes the station by", l.ID)
			}
		}
		return in, out
	}
	wait(t, "the meter out", func() bool {
		return s.Counters.MeteredOut.Load() == s.Counters.MeteredIn.Load() && s.Counters.MeteredIn.Load() > 0
	})
	in, out := sums()
	if in != s.Counters.MeteredInBytes.Load() || out != s.Counters.MeteredOutBytes.Load() || in == 0 || in != out {
		t.Fatalf("leaves in %d out %d, counters in %d out %d", in, out, s.Counters.MeteredInBytes.Load(), s.Counters.MeteredOutBytes.Load())
	}
	// Each gateway's own meter counts its two links with the station as the
	// station does, under the same ids: offers and probes, as packets.
	totals := func(tap *flowtap.Tap, id string) flowtap.Totals {
		for _, l := range tap.Links() {
			if l.ID == id {
				return tap.Totals(&l)
			}
		}
		return flowtap.Totals{}
	}
	for _, g := range []*gw{a, b, c} {
		for _, id := range []string{flowtap.LinkID(net, g.id, st.id), flowtap.LinkID(net, st.id, g.id)} {
			wait(t, "the two meters of one link to agree", func() bool {
				mine, theirs := totals(w.meters[g], id), totals(tap, id)
				return mine == theirs && mine.Packets > 0
			})
		}
	}
	for _, g := range []*gw{a, b, c} {
		for _, id := range []string{flowtap.LinkID(net, g.id, st.id), flowtap.LinkID(net, st.id, g.id)} {
			found := false
			for _, l := range tap.Links() {
				found = found || l.ID == id
			}
			if !found {
				t.Fatalf("no leaf for %s", id)
			}
		}
	}

	// a lapses: slowed. A burst from a meets a bucket of one batch a second.
	apply(map[*gw]string{a: "throttled", b: "funded", c: "funded"})
	drain(b.dev)
	send(a, b, 20)
	wait(t, "a slowed", func() bool { return s.Counters.RefusedSlow.Load() > 0 })
	if door.Counters.Slow.Load() == 0 || s.Counters.RefusedUnfunded.Load() != 0 {
		t.Fatalf("slow %d, unfunded %d", door.Counters.Slow.Load(), s.Counters.RefusedUnfunded.Load())
	}

	// a is stopped: nothing from a or to a, and b and c go on.
	apply(map[*gw]string{a: "dropped", b: "funded", c: "funded"})
	time.Sleep(1100 * time.Millisecond)
	drain(a.dev)
	drain(b.dev)
	drain(c.dev)
	before := s.Counters.RefusedUnfunded.Load()
	send(a, b, 3)
	send(c, a, 3)
	wait(t, "a stopped", func() bool { return s.Counters.RefusedUnfunded.Load() >= before+2 })
	send(b, c, 1)
	one(t, "b to c with a stopped", c.dev)
	send(c, b, 1)
	one(t, "c to b with a stopped", b.dev)
	quiet(t, "a stopped", a.dev)
	if got := drain(b.dev); len(got) != 0 {
		t.Fatalf("a reached b while stopped: %d packets", len(got))
	}
	wait(t, "the meter out", func() bool { return s.Counters.MeteredOut.Load() == s.Counters.MeteredIn.Load() })
	in, out = sums()
	if in != s.Counters.MeteredInBytes.Load() || out != s.Counters.MeteredOutBytes.Load() {
		t.Fatalf("after: leaves in %d out %d, counters %v", in, out, s.Snapshot())
	}
}

// addrOf is the host address behind g, by its place in gs.
func addrOf(g *gw, gs ...*gw) string {
	for i, x := range gs {
		if x == g {
			return "2001:db8:" + string(rune('a'+i)) + "::"
		}
	}
	panic("not a gateway")
}

// A metered station carries only the networks named for both neighbors,
// and makes links only for verified carriers: a carrier on a network not
// named for its next neighbor is refused and makes no link, so it is never
// carried unbilled and cannot fill the meter. A full meter refuses what it
// has no link for, and what it has links for still crosses.
func TestTransitPaidNetworks(t *testing.T) {
	t.Run("networks", func(t *testing.T) { transitPaidNetworks(t, false) })
	t.Run("meter full", func(t *testing.T) { transitPaidNetworks(t, true) })
}

// transitPaidNetworks runs the station with a, b, c (on a network not its
// own) and, with full, d and a meter with no room for d's links.
func transitPaidNetworks(t *testing.T, full bool) {
	w := &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 900}
	const e2e = "tm_site_e2e"
	a, b, c, st := w.gateway(0x81, e2e), w.gateway(0x82, e2e), w.gateway(0x83, e2e), w.gateway(0x84, transitTopic)
	d := w.gateway(0x85, e2e)
	// other forges: its carriers come over a's link, under its own sheet,
	// which the station never holds. Made before anything runs.
	other := w.gateway(0x86, e2e)
	c.addr, d.addr = "2001:db8:c::2", "2001:db8:d::2"
	net := objfmt.TopicID(e2e)
	tab := &grants.Table{Network: net, Sequence: 1, Issued: 1, Expiry: 1 << 40}
	for i, g := range []*gw{a, b, c, d} {
		tag := string(rune('a' + i))
		tab.Grants = append(tab.Grants, grantOf(net, g, "2001:db8:"+tag+"::/48"))
		r := routeOf(net, g, tag, "2001:db8:"+tag+"::/64")
		r.Locators = []grants.Locator{{Addr: st.locator(), Priority: 1, Weight: 1, Transport: grants.TransportLink, Via: st.id}}
		tab.Routes = append(tab.Routes, r)
	}
	tap, err := flowtap.New(flowtap.Config{Period: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	// With full, the meter is full before the station starts: it holds
	// a's and b's links with the station, and no room for d's.
	gs := []*gw{a, b, c}
	for _, l := range [][2][33]byte{{a.id, st.id}, {st.id, b.id}, {b.id, st.id}, {st.id, a.id}} {
		if !full {
			break
		}
		if _, err := tap.Link(net, l[0], l[1]); err != nil {
			t.Fatal(err)
		}
	}
	for i := len(tap.Links()); full && i < flowtap.MaxLinks; i++ {
		var id [32]byte
		id[0], id[1] = byte(i>>8), byte(i)
		if _, err := tap.Link(id, a.id, b.id); err != nil {
			t.Fatal(err)
		}
	}
	if full {
		gs = append(gs, d)
	}
	// a and b are carried on e2e and on eight more networks, which the
	// forged carriers below name.
	allowed := []string{e2e}
	for i := range 8 {
		allowed = append(allowed, fmt.Sprintf("tm_forged_%d", i))
	}
	// c's channel bills another network only.
	s := w.paidStationOn(st, nil, tap, map[*gw][]string{a: allowed, b: allowed, c: {"tm_other"}, d: {e2e}}, gs...)
	for _, g := range gs {
		w.startVia(g, tab, st, 0)
	}
	wait(t, "the hop links", func() bool {
		up := true
		for _, g := range gs {
			up = up && s.Up(g.id)
		}
		return up
	})
	// a and b link through the station; c's link with them is on the
	// network the station does not carry for c, and never comes up.
	wait(t, "a and b linked", func() bool {
		pa, pb := a.n.view.Load().peers[b.id], b.n.view.Load().peers[a.id]
		return pa != nil && pb != nil && pa.up() && pb.up()
	})
	send := func(from, to *gw) {
		from.dev.in <- udp(addrOf(from, a, b, c, d)+"1", addrOf(to, a, b, c, d)+"10", 1000, 100)
	}
	send(a, b)
	one(t, "a to b", b.dev)

	// To c, on a network c's channel does not bill: what a and b send c
	// (their link's offers, then packets) is refused, and makes no link.
	send(a, c)
	wait(t, "a to c refused", func() bool { return s.Counters.RefusedNetwork.Load() > 0 })
	quiet(t, "a to c", c.dev)
	for _, l := range tap.Links() {
		if l.From == c.id || l.To == c.id {
			t.Fatalf("a link with c: %s", l.ID)
		}
	}
	if !full {
		if n := s.Counters.RefusedUnmetered.Load(); n != 0 {
			t.Fatalf("%d refused unmetered: the network was not checked first", n)
		}
		// Carriers on the allowed networks, one each, that never verify:
		// other's, sent over a's link with no sheet the station holds.
		// They make no link: the meter is asked only once the origin's
		// carrier verifies.
		n0 := len(tap.Links())
		before := s.Counters.RefusedSheet.Load()
		sheets0 := s.Counters.Sheets.Load()
		for i := 1; i < len(allowed); i++ {
			r := offer(other, b.id, time.Now())
			r.Network = objfmt.TopicID(allowed[i])
			_, car := other.frames(t, r)
			body := hopBody(t, &record.Hop{Limit: 4, Origin: other.id, Destination: b.id, Previous: a.id, Stream: uint64(100 + i), Kind: record.HopCarrier, Object: car}) //nolint:gosec // small
			if err := a.n.hops.Send(context.Background(), st.id, body); err != nil {
				t.Fatal(err)
			}
		}
		wait(t, "the forged carriers refused", func() bool { return s.Counters.RefusedSheet.Load() >= before+uint64(len(allowed)-1) })
		if n := len(tap.Links()); n != n0 {
			t.Fatalf("forged carriers grew the meter: %d links, were %d", n, n0)
		}
		// other's sheet held first, then carriers on it whose signature
		// does not verify (a byte of the transaction changed): the sheet
		// is found, the origin's check refuses, and still no link.
		sheet, _ := other.frames(t, offer(other, b.id, time.Now()))
		if err := a.n.hops.Send(context.Background(), st.id, hopBody(t, &record.Hop{Limit: 4, Origin: other.id, Destination: b.id, Previous: a.id,
			Stream: 200, Kind: record.HopSheet, Object: sheet})); err != nil {
			t.Fatal(err)
		}
		wait(t, "other's sheet held", func() bool { return s.Counters.Sheets.Load() > 0 && s.Counters.Sheets.Load() >= sheets0+1 })
		origin0 := s.Counters.RefusedOrigin.Load()
		for i := 1; i < len(allowed); i++ {
			r := offer(other, b.id, time.Now())
			r.Network = objfmt.TopicID(allowed[i])
			_, car := other.frames(t, r)
			car[0] ^= 0xff                                                                                                                                                // the version: every signature over it fails
			body := hopBody(t, &record.Hop{Limit: 4, Origin: other.id, Destination: b.id, Previous: a.id, Stream: uint64(200 + i), Kind: record.HopCarrier, Object: car}) //nolint:gosec // small
			if err := a.n.hops.Send(context.Background(), st.id, body); err != nil {
				t.Fatal(err)
			}
		}
		wait(t, "the badly signed carriers refused", func() bool { return s.Counters.RefusedOrigin.Load() >= origin0+uint64(len(allowed)-1) })
		if n := len(tap.Links()); n != n0 {
			t.Fatalf("badly signed carriers grew the meter: %d links, were %d", n, n0)
		}
		drain(b.dev)
		send(a, b)
		one(t, "a to b after the forged carriers", b.dev)
		return
	}

	// d's carriers need links the full meter has no room for: refused,
	// so d never links; a to b has its links and still crosses.
	wait(t, "d unmetered", func() bool {
		send(d, a)
		return s.Counters.RefusedUnmetered.Load() > 0
	})
	quiet(t, "d to a", a.dev)
	send(a, b)
	one(t, "a to b with the meter full", b.dev)
	if len(tap.Links()) != flowtap.MaxLinks {
		t.Fatalf("links %d", len(tap.Links()))
	}
	for _, l := range tap.Links() {
		if l.From == c.id || l.To == c.id || l.From == d.id || l.To == d.id {
			t.Fatalf("a link with c or d: %s", l.ID)
		}
	}
}
