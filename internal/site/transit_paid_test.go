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
	id := objfmt.TopicID(transitTopic)
	var sn []transit.StationNeighbor
	for _, n := range ns {
		sn = append(sn, transit.StationNeighbor{Neighbor: transit.Neighbor{Key: n.id, Network: id}})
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
