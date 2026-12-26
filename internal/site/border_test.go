package site

import (
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/bvpc/vrec"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/flowtap"
	"github.com/lightwebinc/bgateway/internal/fwd"
	"github.com/lightwebinc/bgateway/internal/policy/packet"
)

// Three networks. X has a member site (m) and Y has one (n); one gateway
// process is a border of X and Y (bx in X, by in Y, a key for each). A
// second process is a border of Y and Z (cy, cz), and Z has a member site
// (p). X and Y always peer; Y and Z peer when the test says so.
//
//	X: m  2001:db8:a::/48     bx 2001:db8:b0::/48
//	Y: by 2001:db8:b1::/48    n  2001:db8:c::/48 and 2001:db8:c1::/48    cy 2001:db8:d0::/48
//	Z: cz 2001:db8:d1::/48    p  2001:db8:e::/48
//
// X imports 2001:db8:c::/48 from Y, and not 2001:db8:c1::/48. Y imports
// 2001:db8:a::/48 and 2001:db8:b0::/48 from X. With Y and Z peered, Y
// imports 2001:db8:e::/48 from Z and Z imports 2001:db8:c::/48 from Y.
type borders struct {
	t                       *testing.T
	w                       *world
	m, bx, by, n, cy, cz, p *gw
	x, y, z                 [32]byte
	tap                     *flowtap.Tap // the border process of X and Y
	mu                      sync.Mutex
	agr                     map[[2][32]byte]*fwd.Peering // each owner's record as held now: [network, peer]
}

// bstate is what the records say.
type bstate struct {
	yz        bool     // Y and Z peer
	xImportsE bool     // X's owner also lists Z's prefix as one of Y's
	bxRole    uint8    // bx's role in X; zero is border
	clash     bool     // X's table holds the peering with Y as one that clashes
	zImportsA bool     // Z's owner also lists X's prefix as one of Y's
	byRole    uint8    // by's role in Y; zero is border
	nMate     bool     // n's routes name by's site
	yzClash   bool     // Y's table holds the peering with Z as one that clashes
	yExport   []string // when set, Y's record about X exports only these
	yClosed   bool     // Y's record about X has no export list
	internet  bool     // by's grant in Y marks it as the Internet border, and its route holds ::/0
	noSpace   bool     // Y's network record declares no address space
}

const (
	farAway = 1 << 40
	mA      = "2001:db8:a::10"
	bB0     = "2001:db8:b0::10"
	nC      = "2001:db8:c::10"
	nC1     = "2001:db8:c1::10"
	pE      = "2001:db8:e::10"
)

// bgrant is the owner's grant to g, naming its site.
func bgrant(net [32]byte, g *gw, site string, role uint8, prefixes ...string) *vrec.Grant {
	v := &vrec.Grant{Network: net, Member: g.id, Site: []byte(site), Role: role, Evidence: vrec.EvidenceGrant, Expiry: farAway, Sequence: 1}
	for _, p := range prefixes {
		v.Prefixes = append(v.Prefixes, vrec.Prefix{Prefix: netip.MustParsePrefix(p), MaxLen: 64})
	}
	return v
}

func broute(net [32]byte, g *gw, site string, peer *[32]byte, prefixes ...string) *vrec.Route {
	r := &vrec.Route{Network: net, Gateway: g.id, Site: []byte(site), Preference: 100, Expiry: farAway, Sequence: 1,
		Locators:  []vrec.Locator{{Addr: g.locator(), Priority: 1, Weight: 1, Transport: vrec.TransportLink}},
		Authority: []vrec.Authority{{Kind: vrec.EvidenceGrant}}}
	if peer != nil {
		// A route by peering names its gateway's grant site too.
		r.Authority = []vrec.Authority{{Kind: vrec.EvidencePeering, Evidence: peer[:]}}
	}
	for _, p := range prefixes {
		r.Prefixes = append(r.Prefixes, vrec.Prefix{Prefix: netip.MustParsePrefix(p)})
	}
	return r
}

func pfx(ss ...string) (out []netip.Prefix) {
	for _, s := range ss {
		out = append(out, netip.MustParsePrefix(s))
	}
	return out
}

// record is one owner's peering record.
func (f *borders) record(peer [32]byte, imports, exports []string, a, b *gw) *fwd.Peering {
	return &fwd.Peering{Peer: peer, Import: pfx(imports...), Export: pfx(exports...), Borders: [][33]byte{a.id, b.id}, Expiry: farAway}
}

// records are every owner's peering records under a state.
func (f *borders) records(st bstate) map[[2][32]byte]*fwd.Peering {
	fromY := []string{"2001:db8:c::/48"}
	if st.xImportsE {
		fromY = append(fromY, "2001:db8:e::/48")
	}
	// Each owner exports its own prefixes to the peer.
	yToX := []string{"2001:db8:b1::/48", "2001:db8:c::/48", "2001:db8:c1::/48", "2001:db8:d0::/48"}
	switch {
	case st.yClosed:
		yToX = nil
	case st.yExport != nil:
		yToX = st.yExport
	}
	out := map[[2][32]byte]*fwd.Peering{
		{f.x, f.y}: f.record(f.y, fromY, []string{"2001:db8:a::/48", "2001:db8:b0::/48"}, f.bx, f.by),
		{f.y, f.x}: f.record(f.x, []string{"2001:db8:a::/48", "2001:db8:b0::/48"}, yToX, f.bx, f.by),
	}
	if st.yz {
		out[[2][32]byte{f.y, f.z}] = f.record(f.z, []string{"2001:db8:e::/48"}, []string{"2001:db8:b1::/48", "2001:db8:c::/48", "2001:db8:c1::/48", "2001:db8:d0::/48"}, f.cy, f.cz)
		fromYtoZ := []string{"2001:db8:c::/48"}
		if st.zImportsA {
			fromYtoZ = append(fromYtoZ, "2001:db8:a::/48")
		}
		out[[2][32]byte{f.z, f.y}] = f.record(f.y, fromYtoZ, []string{"2001:db8:d1::/48", "2001:db8:e::/48"}, f.cy, f.cz)
	}
	return out
}

func (f *borders) netOf(g *gw) [32]byte { return objfmt.TopicID(g.network) }

// table is g's table under a state, as the records source would build it.
func (f *borders) table(g *gw, st bstate) *fwd.Table {
	role := st.bxRole
	if role == 0 {
		role = vrec.RoleBorder
	}
	recs := f.records(st)
	var gs []*vrec.Grant
	var rs []*vrec.Route
	var ps []fwd.Peering
	pair := func(net, peer [32]byte) {
		if p := recs[[2][32]byte{net, peer}]; p != nil && recs[[2][32]byte{peer, net}] != nil {
			ps = append(ps, *p)
		}
	}
	switch f.netOf(g) {
	case f.x:
		gs = []*vrec.Grant{bgrant(f.x, f.m, "xm", vrec.RoleGateway, "2001:db8:a::/48"), bgrant(f.x, f.bx, "xb", role, "2001:db8:b0::/48")}
		rs = []*vrec.Route{broute(f.x, f.m, "xm", nil, "2001:db8:a::/64"), broute(f.x, f.bx, "xb", nil, "2001:db8:b0::/64"),
			broute(f.x, f.bx, "xb", &f.y, "2001:db8:c::/64")}
		if st.xImportsE {
			rs[2] = broute(f.x, f.bx, "xb", &f.y, "2001:db8:c::/64", "2001:db8:e::/64")
		}
		pair(f.x, f.y)
		if st.clash {
			ps[0].Clash = true
		}
	case f.y:
		byRole, nSite := st.byRole, "yn"
		if byRole == 0 {
			byRole = vrec.RoleBorder
		}
		if st.nMate { // the owner puts n in by's site
			nSite = "yb"
		}
		gs = []*vrec.Grant{bgrant(f.y, f.by, "yb", byRole, "2001:db8:b1::/48"), bgrant(f.y, f.n, nSite, vrec.RoleGateway, "2001:db8:c::/48", "2001:db8:c1::/48"),
			bgrant(f.y, f.cy, "yc", vrec.RoleBorder, "2001:db8:d0::/48")}
		rs = []*vrec.Route{broute(f.y, f.by, "yb", nil, "2001:db8:b1::/64"), broute(f.y, f.n, nSite, nil, "2001:db8:c::/64", "2001:db8:c1::/64"),
			broute(f.y, f.cy, "yc", nil, "2001:db8:d0::/64"), broute(f.y, f.by, "yb", &f.x, "2001:db8:a::/64", "2001:db8:b0::/64")}
		if st.yz {
			rs = append(rs, broute(f.y, f.cy, "yc", &f.z, "2001:db8:e::/64"))
		}
		if st.internet {
			gs[0].Internet = true
			rs[0].Prefixes = append(rs[0].Prefixes, vrec.Prefix{Prefix: netip.MustParsePrefix("::/0")})
		}
		pair(f.y, f.x)
		pair(f.y, f.z)
		if st.yz && st.yzClash {
			ps[len(ps)-1].Clash = true
		}
	case f.z:
		gs = []*vrec.Grant{bgrant(f.z, f.cz, "zc", vrec.RoleBorder, "2001:db8:d1::/48"), bgrant(f.z, f.p, "zp", vrec.RoleGateway, "2001:db8:e::/48")}
		rs = []*vrec.Route{broute(f.z, f.cz, "zc", nil, "2001:db8:d1::/64"), broute(f.z, f.p, "zp", nil, "2001:db8:e::/64")}
		if st.yz {
			rs = append(rs, broute(f.z, f.cz, "zc", &f.y, "2001:db8:c::/64"))
		}
		pair(f.z, f.y)
	}
	var space []vrec.Prefix
	if f.netOf(g) == f.y && !st.noSpace {
		// Y's declared space: what its members hold, and 2001:db8:9::/48,
		// which no grant holds now (a lapsed member's).
		for _, p := range []string{"2001:db8:b1::/48", "2001:db8:c::/48", "2001:db8:c1::/48", "2001:db8:d0::/48", "2001:db8:9::/48"} {
			space = append(space, vrec.Prefix{Prefix: netip.MustParsePrefix(p)})
		}
	}
	return fwd.FromRecords(gs, rs, ps, space, g.id, 7)
}

// held sets one owner's record as it is held now; nil is withdrawn.
func (f *borders) held(net, peer [32]byte, rec *fwd.Peering) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.agr[[2][32]byte{net, peer}] = rec
}

func (f *borders) all() []*gw { return []*gw{f.m, f.bx, f.by, f.n, f.cy, f.cz, f.p} }

// apply puts a state in force everywhere: the records held and the tables.
func (f *borders) apply(st bstate) {
	f.mu.Lock()
	f.agr = f.records(st)
	f.mu.Unlock()
	for _, g := range f.all() {
		g.n.Swap(f.table(g, st))
	}
}

var bAddr = map[string]string{"m": "2001:db8:a::2", "bx": "2001:db8:b0::2", "by": "2001:db8:b1::2", "n": "2001:db8:c::2",
	"cy": "2001:db8:d0::2", "cz": "2001:db8:d1::2", "p": "2001:db8:e::2"}

// peering starts the seven gateways under a state. set, when given, changes
// one gateway's configuration before it is made.
func peering(t *testing.T, st bstate, set func(f *borders, name string, c *Config)) *borders {
	t.Helper()
	w := &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 900}
	const tx, ty, tz = "tm_peer_x", "tm_peer_y", "tm_peer_z"
	f := &borders{t: t, w: w, x: objfmt.TopicID(tx), y: objfmt.TopicID(ty), z: objfmt.TopicID(tz),
		m: w.gateway(0x61, tx), bx: w.gateway(0x62, tx), by: w.gateway(0x63, ty), n: w.gateway(0x64, ty),
		cy: w.gateway(0x65, ty), cz: w.gateway(0x66, tz), p: w.gateway(0x67, tz)}
	var err error
	if f.tap, err = flowtap.New(flowtap.Config{}); err != nil {
		t.Fatal(err)
	}
	f.bx.tap, f.by.tap = f.tap, f.tap
	f.agr = f.records(st)
	names := map[*gw]string{f.m: "m", f.bx: "bx", f.by: "by", f.n: "n", f.cy: "cy", f.cz: "cz", f.p: "p"}
	for _, g := range f.all() {
		net := f.netOf(g)
		cfg := Config{Topic: g.network, Wallet: g.w, Originator: orig, Identity: g.id, Table: f.table(g, st), Live: true,
			Verifier: w.verifier(g), Stamps: g.st, Device: g.dev, MTU: 1280, Address: mustAddr(bAddr[names[g]]),
			Retry: time.Second, BatchWait: time.Millisecond, LinkListener: g.ll, DeliverListener: g.dl, Meter: g.tap,
			Agreement: func(peer [32]byte) *fwd.Peering {
				f.mu.Lock()
				defer f.mu.Unlock()
				return f.agr[[2][32]byte{net, peer}]
			}}
		if set != nil {
			set(f, names[g], &cfg)
		}
		if g.n, err = New(cfg); err != nil {
			t.Fatal(err)
		}
	}
	// One process runs bx and by, another cy and cz.
	Join(f.bx.n, f.by.n)
	Join(f.cy.n, f.cz.n)
	for _, g := range f.all() {
		w.run(g)
	}
	linked(t, f.all()...)
	return f
}

// one waits for one packet at a device and returns it.
func one(t *testing.T, what string, d *device) []byte {
	t.Helper()
	select {
	case p := <-d.out:
		return p
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		return nil
	}
}

// quiet reports that nothing reached a device, after a moment.
func quiet(t *testing.T, what string, ds ...*device) {
	t.Helper()
	time.Sleep(150 * time.Millisecond)
	for _, d := range ds {
		if got := drain(d); len(got) != 0 {
			t.Fatalf("%s: %d packets arrived", what, len(got))
		}
	}
}

func cnt(c interface{ Load() uint64 }) uint64 { return c.Load() }

// A host in X reaches a host in Y at an imported prefix, and the answer
// comes back; a prefix left off the list is not reached, and counted. The
// crossing is a routed hop, in a new batch of the border's in Y, metered in
// each network as the border's link traffic there.
func TestPeeringCrosses(t *testing.T) {
	f := peering(t, bstate{}, nil)
	spent := cnt(&f.by.n.Counters.StampsSpent)
	f.m.n.Out(udp(mA, nC, 1, 100))
	got := one(t, "the packet in Y", f.n.dev)
	in := mustParse(t, got)
	if in.Src != mustAddr(mA) || in.Dst != mustAddr(nC) || got[7] != 63 {
		t.Fatalf("crossed as %v -> %v, hop limit %d", in.Src, in.Dst, got[7])
	}
	if cnt(&f.by.n.Counters.StampsSpent) <= spent {
		t.Fatal("the new batch spent no stamp of the border's in Y")
	}
	f.n.n.Out(udp(nC, mA, 2, 100))
	back := one(t, "the answer in X", f.m.dev)
	if in := mustParse(t, back); in.Src != mustAddr(nC) || in.Dst != mustAddr(mA) || back[7] != 63 {
		t.Fatalf("the answer crossed as %v -> %v, hop limit %d", in.Src, in.Dst, back[7])
	}
	x, y := &f.bx.n.Counters, &f.by.n.Counters
	if cnt(&x.CrossOut) != 1 || cnt(&y.CrossIn) != 1 || cnt(&y.CrossOut) != 1 || cnt(&x.CrossIn) != 1 || cnt(&y.CrossDelivered) != 0 {
		t.Fatalf("X: out %d in %d; Y: out %d in %d", cnt(&x.CrossOut), cnt(&x.CrossIn), cnt(&y.CrossOut), cnt(&y.CrossIn))
	}

	// Left off the list: X has no route for it, and a packet for it that
	// reaches the border all the same is not this network's and stays.
	f.m.n.Out(udp(mA, nC1, 3, 100))
	f.bx.n.deliverFrom(f.m.id, [][]byte{udp(mA, nC1, 4, 100)}, nil, true)
	if cnt(&f.m.n.Counters.OutNoRoute) != 1 || cnt(&x.InNotOurs) != 1 || cnt(&x.CrossOut) != 1 {
		t.Fatalf("a prefix left off the import list: out_no_route %d, in_not_ours %d, cross_out %d",
			cnt(&f.m.n.Counters.OutNoRoute), cnt(&x.InNotOurs), cnt(&x.CrossOut))
	}
	quiet(t, "a prefix left off the import list", f.n.dev)

	// The meter: one packet each way, in each network, on the border's
	// link with the member there.
	wait(t, "the batches to be counted", func() bool { return cnt(&x.OutUnicast) == 1 && cnt(&y.OutUnicast) == 1 })
	f.tap.Flush()
	ls := leaves(t, f.tap)
	size := uint64(len(got))
	for name, id := range map[string]string{
		"X, member to border": flowtap.LinkID(f.x, f.m.id, f.bx.id), "Y, border to member": flowtap.LinkID(f.y, f.by.id, f.n.id),
		"Y, member to border": flowtap.LinkID(f.y, f.n.id, f.by.id), "X, border to member": flowtap.LinkID(f.x, f.bx.id, f.m.id)} {
		if l := ls[id]; l.PacketsABCumulative != 1 || l.BytesABCumulative != size {
			t.Fatalf("the leaf %s: %d packets, %d bytes", name, l.PacketsABCumulative, l.BytesABCumulative)
		}
	}

	// The border's own sites: a host of its site in X reaches Y, and a host
	// of its site in Y reaches X only from a prefix X imports.
	f.bx.n.Out(udp(bB0, nC, 5, 100))
	if p := one(t, "the border's own site's packet in Y", f.n.dev); p[7] != 63 || mustParse(t, p).Src != mustAddr(bB0) {
		t.Fatal("the border's own site's packet changed")
	}
	f.by.n.Out(udp("2001:db8:b1::10", mA, 6, 100))
	if cnt(&y.CrossSource) != 1 {
		t.Fatalf("a source X does not import crossed: cross_source %d", cnt(&y.CrossSource))
	}
	// For the border's own site in X, from Y: written to X's device.
	f.n.n.Out(udp(nC, bB0, 7, 100))
	if p := one(t, "the packet at the border's site in X", f.bx.dev); p[7] != 63 {
		t.Fatal("the hop limit did not go down")
	}
	// Counted after the device took it: the packet may be read first.
	wait(t, "cross_delivered", func() bool { return cnt(&x.CrossDelivered) == 1 })
	quiet(t, "nothing else", f.m.dev, f.n.dev, f.p.dev)
}

// Z has no record that names it: it reaches neither X nor Y, neither
// reaches Z, and its batches are another network's at their doors. When Y
// then peers with Z, X still cannot reach Z: peering is not transitive,
// whatever X's owner lists and whatever a border is handed.
func TestPeeringThirdNetwork(t *testing.T) {
	f := peering(t, bstate{}, func(f *borders, name string, c *Config) {
		if name == "cz" {
			// Z's border also puts a copy of its topic batches at a door
			// of X and at one of Y.
			c.ClearTopic = true
			c.Plane.Copies = []string{f.bx.dl.Addr().String(), f.n.dl.Addr().String()}
		}
	})
	noRoute := func(g *gw) uint64 { return cnt(&g.n.Counters.OutNoRoute) }
	f.p.n.Out(udp(pE, nC, 1, 100))
	f.p.n.Out(udp(pE, mA, 2, 100))
	f.m.n.Out(udp(mA, pE, 3, 100))
	f.n.n.Out(udp(nC, pE, 4, 100))
	if noRoute(f.p) != 2 || noRoute(f.m) != 1 || noRoute(f.n) != 1 {
		t.Fatalf("no route toward a network no record names: %d %d %d", noRoute(f.p), noRoute(f.m), noRoute(f.n))
	}
	// A batch of Z's at X's door and at Y's.
	f.cz.n.Out(udp("2001:db8:d1::10", "ff15::97", 5, 100))
	wait(t, "Z's batch at the doors", func() bool {
		return cnt(&f.bx.n.Counters.TopicWrongNet) == 1 && cnt(&f.n.n.Counters.TopicWrongNet) == 1
	})
	for _, g := range []*gw{f.m, f.bx, f.by, f.n, f.cy} {
		if cnt(&g.n.Counters.InPackets) != 0 {
			t.Fatal("a packet of Z's was taken in X or Y")
		}
	}
	quiet(t, "no record names Z", f.m.dev, f.bx.dev, f.by.dev, f.n.dev, f.p.dev)

	// Y peers with Z. Y and Z reach each other; X does not reach Z.
	f.apply(bstate{yz: true})
	linked(t, f.all()...)
	f.n.n.Out(udp(nC, pE, 6, 100))
	one(t, "Y's packet in Z", f.p.dev)
	f.m.n.Out(udp(mA, pE, 7, 100))
	f.m.n.Out(udp(mA, nC, 8, 100))
	one(t, "X's packet in Y", f.n.dev)
	if noRoute(f.m) != 2 {
		t.Fatalf("X has a route toward Z: out_no_route %d", noRoute(f.m))
	}
	quiet(t, "X reached Z", f.p.dev)

	// X's owner lists Z's prefix as one of Y's, and X's border announces
	// it: the packet reaches the border, and stops there.
	// Z's owner, for its part, lists X's prefix as one of Y's.
	f.apply(bstate{yz: true, xImportsE: true, zImportsA: true})
	linked(t, f.all()...)
	f.m.n.Out(udp(mA, pE, 9, 100))
	x := &f.bx.n.Counters
	wait(t, "the packet at the border", func() bool { return cnt(&x.CrossTransit) == 1 })
	if cnt(&f.by.n.Counters.CrossIn) != 1 || cnt(&f.cy.n.Counters.InPackets) != 1 {
		t.Fatalf("a packet for a third network went on into Y: cross_in %d, at Y's other border %d",
			cnt(&f.by.n.Counters.CrossIn), cnt(&f.cy.n.Counters.InPackets))
	}
	// And Y's border with Z is handed, by Y's border with X, a packet from
	// X for Z: its source is not its signer's own in Y, so it stays.
	y := &f.cy.n.Counters
	f.cy.n.deliverFrom(f.by.id, [][]byte{udp(mA, pE, 10, 100)}, nil, true)
	if cnt(&y.CrossSource) != 1 || cnt(&y.CrossOut) != 1 || cnt(&f.cz.n.Counters.CrossIn) != 1 {
		t.Fatalf("a packet that came in from X went on to Z: cross_source %d, cross_out %d", cnt(&y.CrossSource), cnt(&y.CrossOut))
	}
	quiet(t, "X reached Z", f.p.dev)

	// Y's peering with Z clashes, so Y has no route by it. The prefix is
	// still one Y imports, and a packet from X for it is a third network's.
	f.apply(bstate{yz: true, xImportsE: true, zImportsA: true, yzClash: true})
	linked(t, f.all()...)
	f.m.n.Out(udp(mA, pE, 11, 100))
	wait(t, "the packet at the border", func() bool { return cnt(&x.CrossTransit) == 2 })
	if cnt(&x.CrossNoPath) != 0 {
		t.Fatalf("a third network's prefix was taken for one of Y's own: cross_no_path %d", cnt(&x.CrossNoPath))
	}
}

// One of the two records is withdrawn, or ends: the border stops carrying
// with the next packet, before any table is built again. The routes by
// peering then fall out of both tables.
func TestPeeringWithdrawn(t *testing.T) {
	f := peering(t, bstate{}, nil)
	x, y := &f.bx.n.Counters, &f.by.n.Counters
	recs := f.records(bstate{})
	cross := func() {
		t.Helper()
		f.m.n.Out(udp(mA, nC, 1, 100))
		one(t, "the packet in Y", f.n.dev)
	}
	cross()

	// Y's owner withdraws its record.
	f.held(f.y, f.x, nil)
	at := time.Now()
	f.m.n.Out(udp(mA, nC, 2, 100))
	wait(t, "the border to refuse", func() bool { return cnt(&x.CrossNoPeering) == 1 })
	t.Logf("the first packet after Y's withdrawal was refused %s after it", time.Since(at))
	// The other way stops as well: Y's border finds no record of Y's own.
	f.n.n.Out(udp(nC, mA, 3, 100))
	wait(t, "the border to refuse the other way", func() bool { return cnt(&y.InNotOurs) == 1 })
	quiet(t, "after Y's withdrawal", f.n.dev, f.m.dev)
	f.held(f.y, f.x, recs[[2][32]byte{f.y, f.x}])
	cross()

	// X's owner withdraws its record.
	f.held(f.x, f.y, nil)
	f.m.n.Out(udp(mA, nC, 4, 100))
	wait(t, "the border to refuse", func() bool { return cnt(&x.InNotOurs) == 1 })
	f.n.n.Out(udp(nC, mA, 5, 100))
	wait(t, "the border to refuse the other way", func() bool { return cnt(&y.CrossNoPeering) == 1 })
	quiet(t, "after X's withdrawal", f.n.dev, f.m.dev)
	f.held(f.x, f.y, recs[[2][32]byte{f.x, f.y}])
	cross()

	// A record ends by the clock.
	ended := *recs[[2][32]byte{f.y, f.x}]
	ended.Expiry = uint64(time.Now().Unix()) //nolint:gosec // a test's time
	f.held(f.y, f.x, &ended)
	f.m.n.Out(udp(mA, nC, 6, 100))
	wait(t, "the border to refuse", func() bool { return cnt(&x.CrossNoPeering) == 2 })
	// One that no longer names this gateway's key in the other network.
	other := *recs[[2][32]byte{f.y, f.x}]
	other.Borders = [][33]byte{f.bx.id}
	f.held(f.y, f.x, &other)
	f.m.n.Out(udp(mA, nC, 7, 100))
	wait(t, "the border to refuse", func() bool { return cnt(&x.CrossNoPeering) == 3 })
	quiet(t, "a record that ended or names another", f.n.dev)

	// The tables follow: no route by peering is left in either network.
	gone := bstate{}
	f.mu.Lock()
	delete(f.agr, [2][32]byte{f.y, f.x})
	f.mu.Unlock()
	for _, g := range f.all() {
		// The tables as the records source builds them with one record.
		g.n.Swap(tableWithout(f, g, gone))
	}
	now := time.Now()
	for _, g := range []*gw{f.m, f.n} {
		for _, p := range g.n.Table().Prefixes(now) {
			if p == netip.MustParsePrefix("2001:db8:c::/64") && g == f.m || p == netip.MustParsePrefix("2001:db8:a::/64") && g == f.n {
				t.Fatalf("a route by peering is left: %v", p)
			}
		}
	}
	f.m.n.Out(udp(mA, nC, 8, 100))
	if cnt(&f.m.n.Counters.OutNoRoute) != 1 {
		t.Fatal("X still routes toward Y")
	}
}

// tableWithout is g's table when Y's record about X is not held: no
// peering between X and Y is in force in either.
func tableWithout(f *borders, g *gw, st bstate) *fwd.Table {
	full := f.table(g, st)
	if f.netOf(g) == f.z {
		return full
	}
	// The same grants and routes, and no pair: the routes by peering are
	// left out, as when vrec's check no longer passes.
	role := vrec.RoleBorder
	switch f.netOf(g) {
	case f.x:
		return fwd.FromRecords([]*vrec.Grant{bgrant(f.x, f.m, "xm", vrec.RoleGateway, "2001:db8:a::/48"), bgrant(f.x, f.bx, "xb", role, "2001:db8:b0::/48")},
			[]*vrec.Route{broute(f.x, f.m, "xm", nil, "2001:db8:a::/64"), broute(f.x, f.bx, "xb", nil, "2001:db8:b0::/64")}, nil, nil, g.id, 7)
	default:
		return fwd.FromRecords([]*vrec.Grant{bgrant(f.y, f.by, "yb", role, "2001:db8:b1::/48"), bgrant(f.y, f.n, "yn", vrec.RoleGateway, "2001:db8:c::/48", "2001:db8:c1::/48"),
			bgrant(f.y, f.cy, "yc", role, "2001:db8:d0::/48")},
			[]*vrec.Route{broute(f.y, f.by, "yb", nil, "2001:db8:b1::/64"), broute(f.y, f.n, "yn", nil, "2001:db8:c::/64", "2001:db8:c1::/64"),
				broute(f.y, f.cy, "yc", nil, "2001:db8:d0::/64")}, nil, nil, g.id, 7)
	}
}

// The far side's source rule. A border signs in Y for sources Y imports
// from X, only on a link, and only for what came from X's table: a host of
// its own site in Y cannot use the imported range, and no other gateway of
// Y, and no batch of the topic, may carry it.
func TestPeeringSourceRule(t *testing.T) {
	f := peering(t, bstate{}, nil)
	y, n := &f.by.n.Counters, &f.n.n.Counters
	// A host at the border's own site in Y, with a source of X's.
	f.by.n.Out(udp("2001:db8:a::77", nC, 1, 100))
	if cnt(&y.OutSource) != 1 {
		t.Fatalf("a host of the border's site used the imported range: out_source %d", cnt(&y.OutSource))
	}
	pkt := func(src string, port uint16) [][]byte { return [][]byte{udp(src, nC, port, 100)} }
	// From the border, on its link: taken.
	f.n.n.deliverFrom(f.by.id, pkt(mA, 2), nil, true)
	one(t, "the border's packet", f.n.dev)
	// From the border, a source Y does not import.
	f.n.n.deliverFrom(f.by.id, pkt("2001:db8:f::1", 3), nil, true)
	// From a gateway of Y that the peering does not name.
	f.n.n.deliverFrom(f.cy.id, pkt(mA, 4), nil, true)
	// From the border, on the topic.
	f.n.n.deliver(f.by.id, pkt(mA, 5), nil)
	if cnt(&n.InSource) != 3 || cnt(&n.InDelivered) != 1 {
		t.Fatalf("in_source %d, in_delivered %d", cnt(&n.InSource), cnt(&n.InDelivered))
	}
	quiet(t, "sources no border may sign for", f.n.dev)
}

// What a border refuses: without the role border, a pair that clashes,
// anything from the topic, a hop limit that ran out, a packet over the far
// network's size limit. And what crosses is bounded by the far network's
// own queue.
func TestPeeringRefusals(t *testing.T) {
	f := peering(t, bstate{}, func(_ *borders, name string, c *Config) {
		switch name {
		case "m", "bx":
			c.MTU = 1500 // X carries more than Y
		case "by":
			c.Bounds.Queue = 4
		}
	})
	x, y := &f.bx.n.Counters, &f.by.n.Counters
	f.m.n.Out(udp(mA, nC, 1, 100))
	one(t, "the packet in Y", f.n.dev)

	// The owner of X takes the role border from the gateway.
	f.bx.n.Swap(f.table(f.bx, bstate{bxRole: vrec.RoleGateway}))
	f.bx.n.deliverFrom(f.m.id, [][]byte{udp(mA, nC, 2, 100)}, nil, true)
	if cnt(&x.CrossNoPeering) != 1 {
		t.Fatalf("a gateway without the role border carried: cross_no_peering %d", cnt(&x.CrossNoPeering))
	}
	// The prefixes clash.
	f.bx.n.Swap(f.table(f.bx, bstate{clash: true}))
	f.bx.n.deliverFrom(f.m.id, [][]byte{udp(mA, nC, 3, 100)}, nil, true)
	if cnt(&x.CrossClash) != 1 {
		t.Fatalf("a peering that clashes carried: cross_clash %d", cnt(&x.CrossClash))
	}
	f.bx.n.Swap(f.table(f.bx, bstate{}))

	// A batch of the topic does not cross, and a group stays in X.
	f.bx.n.deliver(f.m.id, [][]byte{udp(mA, nC, 4, 100)}, nil)
	f.bx.n.deliverFrom(f.m.id, [][]byte{udp(mA, "ff15::97", 5, 100)}, nil, true)
	one(t, "the group's packet at the border's site", f.bx.dev)
	if cnt(&x.InNotOurs) != 1 || cnt(&x.CrossOut) != 1 {
		t.Fatalf("topic traffic crossed: in_not_ours %d, cross_out %d", cnt(&x.InNotOurs), cnt(&x.CrossOut))
	}

	// The hop limit runs out at the border: answered toward the source.
	last := packet.BuildUDP(netip.AddrPortFrom(mustAddr(mA), 6), netip.AddrPortFrom(mustAddr(nC), 9000), 1, make([]byte, 100))
	f.m.n.Out(last)
	ans := one(t, "the hop limit answer", f.m.dev)
	if in := mustParse(t, ans); in.Proto != packet.ProtoICMPv6 || ans[40] != 3 || in.Src != mustAddr(bAddr["bx"]) || in.Dst != mustAddr(mA) {
		t.Fatalf("the answer: type %d from %v", ans[40], in.Src)
	}
	// Larger than Y's size limit, within X's: answered with Y's.
	f.m.n.Out(udp(mA, nC, 7, 1350))
	ans = one(t, "the too big answer", f.m.dev)
	if in := mustParse(t, ans); ans[40] != 2 || ans[46] != 0x05 || ans[47] != 0x00 || in.Src != mustAddr(bAddr["bx"]) {
		t.Fatalf("the answer: type %d, size limit %d", ans[40], int(ans[46])<<8|int(ans[47]))
	}
	if cnt(&x.CrossHopLimit) != 1 || cnt(&x.CrossTooBig) != 1 || cnt(&x.CrossOut) != 1 {
		t.Fatalf("cross_hop_limit %d, cross_too_big %d, cross_out %d", cnt(&x.CrossHopLimit), cnt(&x.CrossTooBig), cnt(&x.CrossOut))
	}
	quiet(t, "what the border refused", f.n.dev)

	// Each of the two records must name both of the gateway's keys, and
	// neither may have ended.
	recs := f.records(bstate{})
	refused := cnt(&x.CrossNoPeering)
	for name, c := range map[string]struct {
		net, peer [32]byte
		borders   []*gw
		ended     bool
	}{
		"X's record does not name the key in X": {f.x, f.y, []*gw{f.by}, false},
		"X's record does not name the key in Y": {f.x, f.y, []*gw{f.bx}, false},
		"Y's record does not name the key in X": {f.y, f.x, []*gw{f.by}, false},
		"Y's record does not name the key in Y": {f.y, f.x, []*gw{f.bx}, false},
		"X's record has ended":                  {f.x, f.y, []*gw{f.bx, f.by}, true},
	} {
		key := [2][32]byte{c.net, c.peer}
		rec := *recs[key]
		rec.Borders = nil
		for _, g := range c.borders {
			rec.Borders = append(rec.Borders, g.id)
		}
		if c.ended {
			rec.Expiry = uint64(time.Now().Unix()) //nolint:gosec // a test's time
		}
		f.held(c.net, c.peer, &rec)
		f.bx.n.deliverFrom(f.m.id, [][]byte{udp(mA, nC, 20, 100)}, nil, true)
		if refused++; cnt(&x.CrossNoPeering) != refused {
			t.Fatalf("%s, and the packet was not refused for it: cross_no_peering %d", name, cnt(&x.CrossNoPeering))
		}
		f.held(c.net, c.peer, recs[key])
	}
	// The owner of Y takes the role border from the gateway's key in Y.
	f.by.n.Swap(f.table(f.by, bstate{byRole: vrec.RoleGateway}))
	f.bx.n.deliverFrom(f.m.id, [][]byte{udp(mA, nC, 21, 100)}, nil, true)
	if refused++; cnt(&x.CrossNoPeering) != refused {
		t.Fatalf("no role border in the far network, and the packet crossed: cross_no_peering %d", cnt(&x.CrossNoPeering))
	}
	// The destination is at Y's site of this gateway, in a prefix another
	// gateway of that site holds: not this gateway's to write to its device.
	f.by.n.Swap(f.table(f.by, bstate{nMate: true}))
	f.bx.n.deliverFrom(f.m.id, [][]byte{udp(mA, nC, 22, 100)}, nil, true)
	if cnt(&x.CrossNoPath) != 1 || cnt(&y.CrossDelivered) != 0 {
		t.Fatalf("a prefix of the site's other gateway: cross_no_path %d, cross_delivered %d", cnt(&x.CrossNoPath), cnt(&y.CrossDelivered))
	}
	quiet(t, "a prefix of the site's other gateway", f.by.dev, f.n.dev)
	f.by.n.Swap(f.table(f.by, bstate{}))
	// An address the network does not carry never crosses, whatever an
	// import list holds.
	wide := *recs[[2][32]byte{f.x, f.y}]
	wide.Import = append(pfx("fe80::/10"), wide.Import...)
	f.held(f.x, f.y, &wide)
	ours := cnt(&x.InNotOurs)
	f.bx.n.deliverFrom(f.m.id, [][]byte{udp(mA, "fe80::1", 23, 100)}, nil, true)
	if cnt(&x.InNotOurs) != ours+1 || cnt(&x.CrossNoPath) != 1 || cnt(&x.CrossNoPeering) != refused {
		t.Fatalf("a link-local destination went to the crossing: in_not_ours %d, cross_no_path %d", cnt(&x.InNotOurs), cnt(&x.CrossNoPath))
	}
	f.held(f.x, f.y, recs[[2][32]byte{f.x, f.y}])
	linked(t, f.all()...)
	crossed := cnt(&y.CrossIn)

	// More at once than Y's queue holds: dropped at Y's bound, counted in
	// Y, and nothing of X's is.
	var burst [][]byte
	for i := range 64 {
		burst = append(burst, udp(mA, nC, uint16(100+i), 100))
	}
	f.bx.n.deliverFrom(f.m.id, burst, nil, true)
	wait(t, "the burst", func() bool { return cnt(&y.CrossIn)+cnt(&y.OutQueueFull) == crossed+64 })
	if cnt(&y.OutQueueFull) == 0 || cnt(&x.OutQueueFull) != 0 || cnt(&x.CrossOut) != cnt(&y.CrossIn) {
		t.Fatalf("Y's queue bound: out_queue_full %d in Y, %d in X; cross_out %d, cross_in %d",
			cnt(&y.OutQueueFull), cnt(&x.OutQueueFull), cnt(&x.CrossOut), cnt(&y.CrossIn))
	}
}

// Y's owner opens to X only its export list: a destination outside it does
// not cross, and a record with no export list lets nothing cross.
func TestPeeringExport(t *testing.T) {
	f := peering(t, bstate{}, nil)
	x := &f.bx.n.Counters
	f.m.n.Out(udp(mA, nC, 1, 100))
	one(t, "the packet in Y", f.n.dev)

	for i, st := range []bstate{{yExport: []string{"2001:db8:c1::/48"}}, {yClosed: true}} {
		f.held(f.y, f.x, f.records(st)[[2][32]byte{f.y, f.x}])
		f.m.n.Out(udp(mA, nC, uint16(10+i), 100)) //nolint:gosec // a small count
		wait(t, "the packet refused", func() bool { return cnt(&x.CrossNotExported) == uint64(i+1) })
		quiet(t, "a destination Y does not export", f.n.dev)
	}
	if cnt(&x.CrossOut) != 1 {
		t.Fatalf("cross_out %d", cnt(&x.CrossOut))
	}
	// Opened again: it crosses.
	f.held(f.y, f.x, f.records(bstate{})[[2][32]byte{f.y, f.x}])
	f.m.n.Out(udp(mA, nC, 20, 100))
	one(t, "the packet in Y once exported", f.n.dev)
}

// A gateway that runs both peered networks but is not a border of their
// peering does not cross: its site's packets for the peer's prefix go by
// the route record to the border, which crosses them (lab run 5: 600 of
// 600 refused as cross_no_peering when the gateway crossed itself).
func TestPeeringMemberOfBothForwards(t *testing.T) {
	f := peering(t, bstate{}, nil)
	// m (in X) and n (in Y) become one process: a member of both networks,
	// named as a border by neither record.
	Join(f.m.n, f.n.n)
	const sent = 600
	for i := range sent {
		f.m.n.Out(udp(mA, nC, uint16(1+i), 100)) //nolint:gosec // a test's port
	}
	m := &f.m.n.Counters
	if r := cnt(&m.CrossNoPeering); r != 0 {
		t.Fatalf("the member of both crossed itself: cross_no_peering %d of %d", r, sent)
	}
	one(t, "the packet in Y, by the border", f.n.dev)
	if cnt(&m.CrossOut) != 0 || cnt(&f.bx.n.Counters.CrossOut) == 0 {
		t.Fatalf("cross_out: member %d, border %d", cnt(&m.CrossOut), cnt(&f.bx.n.Counters.CrossOut))
	}
}

// The Internet border: by, marked in its grant and publishing ::/0, signs
// for sources outside Y and takes Y's packets for destinations outside it;
// n takes such sources from by alone, on a link. Nobody else may, and no
// address Y holds or imports counts as outside.
func TestInternetBorderSite(t *testing.T) {
	const outside = "2001:db8:ee::1"
	f := peering(t, bstate{internet: true}, nil)
	y, n, cy := &f.by.n.Counters, &f.n.n.Counters, &f.cy.n.Counters
	// At the border: a source outside Y is signed for; one Y holds is not.
	f.by.n.Out(udp(outside, nC, 1, 100))
	if cnt(&y.OutSource) != 0 || cnt(&y.OutInternet) != 1 {
		t.Fatalf("the border refused an outside source: out_source %d, out_internet %d", cnt(&y.OutSource), cnt(&y.OutInternet))
	}
	one(t, "the border's Internet packet, over the link", f.n.dev)
	f.by.n.Out(udp("2001:db8:d0::9", nC, 2, 100)) // cy's
	f.by.n.Out(udp(mA, nC, 3, 100))               // imported from X
	if cnt(&y.OutSource) != 2 || cnt(&y.OutInternet) != 1 {
		t.Fatalf("the border signed for an address of the network: out_source %d", cnt(&y.OutSource))
	}
	// A member never signs for an outside source.
	f.n.n.Out(udp(outside, mA, 4, 100))
	f.cy.n.Out(udp(outside, nC, 5, 100))
	if cnt(&n.OutSource) != 1 || cnt(&cy.OutSource) != 1 {
		t.Fatalf("a member signed for an outside source: n %d, cy %d", cnt(&n.OutSource), cnt(&cy.OutSource))
	}
	pkt := func(src, dst string, port uint16) [][]byte { return [][]byte{udp(src, dst, port, 100)} }
	// At a member: an outside source from the border, on a link: taken.
	f.n.n.deliverFrom(f.by.id, pkt(outside, nC, 6), nil, true)
	one(t, "the border's Internet packet", f.n.dev)
	// From another gateway, or from the border off a link: refused.
	f.n.n.deliverFrom(f.cy.id, pkt(outside, nC, 7), nil, true)
	f.n.n.deliverFrom(f.by.id, pkt(outside, nC, 8), nil, false)
	if cnt(&n.InSource) != 2 {
		t.Fatalf("in_source %d", cnt(&n.InSource))
	}
	quiet(t, "outside sources no border signed for", f.n.dev)
	// At the border: a member's packet for an outside address goes out.
	f.by.n.deliverFrom(f.n.id, pkt(nC, outside, 9), nil, true)
	one(t, "the member's Internet packet at the border", f.by.dev)
	if cnt(&y.InInternet) != 1 {
		t.Fatalf("in_internet %d", cnt(&y.InInternet))
	}
	// Off a link, or for an address of the network the border does not
	// hold, or at another gateway: not taken.
	f.by.n.deliverFrom(f.n.id, pkt(nC, outside, 10), nil, false)
	f.by.n.deliverFrom(f.n.id, pkt(nC, "2001:db8:d0::9", 11), nil, true)
	f.cy.n.deliverFrom(f.n.id, pkt(nC, outside, 12), nil, true)
	if cnt(&y.InInternet) != 1 || cnt(&cy.InInternet) != 0 {
		t.Fatalf("in_internet: border %d, cy %d", cnt(&y.InInternet), cnt(&cy.InInternet))
	}
	quiet(t, "packets no border takes out", f.by.dev, f.cy.dev)
	// End to end: n's packet for an outside address goes over the link to
	// the border, and out there.
	f.n.n.Out(udp(nC, outside, 16, 100))
	one(t, "n's Internet packet, over the link, at the border", f.by.dev)
	if cnt(&y.InInternet) != 2 {
		t.Fatalf("in_internet %d", cnt(&y.InInternet))
	}

	// Without the mark nothing of this holds.
	g := peering(t, bstate{}, nil)
	g.by.n.Out(udp(outside, nC, 13, 100))
	g.n.n.deliverFrom(g.by.id, pkt(outside, nC, 14), nil, true)
	g.by.n.deliverFrom(g.n.id, pkt(nC, outside, 15), nil, true)
	if cnt(&g.by.n.Counters.OutSource) != 1 || cnt(&g.n.n.Counters.InSource) != 1 || cnt(&g.by.n.Counters.InInternet) != 0 {
		t.Fatal("an unmarked border carried the Internet")
	}
	quiet(t, "no Internet without the mark", g.n.dev, g.by.dev)

	// A lapsed member's address, inside Y's space and held by no grant, is
	// never outside: the border does not sign for it, a member does not
	// take it from the border, and a member's packet for it has no path.
	const lapsed = "2001:db8:9::1"
	src0, in0 := cnt(&y.OutSource), cnt(&n.InSource)
	f.by.n.Out(udp(lapsed, nC, 17, 100))
	f.n.n.deliverFrom(f.by.id, pkt(lapsed, nC, 18), nil, true)
	if cnt(&y.OutSource) != src0+1 || cnt(&n.InSource) != in0+1 || cnt(&y.OutInternet) != 1 {
		t.Fatalf("a lapsed address as an Internet source: out_source %d, in_source %d", cnt(&y.OutSource)-src0, cnt(&n.InSource)-in0)
	}
	f.n.n.Out(udp(nC, lapsed, 19, 100))
	f.by.n.deliverFrom(f.n.id, pkt(nC, lapsed, 20), nil, true)
	if cnt(&y.InInternet) != 2 {
		t.Fatalf("a lapsed address went out at the border: in_internet %d", cnt(&y.InInternet))
	}
	quiet(t, "packets for a lapsed address", f.by.dev, f.n.dev)
	// An Internet source only for a unicast destination inside the space:
	// never to a group, a peer's prefix, or back out.
	src0 = cnt(&y.OutSource)
	f.by.n.Out(udp(outside, "ff0e::1", 21, 100))
	f.by.n.Out(udp(outside, mA, 22, 100))
	f.by.n.Out(udp(outside, "2001:db8:ef::1", 23, 100))
	if cnt(&y.OutSource) != src0+3 || cnt(&y.OutInternet) != 1 {
		t.Fatalf("an Internet source to a group, a peer or the Internet: out_source %d, out_internet %d", cnt(&y.OutSource)-src0, cnt(&y.OutInternet))
	}
	quiet(t, "Internet sources to nowhere inside", f.n.dev)

	// A network that declares no space has no Internet border.
	h := peering(t, bstate{internet: true, noSpace: true}, nil)
	h.by.n.Out(udp(outside, nC, 24, 100))
	h.n.n.deliverFrom(h.by.id, pkt(outside, nC, 25), nil, true)
	h.by.n.deliverFrom(h.n.id, pkt(nC, outside, 26), nil, true)
	if cnt(&h.by.n.Counters.OutSource) != 1 || cnt(&h.by.n.Counters.OutInternet) != 0 || cnt(&h.n.n.Counters.InSource) != 1 || cnt(&h.by.n.Counters.InInternet) != 0 {
		t.Fatal("a network with no declared space carried the Internet")
	}
	quiet(t, "no Internet without a declared space", h.n.dev, h.by.dev)
}
