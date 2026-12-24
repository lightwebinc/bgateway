package fwd

import (
	"net/netip"
	"testing"
	"time"

	"github.com/lightwebinc/bvpc/vrec"

	"github.com/lightwebinc/bgateway/internal/policy/packet"
)

func vgrant(net [32]byte, member [33]byte, prefix string, role uint8, exp uint64) *vrec.Grant {
	return &vrec.Grant{Network: net, Member: member, Role: role, Evidence: vrec.EvidenceGrant, Expiry: exp, Sequence: 1,
		Prefixes: []vrec.Prefix{{Prefix: netip.MustParsePrefix(prefix), MaxLen: 64}}}
}

func vroute(net [32]byte, gw [33]byte, prefix, loc string, peer *[32]byte, exp uint64) *vrec.Route {
	r := &vrec.Route{Network: net, Gateway: gw, Preference: 100, Expiry: exp, Sequence: 1,
		Prefixes:  []vrec.Prefix{{Prefix: netip.MustParsePrefix(prefix)}},
		Locators:  []vrec.Locator{{Addr: netip.MustParseAddrPort(loc), Priority: 1, Weight: 1, Transport: vrec.TransportLink}},
		Authority: []vrec.Authority{{Kind: vrec.EvidenceGrant}}}
	if peer != nil {
		r.Authority = []vrec.Authority{{Kind: vrec.EvidencePeering, Evidence: peer[:]}}
	}
	return r
}

// A route by peering is used only under a peering in force that names its
// gateway, for a prefix inside the import list, while the gateway holds a
// grant with the role border. A border signs for the imported sources and
// no other key does.
func TestPeeringRoutes(t *testing.T) {
	var net, peer, other [32]byte
	net[0], peer[0], other[0] = 1, 2, 3
	me, border, plain := key(1), key(2), key(3)
	now := time.Unix(1000, 0)
	const far = 1 << 40
	imp := netip.MustParsePrefix("2001:db8:c::/48")
	dst, src := netip.MustParseAddr("2001:db8:c::10"), netip.MustParseAddr("2001:db8:c::20")
	up := func([33]byte) bool { return true }
	grants := func(role uint8) []*vrec.Grant {
		return []*vrec.Grant{vgrant(net, me, "2001:db8:a::/48", vrec.RoleGateway, far), vgrant(net, border, "2001:db8:b::/48", role, far),
			vgrant(net, plain, "2001:db8:d::/48", vrec.RoleGateway, far)}
	}
	routes := func(gw [33]byte, prefix string, of *[32]byte) []*vrec.Route {
		return []*vrec.Route{vroute(net, me, "2001:db8:a::/64", "[2001:db8:ffff::a]:1", nil, far), vroute(net, border, "2001:db8:b::/64", "[2001:db8:ffff::b]:1", nil, far),
			vroute(net, gw, prefix, "[2001:db8:ffff::b]:1", of, far)}
	}
	pair := func(exp uint64, borders ...[33]byte) []Peering {
		return []Peering{{Peer: peer, Import: []netip.Prefix{imp}, Borders: borders, Expiry: exp}}
	}

	tab := FromRecords(grants(vrec.RoleBorder), routes(border, "2001:db8:c::/64", &peer), pair(far, border), me, 7)
	if gw, v, peered := tab.Lookup(dst, 1, now, up); v != Unicast || gw != border || !peered {
		t.Fatalf("a route by peering in force: verdict %d, peered %v", v, peered)
	}
	if _, v, peered := tab.Lookup(netip.MustParseAddr("2001:db8:b::10"), 1, now, up); v != Unicast || peered {
		t.Fatalf("a route by a grant is said to be by peering: verdict %d, peered %v", v, peered)
	}
	if !tab.Carries(border, src, now) || tab.Granted(border, src, now) || tab.Carries(plain, src, now) || tab.Carries(border, netip.MustParseAddr("2001:db8:d::1"), now) {
		t.Fatal("who may sign for an imported source is wrong")
	}
	if !tab.Border(border, now) || tab.Border(me, now) || tab.Peering(peer, now) == nil || tab.Peering(other, now) != nil || tab.Peerings() != 1 || !tab.Imported(dst) {
		t.Fatal("the table's peering is wrong")
	}

	// Each of these leaves the route out, and gives no standing to sign.
	for name, c := range map[string]struct {
		tab     *Table
		carries bool // whether the border may still sign for the import list
	}{
		"no grant as a border": {FromRecords(grants(vrec.RoleGateway), routes(border, "2001:db8:c::/64", &peer), pair(far, border), me, 7), false},
		"a border grant by other evidence": {FromRecords(func() []*vrec.Grant {
			gs := grants(vrec.RoleBorder)
			gs[1].Evidence = vrec.EvidenceAttestation
			return gs
		}(), routes(border, "2001:db8:c::/64", &peer), pair(far, border), me, 7), false},
		"no peering":                  {FromRecords(grants(vrec.RoleBorder), routes(border, "2001:db8:c::/64", &peer), nil, me, 7), false},
		"a peering with another":      {FromRecords(grants(vrec.RoleBorder), routes(border, "2001:db8:c::/64", &other), pair(far, border), me, 7), true},
		"not named as a border":       {FromRecords(grants(vrec.RoleBorder), routes(border, "2001:db8:c::/64", &peer), pair(far, plain), me, 7), false},
		"a gateway that is no border": {FromRecords(grants(vrec.RoleBorder), routes(plain, "2001:db8:c::/64", &peer), pair(far, border), me, 7), true},
		"outside the import list":     {FromRecords(grants(vrec.RoleBorder), routes(border, "2001:db8:e::/64", &peer), pair(far, border), me, 7), true},
		"the peering has ended":       {FromRecords(grants(vrec.RoleBorder), routes(border, "2001:db8:c::/64", &peer), pair(999, border), me, 7), false},
		"the prefixes clash": {FromRecords(grants(vrec.RoleBorder), routes(border, "2001:db8:c::/64", &peer),
			[]Peering{{Peer: peer, Import: []netip.Prefix{imp}, Borders: [][33]byte{border}, Expiry: far, Clash: true}}, me, 7), false},
	} {
		d := dst
		if name == "outside the import list" {
			d = netip.MustParseAddr("2001:db8:e::10")
		}
		if gw, v, _ := c.tab.Lookup(d, 1, now, up); v == Unicast {
			t.Errorf("%s: the route is used, toward %x", name, gw[:4])
		}
		if got := c.tab.Carries(border, src, now); got != c.carries {
			t.Errorf("%s: the border may sign for an imported source: %v, want %v", name, got, c.carries)
		}
	}
	if c := FromRecords(grants(vrec.RoleBorder), nil, []Peering{{Peer: peer, Import: []netip.Prefix{imp}, Borders: [][33]byte{border}, Expiry: far, Clash: true}}, me, 7); !c.Clashes(peer, now) || c.Peering(peer, now) != nil || c.Peerings() != 0 {
		t.Fatal("a peering that clashes is acted on")
	}

	// At the border itself the route is its own: the prefix is installed,
	// so the site sends it here, and it is never the site's to keep.
	own := FromRecords(grants(vrec.RoleBorder), routes(border, "2001:db8:c::/64", &peer), pair(far, border), border, 7)
	if _, v, peered := own.Lookup(dst, 1, now, up); v != Local || !peered {
		t.Fatalf("the border's own route by peering: verdict %d, peered %v", v, peered)
	}
	installed := false
	for _, p := range own.Prefixes(now) {
		installed = installed || p == netip.MustParsePrefix("2001:db8:c::/64")
		if p == netip.MustParsePrefix("2001:db8:b::/64") {
			t.Fatal("the border installs its own site's prefix")
		}
	}
	if !installed {
		t.Fatalf("the border does not install what it reaches by peering: %v", own.Prefixes(now))
	}
	// A route by peering names no site and counts for no forwarder.
	if len(own.Site()) != 0 || len(tab.Mates()) != 0 {
		t.Fatal("a route by peering named a site")
	}
}

func TestHopLimit(t *testing.T) {
	pkt := packet.BuildUDP(netip.MustParseAddrPort("[2001:db8:a::10]:5"), netip.MustParseAddrPort("[2001:db8:c::10]:9"), 1, make([]byte, 64))
	in, err := packet.Parse(pkt)
	if err != nil {
		t.Fatal(err)
	}
	ans, ok := HopLimit(pkt, in, netip.MustParseAddr("2001:db8:b::2"))
	if !ok || ans[40] != 3 || ans[41] != 0 {
		t.Fatalf("no hop limit answer: %v", ok)
	}
	ai, err := packet.Parse(ans)
	if err != nil || ai.Dst != in.Src || ai.Src != netip.MustParseAddr("2001:db8:b::2") {
		t.Fatalf("the answer's addresses: %v %v %v", ai.Src, ai.Dst, err)
	}
	if good, err := packet.L4ChecksumValid(ans); err != nil || !good {
		t.Fatalf("the answer's checksum: %v %v", good, err)
	}
	big, ok := TooBig(pkt, in, 1280, netip.MustParseAddr("2001:db8:b::2"))
	if !ok || big[40] != 2 || big[46] != 0x05 || big[47] != 0x00 {
		t.Fatal("the too big answer changed")
	}
	// An error is not answered with an error.
	if _, ok := HopLimit(ans, ai, netip.MustParseAddr("2001:db8:b::2")); ok {
		t.Fatal("an error was answered")
	}
}
