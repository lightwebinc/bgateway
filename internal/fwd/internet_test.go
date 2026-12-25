package fwd

import (
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/lightwebinc/bvpc/vrec"
)

// TestInternetBorder: the gateway the owner marked as the Internet border
// (grant key 11) publishes ::/0. A member sends to it what is for
// addresses outside the space the network record declares, and what lies
// inside that space never goes there, held by a grant or not; only that
// gateway signs for, and is sent, addresses outside the space. A network
// that declares no space has no Internet border.
func TestInternetBorder(t *testing.T) {
	var net, peer [32]byte
	net[0], peer[0] = 1, 2
	me, border, plain, faker := key(1), key(2), key(3), key(4)
	now := time.Unix(1000, 0)
	const far = 1 << 40
	up := func([33]byte) bool { return true }
	space := []vrec.Prefix{{Prefix: netip.MustParsePrefix("2001:db8::/36")}}
	out, inside := netip.MustParseAddr("2001:db8:8000::1"), netip.MustParseAddr("2001:db8:d::1")
	ended := netip.MustParseAddr("2001:db8:f::1")
	// lapsed: inside the space, and no grant in the table holds it, as
	// when the records drop a grant that ended, was withdrawn or failed
	// its evidence.
	lapsed := netip.MustParseAddr("2001:db8:9::1")
	imported := netip.MustParseAddr("2001:db8:c000::1") // outside the space
	stray := netip.MustParseAddr("2001:db8:9000::1")    // a grant outside the space
	def := netip.MustParsePrefix("::/0")
	type opt struct {
		mark  bool
		exp   uint64
		role  uint8
		space []vrec.Prefix
		dflt  string
	}
	build := func(o opt, self [33]byte, routeOf ...[33]byte) *Table {
		if o.role == 0 {
			o.role = vrec.RoleGateway
		}
		if o.dflt == "" {
			o.dflt = "::/0"
		}
		gb := vgrant(net, border, "2001:db8:b::/48", o.role, far)
		gb.Internet = o.mark
		gb.Expiry = o.exp
		gs := []*vrec.Grant{vgrant(net, me, "2001:db8:a::/48", vrec.RoleGateway, far), gb,
			vgrant(net, plain, "2001:db8:d::/48", vrec.RoleGateway, far), vgrant(net, faker, "2001:db8:f::/48", vrec.RoleGateway, 1),
			vgrant(net, key(5), "2001:db8:9000::/48", vrec.RoleGateway, far)}
		rs := []*vrec.Route{vroute(net, me, "2001:db8:a::/64", "[2001:db8:ffff::a]:1", nil, far)}
		for _, gw := range routeOf {
			r := vroute(net, gw, o.dflt, "[2001:db8:ffff::b]:1", nil, far)
			r.Prefixes = append(r.Prefixes, vrec.Prefix{Prefix: netip.MustParsePrefix("2001:db8:b::/64")})
			rs = append(rs, r)
		}
		ps := []Peering{{Peer: peer, Import: []netip.Prefix{netip.MustParsePrefix("2001:db8:c000::/48")}, Borders: [][33]byte{border}, Expiry: far}}
		return FromRecords(gs, rs, ps, o.space, self, 7)
	}
	good := opt{mark: true, exp: far, space: space}

	tab := build(good, me, border)
	if gw, v := tab.Next(out, 1, now, up); v != Unicast || gw != border {
		t.Fatalf("outside the network: verdict %d to %x", v, gw[:2])
	}
	for name, a := range map[string]netip.Addr{"another member's": inside, "an ended grant's": ended, "imported": imported, "a lapsed": lapsed, "a stray grant's": stray} {
		if gw, v := tab.Next(a, 1, now, up); gw == border && v == Unicast {
			t.Fatalf("%s address went to the Internet border", name)
		}
	}
	if _, v := tab.Next(lapsed, 1, now, up); v != NoPath {
		t.Fatalf("a lapsed address inside the space: verdict %d, want no path", v)
	}
	if gw, v := tab.Next(netip.MustParseAddr("2001:db8:b::1"), 1, now, up); v != Unicast || gw != border {
		t.Fatal("the border's own prefix")
	}
	if !slices.Contains(tab.Prefixes(now), def) {
		t.Fatalf("a member installs no default route: %v", tab.Prefixes(now))
	}
	if !tab.Internet(border, out, now) || tab.Internet(border, inside, now) || tab.Internet(border, imported, now) ||
		tab.Internet(border, ended, now) || tab.Internet(border, lapsed, now) || tab.Internet(border, stray, now) || tab.Internet(plain, out, now) || tab.Internet(me, out, now) {
		t.Fatal("who signs for an address outside the network is wrong")
	}
	if tab.Internet(border, netip.MustParseAddr("ff0e::1"), now) {
		t.Fatal("a group is outside the network")
	}
	if !tab.InternetBorder(border, now) || tab.InternetBorder(plain, now) {
		t.Fatal("InternetBorder")
	}
	// An IPv4 address written as IPv6 is read as IPv4.
	v4 := FromRecords(nil, nil, nil, []vrec.Prefix{{Prefix: netip.MustParsePrefix("192.0.2.0/24")}}, me, 7)
	if !v4.InSpace(netip.MustParseAddr("::ffff:192.0.2.1")) || !v4.InSpace(netip.MustParseAddr("192.0.2.1")) || v4.InSpace(netip.MustParseAddr("::ffff:192.0.3.1")) {
		t.Fatal("InSpace: an IPv4-mapped address")
	}
	if !tab.InSpace(lapsed) || tab.InSpace(out) || !tab.InSpace(netip.MustParseAddr("2001:db8::1")) {
		t.Fatal("InSpace")
	}
	// Down: no path, never the topic.
	if _, v := tab.Next(out, 1, now, func([33]byte) bool { return false }); v != NoPath {
		t.Fatalf("border down: verdict %d", v)
	}

	// At the border itself: local, and no default route installed.
	at := build(good, border, border)
	if _, v := at.Next(out, 1, now, up); v != Local {
		t.Fatalf("at the border: verdict %d", v)
	}
	if slices.Contains(at.Prefixes(now), def) {
		t.Fatal("the border installs the default route it publishes")
	}

	// Each of these leaves the default route out and gives no standing.
	for name, c := range map[string]*Table{
		"no Internet mark":            build(opt{exp: far, space: space}, me, border),
		"the mark has expired":        build(opt{mark: true, exp: 999, space: space}, me, border),
		"published by another member": build(good, me, plain),
		"no declared space":           build(opt{mark: true, exp: far}, me, border),
		"a role that is no gateway":   build(opt{mark: true, exp: far, role: 3, space: space}, me, border),
		"an IPv4 default":             build(opt{mark: true, exp: far, space: space, dflt: "0.0.0.0/0"}, me, border),
	} {
		if gw, v := c.Next(out, 1, now, up); v == Unicast {
			t.Errorf("%s: sent to %x", name, gw[:2])
		}
		if (name == "no Internet mark" || name == "the mark has expired" || name == "no declared space" || name == "a role that is no gateway") &&
			(c.Internet(border, out, now) || c.InternetBorder(border, now)) {
			t.Errorf("%s: the border has standing", name)
		}
		if c.Internet(plain, out, now) || slices.Contains(c.Prefixes(now), def) {
			t.Errorf("%s: standing to sign for the Internet", name)
		}
		if name != "the mark has expired" && len(c.out) != 0 {
			t.Errorf("%s: %d default routes kept", name, len(c.out))
		}
	}
	// With no declared space, nothing is outside: an address no one holds
	// goes to the topic, as before the Internet border.
	if c := build(opt{mark: true, exp: far}, me, border); c.Outside(out) {
		t.Fatal("outside with no declared space")
	}
	// A default route by peering never counts, even from a marked border.
	gb := vgrant(net, border, "2001:db8:b::/48", vrec.RoleBorder, far)
	gb.Internet = true
	byPeering := vroute(net, border, "::/0", "[2001:db8:ffff::b]:1", &peer, far)
	pp := FromRecords([]*vrec.Grant{vgrant(net, me, "2001:db8:a::/48", vrec.RoleGateway, far), gb},
		[]*vrec.Route{byPeering}, []Peering{{Peer: peer, Import: []netip.Prefix{def}, Borders: [][33]byte{border}, Expiry: far}}, space, me, 7)
	if gw, v := pp.Next(out, 1, now, up); v == Unicast && gw == border {
		t.Fatal("a default route by peering was used")
	}
	if slices.Contains(pp.Prefixes(now), def) || len(pp.out) != 0 {
		t.Fatal("a default route by peering was installed")
	}
	// With no default route, an outside address goes to the topic, as before.
	if _, v := build(good, me).Next(out, 1, now, up); v != Topic {
		t.Fatalf("no default route: verdict %d", v)
	}
}
