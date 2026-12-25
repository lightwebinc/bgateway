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
// addresses outside the network, and what the network holds never goes
// there; only that gateway signs for, and is sent, addresses outside the
// network.
func TestInternetBorder(t *testing.T) {
	var net, peer [32]byte
	net[0], peer[0] = 1, 2
	me, border, plain, faker := key(1), key(2), key(3), key(4)
	now := time.Unix(1000, 0)
	const far = 1 << 40
	up := func([33]byte) bool { return true }
	out, inside := netip.MustParseAddr("2001:db8:ee::1"), netip.MustParseAddr("2001:db8:d::1")
	ended := netip.MustParseAddr("2001:db8:f::1")
	imported := netip.MustParseAddr("2001:db8:c::1")
	def := netip.MustParsePrefix("::/0")
	build := func(mark bool, exp uint64, self [33]byte, routeOf ...[33]byte) *Table {
		gb := vgrant(net, border, "2001:db8:b::/48", vrec.RoleGateway, far)
		gb.Internet = mark
		gb.Expiry = exp
		gs := []*vrec.Grant{vgrant(net, me, "2001:db8:a::/48", vrec.RoleGateway, far), gb,
			vgrant(net, plain, "2001:db8:d::/48", vrec.RoleGateway, far), vgrant(net, faker, "2001:db8:f::/48", vrec.RoleGateway, 1)}
		rs := []*vrec.Route{vroute(net, me, "2001:db8:a::/64", "[2001:db8:ffff::a]:1", nil, far)}
		for _, gw := range routeOf {
			r := vroute(net, gw, "::/0", "[2001:db8:ffff::b]:1", nil, far)
			r.Prefixes = append(r.Prefixes, vrec.Prefix{Prefix: netip.MustParsePrefix("2001:db8:b::/64")})
			rs = append(rs, r)
		}
		ps := []Peering{{Peer: peer, Import: []netip.Prefix{netip.MustParsePrefix("2001:db8:c::/48")}, Borders: [][33]byte{border}, Expiry: far}}
		return FromRecords(gs, rs, ps, self, 7)
	}

	tab := build(true, far, me, border)
	if gw, v := tab.Next(out, 1, now, up); v != Unicast || gw != border {
		t.Fatalf("outside the network: verdict %d to %x", v, gw[:2])
	}
	for name, a := range map[string]netip.Addr{"another member's": inside, "an ended grant's": ended, "imported": imported} {
		if gw, v := tab.Next(a, 1, now, up); gw == border && v == Unicast {
			t.Fatalf("%s address went to the Internet border", name)
		}
	}
	if gw, v := tab.Next(netip.MustParseAddr("2001:db8:b::1"), 1, now, up); v != Unicast || gw != border {
		t.Fatal("the border's own prefix")
	}
	if !slices.Contains(tab.Prefixes(now), def) {
		t.Fatalf("a member installs no default route: %v", tab.Prefixes(now))
	}
	if !tab.Internet(border, out, now) || tab.Internet(border, inside, now) || tab.Internet(border, imported, now) ||
		tab.Internet(border, ended, now) || tab.Internet(plain, out, now) || tab.Internet(me, out, now) {
		t.Fatal("who signs for an address outside the network is wrong")
	}
	if tab.Internet(border, netip.MustParseAddr("ff0e::1"), now) {
		t.Fatal("a group is outside the network")
	}
	if !tab.InternetBorder(border, now) || tab.InternetBorder(plain, now) {
		t.Fatal("InternetBorder")
	}
	// Down: no path, never the topic.
	if _, v := tab.Next(out, 1, now, func([33]byte) bool { return false }); v != NoPath {
		t.Fatalf("border down: verdict %d", v)
	}

	// At the border itself: local, and no default route installed.
	at := build(true, far, border, border)
	if _, v := at.Next(out, 1, now, up); v != Local {
		t.Fatalf("at the border: verdict %d", v)
	}
	if slices.Contains(at.Prefixes(now), def) {
		t.Fatal("the border installs the default route it publishes")
	}

	// Each of these leaves the default route out and gives no standing.
	for name, c := range map[string]*Table{
		"no Internet mark":            build(false, far, me, border),
		"the mark has expired":        build(true, 999, me, border),
		"published by another member": build(true, far, me, plain),
	} {
		if gw, v := c.Next(out, 1, now, up); v == Unicast {
			t.Errorf("%s: sent to %x", name, gw[:2])
		}
		if (name != "published by another member" && c.Internet(border, out, now)) || c.Internet(plain, out, now) || slices.Contains(c.Prefixes(now), def) {
			t.Errorf("%s: standing to sign for the Internet", name)
		}
	}
	// A default route by peering never counts, even from a marked border.
	gb := vgrant(net, border, "2001:db8:b::/48", vrec.RoleBorder, far)
	gb.Internet = true
	byPeering := vroute(net, border, "::/0", "[2001:db8:ffff::b]:1", &peer, far)
	pp := FromRecords([]*vrec.Grant{vgrant(net, me, "2001:db8:a::/48", vrec.RoleGateway, far), gb},
		[]*vrec.Route{byPeering}, []Peering{{Peer: peer, Import: []netip.Prefix{def}, Borders: [][33]byte{border}, Expiry: far}}, me, 7)
	if gw, v := pp.Next(out, 1, now, up); v == Unicast && gw == border {
		t.Fatal("a default route by peering was used")
	}
	if slices.Contains(pp.Prefixes(now), def) {
		t.Fatal("a default route by peering was installed")
	}
	// With no default route, an outside address goes to the topic, as before.
	if _, v := build(true, far, me).Next(out, 1, now, up); v != Topic {
		t.Fatalf("no default route: verdict %d", v)
	}
}
