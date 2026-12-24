package fwd

import (
	"net/netip"
	"testing"
	"time"
)

func hasPeer(ps []Peer, k [33]byte) bool {
	for _, p := range ps {
		if p.Key == k {
			return true
		}
	}
	return false
}

// The gateways of this gateway's site: never among the peers, never a next
// hop, and of the site only while they name it in a live route. One that
// holds no grant overlapping one of this gateway's is listed.
func TestSiteGateways(t *testing.T) {
	gt := table()
	// b2 also holds a prefix of its own, and c names site b with a grant
	// that overlaps nothing of b1's.
	gt.Grants = append(gt.Grants, grant(gwB2, end, gp("2001:db8:d::/48", 64)))
	gt.Routes = append(gt.Routes, rt(gwB2, "b", 100, end, "[2001:db8:ffff::b2]:8750", "2001:db8:d::/64"))
	gt.Routes[3].Site = []byte("b")
	tab, err := New(gt, gwB1, 7, t0)
	if err != nil {
		t.Fatal(err)
	}
	if string(tab.Site()) != "b" {
		t.Fatalf("site %q", tab.Site())
	}
	if hasPeer(tab.Peers(), gwB2) || hasPeer(tab.Peers(), gwC) || !hasPeer(tab.Peers(), gwA) {
		t.Fatalf("peers %+v", tab.Peers())
	}
	if len(tab.Unbound()) != 1 || tab.Unbound()[0] != gwC || tab.TwoSites() != 0 {
		t.Fatalf("unbound %x", tab.Unbound())
	}
	if !tab.SameSite(gwB2, t0) || !tab.SameSite(gwC, t0) {
		t.Fatal("who is of the site")
	}
	if tab.SameSite(gwA, t0) || tab.SameSite(gwB1, t0) {
		t.Fatal("a gateway of another site, or this gateway, is of the site")
	}
	// What only another gateway of the site routes is the site's own.
	for _, dst := range []string{"2001:db8:b::9", "2001:db8:d::9", "2001:db8:c::9"} {
		if gw, v := tab.Next(netip.MustParseAddr(dst), 1, t0, all); v != Local || gw != ([33]byte{}) {
			t.Fatalf("%s: verdict %d to %x", dst, v, gw[:4])
		}
	}
	for _, p := range tab.Prefixes(t0) {
		if p.String() != "2001:db8:a::/64" {
			t.Fatalf("installs %v", p)
		}
	}
	// Site a has one gateway.
	ta, _ := New(gt, gwA, 7, t0)
	if string(ta.Site()) != "a" || len(ta.Peers()) != 3 || len(ta.Unbound()) != 0 {
		t.Fatalf("site a: peers %d", len(ta.Peers()))
	}

	// b2's grant for the site's prefix ends early: it still names the site
	// in a live route, and is of the site until its routes end too.
	early := table()
	early.Grants[2].Expiry = end - 500
	early.Grants = append(early.Grants, grant(gwB2, end, gp("2001:db8:d::/48", 64)))
	early.Routes = append(early.Routes, rt(gwB2, "b", 100, end-200, "[2001:db8:ffff::b2]:8750", "2001:db8:d::/64"))
	te, _ := New(early, gwB1, 7, t0)
	for _, c := range []struct {
		at   int64
		same bool
	}{{0, true}, {499, true}, {500, true}, {799, true}, {800, false}} {
		now := t0.Add(time.Duration(c.at) * time.Second)
		if te.SameSite(gwB2, now) != c.same {
			t.Fatalf("%d seconds in: of the site %v", c.at, te.SameSite(gwB2, now))
		}
	}
	// A route that ends while the grants live: no longer of the site.
	short := table()
	short.Routes[2].Expiry = end - 500
	ts, _ := New(short, gwB1, 7, t0)
	if at := t0.Add(600 * time.Second); ts.SameSite(gwB2, at) || !ts.SameSite(gwB2, t0) {
		t.Fatal("a gateway whose route ended is of the site")
	}
	// A gateway with no grant has no link of any kind.
	none := table()
	none.Grants = append(none.Grants[:1:1], none.Grants[2:]...)
	if tn := build(none, gwB1, 7); len(tn.Peers()) != 0 {
		t.Fatal("a gateway with no grant has links")
	}
}

// A gateway's routes name one site. One that names none has no site: no
// gateway is of it. One whose routes name two is at neither: every route of
// its is left out, at every gateway, and it is counted. A route that names
// no site is at the site its gateway's other routes name.
func TestSiteNames(t *testing.T) {
	// No site named by b1: b2 is a gateway like any other.
	gt := table()
	gt.Routes[1].Site = nil
	tab, _ := New(gt, gwB1, 7, t0)
	if len(tab.Site()) != 0 || !hasPeer(tab.Peers(), gwB2) || tab.SameSite(gwB2, t0) {
		t.Fatalf("no site: peers %v", tab.Peers())
	}
	// b2 names two sites.
	gt = table()
	gt.Grants = append(gt.Grants, grant(gwB2, end, gp("2001:db8:d::/48", 64)))
	gt.Routes = append(gt.Routes, rt(gwB2, "x", 100, end, "[2001:db8:ffff::b2]:8750", "2001:db8:d::/64"))
	for _, self := range [][33]byte{gwA, gwB1} {
		tab, _ = New(gt, self, 7, t0)
		if tab.TwoSites() != 1 || hasPeer(tab.Peers(), gwB2) || tab.SameSite(gwB2, t0) {
			t.Fatalf("at %x: two sites %d, peers %v", self[:4], tab.TwoSites(), tab.Peers())
		}
		if gw, v := tab.Next(netip.MustParseAddr("2001:db8:d::9"), 1, t0, all); v == Unicast || v == Topic {
			t.Fatalf("at %x: a prefix only the refused gateway routes: verdict %d to %x", self[:4], v, gw[:4])
		}
	}
	// At the gateway itself: it has no site.
	tab, _ = New(gt, gwB2, 7, t0)
	if len(tab.Site()) != 0 || tab.TwoSites() != 1 || tab.SameSite(gwB1, t0) {
		t.Fatalf("the gateway that names two sites: site %q", tab.Site())
	}
	// A route of b2's that names no site is at site b, as its other is.
	gt = table()
	gt.Grants = append(gt.Grants, grant(gwB2, end, gp("2001:db8:d::/48", 64)))
	gt.Routes = append(gt.Routes, rt(gwB2, "", 100, end, "[2001:db8:ffff::b2]:8750", "2001:db8:d::/64"))
	tab, _ = New(gt, gwB1, 7, t0)
	if tab.TwoSites() != 0 || !tab.SameSite(gwB2, t0) || hasPeer(tab.Peers(), gwB2) {
		t.Fatalf("a route with no site: peers %v", tab.Peers())
	}
	if _, v := tab.Next(netip.MustParseAddr("2001:db8:d::9"), 1, t0, all); v != Local {
		t.Fatalf("a route with no site of a gateway of this site: verdict %d", v)
	}
}
