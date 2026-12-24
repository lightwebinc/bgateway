package fwd

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"testing"
	"time"
)

// The forwarder's rule, as docs/site.md gives it: the values here were
// computed outside this package (SHA-256 over the bytes the document lists).
func TestRankVector(t *testing.T) {
	network := sha256.Sum256([]byte("tm_site_forwarder"))
	if hex.EncodeToString(network[:]) != "b9031d4c3b4e74b92087385f7ce02c15a0a9b0eaf89f1602da905e4979fb2c84" {
		t.Fatal("the network")
	}
	var k1, k2 [33]byte
	copy(k1[:], append([]byte{2}, bytes.Repeat([]byte{0x11}, 32)...))
	copy(k2[:], append([]byte{3}, bytes.Repeat([]byte{0x22}, 32)...))
	for _, c := range []struct {
		period uint64
		r1, r2 string
	}{
		{0, "553e511e7633c717129faabe7840aa4d4a833df770ec1bdca29433c131a54e12", "53ad4f0f17a6630dff1f9ed9e80b9c9a56c29d487b6182b360fe7e97e1723ce4"},
		{491520, "a5e2deee0eb5787c2402e39f63d16fab481f7e39a82b7d0f415e878c5c02dd2b", "c109e4e024990afd35ff5726a4b2023e5d46af68a9fe27ed83176ae95bc07e0d"},
		{491521, "592983d506213c456c7b3a9d020337d7d324e0ae0eed31fd884eabd169b4bb0a", "63e0754a432210c533383622861a78cd7876028d6b991f895e9f48e4137d1f2e"},
	} {
		r1, r2 := Rank(network, k1, c.period), Rank(network, k2, c.period)
		if hex.EncodeToString(r1[:]) != c.r1 || hex.EncodeToString(r2[:]) != c.r2 {
			t.Fatalf("period %d: %x %x", c.period, r1, r2)
		}
	}
	// The period number: unix seconds over the period's seconds, rounded
	// down. In period 0 the second key ranks lower, in the two others the
	// first.
	for _, c := range []struct {
		at     uint64
		period time.Duration
		want   uint64
	}{{1769472000, time.Hour, 491520}, {1769475599, time.Hour, 491520}, {1769475600, time.Hour, 491521}, {0, time.Hour, 0},
		{3599, time.Hour, 0}, {7, 500 * time.Millisecond, 7}, {7, 0, 7}, {601, 2 * time.Minute, 5}} {
		if got := PeriodNumber(c.at, c.period); got != c.want {
			t.Fatalf("second %d of a period of %s: period %d, want %d", c.at, c.period, got, c.want)
		}
	}
}

func hasPeer(ps []Peer, k [33]byte) bool {
	for _, p := range ps {
		if p.Key == k {
			return true
		}
	}
	return false
}

// The gateways of this gateway's site: never among the peers, never a next
// hop, and counted for the forwarder only while they name the site in a
// live route and hold a live grant that overlaps one of this gateway's.
func TestSiteMates(t *testing.T) {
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
	if string(tab.Site()) != "b" || len(tab.Mates()) != 1 || tab.Mates()[0].Key != gwB2 || !tab.Mates()[0].Control || len(tab.Mates()[0].Locators) != 1 {
		t.Fatalf("site %q, mates %+v", tab.Site(), tab.Mates())
	}
	if hasPeer(tab.Peers(), gwB2) || hasPeer(tab.Peers(), gwC) || !hasPeer(tab.Peers(), gwA) || tab.Peers()[0].Control {
		t.Fatalf("peers %+v", tab.Peers())
	}
	if len(tab.Unbound()) != 1 || tab.Unbound()[0] != gwC || tab.TwoSites() != 0 {
		t.Fatalf("unbound %x", tab.Unbound())
	}
	if !tab.SameSite(gwB2, t0) || !tab.Mate(gwB2, t0) || !tab.SameSite(gwC, t0) || tab.Mate(gwC, t0) {
		t.Fatal("who is of the site, and who counts")
	}
	if tab.SameSite(gwA, t0) || tab.Mate(gwA, t0) || tab.SameSite(gwB1, t0) || tab.Mate(gwB1, t0) {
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
	if string(ta.Site()) != "a" || len(ta.Mates()) != 0 || len(ta.Peers()) != 3 || len(ta.Unbound()) != 0 {
		t.Fatalf("site a: mates %v, peers %d", ta.Mates(), len(ta.Peers()))
	}

	// b2's grant for the site's prefix ends early: it still names the site
	// in a live route, and no longer counts. Then its routes end too.
	early := table()
	early.Grants[2].Expiry = end - 500
	early.Grants = append(early.Grants, grant(gwB2, end, gp("2001:db8:d::/48", 64)))
	early.Routes = append(early.Routes, rt(gwB2, "b", 100, end-200, "[2001:db8:ffff::b2]:8750", "2001:db8:d::/64"))
	te, _ := New(early, gwB1, 7, t0)
	for _, c := range []struct {
		at         int64
		same, mate bool
	}{{0, true, true}, {499, true, true}, {500, true, false}, {799, true, false}, {800, false, false}} {
		now := t0.Add(time.Duration(c.at) * time.Second)
		if te.SameSite(gwB2, now) != c.same || te.Mate(gwB2, now) != c.mate {
			t.Fatalf("%d seconds in: of the site %v, counts %v", c.at, te.SameSite(gwB2, now), te.Mate(gwB2, now))
		}
	}
	// A route that ends while the grants live: not of the site, and it
	// does not count, though the grants still overlap.
	short := table()
	short.Routes[2].Expiry = end - 500
	ts, _ := New(short, gwB1, 7, t0)
	if at := t0.Add(600 * time.Second); ts.SameSite(gwB2, at) || ts.Mate(gwB2, at) || !ts.Mate(gwB2, t0) {
		t.Fatal("a gateway whose route ended counts for the site")
	}
	// This gateway's own grant for the site's prefix ends early while
	// another grant of its lives: b2 no longer counts.
	own := table()
	own.Grants[1].Expiry = end - 500
	own.Grants = append(own.Grants, grant(gwB1, end, gp("2001:db8:d::/48", 64)))
	to, _ := New(own, gwB1, 7, t0)
	if !to.Mate(gwB2, t0.Add(499*time.Second)) || to.Mate(gwB2, t0.Add(500*time.Second)) || !to.SameSite(gwB2, t0.Add(500*time.Second)) {
		t.Fatal("a grant of this gateway's that ended still binds it to the site")
	}
	// A gateway with no grant has no link of any kind.
	none := table()
	none.Grants = append(none.Grants[:1:1], none.Grants[2:]...)
	if tn := build(none, gwB1, 7); len(tn.Mates()) != 0 || len(tn.Peers()) != 0 {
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
	if len(tab.Site()) != 0 || len(tab.Mates()) != 0 || !hasPeer(tab.Peers(), gwB2) || tab.SameSite(gwB2, t0) {
		t.Fatalf("no site: mates %v", tab.Mates())
	}
	// b2 names two sites.
	gt = table()
	gt.Grants = append(gt.Grants, grant(gwB2, end, gp("2001:db8:d::/48", 64)))
	gt.Routes = append(gt.Routes, rt(gwB2, "x", 100, end, "[2001:db8:ffff::b2]:8750", "2001:db8:d::/64"))
	for _, self := range [][33]byte{gwA, gwB1} {
		tab, _ = New(gt, self, 7, t0)
		if tab.TwoSites() != 1 || hasPeer(tab.Peers(), gwB2) || len(tab.Mates()) != 0 || tab.SameSite(gwB2, t0) {
			t.Fatalf("at %x: two sites %d, peers %v, mates %v", self[:4], tab.TwoSites(), tab.Peers(), tab.Mates())
		}
		if gw, v := tab.Next(netip.MustParseAddr("2001:db8:d::9"), 1, t0, all); v == Unicast || v == Topic {
			t.Fatalf("at %x: a prefix only the refused gateway routes: verdict %d to %x", self[:4], v, gw[:4])
		}
	}
	// At the gateway itself: it has no site, and so no link of one.
	tab, _ = New(gt, gwB2, 7, t0)
	if len(tab.Site()) != 0 || tab.TwoSites() != 1 || len(tab.Mates()) != 0 || tab.SameSite(gwB1, t0) {
		t.Fatalf("the gateway that names two sites: site %q, mates %v", tab.Site(), tab.Mates())
	}
	// A route of b2's that names no site is at site b, as its other is.
	gt = table()
	gt.Grants = append(gt.Grants, grant(gwB2, end, gp("2001:db8:d::/48", 64)))
	gt.Routes = append(gt.Routes, rt(gwB2, "", 100, end, "[2001:db8:ffff::b2]:8750", "2001:db8:d::/64"))
	tab, _ = New(gt, gwB1, 7, t0)
	if tab.TwoSites() != 0 || len(tab.Mates()) != 1 || hasPeer(tab.Peers(), gwB2) {
		t.Fatalf("a route with no site: mates %v, peers %v", tab.Mates(), tab.Peers())
	}
	if _, v := tab.Next(netip.MustParseAddr("2001:db8:d::9"), 1, t0, all); v != Local {
		t.Fatalf("a route with no site of a gateway of this site: verdict %d", v)
	}
}
