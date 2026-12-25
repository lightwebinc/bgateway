package records

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/lightwebinc/bvpc/evidence"
	"github.com/lightwebinc/bvpc/vrec"

	"github.com/lightwebinc/bgateway/internal/fwd"
	"github.com/lightwebinc/bgateway/internal/records/rectest"
)

// internetHosts serves the network record declaring 2001:db8::/36, a's
// grant and route, b's grant (bg) and route, and c's grant marked as the
// Internet border with a route holding c's prefix and ::/0.
func (r *rig) internetHosts(t *testing.T, bg []byte, far time.Time) []string {
	t.Helper()
	n := rectest.Network(r.net.ID, 1400, 3600, false, 1, far)
	n.Space = []vrec.Prefix{{Prefix: netip.MustParsePrefix("2001:db8::/36")}}
	gc := rectest.Grant(r.net.ID, r.c.ID, "c", r.pc, 64, 1, far)
	gc.Internet = true
	rc := rectest.Route(r.net.ID, r.c.ID, "c", "2001:db8:c::/64", r.locC, 1, far)
	rc.Prefixes = append(rc.Prefixes, vrec.Prefix{Prefix: netip.MustParsePrefix("::/0")})
	recs := [][]byte{r.owner.Carry(t, n), r.grant(r.a, r.pa, 1, far), bg, r.owner.Carry(t, gc),
		r.route(r.a, "a", "2001:db8:a::/64", "[2001:db8:ffff::a]:8750", 1, far), r.route(r.b, "b", "2001:db8:b::/64", r.locB, 1, far),
		r.c.Carry(t, rc)}
	var urls []string
	for range 2 {
		h := rectest.NewHostEvidence(t, r.net.Topic, r.net.Proof, r.tr, nil, &evidence.Checker{Validators: []evidence.Validator{&evidence.Fake{}}})
		h.Must(recs...)
		urls = append(urls, h.URL)
	}
	return urls
}

// TestInternetLapsedMember: b's grant ends, or its evidence lapses past
// the TTL and grace. b's address stays inside the declared space: it has
// no path, never goes to the Internet border, and the border may not sign
// for it. An address outside the space still goes to the border.
func TestInternetLapsedMember(t *testing.T) {
	up := func([33]byte) bool { return true }
	bAddr, out := netip.MustParseAddr("2001:db8:b::1"), netip.MustParseAddr("2001:db8:8000::1")
	check := func(t *testing.T, r *rig, s *Source, at time.Time, lapsed bool) {
		t.Helper()
		tab := s.Table()
		if gw, v := tab.Next(out, 1, at, up); v != fwd.Unicast || gw != r.c.ID {
			t.Fatalf("outside the space: verdict %d to %x, want the border", v, gw[:4])
		}
		gw, v := tab.Next(bAddr, 1, at, up)
		switch {
		case !lapsed && (v != fwd.Unicast || gw != r.b.ID):
			t.Fatalf("b in force: verdict %d to %x", v, gw[:4])
		case lapsed && v != fwd.NoPath:
			t.Fatalf("b lapsed: verdict %d to %x, want no path", v, gw[:4])
		}
		if tab.Outside(bAddr) || tab.Internet(r.c.ID, bAddr, at) {
			t.Fatal("b's address is outside the network")
		}
	}
	t.Run("grant ends", func(t *testing.T) {
		r := newRig(t)
		far := time.Now().Add(3 * time.Hour)
		c := &clock{}
		s := r.source(t.TempDir(), c.now, r.internetHosts(t, r.grant(r.b, r.pb, 1, r.later), far)...)
		if err := s.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		check(t, r, s, c.now(), false)
		c.set(2 * time.Hour)
		s.Expire()
		check(t, r, s, c.now(), true)
	})
	t.Run("evidence lapses", func(t *testing.T) {
		r := newRig(t)
		far := time.Now().Add(3 * time.Hour)
		f := &flip{}
		c := &clock{}
		s := r.source(t.TempDir(), c.now, r.internetHosts(t, r.kind2Grant(1), far)...)
		s.cfg.Evidence = f
		s.cfg.EvidenceTTL, s.cfg.EvidenceGrace = time.Minute, time.Minute
		ctx := context.Background()
		if err := s.Start(ctx); err != nil {
			t.Fatal(err)
		}
		check(t, r, s, c.now(), false)
		hang := make(chan struct{})
		defer close(hang)
		f.set(nil, hang)
		c.set(2*time.Minute + time.Second)
		go s.Poll(ctx)
		for f.asked.Load() < 2 {
			time.Sleep(time.Millisecond)
		}
		s.Expire()
		check(t, r, s, c.now(), true)
	})
}
