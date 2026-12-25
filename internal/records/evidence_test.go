package records

import (
	"context"
	"errors"
	"net/netip"
	"testing"
	"time"

	"github.com/lightwebinc/bvpc/evidence"
	"github.com/lightwebinc/bvpc/evidence/evtest"
	"github.com/lightwebinc/bvpc/vrec"

	"github.com/lightwebinc/bgateway/internal/records/rectest"
)

// kind2Grant is the owner's grant of b's prefix to b by evidence kind 2,
// with evidence for b's key.
func (r *rig) kind2Grant(seq uint64) []byte {
	r.t.Helper()
	g := rectest.Grant(r.net.ID, r.b.ID, "b", r.pb, 64, seq, r.later)
	ev, err := evtest.Kind2(r.b.ID, 64500, []vrec.Prefix{{Prefix: netip.MustParsePrefix(r.pb)}}, time.Now().Add(-time.Hour), time.Now().Add(24*time.Hour))
	if err != nil {
		r.t.Fatal(err)
	}
	g.Evidence, g.EvidenceData, g.AS, g.HasAS = vrec.EvidenceAttestation, ev, 64500, true
	return r.owner.Carry(r.t, g)
}

// TestEvidenceKind2: b's grant is by evidence kind 2. A gateway whose
// checker accepts the evidence links to b and carries b's prefix; one with
// no checker, a checker with no validator, or a validator that refuses or
// is down refuses b's route (evidence_rsc), grants b nothing, and counts
// the grant.
func TestEvidenceKind2(t *testing.T) {
	r := newRig(t)
	accept := &evidence.Checker{Validators: []evidence.Validator{&evidence.Fake{}}}
	h1 := rectest.NewHostEvidence(t, r.net.Topic, r.net.Proof, r.tr, nil, accept)
	h2 := rectest.NewHostEvidence(t, r.net.Topic, r.net.Proof, r.tr, nil, accept)
	recs := [][]byte{r.network(1, r.later), r.grant(r.a, r.pa, 1, r.later), r.kind2Grant(1),
		r.route(r.a, "a", "2001:db8:a::/64", "[2001:db8:ffff::a]:8750", 1, r.later), r.route(r.b, "b", "2001:db8:b::/64", r.locB, 1, r.later)}
	h1.Must(recs...)
	h2.Must(recs...)

	revoked := &evidence.Refusal{Reason: evidence.ReasonRevoked, Err: errors.New("certificate has been revoked")}
	for _, tc := range []struct {
		name string
		ev   vrec.GrantVerifier
		ok   bool
	}{
		{"accepted", &evidence.Checker{Validators: []evidence.Validator{&evidence.Fake{}, &evidence.Fake{}}}, true},
		{"no checker", nil, false},
		{"no validator", &evidence.Checker{}, false},
		{"revoked", &evidence.Checker{Validators: []evidence.Validator{&evidence.Fake{}, &evidence.Fake{Err: revoked}}}, false},
		{"validator down", &evidence.Checker{Validators: []evidence.Validator{&evidence.Fake{Err: errors.New("exec: not found")}}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := r.source(t.TempDir(), nil, h1.URL, h2.URL)
			s.cfg.Evidence = tc.ev
			if err := s.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			tab := s.Table()
			got := tab.Member(r.b.ID, time.Now()) && has(tab, r.prefB) && peer(tab, r.b.ID) != nil
			if got != tc.ok || !tab.Member(r.a.ID, time.Now()) {
				t.Fatalf("b carried %v, want %v: prefixes %v", got, tc.ok, tab.Prefixes(time.Now()))
			}
			refused, unchecked := uint64(2), uint64(1) // b's route from each host
			if tc.ok {
				refused, unchecked = 0, 0
			}
			want(t, s, "records_grants", 2)
			want(t, s, "records_refused_host_"+vrec.ReasonEvidence, refused)
			want(t, s, "records_grants_unchecked", unchecked)
		})
	}
}

// TestEvidenceAtHost: an overlay host with no validator refuses b's route
// under its kind 2 grant (evidence_rsc); it never reaches a gateway.
func TestEvidenceAtHost(t *testing.T) {
	r := newRig(t)
	h := r.host()
	h.Must(r.network(1, r.later), r.kind2Grant(1))
	err := h.Submit(r.route(r.b, "b", "2001:db8:b::/64", r.locB, 1, r.later))
	if err == nil {
		t.Fatal("the host took a route under kind 2 evidence it cannot check")
	}
}
