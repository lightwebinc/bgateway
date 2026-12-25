package records

import (
	"context"
	"errors"
	"net/netip"
	"sync"
	"sync/atomic"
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

// flip is a checker whose answer the test sets, and which can be made to
// hang until let go.
type flip struct {
	mu    sync.Mutex
	err   error
	hang  chan struct{}
	asked atomic.Int64
}

func (f *flip) set(err error, hang chan struct{}) {
	f.mu.Lock()
	f.err, f.hang = err, hang
	f.mu.Unlock()
}

func (f *flip) VerifyGrant(*vrec.Grant, time.Time) error {
	f.asked.Add(1)
	f.mu.Lock()
	err, hang := f.err, f.hang
	f.mu.Unlock()
	if hang != nil {
		<-hang
	}
	return err
}

func (r *rig) evidenceSource(t *testing.T, ev vrec.GrantVerifier) (*Source, *atomic.Int64) {
	t.Helper()
	accept := &evidence.Checker{Validators: []evidence.Validator{&evidence.Fake{}}}
	h1 := rectest.NewHostEvidence(t, r.net.Topic, r.net.Proof, r.tr, nil, accept)
	h2 := rectest.NewHostEvidence(t, r.net.Topic, r.net.Proof, r.tr, nil, accept)
	recs := [][]byte{r.network(1, r.later), r.grant(r.a, r.pa, 1, r.later), r.kind2Grant(1),
		r.route(r.a, "a", "2001:db8:a::/64", "[2001:db8:ffff::a]:8750", 1, r.later), r.route(r.b, "b", "2001:db8:b::/64", r.locB, 1, r.later)}
	h1.Must(recs...)
	h2.Must(recs...)
	var ahead atomic.Int64
	now := func() time.Time { return time.Now().Add(time.Duration(ahead.Load())) }
	s := r.source(t.TempDir(), now, h1.URL, h2.URL)
	s.cfg.Evidence = ev
	return s, &ahead
}

// TestEvidenceDownAtStart: the validator is down when the gateway starts,
// so b's route waits (evidence_rsc, not yet). Once the validator answers
// and the short verdict on its silence has run out, a poll brings b's
// prefix in.
func TestEvidenceDownAtStart(t *testing.T) {
	r := newRig(t)
	f := &flip{}
	f.set(&evidence.Refusal{Reason: evidence.ReasonValidatorDown, Err: errors.New("exec: not found")}, nil)
	s, ahead := r.evidenceSource(t, f)
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if has(s.Table(), r.prefB) {
		t.Fatal("b carried with the validator down")
	}
	f.set(nil, nil)
	ahead.Store(int64(EvidenceDownTTL + time.Second))
	s.Poll(ctx)
	if tab := s.Table(); !has(tab, r.prefB) {
		t.Fatalf("b not carried once the validator answered: %v", tab.Prefixes(time.Now()))
	}
}

// TestEvidenceRevoked: b's evidence is accepted, then revoked. With no
// record changed, b's prefix is gone once the acceptance has run out,
// whether a poll or Run's timer gets there first.
func TestEvidenceRevoked(t *testing.T) {
	for _, by := range []string{"poll", "run"} {
		t.Run(by, func(t *testing.T) {
			r := newRig(t)
			f := &flip{}
			s, ahead := r.evidenceSource(t, f)
			s.cfg.EvidenceTTL = time.Minute
			ctx := context.Background()
			if err := s.Start(ctx); err != nil {
				t.Fatal(err)
			}
			if !has(s.Table(), r.prefB) {
				t.Fatal("b not carried")
			}
			f.set(&evidence.Refusal{Reason: evidence.ReasonRevoked, Err: errors.New("revoked")}, nil)
			s.Poll(ctx)
			s.recheck(ctx)
			if !has(s.Table(), r.prefB) {
				t.Fatal("b dropped before its acceptance ran out")
			}
			ahead.Store(int64(time.Minute + time.Second))
			if by == "poll" {
				s.Poll(ctx)
			} else {
				s.recheck(ctx)
			}
			if tab := s.Table(); has(tab, r.prefB) {
				t.Fatalf("b carried after its evidence was revoked: %v", tab.Prefixes(time.Now()))
			}
		})
	}
}

// TestEvidenceHung: a validator that hangs holds up the one asking, never
// the lock: the table, Peering and Expire answer at once, and each grant
// is asked about once.
func TestEvidenceHung(t *testing.T) {
	r := newRig(t)
	f := &flip{}
	s, ahead := r.evidenceSource(t, f)
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	asked := f.asked.Load()
	hang := make(chan struct{})
	f.set(nil, hang)
	ahead.Store(int64(DefaultEvidenceTTL + time.Second))
	done := make(chan struct{})
	go func() { s.Poll(ctx); close(done) }()
	for f.asked.Load() == asked {
		time.Sleep(time.Millisecond)
	}
	began := time.Now()
	s.Expire()
	s.Peering([32]byte{})
	_ = s.Table()
	if d := time.Since(began); d > time.Second {
		t.Fatalf("held up %v behind a hung validator", d)
	}
	close(hang)
	<-done
	if n := f.asked.Load() - asked; n != 1 {
		t.Fatalf("the grant was asked about %d times in a round, want 1", n)
	}
	if !has(s.Table(), r.prefB) {
		t.Fatal("b not carried")
	}
}

// TestEvidenceRestart: b's route kept on disk comes back in force at a
// restart with no host answering, once its evidence is checked.
func TestEvidenceRestart(t *testing.T) {
	r := newRig(t)
	f := &flip{}
	s, _ := r.evidenceSource(t, f)
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	again := r.source(s.cfg.Dir, nil, "http://127.0.0.1:1")
	again.cfg.Evidence = f
	if err := again.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if tab := again.Table(); !has(tab, r.prefB) {
		t.Fatalf("b not carried after a restart: %v", tab.Prefixes(time.Now()))
	}
}
