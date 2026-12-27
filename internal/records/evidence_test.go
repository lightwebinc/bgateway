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

	revoked := &evidence.Refusal{Reason: evidence.ReasonInvalid, Err: errors.New("certificate has been revoked")}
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
// hang until let go. It says nothing of when its verdict was made: each is
// taken as made when asked.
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

var (
	errDown    = &evidence.Refusal{Reason: evidence.ReasonValidatorDown, Err: errors.New("exec: not found")}
	errRevoked = &evidence.Refusal{Reason: evidence.ReasonInvalid, Err: errors.New("certificate has been revoked")}
)

// clock is a test's time: now plus what it was moved on.
type clock struct{ ahead atomic.Int64 }

func (c *clock) now() time.Time      { return time.Now().Add(time.Duration(c.ahead.Load())) }
func (c *clock) set(d time.Duration) { c.ahead.Store(int64(d)) }
func (r *rig) evidenceHosts(t *testing.T) []string {
	t.Helper()
	accept := &evidence.Checker{Validators: []evidence.Validator{&evidence.Fake{}}}
	h1 := rectest.NewHostEvidence(t, r.net.Topic, r.net.Proof, r.tr, nil, accept)
	h2 := rectest.NewHostEvidence(t, r.net.Topic, r.net.Proof, r.tr, nil, accept)
	recs := [][]byte{r.network(1, r.later), r.grant(r.a, r.pa, 1, r.later), r.kind2Grant(1),
		r.route(r.a, "a", "2001:db8:a::/64", "[2001:db8:ffff::a]:8750", 1, r.later), r.route(r.b, "b", "2001:db8:b::/64", r.locB, 1, r.later)}
	h1.Must(recs...)
	h2.Must(recs...)
	return []string{h1.URL, h2.URL}
}

func (r *rig) evidenceSource(t *testing.T, ev vrec.GrantVerifier) (*Source, *clock) {
	t.Helper()
	c := &clock{}
	s := r.source(t.TempDir(), c.now, r.evidenceHosts(t)...)
	s.cfg.Evidence = ev
	return s, c
}

func (r *rig) carries(s *Source) bool { return has(s.Table(), r.prefB) }

// eventually waits up to 5 s for b's prefix to be carried, or not.
func (r *rig) eventually(t *testing.T, s *Source, want bool, what string) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if r.carries(s) == want {
			return
		}
	}
	t.Fatalf("%s: b carried %v, want %v", what, r.carries(s), want)
}

// TestEvidenceDownAtStart: the validator is down when the gateway starts,
// so b's route waits (evidence_rsc, not yet). Once the validator answers
// and the retry is due, a poll brings b's prefix in.
func TestEvidenceDownAtStart(t *testing.T) {
	r := newRig(t)
	f := &flip{}
	f.set(errDown, nil)
	s, c := r.evidenceSource(t, f)
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if r.carries(s) {
		t.Fatal("b carried with the validator down")
	}
	f.set(nil, nil)
	c.set(EvidenceRetry + time.Second)
	s.Poll(ctx)
	if !r.carries(s) {
		t.Fatalf("b not carried once the validator answered: %v", s.Table().Prefixes(time.Now()))
	}
}

// TestEvidenceRevoked: b's evidence is accepted, then revoked. With no
// record changed, b's prefix is gone once the acceptance has run out,
// whether a poll or Run gets there first.
func TestEvidenceRevoked(t *testing.T) {
	for _, by := range []string{"poll", "run"} {
		t.Run(by, func(t *testing.T) {
			r := newRig(t)
			f := &flip{}
			s, c := r.evidenceSource(t, f)
			s.cfg.EvidenceTTL = time.Minute
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if err := s.Start(ctx); err != nil {
				t.Fatal(err)
			}
			if !r.carries(s) {
				t.Fatal("b not carried")
			}
			f.set(errRevoked, nil)
			s.Poll(ctx)
			if !r.carries(s) {
				t.Fatal("b dropped before its acceptance ran out")
			}
			if by == "run" {
				done := make(chan struct{})
				go func() { s.Run(ctx); close(done) }()
				defer func() { cancel(); <-done }()
				time.Sleep(50 * time.Millisecond)
				if !r.carries(s) {
					t.Fatal("b dropped by Run before its acceptance ran out")
				}
			}
			c.set(time.Minute + time.Second)
			if by == "poll" {
				s.Poll(ctx)
			}
			r.eventually(t, s, false, "after the revocation and the TTL")
		})
	}
}

// TestEvidenceShared: two sources share one checker, the second started
// 30 s after the first, so its first verdict comes from the checker's
// cache. Revoked at 61 s, the evidence leaves the second within the TTL
// of the validators' acceptance, not of its own asking.
func TestEvidenceShared(t *testing.T) {
	r := newRig(t)
	v := &evidence.Fake{}
	chk := &evidence.Checker{Validators: []evidence.Validator{v}}
	c := &clock{}
	hosts := r.evidenceHosts(t)
	a := r.source(t.TempDir(), c.now, hosts...)
	b := r.source(t.TempDir(), c.now, hosts...)
	for _, s := range []*Source{a, b} {
		s.cfg.Evidence, s.cfg.EvidenceTTL = chk, time.Minute
	}
	ctx := context.Background()
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	c.set(30 * time.Second)
	if err := b.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if v.Calls() != 1 || !r.carries(a) || !r.carries(b) {
		t.Fatalf("validator asked %d times, a %v, b %v", v.Calls(), r.carries(a), r.carries(b))
	}
	v.Err = errRevoked
	c.set(61 * time.Second)
	b.Poll(ctx)
	if r.carries(b) {
		t.Fatal("b's source carries revoked evidence past the TTL of the acceptance it holds")
	}
	a.Poll(ctx)
	if r.carries(a) {
		t.Fatal("a's source carries revoked evidence past the TTL")
	}
}

// TestEvidenceGrace: an acceptance stands while the validators do not
// answer for the grace past its TTL, and is dropped after it; it comes
// back once a validator answers.
func TestEvidenceGrace(t *testing.T) {
	r := newRig(t)
	f := &flip{}
	s, c := r.evidenceSource(t, f)
	s.cfg.EvidenceTTL, s.cfg.EvidenceGrace = time.Minute, time.Minute
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	f.set(errDown, nil)
	for _, at := range []time.Duration{61 * time.Second, 90 * time.Second, 119 * time.Second} {
		c.set(at)
		s.Poll(ctx)
		if !r.carries(s) {
			t.Fatalf("dropped at %v, within the grace", at)
		}
	}
	asked := f.asked.Load()
	c.set(121 * time.Second)
	s.Poll(ctx)
	if r.carries(s) {
		t.Fatal("carried past the TTL and grace with no fresh acceptance")
	}
	if f.asked.Load() == asked {
		t.Fatal("not asked again")
	}
	f.set(nil, nil)
	c.set(121*time.Second + EvidenceRetry)
	s.Poll(ctx)
	if !r.carries(s) {
		t.Fatal("not back once the validator answered")
	}
}

// TestEvidenceLapse: with the validator hung, the memo alone refuses an
// acceptance past its TTL and grace.
func TestEvidenceLapse(t *testing.T) {
	r := newRig(t)
	f := &flip{}
	s, c := r.evidenceSource(t, f)
	s.cfg.EvidenceTTL, s.cfg.EvidenceGrace = time.Minute, time.Minute
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	hang := make(chan struct{})
	defer close(hang)
	f.set(nil, hang)
	c.set(2*time.Minute + time.Second)
	go s.Poll(ctx)
	for f.asked.Load() < 2 {
		time.Sleep(time.Millisecond)
	}
	s.Expire()
	if r.carries(s) {
		t.Fatal("carried past the TTL and grace while the validator hangs")
	}
}

// TestEvidenceHung: a validator that hangs holds up only the one asking:
// the table, Peering, Expire and Run's housekeeping go on, and each grant
// is asked about once.
func TestEvidenceHung(t *testing.T) {
	r := newRig(t)
	f := &flip{}
	s, c := r.evidenceSource(t, f)
	ctx, cancel := context.WithCancel(context.Background())
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	asked := f.asked.Load()
	hang := make(chan struct{})
	f.set(nil, hang)
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	defer func() { close(hang); cancel(); <-done }()
	c.set(DefaultEvidenceTTL + time.Second)
	for f.asked.Load() == asked {
		time.Sleep(time.Millisecond)
	}
	began := time.Now()
	s.Expire()
	s.Peering([32]byte{})
	_ = s.Table()
	s.Poll(ctx) // finds the settle under way and does not wait for it
	if d := time.Since(began); d > time.Second {
		t.Fatalf("held up %v behind a hung validator", d)
	}
	if n := f.asked.Load() - asked; n != 1 {
		t.Fatalf("the grant was asked about %d times, want 1", n)
	}
	// Run's housekeeping goes on: the records expire on time.
	c.set(time.Until(r.later) + time.Minute)
	for end := time.Now().Add(5 * time.Second); s.Network() != nil; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the records did not expire while the validator hung")
		}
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
	if !r.carries(again) {
		t.Fatalf("b not carried after a restart: %v", again.Table().Prefixes(time.Now()))
	}
}

// TestEvidenceLapseRun: under Run, with the validator hung, the grant is
// dropped at its TTL and grace with nothing else done: Run's own timer
// gets there.
func TestEvidenceLapseRun(t *testing.T) {
	r := newRig(t)
	f := &flip{}
	s, c := r.evidenceSource(t, f)
	s.cfg.EvidenceTTL, s.cfg.EvidenceGrace = time.Minute, time.Minute
	ctx, cancel := context.WithCancel(context.Background())
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	hang := make(chan struct{})
	f.set(nil, hang)
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	defer func() { close(hang); cancel(); <-done }()
	asked := f.asked.Load()
	c.set(time.Minute + time.Second)
	for f.asked.Load() == asked {
		time.Sleep(time.Millisecond)
	}
	if !r.carries(s) {
		t.Fatal("dropped within the grace")
	}
	c.set(2*time.Minute + time.Second)
	r.eventually(t, s, false, "past the TTL and grace, under Run")
}
