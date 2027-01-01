package records

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bvpc/vrec"

	"github.com/lightwebinc/bgateway/internal/fwd"
	"github.com/lightwebinc/bgateway/internal/records/rectest"
)

// peered is the rig's network (X) and a second one (Y) with its own owner.
type peered struct {
	*rig
	oy     *rectest.Party
	y      *rectest.Net
	mu     sync.Mutex
	theirs *vrec.Peering
	others map[[32]byte]*vrec.Peering // other peers' records about X
}

func newPeered(t *testing.T) *peered {
	t.Helper()
	p := &peered{rig: newRig(t), oy: rectest.NewParty(t, 0x51, 105)}
	p.y = rectest.NewNet(t, p.oy, 1, 106)
	p.tr = rectest.Tracker(p.owner, p.a, p.b, p.c, p.net, p.oy, p.y)
	return p
}

func (p *peered) set(rec *vrec.Peering) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.theirs = rec
}

// source is X's records at gateway a, with Y's record about X as set.
func (p *peered) source(hosts ...string) *Source {
	p.t.Helper()
	s := p.rig.source(p.t.TempDir(), nil, hosts...)
	s.cfg.Theirs = func(peer [32]byte) *vrec.Peering {
		p.mu.Lock()
		defer p.mu.Unlock()
		if peer != p.y.ID {
			return p.others[peer]
		}
		return p.theirs
	}
	return s
}

const (
	impY = "2001:db8:c0::/48" // Y's prefix that X imports
	viaB = "2001:db8:c0::/64" // what b, the border, announces of it
)

func (p *peered) ours(seq uint64, exp time.Time, imports ...string) []byte {
	return p.owner.Carry(p.t, rectest.Peering(p.net.ID, p.y.ID, imports, []string{p.pa, p.pb}, [][33]byte{p.b.ID}, seq, exp))
}

func (p *peered) yours(imports ...string) *vrec.Peering {
	return rectest.Peering(p.y.ID, p.net.ID, imports, []string{impY}, [][33]byte{p.b.ID}, 1, p.later)
}

func (p *peered) border(seq uint64, role uint8) []byte {
	g := rectest.Grant(p.net.ID, p.b.ID, "b", p.pb, 64, seq, p.later)
	g.Role = role
	return p.owner.Carry(p.t, g)
}

// A route by peering is used only while both owners' peering records are
// in force, its gateway holds a grant with the role border, and the
// prefixes do not clash. A record withdrawn takes it out at once.
func TestPeeringInForce(t *testing.T) {
	p := newPeered(t)
	h := p.host()
	h.Must(p.base()...)
	s := p.source(h.URL)
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	pref := netip.MustParsePrefix(viaB)
	src := netip.MustParseAddr("2001:db8:c0::9")
	used := func() bool {
		tab := s.Table()
		return has(tab, pref) && tab.Peering(p.y.ID, time.Now()) != nil && tab.Carries(p.b.ID, src, time.Now())
	}
	again := func() { s.Kick(); s.tick() } // what Run does when it is told

	// This network's record alone: the route waits, nothing is in force.
	s.Take(ctx, p.ours(1, p.later, impY))
	s.Take(ctx, p.b.Carry(t, rectest.RouteBy(p.net.ID, p.y.ID, p.b.ID, "b", viaB, p.locB, 1, p.later)))
	want(t, s, "records_peerings", 1)
	want(t, s, "records_peerings_in_force", 0)
	want(t, s, "records_routes_waiting", 1)
	if used() || s.Agreement(p.y.ID) == nil {
		t.Fatal("one of the two records was enough")
	}

	// Both records, and the gateway holds no grant as a border.
	p.set(p.yours(p.pa))
	again()
	want(t, s, "records_peerings_in_force", 1)
	want(t, s, "records_routes_waiting", 1)
	if used() {
		t.Fatal("a gateway without the role border carries for a peering")
	}

	// The owner makes it a border: the route is used.
	s.Take(ctx, p.border(2, vrec.RoleBorder))
	want(t, s, "records_routes_by_peering", 1)
	want(t, s, "records_routes_waiting", 0)
	if !used() {
		t.Fatalf("the route by peering is not used: %v", s.Table().Prefixes(time.Now()))
	}

	// The peer opens only what its export list holds: a route outside it,
	// or under a record with no export list, is refused, not_exported.
	p.set(rectest.Peering(p.y.ID, p.net.ID, []string{p.pa}, []string{"2001:db8:c0:1::/64"}, [][33]byte{p.b.ID}, 1, p.later))
	again()
	s.Take(ctx, p.b.Carry(t, rectest.RouteBy(p.net.ID, p.y.ID, p.b.ID, "b", viaB, p.locB, 2, p.later)))
	want(t, s, "records_refused_topic_not_exported", 1)
	p.set(rectest.Peering(p.y.ID, p.net.ID, []string{p.pa}, nil, [][33]byte{p.b.ID}, 1, p.later))
	again()
	s.Take(ctx, p.b.Carry(t, rectest.RouteBy(p.net.ID, p.y.ID, p.b.ID, "b", viaB, p.locB, 3, p.later)))
	want(t, s, "records_refused_topic_not_exported", 2)
	p.set(p.yours(p.pa))
	again()

	// A record of the peer's that names another network gives nothing.
	var third [32]byte
	third[0] = 0x99
	p.set(rectest.Peering(p.y.ID, third, []string{p.pa}, []string{impY}, [][33]byte{p.b.ID}, 1, p.later))
	again()
	if used() {
		t.Fatal("a record about another network was taken for the peer's record about this one")
	}
	// Nor one that names no common border.
	p.set(rectest.Peering(p.y.ID, p.net.ID, []string{p.pa}, []string{impY}, [][33]byte{p.c.ID}, 1, p.later))
	again()
	want(t, s, "records_peerings_in_force", 0)
	if used() {
		t.Fatal("a peering with no common border is in force")
	}
	p.set(p.yours(p.pa))
	again()
	if !used() {
		t.Fatal("the peering did not come back")
	}

	// Clashing prefixes: what the peer imports from this network overlaps
	// what this network imports from the peer.
	p.set(p.yours(p.pa, "2001:db8:c0:5::/64"))
	again()
	want(t, s, "records_peerings_clash", 1)
	want(t, s, "records_peerings_in_force", 0)
	want(t, s, "records_routes_waiting", 1)
	if used() || !s.Table().Clashes(p.y.ID, time.Now()) || !p.logged("THE PREFIXES CLASH") {
		t.Fatal("a peering whose prefixes clash is acted on")
	}
	p.set(p.yours(p.pa))
	again()
	want(t, s, "records_peerings_clash", 0)
	// And: the import list overlaps a prefix this network has granted.
	s.Take(ctx, p.owner.Carry(t, rectest.Grant(p.net.ID, p.c.ID, "c", "2001:db8:c0:7::/64", 64, 1, p.later)))
	want(t, s, "records_peerings_clash", 1)
	if used() {
		t.Fatal("an import list that overlaps a grant is acted on")
	}
	s.Take(ctx, p.owner.Carry(t, rectest.Grant(p.net.ID, p.c.ID, "c", "2001:db8:c0:7::/64", 64, 2, time.Now().Add(-time.Minute))))
	want(t, s, "records_peerings_clash", 0)
	if !used() {
		t.Fatal("the peering did not come back when the clash ended")
	}

	// A record of this network's that no peer answers (a wrong
	// network id) carries nothing, so it blocks nothing.
	s.Take(ctx, p.owner.Carry(t, rectest.Peering(p.net.ID, third, []string{"2001:db8:c0:9::/64"}, []string{p.pa}, [][33]byte{p.b.ID}, 1, p.later)))
	want(t, s, "records_peerings_clash", 0)
	if !used() {
		t.Fatal("a peering record no peer answers blocks a correct one")
	}

	// Nor one the peer answers with no common border.
	p.mu.Lock()
	p.others = map[[32]byte]*vrec.Peering{third: rectest.Peering(third, p.net.ID, []string{p.pa}, nil, [][33]byte{p.c.ID}, 1, p.later)}
	p.mu.Unlock()
	again()
	want(t, s, "records_peerings_clash", 0)
	if !used() {
		t.Fatal("a peering with no common border blocks a correct one")
	}

	// And: the import list overlaps what this network imports from another
	// peer, once that peer answers.
	p.mu.Lock()
	p.others = map[[32]byte]*vrec.Peering{third: rectest.Peering(third, p.net.ID, []string{p.pa}, nil, [][33]byte{p.b.ID}, 1, p.later)}
	p.mu.Unlock()
	again()
	// Both pairs are in force and each overlaps the other.
	want(t, s, "records_peerings_clash", 2)
	if used() {
		t.Fatal("an import list that overlaps another peer's is acted on")
	}
	s.Take(ctx, p.owner.Carry(t, rectest.Peering(p.net.ID, third, []string{"2001:db8:c0:9::/64"}, []string{p.pa}, [][33]byte{p.b.ID}, 2, time.Now().Add(-time.Minute))))
	want(t, s, "records_peerings_clash", 0)
	if !used() {
		t.Fatal("the peering did not come back when the other peer's record went")
	}

	// The peer's record goes: out of the table when this source is told.
	p.set(nil)
	again()
	if used() || has(s.Table(), pref) {
		t.Fatal("the route outlived the peer's record")
	}
	p.set(p.yours(p.pa))
	again()
	if !used() {
		t.Fatal("the peering did not come back")
	}

	// This network's record is withdrawn: gone at once, for the packet path
	// (Agreement) and from the table.
	told := 0
	s.OnPeerings(func() { told++ })
	s.Take(ctx, p.ours(2, time.Now().Add(-time.Minute), impY))
	if s.Agreement(p.y.ID) != nil || s.Peering(p.y.ID) != nil || used() || has(s.Table(), pref) || told != 1 {
		t.Fatalf("the peering outlived its withdrawal (told %d times)", told)
	}
}

// Run works out again what is in force when it is told the peer's record
// changed, with no record of this network's own changing.
func TestPeeringKick(t *testing.T) {
	p := newPeered(t)
	h := p.host()
	h.Must(append(p.base(), p.border(2, vrec.RoleBorder), p.ours(1, p.later, impY),
		p.b.Carry(t, rectest.RouteBy(p.net.ID, p.y.ID, p.b.ID, "b", viaB, p.locB, 1, p.later)))...)
	s := p.source(h.URL)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	var tables atomic.Int64
	s.OnTable(func(*fwd.Table) { tables.Add(1) })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); s.Run(ctx) }()
	defer func() { cancel(); <-done }()
	pref := netip.MustParsePrefix(viaB)
	if has(s.Table(), pref) {
		t.Fatal("in force before the peer's record")
	}
	wait := func(what string, ok func() bool) {
		t.Helper()
		for range 500 {
			if ok() {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for %s", what)
	}
	p.set(p.yours(p.pa))
	at := time.Now()
	s.Kick()
	wait("the route by peering", func() bool { return has(s.Table(), pref) })
	t.Logf("in force %s after the peer's record came", time.Since(at))
	p.set(nil)
	at = time.Now()
	s.Kick()
	wait("the route to go", func() bool { return !has(s.Table(), pref) })
	t.Logf("out of the table %s after the peer's record went", time.Since(at))
	if tables.Load() != 2 {
		t.Fatalf("%d tables handed over, want 2", tables.Load())
	}
}

// The records of a network a gateway only peers with: the one peering
// record about this network is checked and kept, under that network's own
// owner, and nothing else.
func TestPeerWatch(t *testing.T) {
	p := newPeered(t)
	hy := rectest.NewHost(t, p.y.Topic, p.y.Proof, p.tr, nil)
	var third [32]byte
	third[0] = 0x99
	about := p.oy.Carry(t, rectest.Peering(p.y.ID, p.net.ID, []string{p.pa}, []string{impY}, [][33]byte{p.b.ID}, 1, p.later))
	hy.Must(p.oy.Carry(t, rectest.Network(p.y.ID, 1400, 3600, false, 1, p.later)),
		p.oy.Carry(t, rectest.Grant(p.y.ID, p.c.ID, "", "2001:db8:c0::/48", 64, 1, p.later)),
		p.oy.Carry(t, rectest.Peering(p.y.ID, third, []string{p.pa}, []string{impY}, [][33]byte{p.b.ID}, 1, p.later)),
		about)
	x := p.net.ID
	watch := func(dir string, owner []byte) *Source {
		t.Helper()
		s, err := New(Config{Network: p.y.ID, OwnerProof: owner, PeerOf: &x, Hosts: []string{hy.URL}, AllowOneHost: true, Headers: p.tr, MinValue: 1,
			Dir: dir, Self: p.a.ID, Every: time.Hour, Timeout: 5 * time.Second, Coalesce: -1})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	dir := t.TempDir()
	s := watch(dir, p.y.Proof)
	told := 0
	s.OnPeerings(func() { told++ })
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	got := s.Peering(x)
	if got == nil || got.Network != p.y.ID || got.Peer != x || s.Peering(third) != nil || s.Table() != nil || told != 1 {
		t.Fatalf("the peer's record about this network: %v (told %d times)", got, told)
	}
	want(t, s, "records_names", 1)
	want(t, s, "records_peerings", 1)
	// Asked by name (the peering question): the host gives the one record,
	// and nothing else of the peer's is fetched to be skipped.
	want(t, s, "records_skipped", 0)
	want(t, s, "records_taken_host", 1)

	// It is this network's owner that must not be believed for it: the
	// record is checked under the peer's own ownership proof.
	wrong := watch(t.TempDir(), p.net.Proof)
	if err := wrong.Start(ctx); err == nil && wrong.Peering(x) != nil {
		t.Fatal("a peering record was taken under another network's owner")
	}

	// A start on what the disk holds, with no host.
	hy.Stop()
	again := watch(dir, p.y.Proof)
	if err := again.Start(ctx); err != nil || again.Peering(x) == nil {
		t.Fatalf("no record from the disk: %v", err)
	}
	// A start with nothing at all is no error: the record may still come.
	if err := watch(t.TempDir(), p.y.Proof).Start(ctx); err != nil {
		t.Fatalf("a start with no record: %v", err)
	}

	// The peer's owner withdraws it.
	s.Take(ctx, p.oy.Carry(t, rectest.Peering(p.y.ID, x, []string{p.pa}, []string{impY}, [][33]byte{p.b.ID}, 2, time.Now().Add(-time.Minute))))
	if s.Peering(x) != nil || told != 2 {
		t.Fatalf("the record outlived its withdrawal (told %d times)", told)
	}
	// And it does not come back.
	s.Take(ctx, about)
	if s.Peering(x) != nil {
		t.Fatal("a withdrawn record was taken again")
	}
}

// A peer network's record that is refused is counted under its reason, as
// any record is, at every poll that meets it; one that is held is compared
// and not checked again.
func TestPeerRecordRefusedIsCounted(t *testing.T) {
	p := newPeered(t)
	x := p.net.ID
	of := func(seq uint64) *vrec.Peering {
		return rectest.Peering(p.y.ID, x, []string{p.pa}, []string{impY}, [][33]byte{p.b.ID}, seq, p.later)
	}
	ctx := context.Background()
	bent, err := vrec.Sign(ctx, p.oy.W, p.oy.Orig, of(3))
	if err != nil {
		t.Fatal(err)
	}
	bent[len(bent)-1] ^= 1 // in the signature, the envelope's last part
	var mu sync.Mutex
	proof := p.a.Carry(t, of(2)) // signed by a party that is not Y's owner
	serve := func(b []byte) { mu.Lock(); proof = b; mu.Unlock() }
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"type": "output-list", "outputs": []any{map[string]any{"beef": proof, "outputIndex": 0}}})
	}))
	defer srv.Close()
	s, err := New(Config{Network: p.y.ID, OwnerProof: p.y.Proof, PeerOf: &x, Hosts: []string{srv.URL}, AllowOneHost: true, Headers: p.tr, MinValue: 1,
		Dir: t.TempDir(), Self: p.a.ID, Every: time.Hour, Timeout: 5 * time.Second, Coalesce: -1})
	if err != nil {
		t.Fatal(err)
	}
	checks := 0
	s.check = func(ctx context.Context, v *postage.Verifier, proof []byte, st *vrec.State) (*vrec.Carried, error) {
		checks++
		return vrec.CheckCarrier(ctx, v, proof, st)
	}
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	want(t, s, "records_refused_host_"+vrec.ReasonSigner, 1)
	s.Poll(ctx)
	want(t, s, "records_refused_host_"+vrec.ReasonSigner, 2)
	serve(p.oy.CarryEnvelope(t, bent))
	s.Poll(ctx)
	want(t, s, "records_refused_host_"+vrec.ReasonSignature, 1)
	if s.Peering(x) != nil {
		t.Fatal("a refused record is held")
	}

	serve(p.oy.Carry(t, of(1)))
	s.Poll(ctx)
	if s.Peering(x) == nil {
		t.Fatal("the owner's own record is not held")
	}
	checks = 0
	for range 3 {
		s.Poll(ctx)
	}
	if checks != 0 {
		t.Fatalf("a record that is held was checked %d times", checks)
	}
	want(t, s, "records_same_host", 3)
}
