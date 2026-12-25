package records

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bvpc/vrec"

	"github.com/lightwebinc/bgateway/internal/fwd"
	"github.com/lightwebinc/bgateway/internal/records/rectest"
)

// stalling serves a host's lookup until stall is set, and from then on
// takes each question and never answers it.
func stalling(t *testing.T, h *rectest.Host, stall *atomic.Bool) string {
	t.Helper()
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		if h == nil || stall.Load() {
			select {
			case <-release:
			case <-q.Context().Done():
			}
			return
		}
		h.Handler().ServeHTTP(w, q)
	}))
	t.Cleanup(func() { close(release); srv.Close() })
	return srv.URL
}

// A host that takes a question and never answers costs its own answer and
// no other host's: the hosts named after it are asked all the same, at
// start and while running.
func TestStalledHost(t *testing.T) {
	r := newRig(t)
	good := r.host()
	good.Must(r.base()...)
	s := r.source(t.TempDir(), nil, stalling(t, nil, nil), good.URL)
	s.cfg.Timeout = 2 * time.Second
	began := time.Now()
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("a start with the first host stalled: %v", err)
	}
	if d := time.Since(began); d > 4*time.Second {
		t.Fatalf("the start took %s: more than the stalled host's own time limit", d)
	}
	if tab := s.Table(); !has(tab, r.prefB) || peer(tab, r.b.ID) == nil {
		t.Fatalf("the table: %v", tab.Prefixes(time.Now()))
	}
	want(t, s, "records_host_errors", 1)
	if s.Snapshot()["records_last_answer"] == 0 {
		t.Fatal("no time of a host's answer")
	}
	newB := netip.MustParsePrefix("2001:db8:b:2::/64")
	good.Must(r.route(r.b, "b", newB.String(), r.locB, 2, r.later))
	s.Poll(context.Background())
	if tab := s.Table(); !has(tab, newB) {
		t.Fatalf("asked again with the first host stalled: %v", tab.Prefixes(time.Now()))
	}
	want(t, s, "records_host_errors", 2)
}

// A record is dropped at its own expiry while a host is slow to answer:
// the expiry does not wait for the round of asking.
func TestExpiryNotBehindPoll(t *testing.T) {
	r := newRig(t)
	good, slow := r.host(), r.host()
	// Far enough ahead that a loaded host still starts before it.
	soon := time.Now().Add(8 * time.Second)
	recs := append(r.base()[:4], r.route(r.b, "b", r.prefB.String(), r.locB, 1, soon))
	good.Must(recs...)
	slow.Must(recs...)
	var stall atomic.Bool
	s := r.source(t.TempDir(), nil, good.URL, stalling(t, slow, &stall))
	s.cfg.Every, s.cfg.Timeout = time.Second, 20*time.Second
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !has(s.Table(), r.prefB) {
		t.Skip("the start took past the route's expiry: the host is too loaded for this test")
	}
	stall.Store(true)
	tables := make(chan *fwd.Table, 16)
	s.OnTable(func(t *fwd.Table) { tables <- t })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Run(ctx)
	deadline := time.After(time.Until(soon) + 10*time.Second)
	for gone := false; !gone; {
		select {
		case tab := <-tables:
			// A table built before the expiry, for another cause, still
			// carries b: wait for the one that drops it.
			if peer(tab, r.b.ID) != nil || has(tab, r.prefB) {
				if time.Now().After(time.Unix(soon.Unix(), 0).Add(time.Second)) {
					t.Fatalf("after the expiry: %v", tab.Prefixes(time.Now()))
				}
				continue
			}
			gone = true
			if late := time.Since(time.Unix(soon.Unix(), 0)); late > 3*time.Second {
				t.Fatalf("the route went %s after its expiry", late)
			}
		case <-deadline:
			t.Fatal("no table after the route's expiry: the expiry waited for a host")
		}
	}
	// The round that was under way then is still waiting for its host.
	want(t, s, "records_polls", 0)
	want(t, s, "records_expired", 1)
}

// A floor that could not be written is written again until it is: a
// gateway that starts again with no host answering does not put a
// withdrawn route back in force.
func TestUnwritten(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes into any directory")
	}
	r := newRig(t)
	h1, h2 := r.host(), r.host()
	h1.Must(r.base()...)
	h2.Must(r.base()...)
	dir := t.TempDir()
	s := r.source(dir, nil, h1.URL, h2.URL)
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	want(t, s, "records_unwritten", 0)
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chmod(dir, 0o700) }()
	s.Take(ctx, r.route(r.b, "b", r.prefB.String(), r.locB, 2, time.Now().Add(-time.Minute)))
	if peer(s.Table(), r.b.ID) != nil {
		t.Fatal("the withdrawal did not take")
	}
	want(t, s, "records_unwritten", 1)
	want(t, s, "records_disk_errors", 1)
	if !r.logged("NOT WRITTEN") {
		t.Fatal("a floor that was not written is not said")
	}
	// Still not writable: tried, and still remembered.
	s.tick()
	want(t, s, "records_unwritten", 1)
	want(t, s, "records_disk_errors", 2)
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	s.tick()
	want(t, s, "records_unwritten", 0)
	want(t, s, "records_disk_errors", 2)
	// A round of asking writes again too.
	_ = os.Chmod(dir, 0o500)
	s.Take(ctx, r.route(r.b, "b", r.prefB.String(), r.locB, 3, time.Now().Add(-time.Minute)))
	want(t, s, "records_unwritten", 1)
	_ = os.Chmod(dir, 0o700)
	s.Poll(ctx)
	want(t, s, "records_unwritten", 0)

	h1.Stop()
	h2.Stop()
	again := r.source(dir, nil, h1.URL, h2.URL)
	if err := again.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if tab := again.Table(); peer(tab, r.b.ID) != nil || has(tab, r.prefB) {
		t.Fatalf("a withdrawn route is in force after a restart: %v", tab.Prefixes(time.Now()))
	}
	want(t, again, "records_floors", 1)
}

// A carrier shown again is dropped before it is checked: the one kept for
// its name, and the record a floor names once it has expired.
func TestReplayNotChecked(t *testing.T) {
	r := newRig(t)
	h1, h2 := r.host(), r.host()
	recs := r.base()
	h1.Must(recs...)
	h2.Must(recs...)
	s := r.source(t.TempDir(), nil, h1.URL, h2.URL)
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	checks := 0
	s.check = func(ctx context.Context, v *postage.Verifier, proof []byte, st *vrec.State) (*vrec.Carried, error) {
		checks++
		return vrec.CheckCarrier(ctx, v, proof, st)
	}
	for range 3 {
		s.Take(ctx, recs[4])
	}
	if checks != 0 {
		t.Fatalf("a carrier that is kept was checked %d times", checks)
	}
	want(t, s, "records_same_topic", 3)
	withdrawal := r.route(r.b, "b", r.prefB.String(), r.locB, 2, time.Now().Add(-time.Minute))
	for range 3 {
		s.Take(ctx, withdrawal)
	}
	if checks != 1 {
		t.Fatalf("a withdrawal shown three times was checked %d times, want once", checks)
	}
	want(t, s, "records_withdrawn", 1)
	want(t, s, "records_same_topic", 5)
	// Anything else is checked: the route that was withdrawn, and another
	// record under the sequence held.
	s.Take(ctx, recs[4])
	s.Take(ctx, r.route(r.b, "b", "2001:db8:b:9::/64", r.locB, 2, time.Now().Add(-time.Minute)))
	if checks != 3 {
		t.Fatalf("%d checks, want 3", checks)
	}
	want(t, s, "records_refused_topic_lower_sequence", 1)
	want(t, s, "records_conflicts", 1)
}

// The directory of floors is gone: the gateway does not start until its
// operator says to start without them, once.
func TestFloorsGone(t *testing.T) {
	r := newRig(t)
	h1, h2 := r.host(), r.host()
	h1.Must(r.base()...)
	h2.Must(r.base()...)
	state := t.TempDir()
	dir, marker := filepath.Join(state, "records"), filepath.Join(state, "records.kept")
	source := func(reset, readOnly bool) *Source {
		s := r.source(dir, nil, h1.URL, h2.URL)
		s.cfg.Marker, s.cfg.ResetFloors, s.cfg.ReadOnly = marker, reset, readOnly
		return s
	}
	ctx := context.Background()
	// A check of the configuration writes nothing, the marker included.
	if err := source(false, true).Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a start that writes nothing wrote the marker: %v", err)
	}
	if err := source(false, false).Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("no marker after floors were kept: %v", err)
	}
	if err := source(false, false).Start(ctx); err != nil {
		t.Fatalf("a second start on the same floors: %v", err)
	}
	if err := os.Rename(dir, dir+".away"); err != nil {
		t.Fatal(err)
	}
	for _, what := range []string{"gone", "empty"} {
		for _, readOnly := range []bool{false, true} {
			err := source(false, readOnly).Start(ctx)
			if !errors.Is(err, ErrFloorsGone) || !strings.Contains(err.Error(), `"records.reset_floors": true`) {
				t.Fatalf("the directory is %s (read only %v): %v", what, readOnly, err)
			}
		}
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := source(true, false).Start(ctx); err != nil {
		t.Fatalf("a start the operator allowed: %v", err)
	}
	if !r.logged("THE FLOORS ARE GONE") {
		t.Fatal("a start with no floors is not said")
	}
	// The floors are kept again: the next start needs no word, and one that
	// still gives it does not go on, or the next loss would pass unseen.
	if err := source(false, false).Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := source(true, false).Start(ctx); !errors.Is(err, ErrResetLeftOn) {
		t.Fatalf("the word left in the configuration: %v", err)
	}
}

// A clock that ran ahead dropped records that are still good. When it is
// right again the next round of asking brings them back: an expiry sets
// every host's mark back to the start.
func TestClockAhead(t *testing.T) {
	r := newRig(t)
	h1, h2 := r.host(), r.host()
	h1.Must(r.base()...)
	h2.Must(r.base()...)
	var ahead atomic.Int64
	now := func() time.Time { return time.Now().Add(time.Duration(ahead.Load())) }
	s := r.source(t.TempDir(), now, h1.URL, h2.URL)
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	s.Poll(ctx)
	ahead.Store(int64(2 * time.Hour))
	s.Expire()
	want(t, s, "records_expired", 5)
	want(t, s, "records_floors", 5)
	if s.Network() != nil || len(s.Table().Peers()) != 0 {
		t.Fatal("records in force two hours past their expiry")
	}
	ahead.Store(0)
	s.Poll(ctx)
	if tab := s.Table(); s.Network() == nil || peer(tab, r.b.ID) == nil || !has(tab, r.prefB) {
		t.Fatalf("the records did not come back: network %v, %v", s.Network(), tab.Prefixes(time.Now()))
	}
	want(t, s, "records_floors", 0)
}

// A route that waits for its grant and is not kept for the end of the
// round (more wait than a round keeps) is asked for again: its host's mark
// does not pass it.
func TestWaitingNotPassed(t *testing.T) {
	defer func(w int) { maxWaiting = w }(maxWaiting)
	maxWaiting = 1
	r := newRig(t)
	// The first host holds two routes whose grants have expired: it
	// answers the routes and not the grants. The second holds newer grants
	// and has not been given the routes.
	first, second := r.host(), r.host()
	own := r.base()[:2]
	own = append(own, r.base()[3])
	short := time.Now().Add(2 * time.Second)
	first.Must(own...)
	first.Must(r.grant(r.b, r.pb, 1, short), r.grant(r.c, r.pc, 1, short),
		r.route(r.b, "b", r.prefB.String(), r.locB, 1, r.later), r.route(r.c, "c", r.prefC.String(), r.locC, 1, r.later))
	second.Must(own...)
	second.Must(r.grant(r.b, r.pb, 2, r.later), r.grant(r.c, r.pc, 2, r.later))
	time.Sleep(time.Until(short) + time.Second)
	s := r.source(t.TempDir(), nil, first.URL, second.URL)
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if n := s.Snapshot()["records_refused_host_no_authority"]; n != 2 {
		t.Fatalf("%d routes came before their grants, want 2: the hosts did not answer as this test needs", n)
	}
	// The one that was kept for the end of the round is in force.
	want(t, s, "records_routes", 2)
	s.Poll(ctx)
	want(t, s, "records_routes", 3)
	if tab := s.Table(); !has(tab, r.prefB) || !has(tab, r.prefC) {
		t.Fatalf("a route that was not kept for the end of its round was passed: %v", tab.Prefixes(time.Now()))
	}
	// With both held the host's mark moves on: nothing is asked for twice.
	same := s.Snapshot()["records_same_host"]
	s.Poll(ctx)
	want(t, s, "records_same_host", same)
}

// Additions are gathered: a table that only adds to the one in force waits
// until that one is Coalesce old. A withdrawal waits for nothing, and a
// member that withdraws and announces its route again and again makes no
// table at all in between.
func TestCoalesce(t *testing.T) {
	r := newRig(t)
	h1, h2 := r.host(), r.host()
	h1.Must(r.base()...)
	h2.Must(r.base()...)
	s := r.source(t.TempDir(), nil, h1.URL, h2.URL)
	const hold = 2 * time.Second
	s.cfg.Coalesce = hold
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	built := time.Now()
	tables := make(chan *fwd.Table, 8)
	s.OnTable(func(t *fwd.Table) { tables <- t })
	go s.Run(ctx)
	next := func(what string) *fwd.Table {
		t.Helper()
		select {
		case tab := <-tables:
			return tab
		case <-time.After(10 * time.Second):
			t.Fatalf("no table: %s", what)
			return nil
		}
	}
	route := func(seq uint64, exp time.Time) []byte { return r.route(r.c, "c", r.prefC.String(), r.locC, seq, exp) }
	past := time.Now().Add(-time.Minute)
	s.Take(ctx, r.grant(r.c, r.pc, 1, r.later))
	s.Take(ctx, route(1, r.later))
	if len(tables) != 0 {
		t.Fatal("an addition made a table at once")
	}
	want(t, s, "records_grants", 3)
	tab := next("the additions")
	if d := time.Since(built); d < hold {
		t.Fatalf("the additions made a table %s after the one before, sooner than %s", d, hold)
	}
	if peer(tab, r.c.ID) == nil || !has(tab, r.prefC) || !tab.Member(r.c.ID, time.Now()) {
		t.Fatalf("the table of the additions: %v", tab.Prefixes(time.Now()))
	}
	want(t, s, "records_generation", 2)
	// A withdrawal: at once.
	s.Take(ctx, route(2, past))
	if len(tables) != 1 || peer(<-tables, r.c.ID) != nil {
		t.Fatal("a withdrawal did not make a table at once")
	}
	// Announced and withdrawn again and again: nothing is built.
	for seq := uint64(3); seq < 9; seq += 2 {
		s.Take(ctx, route(seq, r.later))
		s.Take(ctx, route(seq+1, past))
	}
	time.Sleep(hold + time.Second)
	if len(tables) != 0 {
		t.Fatal("a route announced and withdrawn again made a table")
	}
	want(t, s, "records_generation", 3)
	// Announced and left: one table, once the last is old enough.
	s.Take(ctx, route(9, r.later))
	if peer(next("the route announced again"), r.c.ID) == nil {
		t.Fatal("the route announced again is not in the table")
	}
}
