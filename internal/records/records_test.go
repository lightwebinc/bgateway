package records

import (
	"context"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/bvpc/vrec"

	"github.com/lightwebinc/bgateway/internal/fwd"
	"github.com/lightwebinc/bgateway/internal/records/rectest"
)

// rig is one network: its owner, this gateway (a), two others (b and c)
// and a header source that holds every sheet.
type rig struct {
	t            *testing.T
	owner        *rectest.Party
	a, b, c      *rectest.Party
	net          *rectest.Net
	tr           *goldentest.Tracker
	later        time.Time
	logMu        sync.Mutex
	logs         []string
	pa, pb, pc   string
	locB, locC   string
	prefB, prefC netip.Prefix
}

func newRig(t *testing.T) *rig {
	t.Helper()
	r := &rig{t: t, owner: rectest.NewParty(t, 0x11, 101), a: rectest.NewParty(t, 0x21, 102), b: rectest.NewParty(t, 0x31, 103),
		c: rectest.NewParty(t, 0x41, 104), later: time.Now().Add(time.Hour),
		pa: "2001:db8:a::/48", pb: "2001:db8:b::/48", pc: "2001:db8:c::/48", locB: "[2001:db8:ffff::b]:8750", locC: "[2001:db8:ffff::c]:8750",
		prefB: netip.MustParsePrefix("2001:db8:b::/64"), prefC: netip.MustParsePrefix("2001:db8:c::/64")}
	r.net = rectest.NewNet(t, r.owner, 1, 100)
	r.tr = rectest.Tracker(r.owner, r.a, r.b, r.c, r.net)
	return r
}

func (r *rig) host() *rectest.Host { return rectest.NewHost(r.t, r.net.Topic, r.net.Proof, r.tr, nil) }

// grant names the site each party's routes name: a, b or c.
func (r *rig) grant(p *rectest.Party, prefix string, seq uint64, exp time.Time) []byte {
	return r.owner.Carry(r.t, rectest.Grant(r.net.ID, p.ID, r.siteOf(p), prefix, 64, seq, exp))
}

func (r *rig) siteOf(p *rectest.Party) string {
	switch p {
	case r.a:
		return "a"
	case r.b:
		return "b"
	case r.c:
		return "c"
	}
	return ""
}

func (r *rig) route(p *rectest.Party, site, prefix, loc string, seq uint64, exp time.Time) []byte {
	return p.Carry(r.t, rectest.Route(r.net.ID, p.ID, site, prefix, loc, seq, exp))
}

// network is the owner's network record: 1400 bytes, an hour's period, the
// topic closed.
func (r *rig) network(seq uint64, exp time.Time) []byte {
	return r.owner.Carry(r.t, rectest.Network(r.net.ID, 1400, 3600, false, seq, exp))
}

// base is the network record and a's and b's grants and routes, at
// sequence 1.
func (r *rig) base() [][]byte {
	return [][]byte{r.network(1, r.later), r.grant(r.a, r.pa, 1, r.later), r.grant(r.b, r.pb, 1, r.later),
		r.route(r.a, "a", "2001:db8:a::/64", "[2001:db8:ffff::a]:8750", 1, r.later), r.route(r.b, "b", "2001:db8:b::/64", r.locB, 1, r.later)}
}

func (r *rig) source(dir string, now func() time.Time, hosts ...string) *Source {
	r.t.Helper()
	s, err := New(Config{Network: r.net.ID, OwnerProof: r.net.Proof, Hosts: hosts, AllowOneHost: len(hosts) == 1, Headers: r.tr, MinValue: 1,
		Dir: dir, Self: r.a.ID, Seed: 7, Every: time.Hour, Timeout: 5 * time.Second, Now: now, Coalesce: -1,
		Logf: func(f string, a ...any) {
			r.logMu.Lock()
			defer r.logMu.Unlock()
			r.logs = append(r.logs, f)
		}})
	if err != nil {
		r.t.Fatal(err)
	}
	return s
}

func (r *rig) logged(part string) bool {
	r.logMu.Lock()
	defer r.logMu.Unlock()
	for _, l := range r.logs {
		if strings.Contains(l, part) {
			return true
		}
	}
	return false
}

func has(t *fwd.Table, p netip.Prefix) bool {
	for _, q := range t.Prefixes(time.Now()) {
		if q == p {
			return true
		}
	}
	return false
}

func peer(t *fwd.Table, key [33]byte) *fwd.Peer {
	for _, p := range t.Peers() {
		if p.Key == key {
			return &p
		}
	}
	return nil
}

func want(t *testing.T, s *Source, name string, v uint64) {
	t.Helper()
	if got := s.Snapshot()[name]; got != v {
		t.Fatalf("%s is %d, want %d", name, got, v)
	}
}

// A gateway starts from its hosts: every record is checked, the table is
// built from the grants and routes in force, and floors and records are
// kept on disk.
func TestStartFromHosts(t *testing.T) {
	r := newRig(t)
	h1, h2 := r.host(), r.host()
	recs := r.base()
	h1.Must(recs...)
	h2.Must(recs...)
	dir := t.TempDir()
	s := r.source(dir, nil, h1.URL, h2.URL)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	tab := s.Table()
	if !tab.Member(r.a.ID, time.Now()) || !tab.Member(r.b.ID, time.Now()) || !has(tab, r.prefB) || peer(tab, r.b.ID) == nil || len(tab.Peers()) != 1 {
		t.Fatalf("the table: prefixes %v, peers %v", tab.Prefixes(time.Now()), tab.Peers())
	}
	if s.Owner() != r.owner.ID {
		t.Fatal("the owner is not the one the proof names")
	}
	want(t, s, "records_generation", 1)
	want(t, s, "records_grants", 2)
	want(t, s, "records_routes", 2)
	want(t, s, "records_taken_host", 5)
	want(t, s, "records_host_errors", 0)
	if s.Snapshot()["records_last_answer"] == 0 {
		t.Fatal("no time of a host's answer")
	}
	for _, reason := range vrec.Reasons {
		for _, from := range Sources {
			if _, ok := s.Snapshot()["records_refused_"+from+"_"+reason]; !ok {
				t.Fatalf("no counter for %s from %s", reason, from)
			}
		}
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*"+fileSuffix))
	if len(files) != 5 {
		t.Fatalf("%d files kept, want 5", len(files))
	}
	// One host named, and not allowed: refused.
	if _, err := New(Config{Network: r.net.ID, OwnerProof: r.net.Proof, Hosts: []string{h1.URL}, Headers: r.tr}); !errors.Is(err, ErrConfig) {
		t.Fatalf("one host: %v", err)
	}
	// A gateway the records grant nothing does not start.
	other := r.source(t.TempDir(), nil, h1.URL, h2.URL)
	other.cfg.Self = r.c.ID
	if err := other.Start(context.Background()); !errors.Is(err, ErrNotMember) {
		t.Fatalf("a gateway with no grant: %v", err)
	}
}

// With no host answering, a gateway starts on the records it kept that are
// still in force, and does not start when none is.
func TestStartNoHost(t *testing.T) {
	r := newRig(t)
	h1, h2 := r.host(), r.host()
	h1.Must(r.base()...)
	h2.Must(r.base()...)
	dir := t.TempDir()
	if err := r.source(dir, nil, h1.URL, h2.URL).Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	h1.Stop()
	h2.Stop()

	s := r.source(dir, nil, h1.URL, h2.URL)
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("no host, records kept and in force: %v", err)
	}
	if tab := s.Table(); !has(tab, r.prefB) || peer(tab, r.b.ID) == nil {
		t.Fatalf("the table from kept records: %v %v", tab.Prefixes(time.Now()), tab.Peers())
	}
	want(t, s, "records_taken_disk", 5)
	want(t, s, "records_host_errors", 2)
	want(t, s, "records_last_answer", 0)
	if !r.logged("NO HOST ANSWERED") {
		t.Fatal("a start with no host is not said")
	}

	// The same files a day later: every record has expired.
	late := func() time.Time { return time.Now().Add(24 * time.Hour) }
	s = r.source(dir, late, h1.URL, h2.URL)
	if err := s.Start(context.Background()); !errors.Is(err, ErrNoRecords) {
		t.Fatalf("no host, kept records expired: %v", err)
	}

	// No host and nothing kept.
	if err := r.source(t.TempDir(), nil, h1.URL, h2.URL).Start(context.Background()); !errors.Is(err, ErrNoRecords) {
		t.Fatalf("no host, nothing kept: %v", err)
	}

	// A floor that does not read stops the start.
	files, _ := filepath.Glob(filepath.Join(dir, "*"+fileSuffix))
	if err := os.WriteFile(files[0], []byte("not a floor\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := r.source(dir, nil, h1.URL, h2.URL).Start(context.Background()); err == nil || errors.Is(err, ErrNoRecords) {
		t.Fatalf("a floor that does not read: %v", err)
	}
}

// One host serving old records does not hold the gateway back when another
// serves new ones, at start and while running.
func TestOldHost(t *testing.T) {
	for _, name := range []string{"old first", "fresh first"} {
		r := newRig(t)
		old, fresh := r.host(), r.host()
		base := r.base()
		old.Must(base...)
		fresh.Must(base...)
		newB := netip.MustParsePrefix("2001:db8:b:2::/64")
		fresh.Must(r.route(r.b, "b", newB.String(), r.locB, 2, r.later))
		hosts := []string{old.URL, fresh.URL}
		if name == "fresh first" {
			hosts = []string{fresh.URL, old.URL}
		}
		s := r.source(t.TempDir(), nil, hosts...)
		if err := s.Start(context.Background()); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if tab := s.Table(); !has(tab, newB) || has(tab, r.prefB) {
			t.Fatalf("%s: the table holds %v, want the newer route", name, tab.Prefixes(time.Now()))
		}
		if name == "fresh first" {
			want(t, s, "records_refused_host_lower_sequence", 1)
		}

		// While running: only the fresh host is given the next route.
		next := netip.MustParsePrefix("2001:db8:b:3::/64")
		var got []*fwd.Table
		s.OnTable(func(t *fwd.Table) { got = append(got, t) })
		fresh.Must(r.route(r.b, "b", next.String(), r.locB, 3, r.later))
		s.Poll(context.Background())
		if len(got) != 1 || !has(got[0], next) || s.Table() != got[0] {
			t.Fatalf("%s: after asking again: %d tables, %v", name, len(got), s.Table().Prefixes(time.Now()))
		}
		want(t, s, "records_generation", 2)
		// Asked again with nothing new: no table, and the old host's old
		// records are not asked for twice.
		before := s.Snapshot()["records_refused_host_lower_sequence"]
		s.Poll(context.Background())
		if len(got) != 1 {
			t.Fatalf("%s: a table with nothing changed", name)
		}
		want(t, s, "records_refused_host_lower_sequence", before)
	}
}

// A record rolled back is refused, across a restart: the floor is on disk.
// A different record under the sequence held is refused and reported, and
// the one seen first stays.
func TestRollbackAndConflict(t *testing.T) {
	r := newRig(t)
	h1, h2 := r.host(), r.host()
	base := r.base()
	h1.Must(base...)
	h2.Must(base...)
	newB := netip.MustParsePrefix("2001:db8:b:2::/64")
	second := r.route(r.b, "b", newB.String(), r.locB, 2, r.later)
	h1.Must(second)
	dir := t.TempDir()
	if err := r.source(dir, nil, h1.URL, h2.URL).Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	// The gateway starts again and only a host that is behind answers.
	h1.Stop()
	s := r.source(dir, nil, h1.URL, h2.URL)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if tab := s.Table(); !has(tab, newB) || has(tab, r.prefB) {
		t.Fatalf("after the restart the table holds %v, want the route of sequence 2", tab.Prefixes(time.Now()))
	}
	want(t, s, "records_refused_host_lower_sequence", 1)
	// The same from the topic.
	s.Take(context.Background(), base[4])
	want(t, s, "records_refused_topic_lower_sequence", 1)
	want(t, s, "records_generation", 1)

	// A second record under sequence 2, signed by the same gateway.
	other := r.route(r.b, "b", "2001:db8:b:9::/64", r.locB, 2, r.later)
	s.Take(context.Background(), other)
	want(t, s, "records_refused_topic_different_record", 1)
	want(t, s, "records_conflicts", 1)
	if !r.logged("CONFLICT") {
		t.Fatal("a conflict is not said")
	}
	if tab := s.Table(); !has(tab, newB) {
		t.Fatalf("the record seen first did not stay: %v", tab.Prefixes(time.Now()))
	}
	// The same record again changes nothing.
	s.Take(context.Background(), second)
	want(t, s, "records_same_topic", 1)
	want(t, s, "records_generation", 1)

	// Two hosts that answer different records under one sequence, at start.
	x, y := r.host(), r.host()
	x.Must(base[:3]...)
	y.Must(base[:3]...)
	x.Must(r.route(r.b, "b", "2001:db8:b:5::/64", r.locB, 7, r.later))
	y.Must(r.route(r.b, "b", "2001:db8:b:6::/64", r.locB, 7, r.later))
	s = r.source(t.TempDir(), nil, x.URL, y.URL)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	want(t, s, "records_conflicts", 1)
	if tab := s.Table(); !has(tab, netip.MustParsePrefix("2001:db8:b:5::/64")) || has(tab, netip.MustParsePrefix("2001:db8:b:6::/64")) {
		t.Fatalf("the first host's record did not stay: %v", tab.Prefixes(time.Now()))
	}
}

// A record is used no longer than its own expiry: its route and its link
// go with no further input.
func TestExpiry(t *testing.T) {
	r := newRig(t)
	h1, h2 := r.host(), r.host()
	recs := [][]byte{r.network(1, r.later), r.grant(r.a, r.pa, 1, r.later), r.grant(r.b, r.pb, 1, r.later)}
	soon := time.Now().Add(10 * time.Second)
	recs = append(recs, r.route(r.b, "b", r.prefB.String(), r.locB, 1, soon))
	h1.Must(recs...)
	h2.Must(recs...)
	s := r.source(t.TempDir(), nil, h1.URL, h2.URL)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if peer(s.Table(), r.b.ID) == nil {
		t.Fatal("no link before the expiry")
	}
	tables := make(chan *fwd.Table, 4)
	s.OnTable(func(t *fwd.Table) { tables <- t })
	h1.Stop()
	h2.Stop()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Run(ctx)
	select {
	case tab := <-tables:
		if time.Now().Before(time.Unix(soon.Unix(), 0)) {
			t.Fatal("the route went before its expiry")
		}
		if peer(tab, r.b.ID) != nil || has(tab, r.prefB) || !tab.Member(r.b.ID, time.Now()) {
			t.Fatalf("after the expiry: %v %v", tab.Prefixes(time.Now()), tab.Peers())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no table after the route's expiry")
	}
	want(t, s, "records_expired", 1)
	want(t, s, "records_routes", 0)
	want(t, s, "records_grants", 2)

	// A grant ends before the route under it: the route stays held, loses
	// its authority with the grant, and leaves the table then.
	short := time.Now().Add(4 * time.Second)
	s.Take(ctx, r.grant(r.c, r.pc, 1, short))
	s.Take(ctx, r.route(r.c, "c", r.prefC.String(), r.locC, 1, r.later))
	for range 2 {
		<-tables
	}
	if tab := s.Table(); peer(tab, r.c.ID) == nil || !has(tab, r.prefC) {
		t.Fatalf("with c's grant and route: %v", tab.Prefixes(time.Now()))
	}
	select {
	case tab := <-tables:
		if time.Now().Before(time.Unix(short.Unix(), 0)) {
			t.Fatal("the grant went before its expiry")
		}
		if peer(tab, r.c.ID) != nil || has(tab, r.prefC) || tab.Member(r.c.ID, time.Now()) {
			t.Fatalf("a route in the table after its grant expired: %v %v", tab.Prefixes(time.Now()), tab.Peers())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no table after the grant's expiry")
	}
	want(t, s, "records_expired", 2)
	want(t, s, "records_routes", 0)
	want(t, s, "records_routes_waiting", 1)
}

// Records from the control topic: a new gateway's grant and route make a
// link; a withdrawal takes it away; a route that comes before its grant is
// refused for now and mended from the hosts; a route by peering is kept
// and not installed.
func TestTopicAndMend(t *testing.T) {
	r := newRig(t)
	h1, h2 := r.host(), r.host()
	h1.Must(r.base()...)
	h2.Must(r.base()...)
	s := r.source(t.TempDir(), nil, h1.URL, h2.URL)
	ctx := context.Background()
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	var got []*fwd.Table
	s.OnTable(func(t *fwd.Table) { got = append(got, t) })

	grantC, routeC := r.grant(r.c, r.pc, 1, r.later), r.route(r.c, "c", r.prefC.String(), r.locC, 1, r.later)
	// The route first: no grant to c has been held.
	s.Take(ctx, routeC)
	want(t, s, "records_refused_topic_no_authority", 1)
	if len(got) != 0 {
		t.Fatal("a table from a refused record")
	}
	s.Take(ctx, grantC)
	// A route that names a site other than its grant's: refused, wrong_site.
	s.Take(ctx, r.route(r.c, "b", r.prefC.String(), r.locC, 1, r.later))
	want(t, s, "records_refused_topic_wrong_site", 1)
	if len(got) != 1 || !got[0].Member(r.c.ID, time.Now()) || peer(got[0], r.c.ID) != nil {
		t.Fatalf("after c's grant: %d tables", len(got))
	}
	// The topic does not bring the route again; the hosts have it.
	h1.Must(grantC, routeC)
	s.Poll(ctx)
	if len(got) != 2 || peer(got[1], r.c.ID) == nil || !has(got[1], r.prefC) || peer(got[1], r.b.ID) == nil {
		t.Fatalf("after the hosts were asked again: %d tables", len(got))
	}
	want(t, s, "records_taken_host", 6)
	want(t, s, "records_taken_topic", 1)

	// c's route is withdrawn: a higher sequence that has already expired.
	s.Take(ctx, r.route(r.c, "c", r.prefC.String(), r.locC, 2, time.Now().Add(-time.Minute)))
	if len(got) != 3 || peer(got[2], r.c.ID) != nil || has(got[2], r.prefC) || peer(got[2], r.b.ID) == nil {
		t.Fatalf("after the withdrawal: %d tables", len(got))
	}
	want(t, s, "records_withdrawn", 1)
	// The withdrawn route does not come back from a host that still has it.
	s.Take(ctx, routeC)
	want(t, s, "records_refused_topic_lower_sequence", 1)

	// A grant is withdrawn: the routes under it lose their authority.
	s.Take(ctx, r.grant(r.b, r.pb, 2, time.Now().Add(-time.Minute)))
	if len(got) != 4 || peer(got[3], r.b.ID) != nil || has(got[3], r.prefB) || got[3].Member(r.b.ID, time.Now()) {
		t.Fatalf("after b's grant was withdrawn: %d tables", len(got))
	}
	want(t, s, "records_routes_waiting", 1)

	// A route by peering with one of the two peering records waits.
	var peerNet [32]byte
	peerNet[0] = 0x77
	imported := vrec.Prefix{Prefix: netip.MustParsePrefix("2001:db8:77::/48"), MaxLen: 64}
	s.Take(ctx, r.owner.Carry(t, &vrec.Peering{Network: r.net.ID, Peer: peerNet, Import: []vrec.Prefix{imported}, Borders: [][33]byte{r.c.ID},
		Expiry: uint64(r.later.Unix()), Sequence: 1}))
	byPeering := rectest.Route(r.net.ID, r.c.ID, "c", "2001:db8:77::/64", r.locC, 1, r.later)
	byPeering.Authority = []vrec.Authority{{Kind: vrec.EvidencePeering, Evidence: peerNet[:]}}
	s.Take(ctx, r.c.Carry(t, byPeering))
	want(t, s, "records_peerings", 1)
	want(t, s, "records_peerings_in_force", 0)
	want(t, s, "records_routes_by_peering", 0)
	want(t, s, "records_routes_waiting", 2)
	if tab := s.Table(); has(tab, netip.MustParsePrefix("2001:db8:77::/64")) || peer(tab, r.c.ID) != nil {
		t.Fatalf("a route by peering was installed: %v", tab.Prefixes(time.Now()))
	}

	// Something that is no carrier at all.
	s.Take(ctx, []byte("not a carrier"))
	if sn := s.Snapshot(); sn["records_refused_topic_stamp_decode"]+sn["records_refused_topic_form"]+sn["records_refused_topic_invalid_field"] != 1 {
		t.Fatalf("junk on the topic is not counted once: %v", sn)
	}
}

// The network record says what every gateway agrees on: a gateway does not
// start without one in force, carries nothing once it expires with no
// successor, and carries again, by the new one, when the next arrives.
func TestNetworkRecord(t *testing.T) {
	r := newRig(t)
	h1, h2 := r.host(), r.host()
	recs := r.base()[1:]
	h1.Must(recs...)
	h2.Must(recs...)
	if err := r.source(t.TempDir(), nil, h1.URL, h2.URL).Start(context.Background()); !errors.Is(err, ErrNoNetwork) {
		t.Fatalf("a start with no network record: %v", err)
	}
	soon := time.Now().Add(6 * time.Second)
	first := r.network(1, soon)
	h1.Must(first)
	h2.Must(first)
	s := r.source(t.TempDir(), nil, h1.URL, h2.URL)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := s.Network(); n == nil || n.SizeLimit != 1400 || n.Period != 3600 || n.ClearTopic || peer(s.Table(), r.b.ID) == nil {
		t.Fatalf("at start: %+v, peers %v", n, s.Table().Peers())
	}
	type handed struct {
		tab *fwd.Table
		net *vrec.Network
	}
	tables := make(chan handed, 4)
	s.OnTable(func(t *fwd.Table) { tables <- handed{t, s.Network()} })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Run(ctx)
	select {
	case h := <-tables:
		if time.Now().Before(time.Unix(soon.Unix(), 0)) {
			t.Fatal("the network record went before its expiry")
		}
		if h.net != nil || len(h.tab.Peers()) != 0 || len(h.tab.Prefixes(time.Now())) != 0 || h.tab.Member(r.a.ID, time.Now()) {
			t.Fatalf("with no network record: %+v, peers %v, prefixes %v", h.net, h.tab.Peers(), h.tab.Prefixes(time.Now()))
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no table after the network record's expiry")
	}
	if !r.logged("NO NETWORK RECORD IN FORCE") {
		t.Fatal("the end of the network record is not logged")
	}
	want(t, s, "records_network", 0)
	want(t, s, "records_grants", 2)
	// The successor, with another size limit, period and word on the topic.
	s.Take(ctx, r.owner.Carry(t, rectest.Network(r.net.ID, 1500, 600, true, 2, r.later)))
	select {
	case h := <-tables:
		if h.net == nil || h.net.SizeLimit != 1500 || h.net.Period != 600 || !h.net.ClearTopic || peer(h.tab, r.b.ID) == nil || !has(h.tab, r.prefB) {
			t.Fatalf("with the successor: %+v, peers %v", h.net, h.tab.Peers())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no table after the successor")
	}
	// A newer network record alone, with the same grants and routes, is
	// handed on too.
	s.Take(ctx, r.owner.Carry(t, rectest.Network(r.net.ID, 1500, 900, true, 3, r.later)))
	select {
	case h := <-tables:
		if h.net == nil || h.net.Period != 900 || peer(h.tab, r.b.ID) == nil {
			t.Fatalf("with the newer record: %+v", h.net)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no table after a newer network record")
	}
}
