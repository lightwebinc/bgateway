package members

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/borg/borgrec"
	"github.com/lightwebinc/borg/borgtest"
	"github.com/lightwebinc/borg/reader"

	"github.com/lightwebinc/bgateway/internal/records"
)

var ctx = context.Background()

const period = time.Hour

// world is an organization with one group in a borg test world: alice and
// bob at first, then bob removed under a new epoch (remove).
type world struct {
	w    *borgtest.World
	org  *borgtest.Org
	id   [borgrec.GroupIDLen]byte
	e0   borgrec.Entry
	c0   [32]byte
	dev  borgtest.Party
	name Name
	// before is the height of the tip before bob was removed.
	before uint32
}

func key(p borgtest.Party) (k [33]byte) {
	copy(k[:], p.Pub())
	return k
}

func newWorld(t *testing.T) *world {
	t.Helper()
	w := borgtest.NewWorld()
	x := &world{w: w, org: borgtest.NewOrg(w, borgtest.Hall, borgtest.Root, "members"), id: borgtest.GroupID("gateways"), dev: borgtest.Devices[0]}
	g0 := x.org.GroupRecord(x.id, 0, 0, 0, [32]byte{}, nil, [][]byte{borgtest.Alice.Pub(), borgtest.Bob.Pub()}, nil)
	x.e0, x.c0 = x.org.Group(borgtest.Root, g0)
	x.org.Mint(borgtest.Signers(borgtest.AllPerms, x.dev), x.e0)
	x.name = Name{Hall: x.org.Hall, Origin: x.org.Origin, ID: x.id}
	x.before = w.Tip
	return x
}

// remove takes bob out of the group under a new epoch.
func (x *world) remove(t *testing.T) {
	t.Helper()
	g1 := x.org.GroupRecord(x.id, 1, 1, 1, x.c0, [][]byte{borgtest.Alice.Pub(), borgtest.Bob.Pub()}, nil, [][]byte{borgtest.Bob.Pub()})
	e1, _ := x.org.Group(x.dev, g1)
	x.org.Step(x.dev, []borgrec.Entry{e1}, nil)
}

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

func (x *world) group(t *testing.T, file string, c *clock, hosts ...reader.Host) *Group {
	t.Helper()
	if len(hosts) == 0 {
		hosts = []reader.Host{x.w.Host()}
	}
	g, err := New(Config{Hosts: func(string) []reader.Host { return hosts }, Spends: x.w.Spends(), Headers: x.w.Headers(),
		File: file, Timeout: 200 * time.Millisecond, Now: c.now, Logf: t.Logf})
	if err != nil {
		t.Fatal(err)
	}
	g.Set(x.name, period)
	return g
}

func TestProvenGroup(t *testing.T) {
	x := newWorld(t)
	c := &clock{t: time.Unix(1_800_000_000, 0)}
	g := x.group(t, "", c)
	if g.Holds(key(borgtest.Alice), c.t) {
		t.Fatal("a member before any read")
	}
	if err := g.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if !g.Holds(key(borgtest.Alice), c.t) || !g.Holds(key(borgtest.Bob), c.t) || g.Holds(key(borgtest.Carol), c.t) {
		t.Fatal("the group read is not alice and bob")
	}
	if s := g.Snapshot(); s["members_keys"] != 2 || s["members_in_use"] != 1 || s["members_reads"] != 1 {
		t.Fatalf("snapshot: %v", s)
	}
}

// A key removed from the group is no member once the new epoch is read.
func TestRemovedAtNewEpoch(t *testing.T) {
	x := newWorld(t)
	c := &clock{t: time.Unix(1_800_000_000, 0)}
	g := x.group(t, "", c)
	if err := g.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	x.remove(t)
	if !g.Holds(key(borgtest.Bob), c.t) {
		t.Fatal("bob is cut off before the new epoch was read")
	}
	if err := g.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if g.Holds(key(borgtest.Bob), c.t) || !g.Holds(key(borgtest.Alice), c.t) {
		t.Fatal("after the new epoch: bob is still in, or alice is out")
	}
	if s := g.Snapshot(); s["members_epoch"] != 1 || s["members_record"] != 1 || s["members_keys"] != 1 {
		t.Fatalf("snapshot: %v", s)
	}
}

// An older state of the group, served after a newer one was read, is not
// believed: bob, removed, stays out.
func TestOlderStateNotBelieved(t *testing.T) {
	x := newWorld(t)
	c := &clock{t: time.Unix(1_800_000_000, 0)}
	g := x.group(t, "", c)
	x.remove(t)
	if err := g.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	// The spend source and the host now answer as of before the removal.
	x.w.Tip = x.before
	if err := g.Poll(ctx); !errors.Is(err, reader.ErrRollback) {
		t.Fatalf("got %v, want a rollback", err)
	}
	if g.Holds(key(borgtest.Bob), c.t) {
		t.Fatal("bob is a member again by an older state")
	}
	if !g.Holds(key(borgtest.Alice), c.t) {
		t.Fatal("the proven state was dropped")
	}
	if s := g.Snapshot(); s["members_read_rollback"] != 1 || s["members_epoch"] != 1 {
		t.Fatalf("snapshot: %v", s)
	}
}

// The floor is kept across a restart: a gateway that read the new epoch
// and starts again does not believe the older state.
func TestRestartKeepsFloor(t *testing.T) {
	x := newWorld(t)
	c := &clock{t: time.Unix(1_800_000_000, 0)}
	file := filepath.Join(t.TempDir(), "members.seen")
	g := x.group(t, file, c)
	x.remove(t)
	if err := g.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	x.w.Tip = x.before
	g = x.group(t, file, c)
	if err := g.Poll(ctx); !errors.Is(err, reader.ErrRollback) {
		t.Fatalf("got %v, want a rollback", err)
	}
	if g.Holds(key(borgtest.Bob), c.t) || g.Holds(key(borgtest.Alice), c.t) {
		t.Fatal("a member by an older state after a restart")
	}
	// The group's own floor (gseq and epoch) is kept too.
	if gseq, epoch, ok := g.mem.Seen(x.name.Hall, x.name.Origin, x.name.ID); !ok || gseq != 1 || epoch != 1 {
		t.Fatalf("seen after a restart: gseq %d epoch %d %v", gseq, epoch, ok)
	}
}

// A group read below the epoch this gateway has seen is refused under its
// own counter.
func TestBehindEpochRefused(t *testing.T) {
	x := newWorld(t)
	c := &clock{t: time.Unix(1_800_000_000, 0)}
	file := filepath.Join(t.TempDir(), "members.seen")
	g := x.group(t, file, c)
	if err := g.mem.See(x.name.Hall, x.name.Origin, x.name.ID, 1, 1); err != nil {
		t.Fatal(err)
	}
	g = x.group(t, file, c)
	if err := g.Poll(ctx); !errors.Is(err, reader.ErrBehind) {
		t.Fatalf("got %v, want behind", err)
	}
	if g.Holds(key(borgtest.Alice), c.t) || g.Snapshot()["members_read_behind"] != 1 {
		t.Fatal("a group behind the epoch seen was believed")
	}
}

// While the group cannot be read the last proven state is used for the
// bound and no longer.
func TestFailsClosedPastBound(t *testing.T) {
	x := newWorld(t)
	c := &clock{t: time.Unix(1_800_000_000, 0)}
	g := x.group(t, "", c)
	if err := g.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	x.w.SpendErr = errors.New("down")
	c.t = c.t.Add(period)
	if err := g.Poll(ctx); err == nil {
		t.Fatal("a read with no spend source passed")
	}
	if !g.Holds(key(borgtest.Alice), c.t) {
		t.Fatal("the proven state was dropped inside the bound")
	}
	c.t = c.t.Add(time.Second)
	if g.Holds(key(borgtest.Alice), c.t) {
		t.Fatal("a state older than the bound is still used")
	}
	if s := g.Snapshot(); s["members_in_use"] != 0 || s["members_read_errors"] != 1 {
		t.Fatalf("snapshot: %v", s)
	}
	x.w.SpendErr = nil
	if err := g.Poll(ctx); err != nil || !g.Holds(key(borgtest.Alice), c.t) {
		t.Fatalf("the group did not come back: %v", err)
	}
}

// Naming another group drops what was proven of the first.
func TestAnotherGroupNamed(t *testing.T) {
	x := newWorld(t)
	c := &clock{t: time.Unix(1_800_000_000, 0)}
	g := x.group(t, "", c)
	if err := g.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	other := x.name
	other.ID = borgtest.GroupID("another")
	g.Set(other, period)
	if g.Holds(key(borgtest.Alice), c.t) {
		t.Fatal("a member of the group named before")
	}
	if err := g.Poll(ctx); err == nil || g.Holds(key(borgtest.Alice), c.t) {
		t.Fatalf("a group with no record was read: %v", err)
	}
}

// stalled is a host that never answers. When at is set, its asks are
// counted there.
type stalled struct{ at *stalls }

// stalls counts the asks of stalled hosts: all of them, and the most that
// waited at once. With want set, an ask does not give up on its time limit
// until want asks are waiting together (or a guard of real time passes): a
// slow machine that starts one ask after another's limit ran out does not
// count as asking one at a time, and asking one at a time still shows.
type stalls struct {
	mu               sync.Mutex
	calls, now, most int
	want             int
	all              chan struct{}
}

func (s stalled) wait(ctx context.Context) error {
	if a := s.at; a != nil {
		a.mu.Lock()
		a.calls++
		a.now++
		a.most = max(a.most, a.now)
		if a.want > 0 && a.now == a.want {
			close(a.all)
		}
		a.mu.Unlock()
		if a.want > 0 {
			select {
			case <-a.all:
			case <-time.After(10 * time.Second):
			}
		}
		defer func() { a.mu.Lock(); a.now--; a.mu.Unlock() }()
	}
	<-ctx.Done()
	return ctx.Err()
}

func (s stalled) Chain(ctx context.Context, _ string, _ [borgrec.OriginLen]byte) ([]*transaction.Transaction, error) {
	return nil, s.wait(ctx)
}

func (s stalled) Transactions(ctx context.Context, _ [][32]byte) ([]*transaction.Transaction, error) {
	return nil, s.wait(ctx)
}

func (s stalled) Carrier(ctx context.Context, _ string, _ [borgrec.OriginLen]byte, _ [32]byte) (*transaction.Transaction, error) {
	return nil, s.wait(ctx)
}

// A host that stalls costs one time limit, once, and the group is read
// from the host that answers: the stalled hosts are asked at once, and
// never again in the read. Counted, not timed: a loaded machine's honest
// read may take longer than a limit.
func TestStalledHost(t *testing.T) {
	x := newWorld(t)
	c := &clock{t: time.Unix(1_800_000_000, 0)}
	at := &stalls{want: 2, all: make(chan struct{})}
	g := x.group(t, "", c, stalled{at}, x.w.Host(), stalled{at})
	if err := g.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if at.calls != 2 || at.most != 2 {
		t.Fatalf("the stalled hosts were asked %d times, at most %d at once", at.calls, at.most)
	}
	if !g.Holds(key(borgtest.Alice), c.t) || g.Snapshot()["members_host_errors"] != 2 {
		t.Fatal("the group was not read beside two stalled hosts")
	}
}

func TestMemoryFile(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "members.seen")
	for _, bad := range []string{"", "{", `{"v":2}`, `{"v":1,"x":1}`, `{"v":1,"groups":{"nohall/00":{"gseq":1,"epoch":1}}}`,
		`{"v":1,"walks":{"UPPER/00":{"tip":"00"}}}`, `{"v":1,"finals":{"00":{"by":"00"}}}`} {
		if err := os.WriteFile(file, []byte(bad), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := openMemory(file, "", false, false, t.Logf); !errors.Is(err, ErrMemory) {
			t.Fatalf("%q: got %v", bad, err)
		}
	}
	// Read only: nothing is written.
	ro := filepath.Join(dir, "none")
	m, err := openMemory(ro, "", true, false, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.See(borgtest.Hall, [borgrec.OriginLen]byte{1}, [borgrec.GroupIDLen]byte{2}, 3, 4); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(ro); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("a read-only memory wrote")
	}
	// A write that fails is the error, and is tried again.
	m, err = openMemory(filepath.Join(dir, "gone", "members.seen"), "", false, false, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.See(borgtest.Hall, [borgrec.OriginLen]byte{1}, [borgrec.GroupIDLen]byte{2}, 3, 4); err == nil {
		t.Fatal("a write into a missing directory passed")
	}
	if err := os.Mkdir(filepath.Join(dir, "gone"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := m.See(borgtest.Hall, [borgrec.OriginLen]byte{1}, [borgrec.GroupIDLen]byte{2}, 3, 4); err != nil {
		t.Fatal(err)
	}
	m, err = openMemory(filepath.Join(dir, "gone", "members.seen"), "", false, false, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	if gseq, epoch, ok := m.Seen(borgtest.Hall, [borgrec.OriginLen]byte{1}, [borgrec.GroupIDLen]byte{2}); !ok || gseq != 3 || epoch != 4 {
		t.Fatalf("read back: %d %d %v", gseq, epoch, ok)
	}
}

// frozen is headers read once: the chain as it stood at tip, and nothing
// after, as a headers file gives it.
type frozen struct {
	reader.Headers
	tip uint32
}

func (f frozen) CurrentHeight(context.Context) (uint32, error) { return f.tip, nil }

func (f frozen) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	if height > f.tip {
		return false, nil
	}
	return f.Headers.IsValidRootForHeight(ctx, root, height)
}

func (f frozen) HashAt(ctx context.Context, height uint32) (chainhash.Hash, error) {
	if height > f.tip {
		return chainhash.Hash{}, errors.New("no header")
	}
	return f.Headers.HashAt(ctx, height)
}

// A change of the group mined after the headers were read cannot be proven
// against them, and is against headers that follow the chain.
func TestHeadersMustFollow(t *testing.T) {
	x := newWorld(t)
	c := &clock{t: time.Unix(1_800_000_000, 0)}
	open := func(h reader.Headers) *Group {
		g, err := New(Config{Hosts: func(string) []reader.Host { return []reader.Host{x.w.Host()} }, Spends: x.w.Spends(),
			Headers: h, Timeout: 200 * time.Millisecond, Now: c.now, Logf: t.Logf})
		if err != nil {
			t.Fatal(err)
		}
		g.Set(x.name, period)
		return g
	}
	stale := open(frozen{x.w.Headers(), x.w.Tip})
	if err := stale.Poll(ctx); err != nil {
		t.Fatalf("headers that are current: %v", err)
	}
	x.remove(t)
	if err := stale.Poll(ctx); err == nil {
		t.Fatal("a block after the headers were read was proven against them")
	}
	if !stale.Holds(key(borgtest.Bob), c.t) {
		t.Fatal("the state proven before was dropped")
	}
	c.t = c.t.Add(period + time.Second)
	if stale.Holds(key(borgtest.Alice), c.t) {
		t.Fatal("stale headers: a member past the bound")
	}
	follows := open(x.w.Headers())
	if err := follows.Poll(ctx); err != nil {
		t.Fatalf("headers that follow: %v", err)
	}
	if follows.Holds(key(borgtest.Bob), c.t) || !follows.Holds(key(borgtest.Alice), c.t) {
		t.Fatal("headers that follow: not the new epoch")
	}
}

// The marker: a start that finds it and no file fails, unless the operator
// says, for one start, to begin without; that word left on is refused.
func TestMarker(t *testing.T) {
	dir := t.TempDir()
	file, marker := filepath.Join(dir, "members.seen"), filepath.Join(dir, "members.kept")
	open := func(reset bool) (*memory, error) { return openMemory(file, marker, false, reset, t.Logf) }
	see := func(m *memory) {
		t.Helper()
		if err := m.See(borgtest.Hall, [borgrec.OriginLen]byte{1}, [borgrec.GroupIDLen]byte{2}, 3, 4); err != nil {
			t.Fatal(err)
		}
	}
	// Nothing was ever kept: a start with the word set is no loss.
	m, err := open(true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("a marker before anything was kept")
	}
	see(m)
	if _, err := os.Stat(marker); err != nil {
		t.Fatal("no marker beside the file")
	}
	if _, err := open(false); err != nil {
		t.Fatal(err)
	}
	if _, err := open(true); !errors.Is(err, records.ErrResetLeftOn) {
		t.Fatalf("the word left on: %v", err)
	}
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	if _, err := open(false); !errors.Is(err, ErrGone) {
		t.Fatalf("the file gone: %v", err)
	}
	m, err = open(true)
	if err != nil {
		t.Fatalf("the file gone and the word given: %v", err)
	}
	if _, _, ok := m.Seen(borgtest.Hall, [borgrec.OriginLen]byte{1}, [borgrec.GroupIDLen]byte{2}); ok {
		t.Fatal("something seen after a reset")
	}
	// Until something is kept again the word may stay; after, it may not.
	if _, err := open(true); err != nil {
		t.Fatal(err)
	}
	see(m)
	if _, err := open(true); !errors.Is(err, records.ErrResetLeftOn) {
		t.Fatalf("the word left on after a reset: %v", err)
	}
	// A check of the configuration writes no marker.
	other := filepath.Join(dir, "other.kept")
	ro, err := openMemory(filepath.Join(dir, "other.seen"), other, true, false, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	see(ro)
	if _, err := os.Stat(other); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("a read-only memory wrote its marker")
	}
}

// flaky is a spend source over the world that can be made to fail. As a
// node does, it hands over the spender of a "spent" with its proof.
type flaky struct {
	w   *borgtest.World
	err error
	// behind makes an "unspent" be as of that many blocks before.
	behind uint32
	// claims makes an "unspent" a "spent" with no transaction to show.
	claims bool
}

func (f *flaky) Spend(ctx context.Context, o [borgrec.OriginLen]byte) (reader.Spend, error) {
	a, err := f.w.Spends().Spend(ctx, o)
	if f.err != nil {
		// A source that fails may hand back anything beside its error.
		return a, f.err
	}
	if err == nil && a.Spent {
		mined, _ := f.w.Held()
		for _, tx := range mined {
			if borgrec.Txid(tx) == a.Txid {
				a.By = tx
			}
		}
	}
	if err == nil && !a.Spent {
		if f.claims {
			return reader.Spend{Spent: true, Txid: [32]byte{1}, AsOfHeight: a.AsOfHeight}, nil
		}
		a.AsOfHeight -= f.behind
	}
	return a, err
}

// An "unspent" is taken only when two spend sources answered: one source
// alone, with the other down, does not renew the state in use.
func TestUnspentNeedsTwoSources(t *testing.T) {
	x := newWorld(t)
	c := &clock{t: time.Unix(1_800_000_000, 0)}
	one, other := &flaky{w: x.w}, &flaky{w: x.w}
	open := func(need int) *Group {
		g, err := New(Config{Hosts: func(string) []reader.Host { return []reader.Host{x.w.Host()} },
			Spends: Agreed(need, one, other), Headers: x.w.Headers(), Timeout: 200 * time.Millisecond, Now: c.now, Logf: t.Logf})
		if err != nil {
			t.Fatal(err)
		}
		g.Set(x.name, period)
		return g
	}
	g := open(MinChain)
	if err := g.Poll(ctx); err != nil {
		t.Fatalf("two sources that answer: %v", err)
	}
	proved := g.Snapshot()["members_proven_at"]
	other.err = errors.New("down")
	c.t = c.t.Add(period - time.Minute)
	if err := g.Poll(ctx); !errors.Is(err, ErrFewSources) {
		t.Fatalf("one source's \"unspent\" with the other down: %v", err)
	}
	if got := g.Snapshot()["members_proven_at"]; got != proved {
		t.Fatalf("the state was renewed on one source's word: proven at %d, was %d", got, proved)
	}
	c.t = c.t.Add(2 * time.Minute)
	if g.Holds(key(borgtest.Alice), c.t) {
		t.Fatal("a state one source alone stood behind outlived the bound")
	}
	// A source that lags has not seen what the other says it has: its
	// older "unspent" does not stand behind the newer one.
	other.err = nil
	other.behind = 4
	if err := g.Poll(ctx); !errors.Is(err, ErrFewSources) {
		t.Fatalf("an \"unspent\" beside one from 4 blocks before: %v", err)
	}
	other.behind = 3
	if err := g.Poll(ctx); err != nil {
		t.Fatalf("an \"unspent\" beside one from 3 blocks before: %v", err)
	}
	// A "spent" with no proof is no answer, and stands behind nothing.
	other.behind, other.claims = 0, true
	if err := g.Poll(ctx); !errors.Is(err, ErrFewSources) {
		t.Fatalf("an \"unspent\" beside a \"spent\" with no proof: %v", err)
	}
	other.claims, other.err = false, errors.New("down")
	// The operator's word that one source is all there is.
	if err := open(1).Poll(ctx); err != nil {
		t.Fatalf("one source where one is allowed: %v", err)
	}
	other.err = nil
	if err := g.Poll(ctx); err != nil || !g.Holds(key(borgtest.Alice), c.t) {
		t.Fatalf("both sources again: %v", err)
	}
}

// slow is a host whose answer takes time on the test's clock.
type slow struct {
	reader.Host
	c    *clock
	took time.Duration
}

func (s *slow) Chain(ctx context.Context, hall string, origin [borgrec.OriginLen]byte) ([]*transaction.Transaction, error) {
	s.c.t = s.c.t.Add(s.took)
	return s.Host.Chain(ctx, hall, origin)
}

// A state is as old as the start of the read that proved it: what a
// source said was true no later than when it was asked.
func TestProvenAtReadStart(t *testing.T) {
	x := newWorld(t)
	c := &clock{t: time.Unix(1_800_000_000, 0)}
	began := c.t
	g := x.group(t, "", c, &slow{Host: x.w.Host(), c: c, took: 10 * time.Minute})
	if err := g.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if got := g.Snapshot()["members_proven_at"]; got != uint64(began.Unix()) { //nolint:gosec // a test's time
		t.Fatalf("proven at %d, want the start of the read %d", got, began.Unix())
	}
	if g.Holds(key(borgtest.Alice), began.Add(period+time.Second)) {
		t.Fatal("the bound was counted from the end of the read")
	}
}

// How often the group is read must fit the period, and follows a period
// that changes while the gateway runs.
func TestEveryFitsPeriod(t *testing.T) {
	for _, c := range []struct {
		every, timeout, period time.Duration
		fits                   bool
	}{
		{0, 0, time.Hour, true},
		{0, 0, 91 * time.Second, true},
		{0, 0, 90 * time.Second, false}, // 30 s and twice 30 s: the period itself
		{0, 0, time.Minute, false},
		{time.Second, 0, 62 * time.Second, true},
		{time.Second, 0, 61 * time.Second, false},
		{10 * time.Minute, time.Second, 10 * time.Minute, false},
	} {
		if err := Fits(c.every, c.timeout, c.period); (err == nil) != c.fits || (err != nil && !errors.Is(err, ErrConfig)) {
			t.Errorf("every %s, timeout %s, period %s: %v", c.every, c.timeout, c.period, err)
		}
	}
	x := newWorld(t)
	var said []string
	g, err := New(Config{Hosts: func(string) []reader.Host { return []reader.Host{x.w.Host()} }, Spends: x.w.Spends(), Headers: x.w.Headers(),
		Every: time.Hour, Timeout: 200 * time.Millisecond, Logf: func(f string, _ ...any) { said = append(said, f) }})
	if err != nil {
		t.Fatal(err)
	}
	g.Set(x.name, 2*time.Hour)
	if g.interval() != time.Hour || len(said) != 0 {
		t.Fatalf("a period the interval fits: every %s, said %v", g.interval(), said)
	}
	// The owner's next record: a period shorter than the interval.
	g.Set(x.name, 10*time.Minute)
	if want := (10*time.Minute - 400*time.Millisecond) / 2; g.interval() != want || len(said) != 1 {
		t.Fatalf("a period the interval does not fit: every %s, want %s, said %v", g.interval(), want, said)
	}
	g.Set(x.name, 10*time.Minute)
	if len(said) != 1 {
		t.Fatal("the same period was reported twice")
	}
	// Run waits by the interval in force. A shorter one applies at once:
	// the wait in hand, an hour here, is not sat out first.
	g.Set(x.name, 2*time.Hour)
	select {
	case <-g.wake:
	default:
	}
	rctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); g.Run(rctx) }()
	time.Sleep(50 * time.Millisecond)
	if g.Snapshot()["members_reads"] != 0 {
		t.Fatal("the group was read before its interval")
	}
	g.Set(x.name, 1500*time.Millisecond)
	if g.interval() != MinEvery {
		t.Fatalf("every %s under a period of 1.5 s", g.interval())
	}
	reads := func(n uint64, what string) {
		t.Helper()
		for end := time.Now().Add(10 * time.Second); g.Snapshot()["members_reads"] < n; time.Sleep(10 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatal(what)
			}
		}
	}
	// The wait in hand is an hour: a read at all is the wake, not the timer.
	reads(1, "a shorter period did not wake the reading")
	reads(2, "the group was not read again at the interval the period needs")
	cancel()
	<-done
	g.Set(x.name, 2*time.Hour)
	if g.interval() != time.Hour {
		t.Fatal("the configured interval did not come back with a period it fits")
	}
}
