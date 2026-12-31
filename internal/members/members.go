// Package members reads a network's group (the borg group its network
// record names) and answers whether a key is in the group's current epoch.
//
// Nothing here judges the group: borg's reader does (borg reader, version
// 2 of borg's contract). It walks the organization from its origin by
// spends that this gateway's spend source answers, holds every transaction
// to this gateway's own headers, and reads the group's one line of records
// from the hosts. A host is asked only for bytes: it can withhold, and
// then the read fails, but it cannot make an older state read as current.
// This package gives the reader its hosts, its spend source, its headers
// and a memory kept on disk, asks again on a timer, and keeps the last
// state that was proven.
//
// What the reader remembers (the walk it accepted, the highest gseq and
// epoch it saw of the group) is kept on disk, so an answer older than one
// already seen is refused across restarts.
//
// When the group cannot be read the last proven state goes on being used,
// but only for as long as MaxAge: after that nobody is in the group, until
// a read proves it again.
package members

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/borg/borgrec"
	"github.com/lightwebinc/borg/reader"

	"github.com/lightwebinc/bgateway/internal/records"
)

// Defaults and bounds. They are those of the records, which are asked of
// their hosts the same way.
const (
	// DefaultEvery is how often the group is read again.
	DefaultEvery = records.DefaultEvery
	// MinEvery is the least Every.
	MinEvery = records.MinEvery
	// DefaultTimeout bounds one host's answer, and then the rest of a read.
	DefaultTimeout = records.DefaultTimeout
	// MinHosts and MaxHosts bound the hosts named.
	MinHosts = records.MinHosts
	MaxHosts = records.MaxHosts
	// MinChain is the fewest spend sources that must answer for an
	// "unspent" to be taken (Agreed).
	MinChain = 2
)

// ErrConfig is a configuration that cannot be used.
var ErrConfig = errors.New("members: bad configuration")

// Name names a group: the hall, the organization's origin and the group's
// identifier, as a network record gives them.
type Name struct {
	Hall   string
	Origin [borgrec.OriginLen]byte
	ID     [borgrec.GroupIDLen]byte
}

// Config configures the reading of one network's group.
type Config struct {
	// Hosts gives the hosts to ask about a hall: one reader.Host for each
	// host named, in the order they are named. Each is trusted for nothing.
	Hosts func(hall string) []reader.Host
	// Spends answers which transaction spent an outpoint, or that it is
	// unspent as of a block.
	Spends reader.Spends
	// Headers is this gateway's own header chain.
	Headers reader.Headers
	// File is where what the reader has seen is kept. Empty keeps it for
	// the life of the process only. ReadOnly reads it and writes nothing.
	File     string
	ReadOnly bool
	// Marker is a file beside File that is written before File first is.
	// A start that finds it and no File fails with ErrGone, unless Reset:
	// the operator's word, for one start, to begin with nothing seen.
	Marker string
	Reset  bool
	// Every is how often the group is read again; zero is DefaultEvery.
	Every time.Duration
	// Timeout bounds each host's first answer in a read, each host on its
	// own, and then the rest of the read; zero is DefaultTimeout.
	Timeout time.Duration
	// Now is the clock; nil is time.Now.
	Now func() time.Time
	// Logf, when set, is told what an operator would want to read. It is
	// never given a key.
	Logf func(format string, args ...any)
}

// Fits reports whether a group read every every, with timeout for each of
// a read's two waits (zero is the default of each), keeps a state in use
// through a period in which every read succeeds. A state is used for one
// period from when the read that proved it began. The next read begins
// every later and may take two timeouts (the hosts' first answers, then
// the rest), so it must be that every + 2 x timeout < period: otherwise
// the state in use runs out between two good reads and, for a moment,
// nobody is a member.
func Fits(every, timeout, period time.Duration) error {
	if every == 0 {
		every = DefaultEvery
	}
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	if every+2*timeout >= period {
		return fmt.Errorf("%w: the group is read every %s and a read may take %s, which is not within the network's period %s: a proven state would run out between two reads", ErrConfig, every, 2*timeout, period)
	}
	return nil
}

// safeEvery is how often to read under a period the configured interval
// does not fit: half of what the period leaves after a read's own time,
// and no less than MinEvery.
func safeEvery(timeout, period time.Duration) time.Duration {
	return max((period-2*timeout)/2, MinEvery)
}

// proven is a group state that a read proved.
type proven struct {
	name  Name
	state *borgrec.GroupState
	at    time.Time // when the read that proved it began
}

// Group is one network's group as this gateway reads it.
type Group struct {
	cfg Config
	mem *memory

	// poll orders the reads: one at a time.
	poll sync.Mutex
	rd   *reader.Reader

	mu     sync.Mutex
	name   Name
	maxAge time.Duration
	every  time.Duration // how often Run reads, under the period in force
	// wake tells Run that every changed, so the wait in hand is not sat
	// out at the interval that no longer holds.
	wake   chan struct{}
	last   *proven
	failed bool // the last read failed, and was logged

	reads, errs, behind, rollback, hostErrs atomic.Uint64
}

// New makes the group's reader and reads what is kept on disk. It asks no
// host: Poll does.
func New(cfg Config) (*Group, error) {
	switch {
	case cfg.Hosts == nil || cfg.Spends == nil || cfg.Headers == nil:
		return nil, fmt.Errorf("%w: hosts, a spend source and headers are required", ErrConfig)
	case cfg.Every != 0 && cfg.Every < MinEvery:
		return nil, fmt.Errorf("%w: the group is read no more often than every %s", ErrConfig, MinEvery)
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Every == 0 {
		cfg.Every = DefaultEvery
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultTimeout
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	mem, err := openMemory(cfg.File, cfg.Marker, cfg.ReadOnly, cfg.Reset, cfg.Logf)
	if err != nil {
		return nil, err
	}
	return &Group{cfg: cfg, mem: mem, every: cfg.Every, wake: make(chan struct{}, 1),
		rd: &reader.Reader{Spends: cfg.Spends, Headers: cfg.Headers, Memory: mem, Now: cfg.Now}}, nil
}

// Set says which group to read and for how long a proven state of it may
// be used while it cannot be read again (the network record's period). A
// state proven of another group is dropped at once.
func (g *Group) Set(n Name, maxAge time.Duration) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.name, g.maxAge = n, maxAge
	if g.last != nil && g.last.name != n {
		g.last = nil
	}
	// The period is the owner's and may change while the gateway runs. A
	// period the configured interval does not fit is not a reason to stop
	// reading: the group is read as often as the period needs.
	every := g.cfg.Every
	if Fits(every, g.cfg.Timeout, maxAge) != nil {
		every = safeEvery(g.cfg.Timeout, maxAge)
		if every != g.every {
			g.cfg.Logf("members: THE NETWORK'S PERIOD %s IS TOO SHORT FOR READING THE GROUP EVERY %s (a read may take %s): it is read every %s instead. Set \"members.every\" to fit the period", maxAge, g.cfg.Every, 2*g.cfg.Timeout, every)
		}
	}
	if every != g.every {
		g.every = every
		select {
		case g.wake <- struct{}{}:
		default:
		}
	}
}

// interval is how often Run reads now.
func (g *Group) interval() time.Duration {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.every
}

// current is the proven state in use at now, or nil: none was proven, it
// is of another group, or it was proven longer ago than the bound.
func (g *Group) current(now time.Time) *proven {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.last == nil || g.last.name != g.name || now.Sub(g.last.at) > g.maxAge {
		return nil
	}
	return g.last
}

// Holds reports whether key is in the group's current epoch, by the last
// state proven. It never waits for a host. It answers no when no state is
// in use.
func (g *Group) Holds(key [33]byte, now time.Time) bool {
	return g.View(now)(key)
}

// View is the group's current epoch at now, by the last state proven: one
// reading that answers for any number of keys, and that a later read of
// the group does not change. It never waits for a host. It answers no for
// every key when no state is in use.
func (g *Group) View(now time.Time) func(key [33]byte) bool {
	p := g.current(now)
	if p == nil {
		return func([33]byte) bool { return false }
	}
	return func(key [33]byte) bool { return p.state.Holds(key[:]) }
}

// asked is one host for one read. Its answer to the first question (the
// organization's chain) was asked for ahead, beside every other host's,
// under a time limit of its own. A host that did not answer it is asked
// nothing more in this read.
type asked struct {
	h      reader.Host
	hall   string
	origin [borgrec.OriginLen]byte
	chain  []*transaction.Transaction
	err    error
}

func (a *asked) Chain(ctx context.Context, hall string, origin [borgrec.OriginLen]byte) ([]*transaction.Transaction, error) {
	if a.err != nil {
		return nil, a.err
	}
	if hall != a.hall || origin != a.origin {
		return a.h.Chain(ctx, hall, origin)
	}
	return a.chain, nil
}

func (a *asked) Transactions(ctx context.Context, txids [][32]byte) ([]*transaction.Transaction, error) {
	if a.err != nil {
		return nil, a.err
	}
	return a.h.Transactions(ctx, txids)
}

func (a *asked) Carrier(ctx context.Context, hall string, origin [borgrec.OriginLen]byte, c [32]byte) (*transaction.Transaction, error) {
	if a.err != nil {
		return nil, a.err
	}
	return a.h.Carrier(ctx, hall, origin, c)
}

// ask asks every host at once for the organization's chain, each under
// its own time limit, so a host that stalls costs its own answer and no
// other host's.
func (g *Group) ask(ctx context.Context, n Name) []reader.Host {
	hosts := g.cfg.Hosts(n.Hall)
	if len(hosts) > MaxHosts {
		hosts = hosts[:MaxHosts]
	}
	out := make([]reader.Host, len(hosts))
	var wg sync.WaitGroup
	for i, h := range hosts {
		a := &asked{h: h, hall: n.Hall, origin: n.Origin}
		out[i] = a
		wg.Add(1)
		go func() {
			defer wg.Done()
			hctx, cancel := context.WithTimeout(ctx, g.cfg.Timeout)
			defer cancel()
			if a.chain, a.err = h.Chain(hctx, n.Hall, n.Origin); a.err != nil {
				g.hostErrs.Add(1)
				if ctx.Err() == nil {
					g.cfg.Logf("members: host %d did not answer: %v", i+1, a.err)
				}
			}
		}()
	}
	wg.Wait()
	return out
}

// read is one read of the group named.
func (g *Group) read(ctx context.Context, n Name) (*borgrec.GroupState, error) {
	g.rd.Hosts = g.ask(ctx, n)
	rctx, cancel := context.WithTimeout(ctx, g.cfg.Timeout)
	defer cancel()
	org, err := g.rd.Read(rctx, n.Hall, n.Origin)
	if err != nil {
		return nil, err
	}
	return org.Group(rctx, n.ID)
}

// Poll reads the group once. A state that is proven replaces the one in
// use. A read that fails changes nothing: the state in use ages, and past
// the bound nobody is in the group. An answer older than one this gateway
// has seen is a failed read, counted on its own.
func (g *Group) Poll(ctx context.Context) error {
	g.poll.Lock()
	defer g.poll.Unlock()
	g.mu.Lock()
	n := g.name
	g.mu.Unlock()
	if n.Hall == "" {
		return nil
	}
	at := g.cfg.Now()
	st, err := g.read(ctx, n)
	g.reads.Add(1)
	g.mu.Lock()
	defer g.mu.Unlock()
	if err != nil {
		switch {
		case errors.Is(err, reader.ErrBehind):
			g.behind.Add(1)
		case errors.Is(err, reader.ErrRollback):
			g.rollback.Add(1)
		default:
			g.errs.Add(1)
		}
		if !g.failed && ctx.Err() == nil {
			g.cfg.Logf("members: THE GROUP COULD NOT BE READ: %v. The last state proven is used for at most %s from when it was proven; after that no key is a member", err, g.maxAge)
		}
		g.failed = true
		return err
	}
	if g.name != n {
		return nil // another group was named while this one was read
	}
	was := g.last
	g.last = &proven{name: n, state: st, at: at}
	if g.failed || was == nil || was.state.Tip.Seq != st.Tip.Seq || was.state.Tip.Epoch != st.Tip.Epoch {
		g.cfg.Logf("members: the group is proven: epoch %d, record %d, %d keys", st.Tip.Epoch, st.Tip.Seq, len(st.Members))
	}
	g.failed = false
	return nil
}

// Run reads the group every Every, or as often as the period in force
// needs (Set), until ctx ends.
func (g *Group) Run(ctx context.Context) {
	for {
		t := time.NewTimer(g.interval())
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-g.wake:
			// The interval changed: read now, and wait by the new one.
			t.Stop()
			_ = g.Poll(ctx)
		case <-t.C:
			_ = g.Poll(ctx)
		}
	}
}

// Gauges are the names in Snapshot that are levels, not counts.
var Gauges = []string{"members_epoch", "members_record", "members_keys", "members_proven_at", "members_in_use"}

// Snapshot is every counter and gauge of the group by name. The gauges
// describe the state in use and are zero when none is.
func (g *Group) Snapshot() map[string]uint64 {
	out := map[string]uint64{
		"members_reads": g.reads.Load(), "members_read_errors": g.errs.Load(), "members_read_behind": g.behind.Load(),
		"members_read_rollback": g.rollback.Load(), "members_host_errors": g.hostErrs.Load(),
		"members_epoch": 0, "members_record": 0, "members_keys": 0, "members_proven_at": 0, "members_in_use": 0,
	}
	if p := g.current(g.cfg.Now()); p != nil {
		out["members_epoch"], out["members_record"] = p.state.Tip.Epoch, p.state.Tip.Seq
		out["members_keys"], out["members_in_use"] = uint64(len(p.state.Members)), 1
		out["members_proven_at"] = uint64(max(p.at.Unix(), 0)) //nolint:gosec // not negative
	}
	return out
}
