package verify

import (
	"container/list"
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
)

// Default park bounds.
//
// DefaultParkMaxAge is sized from the R1.1 devnet repair tail
// (docs/measurements.md section 11). A tree-carrying batch of a 256-output
// tree is its batch plus about 13.6 KB (the tree and its BUMP), so even a
// 1-packet one is about 15 KB, the size of the 8 to 16-packet rows. At
// 0.1 % injected loss the slowest batch of any size arrived about 0.5 s
// late (one NACK round); at 1 % the 8-packet rows (about 10 KB) had a max
// of 0.50 s same region and 0.57 s cross region, and only the larger rows
// reached 2 to 4 s. Two seconds covers the whole 0.1 % tail and the 1 %
// tail at the tree-carrying batch's size with margin, while holding parked
// bytes for at most that long; a tree still later than that is a job for a
// tree fetch (TreeSource), not a longer wait. Lateness stays the router's
// own decision: repair is never disabled or shortened for it.
const (
	DefaultParkMaxAge            = 2 * time.Second
	DefaultMaxParked             = 4096
	DefaultMaxParkedBytes        = 32 << 20
	DefaultMaxParkedPerPublisher = 1024
	// DefaultMaxParkedPerTree is one publisher's lab tree: 256 outputs, so
	// at most 255 txid-only batches can wait behind its first.
	DefaultMaxParkedPerTree = 256
)

// ParkOptions bound a Park. A non-positive field takes its default; the
// per-publisher and per-tree bounds are never above MaxEntries.
type ParkOptions struct {
	// MaxAge is how long an entry may wait for its tree before it is
	// refused as ReasonTreeUnknown.
	MaxAge time.Duration
	// MaxEntries bounds the entries parked at once.
	MaxEntries int
	// MaxBytes bounds the bytes the entries hold (the caller's size of
	// each). An entry larger than MaxBytes alone is never parked.
	MaxBytes int64
	// MaxPerPublisher bounds the entries of one claimed publisher. The
	// claim is unverified while an entry waits, so this bounds what one
	// claim can occupy; it authenticates nothing.
	MaxPerPublisher int
	// MaxPerTree bounds the entries waiting for one tree.
	MaxPerTree int
}

func (o ParkOptions) withDefaults() ParkOptions {
	if o.MaxAge <= 0 {
		o.MaxAge = DefaultParkMaxAge
	}
	if o.MaxEntries <= 0 {
		o.MaxEntries = DefaultMaxParked
	}
	if o.MaxBytes <= 0 {
		o.MaxBytes = DefaultMaxParkedBytes
	}
	if o.MaxPerPublisher <= 0 {
		o.MaxPerPublisher = DefaultMaxParkedPerPublisher
	}
	if o.MaxPerTree <= 0 {
		o.MaxPerTree = DefaultMaxParkedPerTree
	}
	o.MaxPerPublisher = min(o.MaxPerPublisher, o.MaxEntries)
	o.MaxPerTree = min(o.MaxPerTree, o.MaxEntries)
	return o
}

// ParkStats is a snapshot of a Park's counters and gauges.
type ParkStats struct {
	// Parked counts entries accepted into the park.
	Parked uint64
	// ReleasedVerified and ReleasedRefused count released entries by the
	// outcome of their verification (counted by the caller, which verifies).
	ReleasedVerified uint64
	ReleasedRefused  uint64
	// Expired counts entries refused as ReasonTreeUnknown at MaxAge.
	Expired uint64
	// Full counts entries refused as ReasonParkFull: evicted by a bound, or
	// larger than the byte bound alone.
	Full uint64
	// Len and Bytes are what the park holds now.
	Len   int
	Bytes int64
}

type parkEntry[T any] struct {
	v      T
	tree   chainhash.Hash
	pub    [33]byte
	size   int64
	at     time.Time
	el     *list.Element
	treeEl *list.Element
	pubEl  *list.Element
}

// Park holds values that wait for a funding tree: a txid-only carrier whose
// tree is not known yet. It is bounded by entries, bytes, entries per
// claimed publisher and entries per tree, and by age. A bound that would be
// passed evicts the oldest entry in its scope (that tree's, that
// publisher's, or the whole park's); an evicted entry and an entry larger
// than the whole byte bound are dropped with ReasonParkFull, and an entry
// that reaches MaxAge is dropped with ReasonTreeUnknown, exactly the refusal
// it would have had without the park. Release hands every entry of one tree
// to the caller, oldest first.
//
// The park holds values only: it never touches a tree cache, so nothing
// parked can evict a held or pending tree. Drops are made outside the lock,
// in the goroutine that caused them (Put for evictions, a timer for
// expiries). It is safe for concurrent use.
type Park[T any] struct {
	o    ParkOptions
	drop func(T, Reason)

	mu     sync.Mutex
	all    *list.List
	byTree map[chainhash.Hash]*list.List
	byPub  map[[33]byte]*list.List
	bytes  int64
	timer  *time.Timer
	// busy counts entries parked plus entries taken whose handling has not
	// finished; idle is closed while busy is zero.
	busy int
	idle chan struct{}

	parked, relOK, relBad, expired, full atomic.Uint64
	// entries mirrors all.Len(), so Waiting on an empty park (the steady
	// state, asked once per verified batch) takes no lock.
	entries atomic.Int64
}

// NewPark returns a park under o. drop is called once for every entry the
// park itself gives up (expiry or eviction), with the reason.
func NewPark[T any](o ParkOptions, drop func(v T, why Reason)) *Park[T] {
	idle := make(chan struct{})
	close(idle)
	return &Park[T]{
		o:      o.withDefaults(),
		drop:   drop,
		all:    list.New(),
		byTree: make(map[chainhash.Hash]*list.List),
		byPub:  make(map[[33]byte]*list.List),
		idle:   idle,
	}
}

// Options returns the bounds as the park applies them.
func (p *Park[T]) Options() ParkOptions { return p.o }

// Put parks v, waiting for tree, claimed by pub, holding size bytes. It
// evicts the oldest entry of the tree, then of the publisher, then of the
// park, until every bound holds with v in. It returns ok false, and drops
// nothing, when v alone is larger than the byte bound; the caller refuses v
// with ReasonParkFull (counted here). first reports that v is the only
// entry waiting for tree, so a caller starts at most one fetch per wait.
func (p *Park[T]) Put(tree chainhash.Hash, pub [33]byte, size int64, v T) (ok, first bool) {
	size = max(size, 0)
	if size > p.o.MaxBytes {
		p.full.Add(1)
		return false, false
	}
	now := time.Now()
	var evicted []T
	p.mu.Lock()
	if tl := p.byTree[tree]; tl != nil {
		for tl.Len() >= p.o.MaxPerTree {
			evicted = append(evicted, p.removeLocked(tl.Front().Value.(*parkEntry[T])))
		}
	}
	if pl := p.byPub[pub]; pl != nil {
		for pl.Len() >= p.o.MaxPerPublisher {
			evicted = append(evicted, p.removeLocked(pl.Front().Value.(*parkEntry[T])))
		}
	}
	for p.all.Len() > 0 && (p.all.Len() >= p.o.MaxEntries || p.bytes+size > p.o.MaxBytes) {
		evicted = append(evicted, p.removeLocked(p.all.Front().Value.(*parkEntry[T])))
	}
	e := &parkEntry[T]{v: v, tree: tree, pub: pub, size: size, at: now}
	e.el = p.all.PushBack(e)
	tl := p.byTree[tree]
	if tl == nil {
		tl = list.New()
		p.byTree[tree] = tl
	}
	e.treeEl = tl.PushBack(e)
	first = tl.Len() == 1
	pl := p.byPub[pub]
	if pl == nil {
		pl = list.New()
		p.byPub[pub] = pl
	}
	e.pubEl = pl.PushBack(e)
	p.bytes += size
	p.entries.Add(1)
	// Evicted entries stay busy until dropped.
	p.addBusyLocked(1)
	if p.all.Len() == 1 {
		p.scheduleLocked(now)
	}
	p.mu.Unlock()
	p.parked.Add(1)
	p.dropAll(evicted, ReasonParkFull)
	return true, first
}

// removeLocked unlinks e and returns its value. It does not change busy:
// the entry stays busy until whoever took it has handled it (finish).
func (p *Park[T]) removeLocked(e *parkEntry[T]) T {
	p.all.Remove(e.el)
	if tl := p.byTree[e.tree]; tl != nil {
		tl.Remove(e.treeEl)
		if tl.Len() == 0 {
			delete(p.byTree, e.tree)
		}
	}
	if pl := p.byPub[e.pub]; pl != nil {
		pl.Remove(e.pubEl)
		if pl.Len() == 0 {
			delete(p.byPub, e.pub)
		}
	}
	p.bytes -= e.size
	p.entries.Add(-1)
	return e.v
}

func (p *Park[T]) addBusyLocked(n int) {
	was := p.busy
	p.busy += n
	switch {
	case was == 0 && p.busy > 0:
		p.idle = make(chan struct{})
	case was > 0 && p.busy == 0:
		close(p.idle)
	}
}

func (p *Park[T]) finish(n int) {
	if n == 0 {
		return
	}
	p.mu.Lock()
	p.addBusyLocked(-n)
	p.mu.Unlock()
}

// dropAll drops vs with why and marks them finished. The caller has kept
// them busy since they were unlinked.
func (p *Park[T]) dropAll(vs []T, why Reason) {
	if len(vs) == 0 {
		return
	}
	defer p.finish(len(vs))
	for _, v := range vs {
		if why == ReasonParkFull {
			p.full.Add(1)
		} else {
			p.expired.Add(1)
		}
		p.drop(v, why)
	}
}

// scheduleLocked arms the timer for the oldest entry's expiry.
func (p *Park[T]) scheduleLocked(now time.Time) {
	front := p.all.Front()
	if front == nil {
		return
	}
	d := max(front.Value.(*parkEntry[T]).at.Add(p.o.MaxAge).Sub(now), 0)
	if p.timer == nil {
		p.timer = time.AfterFunc(d, p.sweep)
		return
	}
	p.timer.Reset(d)
}

// sweep drops every entry that has reached MaxAge and re-arms the timer.
func (p *Park[T]) sweep() { p.expire(time.Now()) }

func (p *Park[T]) expire(now time.Time) {
	var out []T
	p.mu.Lock()
	for f := p.all.Front(); f != nil; f = p.all.Front() {
		e := f.Value.(*parkEntry[T])
		if now.Sub(e.at) < p.o.MaxAge {
			break
		}
		out = append(out, p.removeLocked(e))
	}
	p.scheduleLocked(now)
	p.mu.Unlock()
	p.dropAll(out, ReasonTreeUnknown)
}

// ExpireAll drops every entry now as ReasonTreeUnknown (a shutdown).
func (p *Park[T]) ExpireAll() {
	p.mu.Lock()
	var out []T
	for f := p.all.Front(); f != nil; f = p.all.Front() {
		out = append(out, p.removeLocked(f.Value.(*parkEntry[T])))
	}
	p.mu.Unlock()
	p.dropAll(out, ReasonTreeUnknown)
}

// Release removes every entry waiting for tree and calls fn on each, oldest
// first, in the caller's goroutine. It returns how many it released. The
// caller counts each outcome with Released.
func (p *Park[T]) Release(tree chainhash.Hash, fn func(T)) int {
	p.mu.Lock()
	tl := p.byTree[tree]
	if tl == nil {
		p.mu.Unlock()
		return 0
	}
	out := make([]T, 0, tl.Len())
	for f := tl.Front(); f != nil; f = tl.Front() {
		out = append(out, p.removeLocked(f.Value.(*parkEntry[T])))
	}
	p.mu.Unlock()
	defer p.finish(len(out))
	for _, v := range out {
		fn(v)
	}
	return len(out)
}

// Released counts one released entry's outcome.
func (p *Park[T]) Released(verified bool) {
	if verified {
		p.relOK.Add(1)
	} else {
		p.relBad.Add(1)
	}
}

// Waiting reports whether any entry waits for tree.
func (p *Park[T]) Waiting(tree chainhash.Hash) bool {
	if p.entries.Load() == 0 {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.byTree[tree] != nil
}

// Claims returns the distinct publishers claimed by the entries waiting for
// tree, oldest first (at most MaxPerTree).
func (p *Park[T]) Claims(tree chainhash.Hash) [][33]byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	tl := p.byTree[tree]
	if tl == nil {
		return nil
	}
	var out [][33]byte
	seen := make(map[[33]byte]struct{}, 1)
	for f := tl.Front(); f != nil; f = f.Next() {
		pub := f.Value.(*parkEntry[T]).pub
		if _, ok := seen[pub]; !ok {
			seen[pub] = struct{}{}
			out = append(out, pub)
		}
	}
	return out
}

// Wait blocks until nothing is parked and every release, expiry and
// eviction has been handled, or ctx ends.
func (p *Park[T]) Wait(ctx context.Context) error {
	p.mu.Lock()
	ch := p.idle
	p.mu.Unlock()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stats returns the counters and gauges.
func (p *Park[T]) Stats() ParkStats {
	p.mu.Lock()
	n, b := p.all.Len(), p.bytes
	p.mu.Unlock()
	return ParkStats{
		Parked:           p.parked.Load(),
		ReleasedVerified: p.relOK.Load(),
		ReleasedRefused:  p.relBad.Load(),
		Expired:          p.expired.Load(),
		Full:             p.full.Load(),
		Len:              n,
		Bytes:            b,
	}
}
