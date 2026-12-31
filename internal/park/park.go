// Package park holds batches that wait for the sheet they spend from. The
// sheet is named by its txid, called the tree in the bounds' names.
package park

import (
	"container/list"
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
)

// Reason is why the park gave an entry up.
type Reason uint8

// Reasons.
const (
	// Expired: the entry waited MaxAge and its sheet did not arrive.
	Expired Reason = iota + 1
	// Full: the entry was evicted by a bound.
	Full
)

// Default park bounds.
//
// DefaultMaxAge is sized from the repair tail measured on a test fabric
// (docs/measurements.md section 11): at 0.1 % injected loss the slowest
// batch of any size arrived about 0.5 s late (one NACK round), and the
// parked wait measured since sat well inside two seconds. A sheet later
// than that is left to a sheet fetch or to a publisher carrying the sheet
// more often (bgw-pub -tree-every), not to a longer wait. Lateness stays
// the router's own decision: repair is never disabled or shortened for it.
const (
	DefaultMaxAge          = 2 * time.Second
	DefaultMaxEntries      = 4096
	DefaultMaxBytes        = 32 << 20
	DefaultMaxPerPublisher = 1024
	// DefaultMaxPerTree bounds the batches waiting for one sheet.
	DefaultMaxPerTree = 256
	// DefaultUnknownShareDiv sets the unknown share's default: a quarter of
	// the entries and of the bytes.
	DefaultUnknownShareDiv = 4
)

// Options bound a Park. A non-positive field takes its default; the
// per-publisher, per-tree and unknown bounds are never above the whole
// park's.
type Options struct {
	// MaxAge is how long an entry may wait for its tree before it is
	// refused as Expired.
	MaxAge time.Duration
	// MaxEntries bounds the entries parked at once.
	MaxEntries int
	// MaxBytes bounds the bytes the entries hold (the caller's size of
	// each). An entry larger than MaxBytes alone is never parked.
	MaxBytes int64
	// MaxPerPublisher bounds the entries of one publisher. The park
	// authenticates nothing: the caller proves a claim before it parks under
	// it.
	MaxPerPublisher int
	// MaxPerTree bounds the entries waiting for one tree.
	MaxPerTree int
	// MaxUnknownEntries and MaxUnknownBytes bound the share of the park
	// that entries of unknown claims may hold (a claim the caller cannot
	// tie to a batch that passed or the allow list). Zero
	// means a quarter of MaxEntries and of MaxBytes.
	MaxUnknownEntries int
	MaxUnknownBytes   int64
}

func (o Options) withDefaults() Options {
	if o.MaxAge <= 0 {
		o.MaxAge = DefaultMaxAge
	}
	if o.MaxEntries <= 0 {
		o.MaxEntries = DefaultMaxEntries
	}
	if o.MaxBytes <= 0 {
		o.MaxBytes = DefaultMaxBytes
	}
	if o.MaxPerPublisher <= 0 {
		o.MaxPerPublisher = DefaultMaxPerPublisher
	}
	if o.MaxPerTree <= 0 {
		o.MaxPerTree = DefaultMaxPerTree
	}
	if o.MaxUnknownEntries <= 0 {
		o.MaxUnknownEntries = max(o.MaxEntries/DefaultUnknownShareDiv, 1)
	}
	if o.MaxUnknownBytes <= 0 {
		o.MaxUnknownBytes = max(o.MaxBytes/DefaultUnknownShareDiv, 1)
	}
	o.MaxPerPublisher = min(o.MaxPerPublisher, o.MaxEntries)
	o.MaxPerTree = min(o.MaxPerTree, o.MaxEntries)
	o.MaxUnknownEntries = min(o.MaxUnknownEntries, o.MaxEntries)
	o.MaxUnknownBytes = min(o.MaxUnknownBytes, o.MaxBytes)
	return o
}

// Stats is a snapshot of a Park's counters and gauges. Every entry
// accepted is, at any moment, exactly one of released, expired, evicted or
// still held: Parked = ReleasedVerified + ReleasedRefused + Expired + Full
// + Len once every drop has been handled. Refused entries were never
// parked.
type Stats struct {
	// Parked counts entries accepted into the park.
	Parked uint64
	// ReleasedVerified and ReleasedRefused count released entries by the
	// outcome of their verification (counted by the caller, which verifies).
	ReleasedVerified uint64
	ReleasedRefused  uint64
	// Expired counts entries refused as Expired at MaxAge.
	Expired uint64
	// Full counts parked entries evicted by a bound (Full).
	Full uint64
	// Refused counts entries not parked at all (the caller refuses them as
	// Full): larger than the byte bound alone, or an unknown
	// claim's entry with no room left in its share.
	Refused uint64
	// Len and Bytes are what the park holds now; Unknown is how many of
	// those entries are unknown claims'.
	Len     int
	Bytes   int64
	Unknown int
}

type parkEntry[T any] struct {
	v      T
	id     chainhash.Hash
	tree   chainhash.Hash
	pub    [33]byte
	known  bool
	size   int64
	at     time.Time
	seq    uint64
	el     *list.Element
	treeEl *list.Element
	pubEl  *list.Element
	unkEl  *list.Element
}

// parkTree is what the park knows about one tree while entries wait for it.
type parkTree struct {
	l *list.List
	// unknown counts the entries of unknown claims in l.
	unknown int
	// attempts counts the fetches of the tree started while entries have
	// waited for it, and lastAttempt is when the latest started
	// (FetchAttempt). They go with the entries.
	attempts    int
	lastAttempt time.Time
}

// Park holds values that wait for a funding tree: a txid-only carrier whose
// tree is not known yet. It is bounded by entries, bytes, entries per
// claimed publisher and entries per tree, and by age.
//
// A claim is known or unknown, as the caller says when it parks: known
// when the caller can tie it to something verified (a tree it holds, its
// allow list), unknown otherwise. Entries of unknown
// claims share a bounded part of the park (MaxUnknownEntries and
// MaxUnknownBytes) and can only evict each other: a flood of forged records
// under random claims churns that share and never evicts a known claim's
// entry. A known claim's entry evicts an unknown claim's first, and
// otherwise the oldest entry of the claim that holds the most, so a forger
// using a real publisher's claim is held to that claim's quota. Within one
// tree an unknown claim's entry likewise evicts only unknown claims', and a
// known one's evicts those first; the entry that goes is the oldest of the
// publisher with the most entries there, so no publisher pushes out another
// that takes less of the tree.
//
// An evicted entry is dropped with Full; an entry that cannot be
// parked (larger than the byte bound alone, or an unknown claim's entry
// that would have to evict a known one) is refused to the caller, who
// refuses it as Full; an entry that reaches MaxAge is dropped
// with Expired, exactly the refusal it would have had without the
// park.
//
// Release hands a tree's entries to the caller oldest first, and keeps
// handing over entries parked for that tree while it runs, so one goroutine
// at a time handles one tree's entries, in the order they were parked.
// While entries wait for a tree or a release of it runs (Queued), a caller
// that wants arrival order parks a new arrival for that tree rather than
// handling it directly.
//
// The park holds values only: it never touches a tree cache, so nothing
// parked can evict a held or pending tree. Drops are made outside the lock,
// in the goroutine that caused them (Put for evictions, a timer for
// expiries). It is safe for concurrent use.
type Park[T any] struct {
	o    Options
	drop func(T, Reason)

	mu        sync.Mutex
	all       *list.List
	unknown   *list.List
	unkBytes  int64
	byTree    map[chainhash.Hash]*parkTree
	ids       map[chainhash.Hash]struct{}
	byPub     map[[33]byte]*list.List
	releasing map[chainhash.Hash]struct{}
	bytes     int64
	seq       uint64
	timer     *time.Timer
	// busy counts entries parked plus entries taken whose handling has not
	// finished; idle is closed while busy is zero.
	busy int
	idle chan struct{}

	parked, relOK, relBad, expired, full, refused atomic.Uint64
	// entries mirrors all.Len() and nrel len(releasing), so Waiting and
	// Queued on an idle park (the steady state, asked once per verified
	// batch) take no lock.
	entries atomic.Int64
	nrel    atomic.Int64
}

// New returns a park under o. drop is called once for every entry the
// park itself gives up (expiry or eviction), with the reason.
func New[T any](o Options, drop func(v T, why Reason)) *Park[T] {
	idle := make(chan struct{})
	close(idle)
	return &Park[T]{
		o:         o.withDefaults(),
		drop:      drop,
		all:       list.New(),
		unknown:   list.New(),
		byTree:    make(map[chainhash.Hash]*parkTree),
		ids:       make(map[chainhash.Hash]struct{}),
		byPub:     make(map[[33]byte]*list.List),
		releasing: make(map[chainhash.Hash]struct{}),
		idle:      idle,
	}
}

// Options returns the bounds as the park applies them.
func (p *Park[T]) Options() Options { return p.o }

// Verdict is Put's answer.
type Verdict uint8

// Verdicts.
const (
	// Parked: the entry waits.
	Parked Verdict = iota
	// NoRoom: the entry cannot be parked; the caller refuses it as Full.
	NoRoom
	// Waits: an entry of the same id is parked already.
	Waits
)

// Put parks v, waiting for tree, claimed by pub, holding size bytes; known
// says whether the claim is known (see Park). id names what v is: an id is
// parked once at a time, so showing one thing many times takes one place. It
// evicts, within the bounds' scopes and the shares' rules, until every bound
// holds with v in. It evicts nothing when v is not parked: NoRoom when it is
// larger than the byte bound, or an unknown claim's entry that would have to
// evict a known claim's (counted here as Refused), and Waits.
func (p *Park[T]) Put(id, tree chainhash.Hash, pub [33]byte, known bool, size int64, v T) Verdict {
	size = max(size, 0)
	now := time.Now()
	var evicted []T
	p.mu.Lock()
	if _, ok := p.ids[id]; ok {
		p.mu.Unlock()
		return Waits
	}
	if !p.fitsLocked(tree, known, size) {
		p.mu.Unlock()
		p.refused.Add(1)
		return NoRoom
	}
	// The tree's bound: the publisher that takes most of it gives way, among
	// unknown claims first (for an unknown one's entry fitsLocked checked that
	// there is one).
	if pt := p.byTree[tree]; pt != nil {
		for pt.l.Len() >= p.o.MaxPerTree {
			evicted = append(evicted, p.removeLocked(p.victimInTreeLocked(pt, pub)))
		}
	}
	// The claim's own bound: its own oldest.
	if pl := p.byPub[pub]; pl != nil {
		for pl.Len() >= p.o.MaxPerPublisher {
			evicted = append(evicted, p.removeLocked(pl.Front().Value.(*parkEntry[T])))
		}
	}
	// The unknown share: unknown claims evict each other.
	if !known {
		for p.unknown.Len() > 0 && (p.unknown.Len() >= p.o.MaxUnknownEntries || p.unkBytes+size > p.o.MaxUnknownBytes) {
			evicted = append(evicted, p.removeLocked(p.unknown.Front().Value.(*parkEntry[T])))
		}
	}
	// The whole park: an unknown claim's entry first, else (only for a
	// known newcomer) the oldest of the claim holding the most.
	for p.all.Len() > 0 && (p.all.Len() >= p.o.MaxEntries || p.bytes+size > p.o.MaxBytes) {
		if f := p.unknown.Front(); f != nil {
			evicted = append(evicted, p.removeLocked(f.Value.(*parkEntry[T])))
			continue
		}
		evicted = append(evicted, p.removeLocked(p.largestClaimLocked().Front().Value.(*parkEntry[T])))
	}
	p.seq++
	p.ids[id] = struct{}{}
	e := &parkEntry[T]{v: v, id: id, tree: tree, pub: pub, known: known, size: size, at: now, seq: p.seq}
	e.el = p.all.PushBack(e)
	pt := p.byTree[tree]
	if pt == nil {
		pt = &parkTree{l: list.New()}
		p.byTree[tree] = pt
	}
	e.treeEl = pt.l.PushBack(e)
	pl := p.byPub[pub]
	if pl == nil {
		pl = list.New()
		p.byPub[pub] = pl
	}
	e.pubEl = pl.PushBack(e)
	if !known {
		e.unkEl = p.unknown.PushBack(e)
		p.unkBytes += size
		pt.unknown++
	}
	p.bytes += size
	p.entries.Add(1)
	// Evicted entries stay busy until dropped.
	p.addBusyLocked(1)
	if p.all.Len() == 1 {
		p.scheduleLocked(now)
	}
	p.mu.Unlock()
	p.parked.Add(1)
	p.dropAll(evicted, Full)
	return Parked
}

// fitsLocked reports whether an entry can be parked at all: it fits the
// byte bound, and an unknown claim's entry never has to evict a known
// claim's.
func (p *Park[T]) fitsLocked(tree chainhash.Hash, known bool, size int64) bool {
	if size > p.o.MaxBytes {
		return false
	}
	if known {
		return true
	}
	if size > p.o.MaxUnknownBytes {
		return false
	}
	if pt := p.byTree[tree]; pt != nil && pt.l.Len() >= p.o.MaxPerTree && pt.unknown == 0 {
		return false
	}
	knownLen, knownBytes := p.all.Len()-p.unknown.Len(), p.bytes-p.unkBytes
	return knownLen < p.o.MaxEntries && knownBytes+size <= p.o.MaxBytes
}

// victimInTreeLocked is the entry of pt that gives way to one more of
// pub's: the oldest of the publisher with the most entries there, the
// newcomer counted; on a tie, of the one whose oldest entry is older. While
// unknown claims' entries wait there, only those are looked at: a key costs
// nothing to make, so any number of them never evicts a known claim's. At
// most MaxPerTree entries are walked.
func (p *Park[T]) victimInTreeLocked(pt *parkTree, pub [33]byte) *parkEntry[T] {
	counts := map[[33]byte]int{pub: 1}
	look := func(e *parkEntry[T]) bool { return pt.unknown == 0 || !e.known }
	for f := pt.l.Front(); f != nil; f = f.Next() {
		if e := f.Value.(*parkEntry[T]); look(e) {
			counts[e.pub]++
		}
	}
	var out *parkEntry[T]
	for f := pt.l.Front(); f != nil; f = f.Next() {
		if e := f.Value.(*parkEntry[T]); look(e) && (out == nil || counts[e.pub] > counts[out.pub]) {
			out = e
		}
	}
	return out
}

// largestClaimLocked is the entries of the claim holding the most; on a
// tie, the one whose oldest entry is oldest. It walks the claims, at most
// MaxEntries of them, and is reached only when known claims fill the whole
// park.
func (p *Park[T]) largestClaimLocked() *list.List {
	var best *list.List
	for _, pl := range p.byPub {
		if best == nil || pl.Len() > best.Len() ||
			(pl.Len() == best.Len() && pl.Front().Value.(*parkEntry[T]).seq < best.Front().Value.(*parkEntry[T]).seq) {
			best = pl
		}
	}
	return best
}

// removeLocked unlinks e and returns its value. It does not change busy:
// the entry stays busy until whoever took it has handled it (finish).
func (p *Park[T]) removeLocked(e *parkEntry[T]) T {
	p.all.Remove(e.el)
	delete(p.ids, e.id)
	if pt := p.byTree[e.tree]; pt != nil {
		pt.l.Remove(e.treeEl)
		if !e.known {
			pt.unknown--
		}
		if pt.l.Len() == 0 {
			delete(p.byTree, e.tree)
		}
	}
	if pl := p.byPub[e.pub]; pl != nil {
		pl.Remove(e.pubEl)
		if pl.Len() == 0 {
			delete(p.byPub, e.pub)
		}
	}
	if !e.known {
		p.unknown.Remove(e.unkEl)
		p.unkBytes -= e.size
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
		if why == Full {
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
	p.dropAll(out, Expired)
}

// ExpireAll drops every entry now as Expired (a shutdown).
func (p *Park[T]) ExpireAll() {
	p.mu.Lock()
	var out []T
	for f := p.all.Front(); f != nil; f = p.all.Front() {
		out = append(out, p.removeLocked(f.Value.(*parkEntry[T])))
	}
	p.mu.Unlock()
	p.dropAll(out, Expired)
}

// Release hands every entry waiting for tree to fn, oldest first, in the
// caller's goroutine, and goes on handing over entries parked for tree
// while it runs, until none is left. If another Release of tree is running
// it returns 0 at once: that one takes what is parked. It returns how many
// it handed over. The caller counts each outcome with Released.
func (p *Park[T]) Release(tree chainhash.Hash, fn func(T)) int {
	p.mu.Lock()
	if _, busy := p.releasing[tree]; busy || p.byTree[tree] == nil {
		p.mu.Unlock()
		return 0
	}
	p.releasing[tree] = struct{}{}
	p.nrel.Add(1)
	marked := true
	defer func() {
		// Only a panic in fn leaves the mark (and the lock released).
		if marked {
			p.mu.Lock()
			p.unmarkLocked(tree)
			p.mu.Unlock()
		}
	}()
	n := 0
	for {
		pt := p.byTree[tree]
		if pt == nil {
			// The mark is cleared under the same lock hold that saw the
			// tree empty, so an entry parked after this is released by its
			// own parker's Release, never stranded.
			p.unmarkLocked(tree)
			marked = false
			p.mu.Unlock()
			return n
		}
		out := make([]T, 0, pt.l.Len())
		for f := pt.l.Front(); f != nil; f = pt.l.Front() {
			out = append(out, p.removeLocked(f.Value.(*parkEntry[T])))
		}
		p.mu.Unlock()
		n += len(out)
		p.handOver(out, fn)
		p.mu.Lock()
	}
}

func (p *Park[T]) unmarkLocked(tree chainhash.Hash) {
	delete(p.releasing, tree)
	p.nrel.Add(-1)
}

// handOver calls fn on each of vs, marking them finished even if fn panics.
func (p *Park[T]) handOver(vs []T, fn func(T)) {
	defer p.finish(len(vs))
	for _, v := range vs {
		fn(v)
	}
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

// Queued reports whether entries wait for tree or a Release of it is
// running: a new arrival for tree then parks behind them to keep arrival
// order.
func (p *Park[T]) Queued(tree chainhash.Hash) bool {
	if p.entries.Load() == 0 && p.nrel.Load() == 0 {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.releasing[tree]; ok {
		return true
	}
	return p.byTree[tree] != nil
}

// FetchVerdict is FetchAttempt's answer.
type FetchVerdict uint8

// Fetch verdicts.
const (
	// FetchStart: the attempt is recorded; start the fetch now.
	FetchStart FetchVerdict = iota
	// FetchIdle: no entry waits for the tree.
	FetchIdle
	// FetchSpent: the tree's attempts are spent.
	FetchSpent
	// FetchNotDue: the latest attempt started within the backoff.
	FetchNotDue
)

// FetchAttempt records an attempt to fetch tree at now, when entries wait
// for it, fewer than maxAttempts attempts started while they have waited,
// and none within backoff. The record lives only while entries wait for the
// tree, so a tree's attempts never outlive its parked entries, and a tree
// parked for again later starts afresh.
func (p *Park[T]) FetchAttempt(tree chainhash.Hash, now time.Time, backoff time.Duration, maxAttempts int) FetchVerdict {
	p.mu.Lock()
	defer p.mu.Unlock()
	pt := p.byTree[tree]
	switch {
	case pt == nil:
		return FetchIdle
	case pt.attempts >= maxAttempts:
		return FetchSpent
	case pt.attempts > 0 && now.Sub(pt.lastAttempt) < backoff:
		return FetchNotDue
	}
	pt.attempts++
	pt.lastAttempt = now
	return FetchStart
}

// FetchAttempts reports whether entries wait for tree and how many fetch
// attempts started while they have waited.
func (p *Park[T]) FetchAttempts(tree chainhash.Hash) (waiting bool, attempts int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if pt := p.byTree[tree]; pt != nil {
		return true, pt.attempts
	}
	return false, 0
}

// Deadline is when the youngest entry waiting for tree reaches MaxAge: the
// last moment anything waits for it, unless another entry parks for it.
func (p *Park[T]) Deadline(tree chainhash.Hash) (time.Time, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	pt := p.byTree[tree]
	if pt == nil || pt.l.Len() == 0 {
		return time.Time{}, false
	}
	return pt.l.Back().Value.(*parkEntry[T]).at.Add(p.o.MaxAge), true
}

// Claims returns the distinct publishers claimed by the entries waiting for
// tree, oldest first (at most MaxPerTree), and whether each was known when
// it parked.
func (p *Park[T]) Claims(tree chainhash.Hash) (pubs [][33]byte, known []bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	pt := p.byTree[tree]
	if pt == nil {
		return nil, nil
	}
	seen := make(map[[33]byte]struct{}, 1)
	for f := pt.l.Front(); f != nil; f = f.Next() {
		e := f.Value.(*parkEntry[T])
		if _, ok := seen[e.pub]; !ok {
			seen[e.pub] = struct{}{}
			pubs = append(pubs, e.pub)
			known = append(known, e.known)
		}
	}
	return pubs, known
}

// Values returns the entries waiting for tree, oldest first (at most
// MaxPerTree). They stay parked.
func (p *Park[T]) Values(tree chainhash.Hash) []T {
	p.mu.Lock()
	defer p.mu.Unlock()
	pt := p.byTree[tree]
	if pt == nil {
		return nil
	}
	out := make([]T, 0, pt.l.Len())
	for f := pt.l.Front(); f != nil; f = f.Next() {
		out = append(out, f.Value.(*parkEntry[T]).v)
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
func (p *Park[T]) Stats() Stats {
	p.mu.Lock()
	n, b, u := p.all.Len(), p.bytes, p.unknown.Len()
	p.mu.Unlock()
	return Stats{
		Parked:           p.parked.Load(),
		ReleasedVerified: p.relOK.Load(),
		ReleasedRefused:  p.relBad.Load(),
		Expired:          p.expired.Load(),
		Full:             p.full.Load(),
		Refused:          p.refused.Load(),
		Len:              n,
		Bytes:            b,
		Unknown:          u,
	}
}
