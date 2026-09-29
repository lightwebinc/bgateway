package verify

import (
	"container/list"
	"sync"
	"sync/atomic"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"

	"github.com/lightwebinc/bgateway/internal/carrier"
)

// Tree is what a router keeps about one verified funding tree: who owns it,
// the one key and lock of its M funding outputs, their values, and its BCA
// registration.
type Tree struct {
	Txid         chainhash.Hash
	Height       uint32
	Publisher    [33]byte
	PublisherKey *ec.PublicKey
	FlowKey      *ec.PublicKey
	// flowKey is FlowKey's compressed bytes, which the carrier's record lock
	// is compared with instead of parsed.
	flowKey [33]byte
	// Lock is the funding lock every one of the M outputs carries.
	Lock         *script.Script
	M            int
	Registration carrier.Registration

	// uniform is every funding output's value when they are all equal;
	// values holds them one by one otherwise.
	uniform uint64
	values  []uint64
}

// treeOverhead is a generous estimate of a Tree's fixed cost in memory: the
// struct, its two parsed keys and a cache entry's bookkeeping.
const treeOverhead = 1024

// footprint estimates the bytes t holds, for the pending cache's byte bound.
func (t *Tree) footprint() int64 {
	n := int64(treeOverhead) + 8*int64(len(t.values))
	if t.Lock != nil {
		n += int64(len(*t.Lock))
	}
	return n
}

// Value returns funding output i's value.
func (t *Tree) Value(i uint32) uint64 {
	if t.values != nil {
		return t.values[i]
	}
	return t.uniform
}

// SpentSet is one bit per funding output of a tree.
type SpentSet struct {
	bits  []uint64
	n     int
	count int
}

// NewSpentSet returns an empty set over n outputs.
func NewSpentSet(n int) *SpentSet {
	return &SpentSet{bits: make([]uint64, (n+63)/64), n: n}
}

// Test reports whether output i is spent. Out of range reads as spent.
func (s *SpentSet) Test(i uint32) bool {
	if int(i) >= s.n {
		return true
	}
	return s.bits[i/64]&(1<<(i%64)) != 0
}

// TestAndSet marks output i spent and reports whether it was unspent before.
func (s *SpentSet) TestAndSet(i uint32) bool {
	if s.Test(i) {
		return false
	}
	s.bits[i/64] |= 1 << (i % 64)
	s.count++
	return true
}

// Count is the number of spent outputs.
func (s *SpentSet) Count() int { return s.count }

// Len is the number of outputs the set covers.
func (s *SpentSet) Len() int { return s.n }

type entry struct {
	tree    *Tree
	spent   *SpentSet
	elem    *list.Element
	pubElem *list.Element
}

// Lookup is the cache's answer for a tree txid.
type Lookup uint8

// Lookup states.
const (
	Absent Lookup = iota
	Present
	Retired
)

type retiredTree struct {
	txid   chainhash.Hash
	height uint32
}

// TreeCache holds verified trees and their spent sets, bounded by count with
// least-recently-used eviction, and by a per-publisher quota so one key cannot
// evict another's trees (a publisher at its quota evicts its own least
// recently used tree). An evicted tree's spent set is gone, so its txid moves
// to a bounded retired ring and its carriers are refused (ReasonTreeRetired)
// rather than accepted a second time.
//
// The ring is bounded, so it is backed by a monotone guard: when a txid falls
// out of the ring, the height its tree was mined at raises a watermark, and
// any tree not held that was mined at or below the watermark is refused as
// retired. A forgotten tree therefore never comes back with an empty spent
// set; the cost is that a tree first seen after the watermark passed its
// height is refused too. Size the cache above the number of live trees. The
// guard's strength is that of the tracker's heights: under a tracker that
// accepts every root, a claimed height is not anchored. It is safe for
// concurrent use.
type TreeCache struct {
	mu         sync.Mutex
	max        int
	maxPerPub  int
	entries    map[chainhash.Hash]*entry
	lru        *list.List
	perPub     map[[33]byte]*list.List
	retired    map[chainhash.Hash]struct{}
	ring       []retiredTree
	ringNext   int
	maxRetired int
	watermark  uint32
	hasMark    bool
	evicted    atomic.Uint64
}

// Default cache bounds.
const (
	DefaultMaxTrees        = 4096
	DefaultMaxRetired      = 1 << 16
	DefaultMaxPerPublisher = 256
)

// NewTreeCache returns a cache of at most maxTrees trees remembering at most
// maxRetired evicted txids, with a per-publisher quota of
// DefaultMaxPerPublisher (never above maxTrees). Non-positive values take the
// defaults.
func NewTreeCache(maxTrees, maxRetired int) *TreeCache {
	if maxTrees <= 0 {
		maxTrees = DefaultMaxTrees
	}
	if maxRetired <= 0 {
		maxRetired = DefaultMaxRetired
	}
	return &TreeCache{
		max:        maxTrees,
		maxPerPub:  min(DefaultMaxPerPublisher, maxTrees),
		entries:    make(map[chainhash.Hash]*entry),
		lru:        list.New(),
		perPub:     make(map[[33]byte]*list.List),
		retired:    make(map[chainhash.Hash]struct{}),
		ring:       make([]retiredTree, 0, min(maxRetired, 1024)),
		maxRetired: maxRetired,
	}
}

// SetMaxPerPublisher sets the per-publisher quota of held trees (non-positive
// means DefaultMaxPerPublisher; never above the cache size). It applies to
// later inserts.
func (c *TreeCache) SetMaxPerPublisher(n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if n <= 0 {
		n = DefaultMaxPerPublisher
	}
	c.maxPerPub = min(n, c.max)
}

// MaxPerPublisher returns the per-publisher quota.
func (c *TreeCache) MaxPerPublisher() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.maxPerPub
}

// Get returns the tree and whether it is present, retired or absent.
func (c *TreeCache) Get(txid chainhash.Hash) (*Tree, Lookup) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[txid]; ok {
		c.lru.MoveToFront(e.elem)
		c.perPub[e.tree.Publisher].MoveToFront(e.pubElem)
		return e.tree, Present
	}
	if _, ok := c.retired[txid]; ok {
		return nil, Retired
	}
	return nil, Absent
}

// HoldsPublisher reports whether a tree of pub is held.
func (c *TreeCache) HoldsPublisher(pub [33]byte) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.perPub[pub]
	return ok
}

// PublisherTree returns the most recently used tree held for pub, or nil.
// Every tree of one publisher is locked to the same flow key, so any one of
// them gives that key and the funding lock without a derivation.
func (c *TreeCache) PublisherTree(pub [33]byte) *Tree {
	c.mu.Lock()
	defer c.mu.Unlock()
	pl := c.perPub[pub]
	if pl == nil || pl.Len() == 0 {
		return nil
	}
	if e, ok := c.entries[pl.Front().Value.(chainhash.Hash)]; ok {
		return e.tree
	}
	return nil
}

// Stale reports whether a tree not held that was mined at height would be
// refused by the monotone guard. It is a cheap check before a tree is
// verified; Insert applies the same rule.
func (c *TreeCache) Stale(height uint32) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hasMark && height <= c.watermark
}

// Insert adds t unless its txid is already present (the existing tree and its
// spent set are kept and returned, added false), retired or below the
// watermark (nil, Retired). Insert it only once a carrier spending it has
// verified, so an unsigned carrier cannot drive eviction.
func (c *TreeCache) Insert(t *Tree) (held *Tree, st Lookup, added bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[t.Txid]; ok {
		c.lru.MoveToFront(e.elem)
		c.perPub[e.tree.Publisher].MoveToFront(e.pubElem)
		return e.tree, Present, false
	}
	if _, ok := c.retired[t.Txid]; ok {
		return nil, Retired, false
	}
	if c.hasMark && t.Height <= c.watermark {
		return nil, Retired, false
	}
	pl := c.perPub[t.Publisher]
	if pl == nil {
		pl = list.New()
		c.perPub[t.Publisher] = pl
	}
	for pl.Len() >= c.maxPerPub {
		c.evictLocked(c.entries[pl.Back().Value.(chainhash.Hash)])
	}
	for len(c.entries) >= c.max {
		c.evictLocked(c.entries[c.lru.Back().Value.(chainhash.Hash)])
	}
	e := &entry{tree: t, spent: NewSpentSet(t.M)}
	e.elem = c.lru.PushFront(t.Txid)
	e.pubElem = pl.PushFront(t.Txid)
	c.entries[t.Txid] = e
	return t, Present, true
}

func (c *TreeCache) evictLocked(e *entry) {
	t := e.tree
	c.lru.Remove(e.elem)
	if pl := c.perPub[t.Publisher]; pl != nil {
		pl.Remove(e.pubElem)
		if pl.Len() == 0 {
			delete(c.perPub, t.Publisher)
		}
	}
	delete(c.entries, t.Txid)
	c.evicted.Add(1)
	c.retireLocked(retiredTree{t.Txid, t.Height})
}

func (c *TreeCache) retireLocked(r retiredTree) {
	if len(c.ring) < c.maxRetired {
		c.ring = append(c.ring, r)
	} else {
		old := c.ring[c.ringNext]
		delete(c.retired, old.txid)
		if !c.hasMark || old.height > c.watermark {
			c.watermark, c.hasMark = old.height, true
		}
		c.ring[c.ringNext] = r
		c.ringNext = (c.ringNext + 1) % c.maxRetired
	}
	c.retired[r.txid] = struct{}{}
}

// Watermark returns the monotone guard's height and whether it is set.
func (c *TreeCache) Watermark() (uint32, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.watermark, c.hasMark
}

// Spent reports whether output vout of tree txid is spent. A tree that is not
// present reads as spent.
func (c *TreeCache) Spent(txid chainhash.Hash, vout uint32) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[txid]
	if !ok {
		return true
	}
	return e.spent.Test(vout)
}

// MarkSpent atomically marks output vout of tree txid spent. It returns
// Present and true when the output was unspent, Present and false when it
// was already spent, and Retired or Absent (with false) when the tree is no
// longer held.
func (c *TreeCache) MarkSpent(txid chainhash.Hash, vout uint32) (Lookup, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[txid]
	if !ok {
		if _, r := c.retired[txid]; r {
			return Retired, false
		}
		return Absent, false
	}
	return Present, e.spent.TestAndSet(vout)
}

// SpentCount returns how many outputs of tree txid are spent.
func (c *TreeCache) SpentCount(txid chainhash.Hash) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[txid]; ok {
		return e.spent.Count()
	}
	return 0
}

// Len is the number of trees held.
func (c *TreeCache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

// Evicted is the number of trees evicted so far.
func (c *TreeCache) Evicted() uint64 { return c.evicted.Load() }
