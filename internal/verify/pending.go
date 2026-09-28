package verify

import (
	"container/list"
	"sync"
	"sync/atomic"

	"github.com/bsv-blockchain/go-sdk/chainhash"
)

// PendingCache holds trees whose BUMP, shape and derivation from their
// publisher verified but that no signed carrier has spent yet. It exists so a
// carrier with a bad signature that spends an output of a real, valid tree
// costs the tree check once, not once per copy: the next carrier on that tree
// finds it here and goes straight to its signature. The first carrier whose
// signature verifies promotes the tree to the TreeCache, and only then does
// the tree hold outputs, a spent set and a place in the TreeCache's LRU.
//
// The two caches are separate, so a pending tree can never evict a held one
// and a flood of distinct valid trees whose carriers never verify can only
// churn this cache. It is bounded by entries, by an estimate of the bytes its
// trees hold, and by a per-publisher quota (a publisher at its quota evicts
// its own least recently used pending tree first). Forgetting a pending tree
// is always safe: none of its outputs was spent, so a later carrier on it
// only pays the tree check again. It is safe for concurrent use.
type PendingCache struct {
	mu        sync.Mutex
	max       int
	maxPerPub int
	maxBytes  int64
	bytes     int64
	entries   map[chainhash.Hash]*pendingEntry
	lru       *list.List
	perPub    map[[33]byte]*list.List
	evicted   atomic.Uint64
	refused   atomic.Uint64
}

type pendingEntry struct {
	tree    *Tree
	size    int64
	elem    *list.Element
	pubElem *list.Element
}

// Default pending cache bounds.
const (
	DefaultMaxPending             = 1024
	DefaultMaxPendingPerPublisher = 8
	DefaultMaxPendingBytes        = 16 << 20
)

// NewPendingCache returns a pending cache of at most maxTrees trees and about
// maxBytes bytes, at most maxPerPublisher of them for one publisher (never
// above maxTrees). Non-positive values take the defaults.
func NewPendingCache(maxTrees, maxPerPublisher int, maxBytes int64) *PendingCache {
	if maxTrees <= 0 {
		maxTrees = DefaultMaxPending
	}
	if maxPerPublisher <= 0 {
		maxPerPublisher = DefaultMaxPendingPerPublisher
	}
	if maxBytes <= 0 {
		maxBytes = DefaultMaxPendingBytes
	}
	return &PendingCache{
		max:       maxTrees,
		maxPerPub: min(maxPerPublisher, maxTrees),
		maxBytes:  maxBytes,
		entries:   make(map[chainhash.Hash]*pendingEntry),
		lru:       list.New(),
		perPub:    make(map[[33]byte]*list.List),
	}
}

// Bounds returns the cache's bounds as it applies them: trees, trees per
// publisher, and bytes.
func (c *PendingCache) Bounds() (maxTrees, maxPerPublisher int, maxBytes int64) {
	return c.max, c.maxPerPub, c.maxBytes
}

// Get returns the pending tree with txid, or nil.
func (c *PendingCache) Get(txid chainhash.Hash) *Tree {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[txid]
	if !ok {
		return nil
	}
	c.lru.MoveToFront(e.elem)
	c.perPub[e.tree.Publisher].MoveToFront(e.pubElem)
	return e.tree
}

// Put holds t until a carrier spending it verifies. A tree already pending is
// only refreshed. It evicts the publisher's own least recently used pending
// tree at its quota, then the least recently used pending trees until the
// entry and byte bounds hold. A tree larger than the whole byte bound is not
// held (false).
func (c *PendingCache) Put(t *Tree) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[t.Txid]; ok {
		c.lru.MoveToFront(e.elem)
		c.perPub[e.tree.Publisher].MoveToFront(e.pubElem)
		return true
	}
	size := t.footprint()
	if size > c.maxBytes {
		c.refused.Add(1)
		return false
	}
	pl := c.perPub[t.Publisher]
	for pl != nil && pl.Len() >= c.maxPerPub {
		c.dropLocked(c.entries[pl.Back().Value.(chainhash.Hash)], true)
		pl = c.perPub[t.Publisher]
	}
	for len(c.entries) > 0 && (len(c.entries) >= c.max || c.bytes+size > c.maxBytes) {
		c.dropLocked(c.entries[c.lru.Back().Value.(chainhash.Hash)], true)
	}
	if pl == nil {
		pl = list.New()
		c.perPub[t.Publisher] = pl
	}
	e := &pendingEntry{tree: t, size: size}
	e.elem = c.lru.PushFront(t.Txid)
	e.pubElem = pl.PushFront(t.Txid)
	c.entries[t.Txid] = e
	c.bytes += size
	return true
}

// Remove forgets the pending tree with txid (it was promoted).
func (c *PendingCache) Remove(txid chainhash.Hash) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[txid]; ok {
		c.dropLocked(e, false)
	}
}

func (c *PendingCache) dropLocked(e *pendingEntry, evict bool) {
	t := e.tree
	c.lru.Remove(e.elem)
	if pl := c.perPub[t.Publisher]; pl != nil {
		pl.Remove(e.pubElem)
		if pl.Len() == 0 {
			delete(c.perPub, t.Publisher)
		}
	}
	delete(c.entries, t.Txid)
	c.bytes -= e.size
	if evict {
		c.evicted.Add(1)
	}
}

// Len is the number of pending trees.
func (c *PendingCache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

// Bytes is the estimated size of the pending trees.
func (c *PendingCache) Bytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.bytes
}

// Evicted is the number of pending trees evicted to make room.
func (c *PendingCache) Evicted() uint64 { return c.evicted.Load() }

// Oversize is the number of trees not held because each alone exceeded the
// byte bound.
func (c *PendingCache) Oversize() uint64 { return c.refused.Load() }
