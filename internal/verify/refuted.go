package verify

import (
	"container/list"
	"crypto/sha256"
	"errors"
	"sync"

	"github.com/bsv-blockchain/go-sdk/chainhash"
)

// DefaultMaxRefuted bounds the refuted-claim cache (about 150 bytes each).
const DefaultMaxRefuted = 4096

// refutedCache remembers what a tree check learned about a tree that does not
// depend on the publisher claimed for it, when the claim was refused: the
// identity hash its registration names, and whether even that identity fails
// to derive the tree's key. The txid fixes the registration's bytes, so the
// memory is sound for every later claim: a claim whose SHA-256 is not the
// identity hash is refused by a 32-byte compare, with no BUMP and no scan of
// the tree, and a tree whose own identity does not derive its key is refused
// for every claim. A claim that hashes to the identity is not refused here
// and pays the full check (and, passing, becomes pending).
//
// It is bounded by entries, least recently used first; forgetting an entry
// only costs a later wrong claim the tree check again. Safe for concurrent
// use.
type refutedCache struct {
	mu  sync.Mutex
	max int
	m   map[chainhash.Hash]*list.Element
	lru *list.List
}

type refutedEntry struct {
	txid     chainhash.Hash
	identity [32]byte
	// dead: the identity the registration names does not parse or does not
	// derive the tree's key, so no claim can pass.
	dead bool
}

func newRefutedCache(max int) *refutedCache {
	if max <= 0 {
		max = DefaultMaxRefuted
	}
	return &refutedCache{max: max, m: make(map[chainhash.Hash]*list.Element), lru: list.New()}
}

// put remembers tree txid's registration identity hash (dead: no claim can
// derive its key).
func (c *refutedCache) put(txid chainhash.Hash, identity [32]byte, dead bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.m[txid]; ok {
		e := el.Value.(*refutedEntry)
		e.dead = e.dead || dead
		c.lru.MoveToFront(el)
		return
	}
	for c.lru.Len() >= c.max {
		back := c.lru.Back()
		delete(c.m, back.Value.(*refutedEntry).txid)
		c.lru.Remove(back)
	}
	c.m[txid] = c.lru.PushFront(&refutedEntry{txid: txid, identity: identity, dead: dead})
}

// refute returns the refusal of claim publisher for tree txid when an earlier
// check already decided it, or nil when the claim needs a tree check.
func (c *refutedCache) refute(txid chainhash.Hash, publisher [33]byte) *Refusal {
	c.mu.Lock()
	el, ok := c.m[txid]
	var e refutedEntry
	if ok {
		c.lru.MoveToFront(el)
		e = *el.Value.(*refutedEntry)
	}
	c.mu.Unlock()
	switch {
	case !ok:
		return nil
	case e.dead:
		return refuse(ReasonWrongPublisher, errors.New("the tree's registered identity does not derive its key"))
	case sha256.Sum256(publisher[:]) != e.identity:
		return refuse(ReasonWrongPublisher, errors.New("registration names another identity"))
	}
	return nil
}

// len is the number of remembered trees.
func (c *refutedCache) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lru.Len()
}
