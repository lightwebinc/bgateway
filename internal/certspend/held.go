package certspend

import (
	"context"
	"net/netip"
	"sync"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/lightwebinc/bcommon/bca"
)

// DefaultRecheck is how often certificates held past their first check are
// checked again.
const DefaultRecheck = time.Minute

// Entry is one certificate held: the address it certifies to key.
type Entry struct {
	Addr netip.Addr
	Key  *ec.PublicKey
	Cert *bca.Cert
}

// Held is a set of certificates kept past their first check, keyed by K.
// A certificate stays true only while its registration does, so a holder
// runs Recheck on a bound. Safe for concurrent use.
type Held[K comparable] struct {
	mu sync.Mutex
	m  map[K]Entry
}

// NewHeld makes an empty set.
func NewHeld[K comparable]() *Held[K] { return &Held[K]{m: map[K]Entry{}} }

// Add holds e under k.
func (h *Held[K]) Add(k K, e Entry) {
	h.mu.Lock()
	h.m[k] = e
	h.mu.Unlock()
}

// Has says whether k is held.
func (h *Held[K]) Has(k K) bool {
	h.mu.Lock()
	_, ok := h.m[k]
	h.mu.Unlock()
	return ok
}

// Len is how many are held.
func (h *Held[K]) Len() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.m)
}

// Recheck checks every certificate held again, in full under p, and drops
// each that no longer verifies: its registration spent, its block no
// longer the chain's at its height, or a check that cannot be made (the
// spend view does not answer), as at acceptance. The checks run outside
// the lock; an entry is dropped only if it is still the one held. It
// returns how many were dropped.
func (h *Held[K]) Recheck(ctx context.Context, p bca.Params) int {
	type one struct {
		k K
		e Entry
	}
	h.mu.Lock()
	list := make([]one, 0, len(h.m))
	for k, e := range h.m {
		list = append(list, one{k, e})
	}
	h.mu.Unlock()
	dropped := 0
	for _, o := range list {
		if ctx.Err() != nil {
			return dropped
		}
		if bca.Verify(ctx, o.e.Addr, o.e.Key, o.e.Cert, p) == nil || ctx.Err() != nil {
			continue
		}
		h.mu.Lock()
		if cur, ok := h.m[o.k]; ok && cur.Cert == o.e.Cert {
			delete(h.m, o.k)
			dropped++
		}
		h.mu.Unlock()
	}
	return dropped
}
