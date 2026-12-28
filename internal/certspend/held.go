package certspend

import (
	"context"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/lightwebinc/bcommon/bca"
)

// DefaultRecheck is how often certificates held past their first check are
// checked again.
const DefaultRecheck = time.Minute

// RecheckWorkers is how many certificates one recheck pass checks at once,
// and PassLimit the time a whole pass has. A pass ends within PassLimit
// however many certificates are held and however slow the nodes are: a
// certificate whose check has not finished by then is treated as one the
// spend view did not answer for: dropped (NewHeld, taken again when the
// peer shows it again) or set aside until a later pass verifies it
// (NewKept).
// That is a bound on time, not a promise of coverage: a pass checks in full
// at most as many as its checks' time allows. If every check (headers and
// spend view together) ends within one Limit, at least
// RecheckWorkers*PassLimit/Limit (160) are checked; slower checks, fewer.
const (
	RecheckWorkers = 16
	PassLimit      = 50 * time.Second
)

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
	// keep, with NewKept: a certificate that fails a check is set aside,
	// not dropped, and counts again once a later pass verifies it.
	keep bool
	off  map[K]bool
	// pass is PassLimit unless a test sets it.
	pass time.Duration
}

// NewHeld makes an empty set.
func NewHeld[K comparable]() *Held[K] { return &Held[K]{m: map[K]Entry{}, off: map[K]bool{}} }

// NewKept makes an empty set for certificates the holder was given and
// cannot be shown again (a router's own -cert files): one that fails a
// check, refused or unanswered, stops counting at once but is kept and
// checked again every pass, counting again once a pass verifies it.
func NewKept[K comparable]() *Held[K] {
	h := NewHeld[K]()
	h.keep = true
	return h
}

// Add holds e under k.
func (h *Held[K]) Add(k K, e Entry) {
	h.mu.Lock()
	h.m[k] = e
	delete(h.off, k)
	h.mu.Unlock()
}

// Has says whether k is held.
func (h *Held[K]) Has(k K) bool {
	h.mu.Lock()
	_, ok := h.m[k]
	ok = ok && !h.off[k]
	h.mu.Unlock()
	return ok
}

// Len is how many are held and counting.
func (h *Held[K]) Len() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.m) - len(h.off)
}

// Out is how many are kept but not counting (NewKept).
func (h *Held[K]) Out() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.off)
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
	pass := h.pass
	if pass <= 0 {
		pass = PassLimit
	}
	pctx, cancel := context.WithTimeout(ctx, pass)
	defer cancel()
	work := make(chan one)
	var wg sync.WaitGroup
	var dropped atomic.Int64
	for range min(RecheckWorkers, len(list)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for o := range work {
				good := pctx.Err() == nil && bca.Verify(pctx, o.e.Addr, o.e.Key, o.e.Cert, p) == nil
				if !good && ctx.Err() != nil {
					continue // the holder is stopping, not the view failing
				}
				h.mu.Lock()
				if cur, ok := h.m[o.k]; ok && cur.Cert == o.e.Cert {
					switch {
					case good:
						delete(h.off, o.k)
					case h.keep:
						if !h.off[o.k] {
							h.off[o.k] = true
							dropped.Add(1)
						}
					default:
						delete(h.m, o.k)
						dropped.Add(1)
					}
				}
				h.mu.Unlock()
			}
		}()
	}
	for _, o := range list {
		if ctx.Err() != nil {
			break
		}
		// Past the pass's end a check is not made: the certificate is
		// dropped as unanswered.
		work <- o
	}
	close(work)
	wg.Wait()
	return int(dropped.Load())
}
