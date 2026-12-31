package fabric

import (
	"cmp"
	"container/list"
	"context"
	"slices"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bcommon/verify"

	"github.com/lightwebinc/bgateway/internal/stampslog"
)

// heldSheet is one sheet held, the claim it is held under and the bytes of
// its proof.
type heldSheet struct {
	s    *postage.Sheet
	by   *Claim
	size int64
	// n numbers the sheets in the order they were first held.
	n  uint64
	el *list.Element
}

// holder is one publisher's sheets, oldest first.
type holder struct {
	l     *list.List
	bytes int64
}

// sheets are the sheets a Checker holds, bounded in all and per publisher.
type sheets struct {
	max, maxPub           int
	maxBytes, maxPubBytes int64

	mu    sync.RWMutex
	held  map[chainhash.Hash]*heldSheet
	by    map[[33]byte]*holder
	bytes int64
	n     uint64
	// changes counts what was held and dropped, for a save to see.
	changes uint64
}

func newSheets(maxSheets int, maxBytes int64) sheets {
	return sheets{max: maxSheets, maxPub: max(maxSheets/PublisherShare, 1),
		maxBytes: maxBytes, maxPubBytes: max(maxBytes/PublisherShare, 1),
		held: map[chainhash.Hash]*heldSheet{}, by: map[[33]byte]*holder{}}
}

func (h *sheets) get(id chainhash.Hash) *postage.Sheet {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if e := h.held[id]; e != nil {
		return e.s
	}
	return nil
}

// hold holds s. A sheet held already is replaced in place: it keeps its
// publisher and its turn. A sheet larger than a bound alone is held, with
// nothing beside it under that bound; an object's own bound keeps that
// small. With onlyRoom the sheet is held only when no other has to go for it.
func (h *sheets) hold(s *postage.Sheet, by *Claim, size int64, onlyRoom bool) (added bool, evicted int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if onlyRoom && !h.roomLocked(s.ID(), by.Publisher, size) {
		return false, 0
	}
	h.changes++
	id := s.ID()
	if e := h.held[id]; e != nil {
		h.bytes += size - e.size
		h.by[e.by.Publisher].bytes += size - e.size
		e.s, e.size = s, size
		return false, 0
	}
	for p := h.by[by.Publisher]; p != nil && p.l.Len() > 0 && (p.l.Len() >= h.maxPub || p.bytes+size > h.maxPubBytes); evicted++ {
		h.dropLocked(p.l.Front().Value.(*heldSheet))
	}
	for len(h.held) > 0 && (len(h.held) >= h.max || h.bytes+size > h.maxBytes) {
		h.dropLocked(h.mostLocked(len(h.held) < h.max))
		evicted++
	}
	p := h.by[by.Publisher]
	if p == nil {
		p = &holder{l: list.New()}
		h.by[by.Publisher] = p
	}
	h.n++
	e := &heldSheet{s: s, by: by, size: size, n: h.n}
	e.el = p.l.PushBack(e)
	p.bytes += size
	h.bytes += size
	h.held[id] = e
	return true, evicted
}

// room reports whether a sheet of pub's is held already or can be held with
// no other dropped for it.
func (h *sheets) room(id chainhash.Hash, pub [33]byte, size int64) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.roomLocked(id, pub, size)
}

func (h *sheets) roomLocked(id chainhash.Hash, pub [33]byte, size int64) bool {
	if h.held[id] != nil {
		return true
	}
	if p := h.by[pub]; p != nil && (p.l.Len() >= h.maxPub || p.bytes+size > h.maxPubBytes) {
		return false
	}
	return len(h.held) == 0 || len(h.held) < h.max && h.bytes+size <= h.maxBytes
}

// mostLocked is the oldest sheet of the publisher that holds the most, in
// bytes or in sheets; on a tie, of the one whose oldest is older. It walks
// the publishers, and is reached only when the whole bound is met.
func (h *sheets) mostLocked(inBytes bool) *heldSheet {
	var most *holder
	for _, p := range h.by {
		if most == nil {
			most = p
			continue
		}
		d := cmp.Compare(p.l.Len(), most.l.Len())
		if inBytes {
			d = cmp.Compare(p.bytes, most.bytes)
		}
		if d > 0 || d == 0 && p.l.Front().Value.(*heldSheet).n < most.l.Front().Value.(*heldSheet).n {
			most = p
		}
	}
	return most.l.Front().Value.(*heldSheet)
}

func (h *sheets) dropLocked(e *heldSheet) {
	delete(h.held, e.s.ID())
	h.bytes -= e.size
	p := h.by[e.by.Publisher]
	p.l.Remove(e.el)
	p.bytes -= e.size
	if p.l.Len() == 0 {
		delete(h.by, e.by.Publisher)
	}
}

// drop drops e unless its sheet was replaced since it was read.
func (h *sheets) drop(id chainhash.Hash, s *postage.Sheet) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	e := h.held[id]
	if e == nil || e.s != s {
		return false
	}
	h.changes++
	h.dropLocked(e)
	return true
}

// all is a copy of what is held, newest first, and the changes counted so
// far.
func (h *sheets) all() ([]heldSheet, uint64) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make([]heldSheet, 0, len(h.held))
	for _, e := range h.held {
		out = append(out, *e)
	}
	slices.SortFunc(out, func(a, b heldSheet) int { return cmp.Compare(b.n, a.n) })
	return out, h.changes
}

// Held is how many sheets are held, and the bytes of their proofs.
func (c *Checker) Held() (n int, bytes int64) {
	c.sheets.mu.RLock()
	defer c.sheets.mu.RUnlock()
	return len(c.sheets.held), c.sheets.bytes
}

// RecheckEvery is how often a station calls Recheck.
const RecheckEvery = time.Minute

// ReorgDepth is how far below the tip Recheck asks about a sheet's block. A
// block with a hundred on top of it is taken as settled, as the network
// takes a coinbase.
const ReorgDepth = 100

// Recheck asks the headers again about the sheets held whose block is
// within ReorgDepth of the tip, and drops a sheet whose block is no longer
// the one at its height: a reorg took it. Its batches then answer Miss until
// the sheet is shown with its new Merkle path. No answer is no verdict, and
// the sheet stays held; so does one above the lowest tip the header sources
// report, since a source that is behind says no to every block it lacks. It
// returns how many were dropped, and the last error.
func (c *Checker) Recheck(ctx context.Context) (int, error) {
	list, _ := c.sheets.all()
	if len(list) == 0 {
		return 0, nil
	}
	tip, err := stampslog.Low(ctx, c.cfg.Verifier.Headers)
	if err != nil {
		c.Counters.Unasked.Add(1)
		return 0, err
	}
	type at struct {
		root   chainhash.Hash
		height uint32
	}
	gone := map[at]bool{}
	dropped := 0
	var last error
	for _, e := range list {
		k := at{e.s.Root(), e.s.Height()}
		if k.height > tip || uint64(k.height)+ReorgDepth < uint64(tip) {
			continue
		}
		g, asked := gone[k]
		if !asked {
			code, why := c.cfg.Verifier.OnChain(ctx, k.root, k.height)
			switch code {
			case verify.Verified:
			case verify.RefusedBump:
				g = true
			default:
				c.Counters.Unasked.Add(1)
				last = &Refusal{Reason: Unavailable, Why: why}
				if ctx.Err() != nil {
					return dropped, ctx.Err()
				}
			}
			gone[k] = g
		}
		if g && c.sheets.drop(e.s.ID(), e.s) {
			dropped++
			c.Counters.Reorged.Add(1)
		}
	}
	return dropped, last
}
