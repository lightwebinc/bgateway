package fabric

import (
	"cmp"
	"container/list"
	"context"
	"slices"
	"sync"
	"sync/atomic"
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
	// used is when a batch on it last passed, as sheets.uses counts; 0 is
	// never.
	used *atomic.Uint64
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
	// uses counts the batches that passed.
	uses atomic.Uint64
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

// makeRoom is what may go for a sheet that does not fit.
type makeRoom uint8

const (
	anyRoom  makeRoom = iota // whatever the bounds say goes first
	onlyRoom                 // nothing: the sheet is held where there is room
	// newerRoom is sheets of the same publisher from lower blocks than the
	// sheet's own, lowest first, and nothing else: never one of those in
	// use (inUseLocked). Anyone can show a publisher's old carriers again,
	// so what they bring moves no later sheet and none the publisher's
	// batches are on.
	newerRoom
)

// hold holds s. A sheet held already is replaced in place: it keeps its
// publisher and its turn. A sheet larger than a bound alone is held, with
// nothing beside it under that bound; an object's own bound keeps that
// small. What may go for it is m's to say; where that is not enough, the
// sheet is not held and nothing goes. ok is whether it is held.
func (h *sheets) hold(s *postage.Sheet, by *Claim, size int64, m makeRoom) (ok, added bool, evicted int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if m != anyRoom {
		out, ok := h.roomLocked(s.ID(), by.Publisher, size, s.Height(), m)
		if !ok {
			return false, false, 0
		}
		for _, e := range out {
			h.dropLocked(e)
		}
		evicted = len(out)
	}
	h.changes++
	id := s.ID()
	if e := h.held[id]; e != nil {
		h.bytes += size - e.size
		h.by[e.by.Publisher].bytes += size - e.size
		e.s, e.size = s, size
		return true, false, evicted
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
	e := &heldSheet{s: s, by: by, size: size, n: h.n, used: new(atomic.Uint64)}
	e.el = p.l.PushBack(e)
	p.bytes += size
	h.bytes += size
	h.held[id] = e
	return true, true, evicted
}

// room reports whether a sheet of pub's from a block at height is held
// already, or can be held with no more dropped for it than m allows.
func (h *sheets) room(id chainhash.Hash, pub [33]byte, size int64, height uint32, m makeRoom) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	_, ok := h.roomLocked(id, pub, size, height, m)
	return ok
}

// roomLocked is the sheets that have to go for one of pub's, as m (onlyRoom
// or newerRoom) allows, and whether it fits then.
func (h *sheets) roomLocked(id chainhash.Hash, pub [33]byte, size int64, height uint32, m makeRoom) (out []*heldSheet, ok bool) {
	if h.held[id] != nil {
		return nil, true
	}
	var own int
	var ownBytes int64
	p := h.by[pub]
	if p != nil {
		own, ownBytes = p.l.Len(), p.bytes
	}
	all, bytes := len(h.held), h.bytes
	fits := func() bool {
		return (own == 0 || own < h.maxPub && ownBytes+size <= h.maxPubBytes) &&
			(all == 0 || all < h.max && bytes+size <= h.maxBytes)
	}
	if fits() {
		return nil, true
	}
	if m != newerRoom || p == nil {
		return nil, false
	}
	inUse := h.inUseLocked(p)
	var older []*heldSheet
	for el := p.l.Front(); el != nil; el = el.Next() {
		if e := el.Value.(*heldSheet); e.s.Height() < height && !inUse[e] {
			older = append(older, e)
		}
	}
	slices.SortStableFunc(older, func(a, b *heldSheet) int { return cmp.Compare(a.s.Height(), b.s.Height()) })
	for i, e := range older {
		own, ownBytes, all, bytes = own-1, ownBytes-e.size, all-1, bytes-e.size
		if fits() {
			return older[:i+1], true
		}
	}
	return nil, false
}

// passed notes that a batch on sheet id passed.
func (h *sheets) passed(id chainhash.Hash) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if e := h.held[id]; e != nil {
		e.used.Store(h.uses.Add(1))
	}
}

// inUseLocked is the sheets of one publisher that batches passed on last, as
// many as are at most half its share in number and in bytes: the other half
// is always there for its next sheets.
func (h *sheets) inUseLocked(p *holder) map[*heldSheet]bool {
	type use struct {
		e *heldSheet
		n uint64
	}
	var l []use
	for el := p.l.Front(); el != nil; el = el.Next() {
		e := el.Value.(*heldSheet)
		if n := e.used.Load(); n > 0 {
			l = append(l, use{e, n})
		}
	}
	slices.SortFunc(l, func(a, b use) int { return cmp.Compare(b.n, a.n) })
	out := map[*heldSheet]bool{}
	var size int64
	for _, u := range l {
		if size += u.e.size; len(out) >= h.maxPub/2 || size > h.maxPubBytes/2 {
			break
		}
		out[u.e] = true
	}
	return out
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
