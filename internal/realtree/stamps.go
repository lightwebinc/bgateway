package realtree

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"

	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bgateway/internal/link"
)

// DefaultReserve is how many stamps are reserved in the home at a time: a
// crash wastes at most this many of a sheet's stamps, and the reservation
// is written once per this many batches.
const DefaultReserve = 16

// ErrReserve is a reservation of stamps that could not be written to the
// home.
var ErrReserve = errors.New("realtree: stamps cannot be reserved")

// Stamps hands out the unused stamps of the home's sheets, oldest
// sheet first, each once. It writes a reservation to the home before an
// output is handed out (DefaultReserve at a time), so no stamp is spent
// twice across runs, and it never mints. The reservations go to a small
// file of their own (stamps.json): the state file holds every sheet's
// transaction and is megabytes in a home with many sheets. It is safe for
// concurrent use.
type Stamps struct {
	h  *Home
	mu sync.Mutex
	// next is the next output of each sheet this run hands out; a sheet is
	// parsed once, and its parse is let go when its last stamp is handed
	// out, so a long run holds one sheet's, not every sheet's it spent.
	next map[string]int
	txs  map[string]*transaction.Transaction
	// oldest, when set, is the lowest block height a sheet may lie at to be
	// handed out (Since).
	oldest uint32
	// failed is the reservation that could not be written: after it this
	// source hands out nothing.
	failed error
}

var _ link.Stamps = (*Stamps)(nil)

// Stamps returns the home's stamps.
func (h *Home) Stamps() *Stamps {
	return &Stamps{h: h, next: map[string]int{}, txs: map[string]*transaction.Transaction{}}
}

// Since makes the source pass over every sheet mined below height: one a
// peer would refuse as too old. It returns how many stamps that leaves
// unused in the sheets passed over.
func (s *Stamps) Since(height uint32) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.oldest = height
	n := 0
	for i := range s.h.st.Trees {
		r := &s.h.st.Trees[i]
		if r.SheetKey != "" && !r.Interest && r.Proven() && r.Height < height {
			n += r.Outputs - r.Reserved
		}
	}
	return n
}

// Release gives back what this run reserved and did not hand out, so the
// next run starts at the first unused stamp. For a clean end only: after
// it the source hands out nothing.
func (s *Stamps) Release() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return s.failed
	}
	s.failed = errors.New("realtree: the stamp source was released")
	changed := false
	for i := range s.h.st.Trees {
		r := &s.h.st.Trees[i]
		if at, ok := s.next[r.Txid]; ok && at < r.Reserved {
			r.Reserved, changed = at, true
		}
	}
	if !changed {
		return nil
	}
	// The stamp file never holds less than the state file, so the state
	// file is written first: an end between the two writes loses stamps,
	// and repeats none.
	if err := s.h.save(); err != nil {
		return err
	}
	return s.h.saveStamps()
}

// Left is how many stamps no run has taken, in the sheets this source hands
// out.
func (s *Stamps) Left() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for i := range s.h.st.Trees {
		r := &s.h.st.Trees[i]
		if r.SheetKey == "" || r.Interest || !r.Proven() || r.Height < s.oldest {
			continue
		}
		at := r.Reserved
		if v, ok := s.next[r.Txid]; ok {
			at = v
		}
		n += r.Outputs - at
	}
	return n
}

// Next returns the next unused stamp. A reservation that cannot be written
// ends the source: every later call answers that error, so no stamp goes
// out that the disk does not show as taken.
func (s *Stamps) Next(context.Context) (link.Stamp, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return link.Stamp{}, s.failed
	}
	for i := range s.h.st.Trees {
		r := &s.h.st.Trees[i]
		if r.SheetKey == "" || r.Interest || !r.Proven() || r.Height < s.oldest {
			continue
		}
		at, had := s.next[r.Txid]
		if !had {
			at = r.Reserved // outputs below it were taken by an earlier run
		}
		if at >= r.Outputs {
			continue
		}
		var st link.Stamp
		kb, err := hex.DecodeString(r.SheetKey)
		if err != nil || len(kb) != len(st.Key) {
			return st, fmt.Errorf("realtree: sheet %s key is not %d bytes of hex", r.Txid, len(st.Key))
		}
		copy(st.Key[:], kb)
		tx := s.txs[r.Txid]
		if tx == nil {
			if tx, err = r.Transaction(); err != nil {
				return st, err
			}
			s.txs[r.Txid] = tx
		}
		if at >= r.Reserved {
			was := r.Reserved
			r.Reserved = min(r.Outputs, at+DefaultReserve)
			if err := s.h.saveStamps(); err != nil {
				r.Reserved = was
				s.failed = fmt.Errorf("%w: %w in %s: %w", link.ErrStamps, ErrReserve, s.h.dir, err)
				return st, s.failed
			}
		}
		s.next[r.Txid] = at + 1
		if at+1 >= r.Outputs {
			delete(s.txs, r.Txid) // spent: the stamp keeps its own reference
		}
		st.Sheet, st.Vout = tx, uint32(at) //nolint:gosec // below the sheet's output count
		return st, nil
	}
	return link.Stamp{}, fmt.Errorf("%w: %w in %s: no sheet with stamps left (bgw-pub chain mint mints one)", link.ErrStamps, ErrNoTree, s.h.dir)
}
