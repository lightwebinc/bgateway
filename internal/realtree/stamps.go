package realtree

import (
	"context"
	"encoding/hex"
	"fmt"
	"sync"

	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bgateway/internal/link"
)

// Stamps hands out the unused stamps of the home's version 2 sheets, oldest
// sheet first, each once. Like Source it writes a reservation to the home's
// state file before an output is handed out (DefaultReserve at a time), so
// no stamp is spent twice across runs, and it never mints. It is safe for
// concurrent use.
type Stamps struct {
	h  *Home
	mu sync.Mutex
	// next is the next output of each sheet this run hands out; a sheet is
	// parsed once.
	next map[string]int
	txs  map[string]*transaction.Transaction
}

var _ link.Stamps = (*Stamps)(nil)

// Stamps returns the home's version 2 stamps.
func (h *Home) Stamps() *Stamps {
	return &Stamps{h: h, next: map[string]int{}, txs: map[string]*transaction.Transaction{}}
}

// Left is how many stamps no run has taken.
func (s *Stamps) Left() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for i := range s.h.st.Trees {
		r := &s.h.st.Trees[i]
		if r.SheetKey == "" || !r.Proven() {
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

// Next returns the next unused stamp.
func (s *Stamps) Next(context.Context) (link.Stamp, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.h.st.Trees {
		r := &s.h.st.Trees[i]
		if r.SheetKey == "" || !r.Proven() {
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
			r.Reserved = min(r.Outputs, at+DefaultReserve)
			if err := s.h.save(); err != nil {
				return st, err
			}
		}
		s.next[r.Txid] = at + 1
		st.Sheet, st.Vout = tx, uint32(at) //nolint:gosec // below the sheet's output count
		return st, nil
	}
	return link.Stamp{}, fmt.Errorf("%w in %s: no version 2 sheet with stamps left (bgw-pub chain mint -v2 mints one)", ErrNoTree, s.h.dir)
}
