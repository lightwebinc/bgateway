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

// DefaultReserve is how many stamps are reserved in the home at a time.
// The next reservation is written ahead, off the caller's path, once no
// more than this many reserved stamps are left to hand out, so the caller
// waits for the disk only when it outruns the write; a stamp is handed out
// only once the reservation that holds it is on disk. A crash wastes at most
// twice this many of a sheet's stamps (a clean end gives them back), and the
// reservation is written once per this many batches.
const DefaultReserve = 32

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
	// saving is a reservation being written; done is signalled when it has
	// been, under mu.
	saving bool
	done   *sync.Cond
}

var _ link.Stamps = (*Stamps)(nil)

// Stamps returns the home's stamps.
func (h *Home) Stamps() *Stamps {
	s := &Stamps{h: h, next: map[string]int{}, txs: map[string]*transaction.Transaction{}}
	s.done = sync.NewCond(&s.mu)
	return s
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
	for s.saving {
		s.done.Wait()
	}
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

// Settle waits for a reservation being written and then refuses every
// later stamp, so no write can start after the home is closed and land
// over another process's reservation: call it last, after Release, before
// the home is closed.
func (s *Stamps) Settle() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.waitLocked()
	if s.failed == nil {
		s.failed = errors.New("realtree: the stamp source was settled")
	}
}

// waitLocked waits for a reservation being written (s.mu held).
func (s *Stamps) waitLocked() {
	for s.saving {
		s.done.Wait()
	}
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
	for {
		if s.failed != nil {
			return link.Stamp{}, s.failed
		}
		i := s.sheet()
		if i < 0 {
			return link.Stamp{}, fmt.Errorf("%w: %w in %s: no sheet with stamps left (bgw-pub chain mint mints one)", link.ErrStamps, ErrNoTree, s.h.dir)
		}
		r := &s.h.st.Trees[i]
		at, had := s.next[r.Txid]
		if !had {
			at = r.Reserved // outputs below it were taken by an earlier run
			s.next[r.Txid] = at
		}
		if at >= r.Reserved {
			// Nothing reserved is left: write the reservation, or wait for
			// the one being written, and look again.
			s.reserve(i, at+DefaultReserve)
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
		s.next[r.Txid] = at + 1
		if at+1 >= r.Outputs {
			delete(s.txs, r.Txid) // spent: the stamp keeps its own reference
		} else if !s.saving && r.Reserved < r.Outputs && r.Reserved-(at+1) <= DefaultReserve {
			s.ahead(i, r.Reserved+DefaultReserve)
		}
		st.Sheet, st.Vout = tx, uint32(at) //nolint:gosec // below the sheet's output count
		return st, nil
	}
}

// sheet is the index of the sheet stamps are handed out from: the first
// with a stamp no run has taken. The caller holds mu.
func (s *Stamps) sheet() int {
	for i := range s.h.st.Trees {
		r := &s.h.st.Trees[i]
		if r.SheetKey == "" || r.Interest || !r.Proven() || r.Height < s.oldest {
			continue
		}
		at, had := s.next[r.Txid]
		if !had {
			at = r.Reserved
		}
		if at < r.Outputs {
			return i
		}
	}
	return -1
}

// reserve makes sheet i's reservation reach upto, and returns once it is
// on disk, or has failed, or another reservation being written has
// finished (the caller looks again). The caller holds mu.
func (s *Stamps) reserve(i, upto int) {
	if !s.saving {
		s.ahead(i, upto)
	}
	for s.saving {
		s.done.Wait()
	}
}

// ahead starts writing sheet i's reservation up to upto and returns: the
// reservation counts once it is on disk. The home's first reservation,
// which also marks the state file, is written before it returns. The
// caller holds mu, and no reservation is being written.
func (s *Stamps) ahead(i, upto int) {
	r := &s.h.st.Trees[i]
	upto = min(upto, r.Outputs)
	if upto <= r.Reserved {
		return
	}
	fail := func(err error) {
		s.failed = fmt.Errorf("%w: %w in %s: %w", link.ErrStamps, ErrReserve, s.h.dir, err)
	}
	if !s.h.st.StampFile {
		was := r.Reserved
		r.Reserved = upto
		if err := s.h.saveStamps(); err != nil {
			r.Reserved = was
			fail(err)
		}
		return
	}
	raw, err := s.h.stampBytes(i, upto)
	if err != nil {
		fail(err)
		return
	}
	s.saving = true
	go func() {
		err := s.h.writeStamps(raw)
		s.mu.Lock()
		defer s.mu.Unlock()
		s.saving = false
		if err != nil {
			fail(err)
		} else if r := &s.h.st.Trees[i]; r.Reserved < upto {
			r.Reserved = upto
		}
		s.done.Broadcast()
	}()
}
