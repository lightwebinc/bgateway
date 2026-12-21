package realtree

import (
	"context"
	"fmt"
	"net/netip"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bgateway/internal/pubsink"
)

// DefaultReserve is how many outputs a Source reserves in the state file at
// a time: a crash wastes at most this many of a tree's outputs, and the
// file is written once per this many batches.
const DefaultReserve = 16

// Source hands the home's proven trees to a pubsink.Publisher (its
// TreeSource), oldest first and each once per run, and reserves their
// outputs in the home's state file before they are spent, so no output is
// spent twice across runs: a router refuses a second carrier on one output
// as a double spend. It never mints. It is not safe for concurrent use,
// like the Publisher it serves.
type Source struct {
	h       *Home
	reserve int
	// base is where each tree handed out this run started: outputs below it
	// were taken by an earlier run.
	base map[string]int
}

var _ pubsink.TreeSource = (*Source)(nil)

// Source returns a TreeSource over the home's trees.
func (h *Home) Source() *Source {
	return &Source{h: h, reserve: DefaultReserve, base: map[string]int{}}
}

// NextTree returns the oldest proven tree with outputs left that this run
// has not had yet, starting at its first output no run has taken.
func (s *Source) NextTree(context.Context) (*pubsink.SourceTree, error) {
	for i := range s.h.st.Trees {
		r := &s.h.st.Trees[i]
		if !r.Proven() || r.Reserved >= r.Outputs || r.SheetKey != "" {
			continue // a version 2 sheet is spent by Stamps, not here
		}
		if _, had := s.base[r.Txid]; had {
			continue
		}
		tx, err := r.Transaction()
		if err != nil {
			return nil, err
		}
		addr, err := netip.ParseAddr(r.Address)
		if err != nil {
			return nil, fmt.Errorf("realtree: tree %s address: %w", r.Txid, err)
		}
		s.base[r.Txid] = r.Reserved
		return &pubsink.SourceTree{Tx: tx, M: r.Outputs, Next: r.Reserved, Height: r.Height, Certified: addr}, nil
	}
	return nil, fmt.Errorf("%w in %s (bgw-pub chain mint mints one)", ErrNoTree, s.h.dir)
}

// Use reserves output vout of tree txid before a carrier spends it, writing
// the reservation (DefaultReserve outputs at a time) to the state file
// first. It refuses an output an earlier run took.
func (s *Source) Use(txid chainhash.Hash, vout int) error {
	id := txid.String()
	r, ok := s.h.tree(id)
	base, handed := s.base[id]
	if !ok || !handed {
		return fmt.Errorf("realtree: tree %s was not handed out by this source", id)
	}
	if vout < base || vout >= r.Outputs {
		return fmt.Errorf("realtree: tree %s output %d is not free (this run has outputs %d to %d)", id, vout, base, r.Outputs-1)
	}
	if vout < r.Reserved {
		return nil
	}
	was := r.Reserved
	r.Reserved = min(r.Outputs, vout+s.reserve)
	if err := s.h.save(); err != nil {
		r.Reserved = was // the disk does not show it: the next Use tries again
		return err
	}
	return nil
}
