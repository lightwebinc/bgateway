// Package treesource finds funding trees by txid for a router that parked
// txid-only batches on a miss (verify.TreeSource; design section 3.2, and
// the R1.1 tree_miss finding in docs/measurements.md section 11).
//
// Two sources:
//
//   - FlowDescTreeSource answers from the flow descriptors the router
//     already loads (-flows): each carries its registering trees' raw
//     transactions and BUMPs, parsed once at startup.
//   - HTTPTreeSource fetches GET <base>/tree/<txid> returning the tree as
//     Atomic BEEF (BRC-95), the form bgw-pub -tree-listen serves. Every
//     fetch is bounded: response size, timeout, one request in flight per
//     txid, a negative cache for misses, a rate per known claimed
//     publisher, one shared rate for every unknown claim, and a global
//     rate.
//
// Neither source is trusted. The verifier checks a returned tree's txid, its
// BUMP against its chain tracker, its shape and its derivation before any
// batch uses it, and holds it pending until a signed carrier spends it.
package treesource

import (
	"context"
	"errors"
	"fmt"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/bcommon/guard"

	"github.com/lightwebinc/bgateway/internal/flowdesc"
	"github.com/lightwebinc/bgateway/internal/verify"
)

// FlowDescTreeSource answers from the registering trees of a set of flow
// descriptors. It is read only once built and safe for concurrent use.
type FlowDescTreeSource struct {
	trees map[chainhash.Hash]flowTree
}

type flowTree struct {
	raw  []byte
	bump []byte
}

// NewFlowDescTreeSource parses every registering tree the descriptors carry.
// The descriptors were bounded when they were loaded (flowdesc: at most
// MaxFiles descriptors of MaxRegistrations each, MaxStoreBytes in all), so
// the index is too.
func NewFlowDescTreeSource(s *flowdesc.Store) (*FlowDescTreeSource, error) {
	if s == nil {
		return nil, errors.New("treesource: nil descriptor store")
	}
	src := &FlowDescTreeSource{trees: make(map[chainhash.Hash]flowTree)}
	for _, d := range s.Descriptors() {
		for i := range d.Registrations {
			reg := &d.Registrations[i]
			if reg.BUMP == nil {
				return nil, fmt.Errorf("treesource: publisher %x tree %s has no BUMP", d.Publisher, reg.Txid)
			}
			tx, err := transaction.NewTransactionFromBytes(reg.Tx)
			if err != nil {
				return nil, fmt.Errorf("treesource: publisher %x tree %s: %w", d.Publisher, reg.Txid, err)
			}
			if *tx.TxID() != reg.Txid {
				return nil, fmt.Errorf("treesource: publisher %x tree %s does not hash to its txid", d.Publisher, reg.Txid)
			}
			src.trees[reg.Txid] = flowTree{raw: reg.Tx, bump: reg.BUMP.Bytes()}
		}
	}
	return src, nil
}

// Len is the number of trees the source knows.
func (s *FlowDescTreeSource) Len() int { return len(s.trees) }

// FetchTree implements verify.TreeSource: a fresh copy of the tree with its
// BUMP attached, or verify.ErrTreeNotFound.
func (s *FlowDescTreeSource) FetchTree(_ context.Context, txid chainhash.Hash, _ [33]byte) (*transaction.Transaction, error) {
	ft, ok := s.trees[txid]
	if !ok {
		return nil, verify.ErrTreeNotFound
	}
	tx, err := transaction.NewTransactionFromBytes(ft.raw)
	if err != nil {
		return nil, err
	}
	if tx.MerklePath, err = guard.ParseBUMP(ft.bump, flowdesc.MaxBUMPBytes); err != nil {
		return nil, err
	}
	return tx, nil
}

// Sources asks each source in turn and returns the first tree found.
type Sources []verify.TreeSource

// FetchTree implements verify.TreeSource.
func (ss Sources) FetchTree(ctx context.Context, txid chainhash.Hash, publisher [33]byte) (*transaction.Transaction, error) {
	err := verify.ErrTreeNotFound
	for _, s := range ss {
		tx, e := s.FetchTree(ctx, txid, publisher)
		if e == nil && tx != nil {
			return tx, nil
		}
		if e != nil && !errors.Is(e, verify.ErrTreeNotFound) {
			err = e
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
	return nil, err
}
