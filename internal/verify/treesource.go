package verify

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
)

// TreeSource finds a funding tree by txid on a miss (design section 3.2:
// "fetch the tree by txid on a miss"). The verifier calls it from its own
// goroutine, never on the packet path, while the tree's txid-only batches
// are parked, with a context that ends when they would expire. publisher is
// the unverified claim of the first batch parked for the tree; a source may
// use it for rate limiting, never for trust.
//
// What a source returns is untrusted: the verifier checks its txid, its
// BUMP against the chain tracker, its shape and its derivation from a
// parked batch's claimed publisher (verifyTree, the same check a
// tree-carrying batch gets) before any batch uses it, and holds it pending,
// never held, until a signed carrier spends it.
type TreeSource interface {
	FetchTree(ctx context.Context, txid chainhash.Hash, publisher [33]byte) (*transaction.Transaction, error)
}

// ErrTreeNotFound is a source's answer for a txid it does not know.
var ErrTreeNotFound = errors.New("verify: tree not found")

// DefaultMaxFetches bounds the tree fetches in flight at once.
const DefaultMaxFetches = 16

// FetchBackoffDiv sets the least time between two fetches of one tree: the
// park's age over this (250 ms at the default 2 s). It is also the first
// retry's delay, and each later retry doubles it (250 ms, then 500 ms), so
// the default attempts all fit in the park's age. It is never below
// minFetchBackoff.
const FetchBackoffDiv = 8

const minFetchBackoff = 10 * time.Millisecond

// DecodeTreeBEEF decodes a tree served as Atomic BEEF (BRC-95) whose subject
// must be want and must carry its BUMP. The object is bounded by limit and
// walked by the parse guard before go-sdk's parser sees it. The tree is not
// verified here; the verifier does that before using it.
func DecodeTreeBEEF(obj []byte, want chainhash.Hash, limit int) (*transaction.Transaction, error) {
	if len(obj) > limit {
		return nil, fmt.Errorf("verify: tree object of %d bytes exceeds %d", len(obj), limit)
	}
	if w, _ := objfmt.BEEFVersionWord(obj); w != objfmt.AtomicBEEFMarker {
		return nil, fmt.Errorf("verify: tree object is not Atomic BEEF (version word %#08x)", w)
	}
	if err := guardBEEF(obj); err != nil {
		return nil, err
	}
	tx, id, _, err := carrier.DecodeBEEFWithID(obj, limit)
	if err != nil {
		return nil, err
	}
	if *id != want {
		return nil, fmt.Errorf("verify: tree object's subject is %s, not %s", id, want)
	}
	if tx.MerklePath == nil {
		return nil, carrier.ErrUnproven
	}
	return tx, nil
}
