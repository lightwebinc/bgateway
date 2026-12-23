// Package treesource finds a sheet by txid for a router that parked batches
// on a miss.
//
// HTTPTreeSource fetches GET <base>/tree/<txid> returning the sheet as
// Atomic BEEF (BRC-95), the form bgw-pub -tree-listen serves. Every fetch is
// bounded: response size, timeout, one request in flight per txid, a
// negative cache for misses, a rate per known claimed publisher, one shared
// rate for every unknown claim, and a global rate.
//
// A source is not trusted. The router checks a returned sheet as it checks
// one that came with a batch (internal/fabric) before any batch uses it.
package treesource

import (
	"context"
	"errors"
	"fmt"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
)

// TreeSource finds a sheet by txid on a miss. The router calls it from its
// own goroutine, never on the packet path, while the sheet's batches are
// parked. publisher is the unverified claim of the batch that parked for
// the sheet; a source may use it for rate limiting, never for trust.
//
// What a source returns is untrusted: the router checks it before any batch
// uses it.
type TreeSource interface {
	FetchTree(ctx context.Context, txid chainhash.Hash, publisher [33]byte) (*transaction.Transaction, error)
}

// ErrTreeNotFound is a source's answer for a txid it does not know.
var ErrTreeNotFound = errors.New("treesource: tree not found")

// DecodeTreeBEEF decodes a sheet served as Atomic BEEF (BRC-95) whose
// subject must be want and must carry its BUMP. The object is bounded by
// limit and walked by the parse guard before go-sdk's parser sees it. The
// sheet is not verified here; the router does that before using it.
func DecodeTreeBEEF(obj []byte, want chainhash.Hash, limit int) (*transaction.Transaction, error) {
	if len(obj) > limit {
		return nil, fmt.Errorf("treesource: tree object of %d bytes exceeds %d", len(obj), limit)
	}
	if w, _ := objfmt.BEEFVersionWord(obj); w != objfmt.AtomicBEEFMarker {
		return nil, fmt.Errorf("treesource: tree object is not Atomic BEEF (version word %#08x)", w)
	}
	if err := guardBEEF(obj); err != nil {
		return nil, err
	}
	tx, id, _, err := carrier.DecodeBEEFWithID(obj, limit)
	if err != nil {
		return nil, err
	}
	if *id != want {
		return nil, fmt.Errorf("treesource: tree object's subject is %s, not %s", id, want)
	}
	if tx.MerklePath == nil {
		return nil, carrier.ErrUnproven
	}
	return tx, nil
}
