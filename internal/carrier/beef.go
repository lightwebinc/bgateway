package carrier

import (
	"fmt"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/shard-common/objfmt"
)

// Object bounds on the plane.
const (
	// MaxObjectOpen is the open-class object bound (1 MiB).
	MaxObjectOpen = 1 << 20
	// MaxObjectAuthenticated is the authenticated-lane object bound (8 MiB).
	MaxObjectAuthenticated = 8 << 20
)

// tree returns the carrier's parent tree, which must carry a Merkle proof.
func tree(carrier *transaction.Transaction) (*transaction.Transaction, error) {
	if carrier == nil || len(carrier.Inputs) != 1 || carrier.Inputs[0].SourceTransaction == nil {
		return nil, fmt.Errorf("%w: carrier without its tree attached", ErrShape)
	}
	t := carrier.Inputs[0].SourceTransaction
	if t.MerklePath == nil {
		return nil, ErrUnproven
	}
	return t, nil
}

// AtomicBEEF encodes a carrier with its full ancestry as Atomic BEEF (BRC-95):
// the proven tree with its BUMP, then the carrier. It is the form for the
// first batch a router sees from a tree.
func AtomicBEEF(carrier *transaction.Transaction) ([]byte, error) {
	if _, err := tree(carrier); err != nil {
		return nil, err
	}
	return carrier.AtomicBEEF(false)
}

// BEEFTxidOnly encodes a carrier as BEEF V2 (BRC-96) whose only other entry is
// the tree as a txid-only parent: no tree bytes and no BUMP. It is the form
// for later batches, once a router holds the tree. go-sdk represents the
// parent as a BeefTx of DataFormat TxIDOnly with KnownTxID set; a reader gets
// the carrier back with input 0's SourceTransaction nil and attaches its
// cached tree before verifying.
func BEEFTxidOnly(carrier *transaction.Transaction) ([]byte, error) {
	if carrier == nil || len(carrier.Inputs) != 1 || carrier.Inputs[0].SourceTXID == nil {
		return nil, fmt.Errorf("%w: want one input", ErrShape)
	}
	b := transaction.NewBeefV2()
	parent := *carrier.Inputs[0].SourceTXID
	b.Transactions[parent] = &transaction.BeefTx{DataFormat: transaction.TxIDOnly, KnownTxID: &parent}
	id := carrier.TxID()
	b.Transactions[*id] = &transaction.BeefTx{DataFormat: transaction.RawTx, Transaction: carrier}
	b.NewestTxID = id
	return b.Bytes()
}

// DecodeBEEF parses an Atomic BEEF or a BEEF V2 object and returns its subject
// transaction (the carrier) with the parsed BEEF. The object is bounded by
// limit before go-sdk's parser sees it.
func DecodeBEEF(obj []byte, limit int) (*transaction.Transaction, *transaction.Beef, error) {
	tx, _, b, err := DecodeBEEFWithID(obj, limit)
	return tx, b, err
}

// DecodeBEEFWithID is DecodeBEEF that also returns the subject's txid, which
// the parse has already computed (it hashes every full transaction to key
// it). The subject is the entry stored under that txid, and full entries are
// only ever stored under their computed txid, so the txid is the carrier's
// own and need not be hashed again.
func DecodeBEEFWithID(obj []byte, limit int) (*transaction.Transaction, *chainhash.Hash, *transaction.Beef, error) {
	if len(obj) > limit {
		return nil, nil, nil, fmt.Errorf("%w: object of %d bytes exceeds %d", ErrShape, len(obj), limit)
	}
	if !objfmt.IsBEEFObject(obj) {
		return nil, nil, nil, fmt.Errorf("%w: not a BEEF object", ErrShape)
	}
	b, tx, id, err := transaction.ParseBeef(obj)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("%w: %v", ErrShape, err)
	}
	if tx == nil || id == nil {
		return nil, nil, nil, fmt.Errorf("%w: BEEF has no subject transaction", ErrShape)
	}
	// Hold the binding the parse promises: the subject is the full entry
	// stored under id.
	if e, ok := b.Transactions[*id]; !ok || e.Transaction != tx {
		return nil, nil, nil, fmt.Errorf("%w: BEEF subject is not the entry under its txid", ErrShape)
	}
	return tx, id, b, nil
}

// Submission wraps a BEEF object in a BRC-149 submission record under one
// topic, for the plane's BEEF ingress lane. The object must fit limit (use
// MaxObjectOpen on the open class).
func Submission(topic string, obj []byte, limit int) ([]byte, error) {
	if len(obj) > limit {
		return nil, fmt.Errorf("%w: object of %d bytes exceeds %d", ErrShape, len(obj), limit)
	}
	if !objfmt.IsBEEFObject(obj) {
		return nil, fmt.Errorf("%w: not a BEEF object", ErrShape)
	}
	return objfmt.EncodeBEEFRecord([]string{topic}, obj)
}
