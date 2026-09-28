package pubsink

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script/interpreter"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
)

// Verifier checks one delivered object. The sink times each call, so the
// router's verifier plugs in here to measure its cost on real arrivals.
// topicID is the TopicID the edge matched; object is the BEEF object (the
// submission record already split off). An implementation must not retain
// object past the call.
type Verifier interface {
	Verify(ctx context.Context, topicID [32]byte, object []byte) error
}

// VerifierFunc adapts a function to Verifier.
type VerifierFunc func(ctx context.Context, topicID [32]byte, object []byte) error

// Verify calls f.
func (f VerifierFunc) Verify(ctx context.Context, topicID [32]byte, object []byte) error {
	return f(ctx, topicID, object)
}

// Verifier errors. ErrProof and ErrScript also match ErrVerify.
var (
	ErrTreeMiss = errors.New("pubsink: txid-only carrier whose tree is not cached")
	ErrVerify   = errors.New("pubsink: carrier failed SPV")
	ErrTracker  = errors.New("pubsink: a chain tracker is required")
	// ErrEncoding refuses an object that is neither Atomic BEEF (BRC-95) nor
	// BEEF V2 (BRC-96), the only two forms the design names.
	ErrEncoding = errors.New("pubsink: object is not Atomic BEEF or BEEF V2")
	// ErrCarrierProven refuses a carrier that carries a Merkle proof of its
	// own. A carrier is non-final and can never be mined, so a proof on it is
	// forged; go-sdk's spv.Verify would take the proof and skip the carrier's
	// input script, which is the one ECDSA signature per batch.
	ErrCarrierProven = errors.New("pubsink: carrier carries a Merkle proof (a non-final carrier is never mined)")
	// ErrProof is a funding tree whose Merkle path the tracker refuses.
	ErrProof = fmt.Errorf("%w: tree Merkle path", ErrVerify)
	// ErrScript is a carrier whose input script (the batch signature) fails.
	ErrScript = fmt.Errorf("%w: input script", ErrVerify)
)

// Verify reasons a receive log line carries (verify_reason).
const (
	ReasonTreeMiss      = "tree_miss"      // txid-only batch before its tree's Atomic batch: reordering or a late repair
	ReasonEncoding      = "encoding"       // not Atomic BEEF or BEEF V2
	ReasonCarrierProven = "carrier_proven" // the carrier carries a Merkle proof
	ReasonProof         = "proof"          // the tree's Merkle path failed
	ReasonScript        = "script"         // the batch signature failed
	ReasonUnproven      = "unproven"       // the tree arrived without a Merkle path
	ReasonShape         = "shape"          // carrier shape, lock, fee or BEEF parse
	ReasonOther         = "other"
)

// VerifyReason classifies a verify error for the receive log; "" for nil.
func VerifyReason(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrTreeMiss):
		return ReasonTreeMiss
	case errors.Is(err, ErrEncoding):
		return ReasonEncoding
	case errors.Is(err, ErrCarrierProven):
		return ReasonCarrierProven
	case errors.Is(err, ErrProof):
		return ReasonProof
	case errors.Is(err, ErrScript):
		return ReasonScript
	case errors.Is(err, carrier.ErrUnproven):
		return ReasonUnproven
	case errors.Is(err, carrier.ErrShape), errors.Is(err, carrier.ErrMineable), errors.Is(err, carrier.ErrNotRecord),
		errors.Is(err, carrier.ErrLock), errors.Is(err, carrier.ErrFee):
		return ReasonShape
	}
	return ReasonOther
}

// DefaultMaxTrees bounds the SPVVerifier's tree cache.
const DefaultMaxTrees = 1024

// SPVVerifier is the harness's stand-in verifier until the router's pipeline
// plugs in. Per object: the encoding (Atomic BEEF or BEEF V2 only), carrier
// shape, refusal of any proof on the carrier itself, the tree (from the
// object, whose Merkle path is checked against Tracker once, or from the
// cache for a txid-only object), the funding lock and zero fee, then the
// interpreter on input 0 against the tree output: the one ECDSA signature
// per batch. It runs the interpreter directly rather than through go-sdk's
// spv.Verify, whose queue skips the scripts of any transaction that carries
// a Merkle path. A tree enters the cache only after a carrier spending it
// verified.
//
// It does not check the publisher's flow derivation, the spent set, or
// policy; the router's pipeline does. A txid-only object whose tree is not
// cached is refused with ErrTreeMiss (not parked): the receive log names that
// reason so the report attributes it to reordering.
type SPVVerifier struct {
	tracker  chaintracker.ChainTracker
	limit    int
	maxTrees int

	mu    sync.Mutex
	trees map[chainhash.Hash]*transaction.Transaction
	order []chainhash.Hash
}

// NewSPVVerifier returns a verifier over tracker. tracker must not be nil
// (go-sdk substitutes a network client for a nil tracker). limit is the
// object bound (zero means carrier.MaxObjectOpen).
func NewSPVVerifier(tracker chaintracker.ChainTracker, limit int) (*SPVVerifier, error) {
	if tracker == nil {
		return nil, ErrTracker
	}
	if limit == 0 {
		limit = carrier.MaxObjectOpen
	}
	return &SPVVerifier{tracker: tracker, limit: limit, maxTrees: DefaultMaxTrees, trees: map[chainhash.Hash]*transaction.Transaction{}}, nil
}

// Trees is the number of cached trees.
func (v *SPVVerifier) Trees() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return len(v.trees)
}

func (v *SPVVerifier) cached(id chainhash.Hash) *transaction.Transaction {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.trees[id]
}

func (v *SPVVerifier) remember(id chainhash.Hash, t *transaction.Transaction) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if _, ok := v.trees[id]; ok {
		return
	}
	if len(v.order) >= v.maxTrees {
		delete(v.trees, v.order[0])
		v.order = v.order[1:]
	}
	v.trees[id] = t
	v.order = append(v.order, id)
}

// Verify implements Verifier.
func (v *SPVVerifier) Verify(ctx context.Context, _ [32]byte, object []byte) error {
	switch w, _ := objfmt.BEEFVersionWord(object); w {
	case objfmt.AtomicBEEFMarker, objfmt.BEEFMarkerV2:
	default:
		return fmt.Errorf("%w: version word %#08x", ErrEncoding, w)
	}
	tx, _, err := carrier.DecodeBEEF(object, v.limit)
	if err != nil {
		return err
	}
	// Before anything else: a proof on the carrier is forged, and must never
	// stand in for its signature.
	if tx.MerklePath != nil {
		return ErrCarrierProven
	}
	if _, err := carrier.ParseCarrier(tx); err != nil {
		return err
	}
	in := tx.Inputs[0]
	treeID := *in.SourceTXID
	tree := v.cached(treeID)
	fresh := false
	switch {
	case tree != nil:
		// Proven when it entered the cache; the router checks a tree once.
	case in.SourceTransaction == nil:
		return fmt.Errorf("%w: %s", ErrTreeMiss, treeID)
	default:
		tree = in.SourceTransaction
		if !tree.TxID().Equal(treeID) {
			return fmt.Errorf("%w: attached tree is not the spent transaction", carrier.ErrShape)
		}
		if tree.MerklePath == nil {
			return carrier.ErrUnproven
		}
		ok, err := tree.MerklePath.Verify(ctx, &treeID, v.tracker)
		if err != nil {
			return fmt.Errorf("%w: %v", ErrProof, err)
		}
		if !ok {
			return ErrProof
		}
		fresh = true
	}
	in.SourceTransaction = tree
	// Re-parse with the source attached: funding lock and zero fee.
	if _, err := carrier.ParseCarrier(tx); err != nil {
		return err
	}
	prev := in.SourceTxOutput()
	if prev == nil {
		return fmt.Errorf("%w: tree has no output %d", carrier.ErrShape, in.SourceTxOutIndex)
	}
	if err := interpreter.NewEngine().Execute(
		interpreter.WithTx(tx, 0, prev),
		interpreter.WithForkID(),
		interpreter.WithAfterGenesis(),
		interpreter.WithAfterChronicle(),
	); err != nil {
		return fmt.Errorf("%w: %v", ErrScript, err)
	}
	if fresh {
		v.remember(treeID, tree)
	}
	return nil
}
