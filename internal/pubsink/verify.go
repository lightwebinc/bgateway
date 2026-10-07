package pubsink

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script/interpreter"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/verify"
)

// Verifier checks one delivered object. The sink times each call, so the
// router's verifier plugs in here to measure its cost on real arrivals.
// topicID is the TopicID the edge matched; object is the BEEF object (the
// submission record already split off). An implementation must not retain
// object past the call.
type Verifier interface {
	Verify(ctx context.Context, topicID [32]byte, object []byte) error
}

// Outcome is a parking verifier's result for one object.
type Outcome struct {
	// Err is the verify error; nil when the object verified.
	Err error
	// Parked is how long the object waited for its tree (zero when it never
	// parked).
	Parked time.Duration
	// Cost is the verification's own time, without the wait.
	Cost time.Duration
}

// ParkingVerifier is a Verifier that parks a txid-only object whose tree is
// not known yet, as the router does (verify.Park), instead of refusing it
// at once. done is called exactly once, before VerifyParked returns or
// later from another goroutine; object is retained until then.
type ParkingVerifier interface {
	Verifier
	VerifyParked(ctx context.Context, topicID [32]byte, object []byte, done func(Outcome))
	// Drain waits until nothing is parked and every outcome was delivered.
	Drain(ctx context.Context) error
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
	// ErrParkFull is a parked object evicted by a park bound, or one larger
	// than the park's whole byte bound.
	ErrParkFull = errors.New("pubsink: parked object refused by a park bound")
	ErrVerify   = errors.New("pubsink: carrier failed SPV")
	ErrTracker  = errors.New("pubsink: a chain tracker is required")
	// ErrEncoding refuses an object that is neither Atomic BEEF (BRC-95) nor
	// BEEF V2 (BRC-96), the only two forms a publisher writes.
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
	ReasonTreeMiss      = "tree_miss"      // txid-only batch before its tree's Atomic batch: reordering or a late repair (with parking: its tree did not arrive within the park's age)
	ReasonParkFull      = "park_full"      // parked, then evicted by a park bound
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
	case errors.Is(err, ErrParkFull):
		return ReasonParkFull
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
// policy; the router's pipeline does. Verify refuses a txid-only object
// whose tree is not cached with ErrTreeMiss at once; VerifyParked parks it
// in the router's bounded park (verify.Park, default age
// verify.DefaultParkMaxAge) until a tree-carrying object verifies its tree,
// and refuses it with ErrTreeMiss only if the tree does not arrive in time.
// The receive log names the reason so the report attributes it.
type SPVVerifier struct {
	tracker  chaintracker.ChainTracker
	limit    int
	maxTrees int
	park     *verify.Park[*spvParked]

	mu    sync.Mutex
	trees map[chainhash.Hash]*transaction.Transaction
	order []chainhash.Hash
}

// spvParked is one object waiting for its tree.
type spvParked struct {
	ctx    context.Context
	object []byte
	at     time.Time
	done   func(Outcome)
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
	v := &SPVVerifier{tracker: tracker, limit: limit, maxTrees: DefaultMaxTrees, trees: map[chainhash.Hash]*transaction.Transaction{}}
	v.park = verify.NewPark(verify.ParkOptions{}, v.dropParked)
	return v, nil
}

// SetPark replaces the park's bounds (zero fields take verify's defaults).
// Call it before the first VerifyParked.
func (v *SPVVerifier) SetPark(o verify.ParkOptions) {
	v.park = verify.NewPark(o, v.dropParked)
}

// ParkStats returns the park's counters.
func (v *SPVVerifier) ParkStats() verify.ParkStats { return v.park.Stats() }

// ParkOptions returns the park's bounds as it applies them.
func (v *SPVVerifier) ParkOptions() verify.ParkOptions { return v.park.Options() }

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

// Verify implements Verifier: a txid-only object whose tree is not cached is
// refused at once. A tree it verifies releases the objects parked for it.
func (v *SPVVerifier) Verify(ctx context.Context, _ [32]byte, object []byte) error {
	id, fresh, _, err := v.check(ctx, object)
	if fresh {
		v.release(id)
	}
	return err
}

// VerifyParked implements ParkingVerifier.
func (v *SPVVerifier) VerifyParked(ctx context.Context, _ [32]byte, object []byte, done func(Outcome)) {
	start := time.Now()
	id, fresh, miss, err := v.check(ctx, object)
	if miss != nil {
		if err = v.parkObject(ctx, object, id, miss, done); err == nil {
			return
		}
	}
	done(Outcome{Err: err, Cost: time.Since(start)})
	if fresh {
		v.release(id)
	}
}

// parkObjectOverhead is a generous estimate of one parked object's fixed
// cost beside its bytes.
const parkObjectOverhead = 512

func (v *SPVVerifier) parkObject(ctx context.Context, object []byte, tree chainhash.Hash, miss *transaction.Transaction, done func(Outcome)) error {
	// The park's per-publisher bound counts the record's claimed publisher.
	// The harness measures its own lab publishers, so every claim is
	// treated as known (the router's shares for unknown claims are not
	// needed here).
	var claim [33]byte
	if _, rb, ok := carrier.DecodeRecordLock(miss.Outputs[0].LockingScript); ok {
		if rec, err := record.Decode(rb); err == nil {
			claim = rec.Publisher
		}
	}
	p := &spvParked{ctx: ctx, object: object, at: time.Now(), done: done}
	if !v.park.Put(tree, claim, true, int64(len(object))+parkObjectOverhead, p) {
		return ErrParkFull
	}
	if v.cached(tree) != nil {
		v.release(tree)
	}
	return nil
}

// release verifies every object parked for tree, oldest first.
func (v *SPVVerifier) release(tree chainhash.Hash) {
	v.park.Release(tree, func(p *spvParked) {
		start := time.Now()
		_, _, _, err := v.check(p.ctx, p.object)
		v.park.Released(err == nil)
		p.done(Outcome{Err: err, Parked: start.Sub(p.at), Cost: time.Since(start)})
	})
}

func (v *SPVVerifier) dropParked(p *spvParked, why verify.Reason) {
	err := fmt.Errorf("%w: its tree did not arrive within the park's age", ErrTreeMiss)
	if why == verify.ReasonParkFull {
		err = ErrParkFull
	}
	p.done(Outcome{Err: err, Parked: time.Since(p.at)})
}

// Drain implements ParkingVerifier.
func (v *SPVVerifier) Drain(ctx context.Context) error { return v.park.Wait(ctx) }

// check verifies one object. fresh reports a tree it verified and cached;
// miss is the decoded carrier when the refusal is ErrTreeMiss.
func (v *SPVVerifier) check(ctx context.Context, object []byte) (treeID chainhash.Hash, fresh bool, miss *transaction.Transaction, err error) {
	switch w, _ := objfmt.BEEFVersionWord(object); w {
	case objfmt.AtomicBEEFMarker, objfmt.BEEFMarkerV2:
	default:
		return treeID, false, nil, fmt.Errorf("%w: version word %#08x", ErrEncoding, w)
	}
	tx, _, err := carrier.DecodeBEEF(object, v.limit)
	if err != nil {
		return treeID, false, nil, err
	}
	// Before anything else: a proof on the carrier is forged, and must never
	// stand in for its signature.
	if tx.MerklePath != nil {
		return treeID, false, nil, ErrCarrierProven
	}
	if _, err := carrier.ParseCarrier(tx); err != nil {
		return treeID, false, nil, err
	}
	in := tx.Inputs[0]
	treeID = *in.SourceTXID
	tree := v.cached(treeID)
	switch {
	case tree != nil:
		// Proven when it entered the cache; the router checks a tree once.
	case in.SourceTransaction == nil:
		return treeID, false, tx, fmt.Errorf("%w: %s", ErrTreeMiss, treeID)
	default:
		tree = in.SourceTransaction
		if !tree.TxID().Equal(treeID) {
			return treeID, false, nil, fmt.Errorf("%w: attached tree is not the spent transaction", carrier.ErrShape)
		}
		if tree.MerklePath == nil {
			return treeID, false, nil, carrier.ErrUnproven
		}
		ok, err := tree.MerklePath.Verify(ctx, &treeID, v.tracker)
		if err != nil {
			return treeID, false, nil, fmt.Errorf("%w: %v", ErrProof, err)
		}
		if !ok {
			return treeID, false, nil, ErrProof
		}
		fresh = true
	}
	in.SourceTransaction = tree
	// Re-parse with the source attached: funding lock and zero fee.
	if _, err := carrier.ParseCarrier(tx); err != nil {
		return treeID, false, nil, err
	}
	prev := in.SourceTxOutput()
	if prev == nil {
		return treeID, false, nil, fmt.Errorf("%w: tree has no output %d", carrier.ErrShape, in.SourceTxOutIndex)
	}
	if err := interpreter.NewEngine().Execute(
		interpreter.WithTx(tx, 0, prev),
		interpreter.WithForkID(),
		interpreter.WithAfterGenesis(),
		interpreter.WithAfterChronicle(),
	); err != nil {
		return treeID, false, nil, fmt.Errorf("%w: %v", ErrScript, err)
	}
	if fresh {
		v.remember(treeID, tree)
	}
	return treeID, fresh, nil, nil
}
