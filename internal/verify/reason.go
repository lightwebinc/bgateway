package verify

import (
	"fmt"
	"sync/atomic"
)

// Reason is why a batch was refused.
type Reason uint8

// Refusal reasons, in pipeline order.
const (
	ReasonNone Reason = iota
	// ReasonDelivery: the delivery record's framing is malformed, or its
	// TopicID names none of the submission record's topics.
	ReasonDelivery
	// ReasonOversize: the object exceeds the configured object bound.
	ReasonOversize
	// ReasonMalformed: the object is not a parseable BEEF object.
	ReasonMalformed
	// ReasonShape: the subject is not a one-input, one-output carrier, or it
	// carries a Merkle proof of its own (a carrier is never mined).
	ReasonShape
	// ReasonTreeRetired: the tree was evicted from the cache; its spent set is
	// gone, so its carriers are refused rather than replayable.
	ReasonTreeRetired
	// ReasonTreeMiss: the tree is not cached and the BEEF carries it as a
	// txid only. The synchronous API refuses at once; the asynchronous API
	// parks the batch and refuses it so only when its tree has not arrived
	// (in a tree-carrying batch, by AddTree or by a TreeSource fetch) within
	// the park's age. The harness's logs use the same name.
	ReasonTreeMiss
	// ReasonParkFull: a parked batch was evicted by a park bound (entries,
	// bytes, per publisher, per tree, or the unknown claims' share), or the
	// batch could not be parked at all (larger than the whole byte bound,
	// an unknown claim's batch with no room in its share, or one whose flow
	// key the check before parking could not derive within the unknown
	// claims' budget).
	ReasonParkFull
	// ReasonUnproven: the tree came in full but without a BUMP.
	ReasonUnproven
	// ReasonBadProof: the tree's BUMP does not verify against the headers.
	ReasonBadProof
	// ReasonNotTree: the parent is not a funding tree (tags, one key, the
	// registration output).
	ReasonNotTree
	// ReasonWrongPublisher: the claimed publisher does not derive the tree's
	// key or its registration, or the record's publisher is not the tree's.
	ReasonWrongPublisher
	// ReasonNotFunding: input 0 spends an output that is not a funding
	// output of its tree (the registration or change output, or past M).
	ReasonNotFunding
	// ReasonBlocked: the publisher is refused by the admission hook (policy
	// B's publisher rule, run before any signature).
	ReasonBlocked
	// ReasonDoubleSpend: the tree output was already spent by an accepted
	// carrier (a postage double spend).
	ReasonDoubleSpend
	// ReasonMineable: the carrier is final (nSequence) or its locktime is
	// early, so it could be mined.
	ReasonMineable
	// ReasonNotRecord: output 0 is not a record PushDrop, or it is locked to
	// a key other than the tree's.
	ReasonNotRecord
	// ReasonFee: output 0 does not carry the whole input value.
	ReasonFee
	// ReasonSignature: the unlocking script is not one canonical
	// SIGHASH_ALL|FORKID signature, or the signature does not verify.
	ReasonSignature
	// ReasonRecord: the batch record does not decode.
	ReasonRecord
	// ReasonTopic: the record's topic is not the delivery's topic.
	ReasonTopic
	// ReasonPanic: a panic was recovered.
	ReasonPanic
	numReasons
)

var reasonNames = [numReasons]string{
	ReasonNone:           "none",
	ReasonDelivery:       "delivery",
	ReasonOversize:       "oversize",
	ReasonMalformed:      "malformed",
	ReasonShape:          "shape",
	ReasonTreeRetired:    "tree_retired",
	ReasonTreeMiss:       "tree_miss",
	ReasonParkFull:       "park_full",
	ReasonUnproven:       "unproven",
	ReasonBadProof:       "bad_proof",
	ReasonNotTree:        "not_tree",
	ReasonWrongPublisher: "wrong_publisher",
	ReasonNotFunding:     "not_funding",
	ReasonBlocked:        "blocked",
	ReasonDoubleSpend:    "double_spend",
	ReasonMineable:       "mineable",
	ReasonNotRecord:      "not_record",
	ReasonFee:            "fee",
	ReasonSignature:      "signature",
	ReasonRecord:         "record",
	ReasonTopic:          "topic",
	ReasonPanic:          "panic",
}

// String is the reason's metric label value.
func (r Reason) String() string {
	if r < numReasons {
		return reasonNames[r]
	}
	return fmt.Sprintf("reason_%d", uint8(r))
}

// Reasons lists every refusal reason (not ReasonNone), for metrics.
func Reasons() []Reason {
	out := make([]Reason, 0, numReasons-1)
	for r := ReasonNone + 1; r < numReasons; r++ {
		out = append(out, r)
	}
	return out
}

// Refusal is a typed refusal.
type Refusal struct {
	Reason Reason
	Err    error
	// Publisher is the owner of the tree the carrier spends, set
	// (HasPublisher) when the refusal came after the tree was known: held,
	// pending, or verified for its claimed publisher. It is the tree's
	// verified owner, not the record's claim; a forged carrier on a real
	// tree is attributed to the tree's owner, whose tree it abuses.
	Publisher    [33]byte
	HasPublisher bool
}

func (r *Refusal) Error() string {
	if r.Err == nil {
		return "verify: refused: " + r.Reason.String()
	}
	return "verify: refused: " + r.Reason.String() + ": " + r.Err.Error()
}

func (r *Refusal) Unwrap() error { return r.Err }

func refuse(reason Reason, err error) *Refusal { return &Refusal{Reason: reason, Err: err} }

// Counters are the verifier's counters. Every field is safe to read while
// the verifier runs.
type Counters struct {
	refused  [numReasons]atomic.Uint64
	Accepted atomic.Uint64
	// TreesVerified counts trees verified and newly held: a tree is inserted
	// only once a carrier spending it verifies (or AddTree admits it), and a
	// tree already held is not counted again.
	TreesVerified atomic.Uint64
	// TreeChecks counts tree verifications run (BUMP and derivation), after
	// coalescing concurrent misses on one tree; it includes trees whose
	// carrier then failed.
	TreeChecks   atomic.Uint64
	TreesEvicted atomic.Uint64
	CacheHits    atomic.Uint64
	// PendingHits counts batches whose tree was pending: verified on an
	// earlier miss whose carrier did not verify, so no tree check ran.
	PendingHits atomic.Uint64
	// RefutedHits counts batches (and AddTree calls) whose publisher claim
	// an earlier tree check on the same tree already refuted, so no tree
	// check ran.
	RefutedHits atomic.Uint64
	// Signatures counts ECDSA verifications made: one per batch reaching
	// the signature step, before it parks or as it verifies.
	Signatures atomic.Uint64
	// SignaturesCarried counts batches released from the park whose
	// signature, checked before they parked, stood for their tree's output,
	// so no second verification was made.
	SignaturesCarried atomic.Uint64
	// ClaimKeyDerivations counts claimed publishers' flow keys derived for
	// the check before parking (no held tree or remembered key had one);
	// ClaimKeysLimited the unknown claims' batches refused as park_full
	// because the unknown claims' derivation budget was spent.
	ClaimKeyDerivations atomic.Uint64
	ClaimKeysLimited    atomic.Uint64
	// TreeFetches counts tree fetches started on a miss (a TreeSource);
	// TreeFetchFailures those that returned no tree or a tree that failed
	// its check for every parked claim; TreesFetched those whose tree
	// passed the check and released its parked batches.
	TreeFetches       atomic.Uint64
	TreeFetchFailures atomic.Uint64
	TreesFetched      atomic.Uint64
	// TreeFetchEnqueued counts fetches queued because every slot was busy;
	// TreeFetchDroppedFull those neither started nor queued because the
	// queue was full too; TreeFetchRetries fetches started again after a
	// failed one. TreeFetchAbandonedIdle and TreeFetchAbandonedAttempts
	// count queued or retrying fetches given up: every batch parked on the
	// tree was released or expired first, or the tree's attempts were
	// spent.
	TreeFetchEnqueued          atomic.Uint64
	TreeFetchDroppedFull       atomic.Uint64
	TreeFetchRetries           atomic.Uint64
	TreeFetchAbandonedIdle     atomic.Uint64
	TreeFetchAbandonedAttempts atomic.Uint64
	// CallbackPanics counts panics recovered in a caller's done callback
	// (the asynchronous API).
	CallbackPanics atomic.Uint64
}

// Refused returns the count for one reason.
func (c *Counters) Refused(r Reason) uint64 {
	if r >= numReasons {
		return 0
	}
	return c.refused[r].Load()
}
