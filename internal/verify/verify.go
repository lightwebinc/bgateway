package verify

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/record"
)

// Options configure a Verifier.
type Options struct {
	// Tracker answers whether a Merkle root is valid at a height (the
	// router's header source). Required.
	Tracker chaintracker.ChainTracker
	// Path selects the signature path; PathDirect by default.
	Path Path
	// MaxObject bounds the BEEF object; zero means carrier.MaxObjectOpen.
	MaxObject int
	// Cache holds verified trees; nil means NewTreeCache(0, 0).
	Cache *TreeCache
	// Pending holds trees verified on a miss whose carrier has not verified
	// yet; nil means NewPendingCache(0, 0, 0).
	Pending *PendingCache
	// Admit, when set, is asked about the tree's publisher before the spent
	// set and the signature (policy B's publisher rule: a blocked key's
	// batches are dropped at the outpoint lookup). False refuses with
	// ReasonBlocked.
	Admit func(publisher [33]byte) bool
	// MaxRefuted bounds the trees whose refused claim is remembered (the
	// identity hash their registration names), so a later wrong claim on
	// one is refused without a tree check; zero means DefaultMaxRefuted.
	MaxRefuted int
	// Park bounds the txid-only batches the asynchronous API parks while
	// their tree is unknown; zero fields take the defaults
	// (DefaultParkMaxAge and the DefaultMaxParked family).
	Park ParkOptions
	// Source, when set, is asked for a parked batch's tree on a miss.
	Source TreeSource
	// MaxFetches bounds the tree fetches in flight; zero means
	// DefaultMaxFetches. A miss past it queues for a slot (fetchq.go).
	MaxFetches int
	// FetchQueue bounds the trees waiting for a fetch slot (one entry per
	// txid); zero means DefaultFetchQueue. A miss that finds it full starts
	// no fetch (counted as TreeFetchDroppedFull).
	FetchQueue int
	// FetchAttempts bounds the fetches of one tree while its batches wait
	// (the first and its retries); zero means DefaultFetchAttempts.
	FetchAttempts int
	// Known, when set, vouches for claimed publishers the verifier holds no
	// tree of yet (a router's allow list and flow descriptors). A known
	// claim's parked batches are never evicted by an unknown claim's (see
	// Park); it authenticates nothing.
	Known func(pub [33]byte) bool
	// ClaimKeys bounds the claimed publishers' flow keys the check before
	// parking derived and remembers; zero means DefaultClaimKeys.
	ClaimKeys int
	// UnknownDerivationRate and UnknownDerivationBurst bound the flow key
	// derivations the check before parking makes for unknown claims
	// together, per second; zero means DefaultUnknownDerivationRate and
	// DefaultUnknownDerivationBurst.
	UnknownDerivationRate  float64
	UnknownDerivationBurst int
}

// Verifier verifies carriers. It is safe for concurrent use.
type Verifier struct {
	tracker   chaintracker.ChainTracker
	path      Path
	maxObject int
	cache     *TreeCache
	pending   *PendingCache
	refuted   *refutedCache
	admit     func([33]byte) bool
	counters  Counters
	flights   flights

	park          *Park[*parkedBatch]
	source        TreeSource
	maxFetches    int
	maxFetchQueue int
	maxAttempts   int
	fetchMu       sync.Mutex
	// fetching holds the fetches running; fetchQueue and fetchQueued the
	// trees waiting for a slot; fetchRetry the trees waiting out a retry's
	// backoff (fetchq.go).
	fetching    map[chainhash.Hash]struct{}
	fetchQueue  []fetchWait
	fetchQueued map[chainhash.Hash]struct{}
	fetchRetry  map[chainhash.Hash]*time.Timer
	// fetchIdle is closed while no fetch is in flight.
	fetchIdle chan struct{}
	// fetchBackoff is the least time between two fetches of one tree, and
	// the first retry's delay (each later one doubles it).
	fetchBackoff time.Duration
	known        func([33]byte) bool
	// claims is the check before parking's memo of derived flow keys.
	claims *claimKeys
	// base is every fetch's parent context; Close cancels it.
	base   context.Context
	cancel context.CancelFunc
	closed atomic.Bool
}

// parkedBatch is a txid-only batch waiting for its tree: what the pipeline
// needs to run again from the top, and where its result goes.
type parkedBatch struct {
	ctx     context.Context
	object  []byte
	topic   string
	topicID *[32]byte
	done    func(*Batch, error)
	// pre is the signature check the batch passed before it parked.
	pre *preSig
}

// New returns a Verifier.
func New(o Options) (*Verifier, error) {
	if o.Tracker == nil {
		return nil, errors.New("verify: a chain tracker is required")
	}
	if o.Path != PathDirect && o.Path != PathInterpreter {
		return nil, fmt.Errorf("verify: unknown path %d", o.Path)
	}
	v := &Verifier{tracker: o.Tracker, path: o.Path, maxObject: o.MaxObject, cache: o.Cache, pending: o.Pending, refuted: newRefutedCache(o.MaxRefuted), admit: o.Admit,
		source: o.Source, maxFetches: o.MaxFetches, maxFetchQueue: o.FetchQueue, maxAttempts: o.FetchAttempts,
		fetching: make(map[chainhash.Hash]struct{}), fetchQueued: make(map[chainhash.Hash]struct{}),
		fetchRetry: make(map[chainhash.Hash]*time.Timer), known: o.Known,
		claims: newClaimKeys(o.ClaimKeys, o.UnknownDerivationRate, o.UnknownDerivationBurst)}
	if v.maxFetches <= 0 {
		v.maxFetches = DefaultMaxFetches
	}
	if v.maxFetchQueue <= 0 {
		v.maxFetchQueue = DefaultFetchQueue
	}
	if v.maxAttempts <= 0 {
		v.maxAttempts = DefaultFetchAttempts
	}
	v.park = NewPark(o.Park, v.dropParked)
	v.fetchBackoff = max(v.park.Options().MaxAge/FetchBackoffDiv, minFetchBackoff)
	v.base, v.cancel = context.WithCancel(context.Background())
	v.fetchIdle = make(chan struct{})
	close(v.fetchIdle)
	if v.maxObject <= 0 {
		v.maxObject = carrier.MaxObjectOpen
	}
	if v.maxObject > carrier.MaxObjectAuthenticated {
		return nil, fmt.Errorf("verify: object bound %d exceeds %d", v.maxObject, carrier.MaxObjectAuthenticated)
	}
	if v.cache == nil {
		v.cache = NewTreeCache(0, 0)
	}
	if v.pending == nil {
		v.pending = NewPendingCache(0, 0, 0)
	}
	return v, nil
}

// Counters returns the verifier's counters.
func (v *Verifier) Counters() *Counters { return &v.counters }

// Cache returns the verifier's tree cache.
func (v *Verifier) Cache() *TreeCache { return v.cache }

// Pending returns the verifier's pending-tree cache.
func (v *Verifier) Pending() *PendingCache { return v.pending }

// Path returns the configured signature path.
func (v *Verifier) Path() Path { return v.path }

// MaxObject returns the object bound.
func (v *Verifier) MaxObject() int { return v.maxObject }

// Batch is a verified batch.
type Batch struct {
	Publisher    [33]byte
	PublisherKey *ec.PublicKey
	Topic        string
	Seq          uint64
	Mode         record.Mode
	Packets      [][]byte
	Created      uint64
	// Tree and Output are the funding outpoint the carrier spent.
	Tree   chainhash.Hash
	Output uint32
	// Carrier is the carrier's txid.
	Carrier      chainhash.Hash
	Registration carrier.Registration
	// Object is the verified BEEF object, for BEEF-through. It aliases the
	// caller's buffer.
	Object []byte
}

// Verify verifies a BEEF object whose topic is not known to the caller.
func (v *Verifier) Verify(ctx context.Context, object []byte) (*Batch, error) {
	return v.run(ctx, object, "", nil)
}

// VerifyTopic verifies a BEEF object delivered under topic; the record's
// topic must equal it.
func (v *Verifier) VerifyTopic(ctx context.Context, object []byte, topic string) (*Batch, error) {
	return v.run(ctx, object, topic, nil)
}

// VerifyDelivery verifies one whole BRC-149 delivery record (TopicID, length,
// payload). The payload is a submission record (its topics named) or a bare
// object; the delivery's TopicID must name one of the record's topics, and
// the batch record's topic must be that name (or hash to the TopicID for a
// bare object).
func (v *Verifier) VerifyDelivery(ctx context.Context, rec []byte) (b *Batch, err error) {
	defer v.recoverInto(&b, &err)
	obj, topic, topicID, r := v.splitDelivery(rec)
	if r != nil {
		return nil, v.refused(r)
	}
	return v.run(ctx, obj, topic, topicID)
}

// splitDelivery frames a delivery record and finds the object and the topic
// it must carry: a name, or for a bare object the TopicID.
func (v *Verifier) splitDelivery(rec []byte) (obj []byte, topic string, topicID *[32]byte, r *Refusal) {
	if len(rec) > objfmt.BEEFDeliveryHeaderSize+objfmt.BEEFRecordMaxEnvelope+v.maxObject {
		return nil, "", nil, refuse(ReasonOversize, fmt.Errorf("delivery record of %d bytes", len(rec)))
	}
	id, payload, n, derr := objfmt.DecodeBEEFDelivery(rec)
	if derr != nil || n != len(rec) {
		return nil, "", nil, refuse(ReasonDelivery, fmt.Errorf("framing: %v (%d of %d bytes)", derr, n, len(rec)))
	}
	obj, topics, serr := objfmt.SplitBEEFPayload(payload)
	if serr != nil {
		return nil, "", nil, refuse(ReasonDelivery, serr)
	}
	if topics == nil {
		return obj, "", &id, nil
	}
	for _, t := range topics {
		if objfmt.TopicID(t) == id {
			return obj, t, nil, nil
		}
	}
	return nil, "", nil, refuse(ReasonDelivery, errors.New("delivery TopicID names none of the record's topics"))
}

func (v *Verifier) recoverInto(b **Batch, err *error) {
	if p := recover(); p != nil {
		*b = nil
		*err = v.refused(refuse(ReasonPanic, fmt.Errorf("%v", p)))
	}
}

func (v *Verifier) refused(r *Refusal) *Refusal {
	v.counters.refused[r.Reason].Add(1)
	return r
}

// run is the synchronous pipeline: a txid-only batch whose tree is unknown
// is refused at once (ReasonTreeMiss). A tree it makes known releases any
// batches parked for it.
func (v *Verifier) run(ctx context.Context, object []byte, topic string, topicID *[32]byte) (*Batch, error) {
	var c checked
	b, r := v.attempt(ctx, object, topic, topicID, nil, &c)
	b, err := v.settle(b, r)
	v.wake(&c)
	return b, err
}

// settle counts one outcome.
func (v *Verifier) settle(b *Batch, r *Refusal) (*Batch, error) {
	if r != nil {
		return nil, v.refused(r)
	}
	v.counters.Accepted.Add(1)
	return b, nil
}

// attempt is verify with a panic recovered into ReasonPanic.
func (v *Verifier) attempt(ctx context.Context, object []byte, topic string, topicID *[32]byte, hint *Tree, c *checked) (b *Batch, r *Refusal) {
	defer func() {
		if p := recover(); p != nil {
			b, r = nil, refuse(ReasonPanic, fmt.Errorf("%v", p))
			c.wait = nil
		}
	}()
	return v.verify(ctx, object, topic, topicID, hint, c)
}

// checked is what one pass of the pipeline learned beside its result.
type checked struct {
	// treeID is the funding tree the carrier spends, once parsed.
	treeID chainhash.Hash
	// tree is that tree once known (held, pending, or verified by this
	// pass), even when the batch was then refused.
	tree *Tree
	// retired: the tree is retired.
	retired bool
	// wait is the decoded carrier when the refusal is ReasonTreeMiss for
	// a txid-only carrier whose tree is unknown, or (queued) for a carrier
	// whose tree is known but has batches queued: the batch may park.
	wait *transaction.Transaction
	// async is an input: a fresh arrival on the asynchronous API, which
	// queues behind its tree's parked batches (Park.Queued) to keep
	// arrival order.
	async bool
	// queued: the refusal is that queueing, not a miss.
	queued bool
	// pre is an input on release (and on a queued batch verified at once):
	// the signature check the batch passed before it parked, which stands
	// for a tree whose output is exactly the one it assumed.
	pre *preSig
	// final: the batch was refused by the check before parking; it is not
	// verified again.
	final bool
}

// queue marks a batch whose tree is known to join its tree's queue.
func (c *checked) queue(tx *transaction.Transaction, treeID chainhash.Hash) *Refusal {
	c.wait, c.queued = tx, true
	return refuse(ReasonTreeMiss, fmt.Errorf("tree %s: queued behind its parked batches", treeID))
}

// verify runs the pipeline on one object. hint, when set, is a tree that
// passed the full tree check (a fetch) and stands in for a tree the object
// does not carry and the caches no longer hold.
func (v *Verifier) verify(ctx context.Context, object []byte, topic string, topicID *[32]byte, hint *Tree, c *checked) (_ *Batch, r *Refusal) {
	// A refusal made once the tree is known names its publisher (the
	// derivation bound it), for per-publisher metering.
	var t *Tree
	defer func() {
		if t != nil {
			c.tree = t
		}
		if r != nil && t != nil {
			r.Publisher, r.HasPublisher = t.Publisher, true
		}
	}()

	// 1. Length guard and object bound, then the structural guard.
	if len(object) > v.maxObject {
		return nil, refuse(ReasonOversize, fmt.Errorf("object of %d bytes exceeds %d", len(object), v.maxObject))
	}
	if !objfmt.IsBEEFObject(object) {
		return nil, refuse(ReasonMalformed, errors.New("not a BEEF object"))
	}
	if err := guardBEEF(object); err != nil {
		return nil, refuse(ReasonMalformed, err)
	}

	// 2. Decode; the subject is the carrier, and its txid is the one the
	// parse computed (Batch.Carrier reuses it: no second hash).
	tx, carrierID, _, err := carrier.DecodeBEEFWithID(object, v.maxObject)
	if err != nil {
		return nil, refuse(ReasonMalformed, err)
	}
	if len(tx.Inputs) != 1 || len(tx.Outputs) != 1 || tx.Inputs[0] == nil || tx.Inputs[0].SourceTXID == nil || tx.Outputs[0] == nil {
		return nil, refuse(ReasonShape, errors.New("want one input and one output"))
	}
	// A carrier is never mined: a proof on it is forged.
	if tx.MerklePath != nil {
		return nil, refuse(ReasonShape, carrier.ErrProven)
	}
	in := tx.Inputs[0]
	treeID, vout := *in.SourceTXID, in.SourceTxOutIndex
	c.treeID = treeID
	if vout >= carrier.MaxTreeOutputs {
		return nil, refuse(ReasonNotFunding, fmt.Errorf("output %d is past any tree", vout))
	}

	// 3. Tree membership: a held tree, a pending tree (verified, no carrier
	// signed yet), or verify the tree the BEEF carries. A tree verified on a
	// miss goes to the pending cache, and to the held cache only once a
	// carrier's signature verifies, so an unsigned carrier never evicts a
	// held tree, and copies of an unsigned carrier cost the tree check once.
	var rec *record.Record
	var st Lookup
	t, st = v.cache.Get(treeID)
	pending := false
	switch st {
	case Retired:
		c.retired = true
		return nil, refuse(ReasonTreeRetired, nil)
	case Present:
		if c.async && v.park.Queued(treeID) {
			return nil, c.queue(tx, treeID)
		}
		v.counters.CacheHits.Add(1)
	case Absent:
		if t = v.pending.Get(treeID); t != nil {
			if v.cache.Stale(t.Height) {
				return nil, refuse(ReasonTreeRetired, nil)
			}
			if c.async && v.park.Queued(treeID) {
				return nil, c.queue(tx, treeID)
			}
			v.counters.PendingHits.Add(1)
			pending = true
			break
		}
		parent := in.SourceTransaction
		if parent == nil {
			if hint != nil && hint.Txid == treeID {
				t = hint
				if v.cache.Stale(t.Height) {
					return nil, refuse(ReasonTreeRetired, nil)
				}
				pending = true
				break
			}
			c.wait = tx
			return nil, refuse(ReasonTreeMiss, fmt.Errorf("tree %s", treeID))
		}
		// Before any tree work: the outpoint must name an output of the
		// attached tree that carries output 0's lock. The registration
		// output, change and anything past the tree are refused here for
		// the price of a byte compare.
		if int(vout) >= len(parent.Outputs) || !carrier.SameLock(parent.Outputs[vout], parent.Outputs[0]) {
			return nil, refuse(ReasonNotFunding, fmt.Errorf("output %d of the attached tree is not funding-shaped", vout))
		}
		parentID := parent.TxID()
		if *parentID != treeID {
			return nil, refuse(ReasonShape, errors.New("attached tree is not the spent txid"))
		}
		// The tree's owner is claimed by the record; decode it now (once,
		// on a miss) to learn the claim.
		var r *Refusal
		if rec, r = decodeRecord(tx); r != nil {
			return nil, r
		}
		// A blocked claim is dropped before the tree costs a derivation.
		if v.admit != nil && !v.admit(rec.Publisher) {
			return nil, refuse(ReasonBlocked, nil)
		}
		// A claim an earlier check on this tree already refutes costs a
		// 32-byte compare, not a tree check.
		if r := v.refuted.refute(treeID, rec.Publisher); r != nil {
			v.counters.RefutedHits.Add(1)
			return nil, r
		}
		// The claimed height is checked against the retired watermark before
		// any work; a lie can only get the tree refused.
		if parent.MerklePath != nil && v.cache.Stale(parent.MerklePath.BlockHeight) {
			return nil, refuse(ReasonTreeRetired, nil)
		}
		checked, r := v.checkTree(ctx, parent, parentID, rec.Publisher)
		if r != nil {
			return nil, r
		}
		t = checked
		v.pending.Put(t)
		pending = true
	}
	if int(vout) >= t.M {
		return nil, refuse(ReasonNotFunding, fmt.Errorf("output %d of a %d-output tree", vout, t.M))
	}
	if v.admit != nil && !v.admit(t.Publisher) {
		return nil, refuse(ReasonBlocked, nil)
	}

	// 4. Spent set. A pending tree's is empty; MarkSpent below decides.
	if !pending && v.cache.Spent(treeID, vout) {
		return nil, refuse(ReasonDoubleSpend, fmt.Errorf("%s:%d", treeID, vout))
	}

	// 5. Non-final, fee zero, output 0 a record under the tree's key. The
	// source output comes from the cache, never from the object, and the
	// record lock's key is compared with the cached key's bytes, not parsed.
	in.SourceTransaction = nil
	in.SetSourceTxOutput(&transaction.TransactionOutput{Satoshis: t.Value(vout), LockingScript: t.Lock})
	p, err := carrier.ParseCarrierUnder(tx, t.FlowKey, t.flowKey[:], t.Value(vout))
	if err != nil {
		return nil, carrierRefusal(err)
	}

	// 6. The one ECDSA verification. A batch released from the park made it
	// before it parked, over these same bytes (the park keeps them) and an
	// assumed spent output: when the tree's output is exactly that one (the
	// same lock bytes and value), the sighash is the same and the check
	// stands (prepark.go).
	if c.pre.stands(t.Lock, t.Value(vout)) {
		v.counters.SignaturesCarried.Add(1)
	} else if r := v.checkSignature(tx, t.FlowKey, t.Lock, t.Value(vout)); r != nil {
		return nil, r
	}

	// A verified carrier promotes its pending tree.
	if pending {
		_, ins, added := v.cache.Insert(t)
		v.pending.Remove(treeID)
		if ins == Retired {
			return nil, refuse(ReasonTreeRetired, nil)
		}
		if added {
			v.counters.TreesVerified.Add(1)
		}
	}

	// The signed spend consumes the output, whatever the record holds.
	switch st, fresh := v.cache.MarkSpent(treeID, vout); {
	case st == Retired:
		return nil, refuse(ReasonTreeRetired, nil)
	case st != Present:
		return nil, refuse(ReasonTreeMiss, errors.New("tree dropped during verification"))
	case !fresh:
		return nil, refuse(ReasonDoubleSpend, fmt.Errorf("%s:%d", treeID, vout))
	}

	// 7. The record, its publisher and its topic. On a miss the record was
	// decoded strictly above, since its claim chose the tree check. On a
	// held or pending tree the verifier already holds the publisher's key,
	// parsed strictly and bound to the tree by its derivation, so the
	// record's publisher bytes are compared with it instead of parsed again
	// (record.DecodeTrusted: every other record rule still runs).
	if rec == nil {
		var r *Refusal
		if rec, r = decodeRecordUnder(p.Record, t.Publisher[:]); r != nil {
			return nil, r
		}
	}
	if rec.Publisher != t.Publisher {
		return nil, refuse(ReasonWrongPublisher, errors.New("record publisher is not the tree's"))
	}
	if topic != "" && rec.Topic != topic {
		return nil, refuse(ReasonTopic, fmt.Errorf("record topic %q, delivered on %q", rec.Topic, topic))
	}
	if topicID != nil && objfmt.TopicID(rec.Topic) != *topicID {
		return nil, refuse(ReasonTopic, fmt.Errorf("record topic %q is not the delivery's TopicID", rec.Topic))
	}
	return &Batch{
		Publisher:    rec.Publisher,
		PublisherKey: t.PublisherKey,
		Topic:        rec.Topic,
		Seq:          rec.Seq,
		Mode:         rec.Mode,
		Packets:      rec.Packets,
		Created:      rec.Created,
		Tree:         treeID,
		Output:       vout,
		Carrier:      *carrierID,
		Registration: t.Registration,
		Object:       object,
	}, nil
}

func decodeRecord(tx *transaction.Transaction) (*record.Record, *Refusal) {
	_, b, ok := carrier.DecodeRecordLock(tx.Outputs[0].LockingScript)
	if !ok {
		return nil, refuse(ReasonNotRecord, carrier.ErrNotRecord)
	}
	return decodeRecordBytes(b)
}

func decodeRecordBytes(b []byte) (*record.Record, *Refusal) {
	rec, err := record.Decode(b)
	if err != nil {
		return nil, refuse(ReasonRecord, err)
	}
	return rec, nil
}

// decodeRecordUnder decodes a record whose publisher must be the held tree's
// (publisher, a key the tree check parsed and verified): the bytes are
// compared, not parsed. Any other publisher is ReasonWrongPublisher.
func decodeRecordUnder(b, publisher []byte) (*record.Record, *Refusal) {
	rec, err := record.DecodeTrusted(b, publisher)
	switch {
	case errors.Is(err, record.ErrPublisherMismatch):
		return nil, refuse(ReasonWrongPublisher, errors.New("record publisher is not the tree's"))
	case err != nil:
		return nil, refuse(ReasonRecord, err)
	}
	return rec, nil
}

// verifyTree verifies a funding tree once: its BUMP against the headers
// (txid is the tree's, already computed by the caller), its shape (M funding
// outputs under one key, output 0 decoded and the rest compared to it byte
// for byte, then the registration output under the same key and at most a
// change output), and that publisher is the registration's identity and
// derives that key.
func (v *Verifier) verifyTree(ctx context.Context, tree *transaction.Transaction, txid *chainhash.Hash, publisher [33]byte) (*Tree, *Refusal) {
	if tree.MerklePath == nil {
		return nil, refuse(ReasonUnproven, carrier.ErrUnproven)
	}
	ok, err := tree.MerklePath.Verify(ctx, txid, v.tracker)
	if err != nil || !ok {
		return nil, refuse(ReasonBadProof, err)
	}
	sh, err := carrier.ReadTree(tree)
	if err != nil {
		return nil, refuse(ReasonNotTree, err)
	}
	// The claim, cheapest check first: the registration names the identity
	// (one SHA-256), then the key parses strictly and derives the tree's key.
	// Everything above is the same for every claim, so a refused claim
	// leaves the registration's identity hash behind: a later wrong claim on
	// this tree is refused without the BUMP or the scan. A claim that hashes
	// to the identity is its preimage, the only claim that can pass, so its
	// failure refutes every claim.
	id := sh.Registration.IdentityHash
	if id != sha256.Sum256(publisher[:]) {
		v.refuted.put(*txid, id, false)
		return nil, refuse(ReasonWrongPublisher, errors.New("registration names another identity"))
	}
	if _, err := secp256k1.ParsePubKey(publisher[:]); err != nil {
		v.refuted.put(*txid, id, true)
		return nil, refuse(ReasonWrongPublisher, err)
	}
	pub, err := ec.PublicKeyFromBytes(publisher[:])
	if err != nil {
		v.refuted.put(*txid, id, true)
		return nil, refuse(ReasonWrongPublisher, err)
	}
	want, err := carrier.ExpectedFlowKey(pub)
	if err != nil || !want.IsEqual(sh.FlowKey) {
		v.refuted.put(*txid, id, true)
		return nil, refuse(ReasonWrongPublisher, errors.New("publisher does not derive the tree's key"))
	}
	t := &Tree{
		Txid:         *txid,
		Height:       tree.MerklePath.BlockHeight,
		Publisher:    publisher,
		PublisherKey: pub,
		FlowKey:      sh.FlowKey,
		flowKey:      sh.FlowKeyBytes,
		Lock:         sh.Lock,
		M:            sh.M,
		Registration: sh.Registration,
		uniform:      tree.Outputs[0].Satoshis,
	}
	if v.cache.Stale(t.Height) {
		return nil, refuse(ReasonTreeRetired, nil)
	}
	for i := 1; i < t.M; i++ {
		o := tree.Outputs[i]
		if o.Satoshis != t.uniform && t.values == nil {
			t.values = make([]uint64, t.M)
			for j := 0; j < i; j++ {
				t.values[j] = tree.Outputs[j].Satoshis
			}
		}
		if t.values != nil {
			t.values[i] = o.Satoshis
		}
	}
	return t, nil
}

// checkTree is verifyTree with concurrent misses on one tree and publisher
// coalesced, counting each verification actually run.
func (v *Verifier) checkTree(ctx context.Context, tree *transaction.Transaction, txid *chainhash.Hash, publisher [33]byte) (*Tree, *Refusal) {
	return v.flights.do(flightKey{*txid, publisher}, func() (*Tree, *Refusal) {
		v.counters.TreeChecks.Add(1)
		return v.verifyTree(ctx, tree, txid, publisher)
	})
}

// AddTree verifies a tree fetched out of band (by lookup, after a
// ReasonTreeMiss refusal) for publisher, and caches it. A tree already held
// keeps its spent set; a tree already pending is promoted without a second
// check.
func (v *Verifier) AddTree(ctx context.Context, tree *transaction.Transaction, publisher *ec.PublicKey) (*Tree, error) {
	if tree == nil || publisher == nil {
		return nil, errors.New("verify: nil tree or publisher")
	}
	var p [33]byte
	copy(p[:], publisher.Compressed())
	txid := tree.TxID()
	if t, st := v.cache.Get(*txid); st == Present {
		if t.Publisher != p {
			return nil, refuse(ReasonWrongPublisher, errors.New("tree held for another publisher"))
		}
		v.wake(&checked{treeID: *txid, tree: t})
		return t, nil
	} else if st == Retired {
		return nil, refuse(ReasonTreeRetired, nil)
	}
	t := v.pending.Get(*txid)
	switch {
	case t != nil && t.Publisher != p:
		// The registration binds a tree to one identity.
		return nil, refuse(ReasonWrongPublisher, errors.New("tree pending for another publisher"))
	case t == nil:
		if r := v.refuted.refute(*txid, p); r != nil {
			v.counters.RefutedHits.Add(1)
			return nil, r
		}
		var r *Refusal
		if t, r = v.checkTree(ctx, tree, txid, p); r != nil {
			return nil, r
		}
	}
	held, st, added := v.cache.Insert(t)
	v.pending.Remove(*txid)
	if st == Retired {
		return nil, refuse(ReasonTreeRetired, nil)
	}
	if added {
		v.counters.TreesVerified.Add(1)
	}
	if held.Publisher != p {
		return nil, refuse(ReasonWrongPublisher, errors.New("tree held for another publisher"))
	}
	v.wake(&checked{treeID: *txid, tree: held})
	return held, nil
}
