package verify

import (
	"errors"
	"sync"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/decred/dcrd/dcrec/secp256k1/v4"

	"github.com/lightwebinc/bgateway/internal/carrier"
)

// Verify before parking. A txid-only batch whose tree is unknown is checked
// before it parks, so a forger naming a real publisher cannot take that
// publisher's share of the park.
//
// The input signature is SIGHASH_ALL|FORKID (BIP143 style), and its preimage
// includes the spent output's locking script and value, which only the
// tree holds. Both are still known if the claim is true: the funding lock is
// fixed by the claimed publisher's flow key (`<flow> OP_CHECKSIG "gw\x01"
// OP_DROP`), and a carrier's fee is zero, so the spent value is output 0's.
// So before the batch parks the verifier checks, under the claimed
// publisher's flow key: the carrier's shape and non-finality, output 0 a
// record lock under that key, and the ONE input signature over that assumed
// spent output. A batch that fails is refused with the reason the pipeline
// gives (signature for a bad signature) and never parked.
//
// What this proves before the tree arrives: the holder of the claimed
// publisher's identity key signed this exact carrier (its outpoint, its
// record, its locktime) as a spend of an output locked to its flow key and
// holding output 0's value. What it does not prove, and the release still
// checks: that the tree exists and is mined (its BUMP against the headers),
// that it is a funding tree registered to that publisher, that the named
// output is one of its funding outputs, holds exactly that lock and value,
// and is unspent. A copy of a genuine batch passes the check too (it is the
// publisher's signature); the spent set refuses the second on release, and
// through the plane a byte-identical copy is dropped by ContentID dedup.
//
// The result is carried to release: the parked batch keeps its bytes (the
// caller does not reuse them), so when the tree's output is exactly the
// assumed one (the same lock bytes and value) the signature stands and is
// not verified again. Otherwise it is verified again under the tree.
//
// The claimed publisher's flow key comes from a tree of that publisher the
// verifier holds, then from a small memo of keys derived before, and only
// then from the derivation (bcommon's, whose big-integer arithmetic costs
// more CPU than one ECDSA verification). Unknown claims share a derivation
// budget, so records under
// fresh random claims cannot buy one derivation each; past it such a batch
// is refused as park_full, like an unknown claim's batch with no room in its
// share.

// Defaults of the pre-park check.
const (
	// DefaultClaimKeys bounds the derived flow keys remembered.
	DefaultClaimKeys = 1024
	// DefaultUnknownDerivationRate and DefaultUnknownDerivationBurst bound
	// the derivations made for unknown claims together, per second.
	DefaultUnknownDerivationRate  = 64.0
	DefaultUnknownDerivationBurst = 64
)

// preSig is the signature check a batch passed before it parked, and the
// spent output it assumed.
type preSig struct {
	lock  *script.Script
	value uint64
}

// stands reports whether the check holds for a tree whose output carries
// lock and value: the preimage the signature was checked over is the one
// the release would compute.
func (p *preSig) stands(lock *script.Script, value uint64) bool {
	if p == nil || lock == nil || p.lock == nil || p.value != value || len(*p.lock) != len(*lock) {
		return false
	}
	for i := range *lock {
		if (*lock)[i] != (*p.lock)[i] {
			return false
		}
	}
	return true
}

// claimKey is a claimed publisher's flow key, its compressed bytes, and the
// funding lock it implies.
type claimKey struct {
	key  *ec.PublicKey
	raw  [33]byte
	lock *script.Script
}

// claimKeys remembers derived flow keys (bounded; a full memo forgets an
// arbitrary one) and meters the derivations made for unknown claims.
type claimKeys struct {
	mu     sync.Mutex
	max    int
	m      map[[33]byte]*claimKey
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

func newClaimKeys(max int, rate float64, burst int) *claimKeys {
	if max <= 0 {
		max = DefaultClaimKeys
	}
	if rate <= 0 {
		rate = DefaultUnknownDerivationRate
	}
	if burst <= 0 {
		burst = DefaultUnknownDerivationBurst
	}
	return &claimKeys{max: max, m: make(map[[33]byte]*claimKey), rate: rate, burst: float64(burst), tokens: float64(burst)}
}

func (c *claimKeys) get(pub [33]byte) *claimKey {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.m[pub]
}

func (c *claimKeys) put(pub [33]byte, k *claimKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.m[pub]; !ok && len(c.m) >= c.max {
		for old := range c.m {
			delete(c.m, old)
			break
		}
	}
	c.m[pub] = k
}

// spend takes one derivation from the unknown claims' budget.
func (c *claimKeys) spend(now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d := now.Sub(c.last); d > 0 {
		c.tokens = min(c.burst, c.tokens+d.Seconds()*c.rate)
		c.last = now
	}
	if c.tokens < 1 {
		return false
	}
	c.tokens--
	return true
}

// claimKey finds a claimed publisher's flow key: from a held tree of it,
// from the memo, or by the derivation (an unknown claim's within the
// budget). The claim's key passes decred's strict parse before go-sdk's.
func (v *Verifier) claimKey(claim [33]byte, known bool) (*claimKey, *Refusal) {
	if t := v.cache.PublisherTree(claim); t != nil {
		return &claimKey{key: t.FlowKey, raw: t.flowKey, lock: t.Lock}, nil
	}
	if k := v.claims.get(claim); k != nil {
		return k, nil
	}
	if !known && !v.claims.spend(time.Now()) {
		v.counters.ClaimKeysLimited.Add(1)
		return nil, refuse(ReasonParkFull, errors.New("the unknown claims' derivation budget is spent"))
	}
	if _, err := secp256k1.ParsePubKey(claim[:]); err != nil {
		return nil, refuse(ReasonWrongPublisher, err)
	}
	pub, err := ec.PublicKeyFromBytes(claim[:])
	if err != nil {
		return nil, refuse(ReasonWrongPublisher, err)
	}
	flow, err := carrier.ExpectedFlowKey(pub)
	if err != nil {
		return nil, refuse(ReasonWrongPublisher, err)
	}
	lock, err := carrier.FundingLock(flow)
	if err != nil {
		return nil, refuse(ReasonWrongPublisher, err)
	}
	k := &claimKey{key: flow, lock: lock}
	copy(k.raw[:], flow.Compressed())
	v.counters.ClaimKeyDerivations.Add(1)
	v.claims.put(claim, k)
	return k, nil
}

// prePark checks a batch before it parks. A txid-only batch whose tree is
// unknown is checked under its claimed publisher's flow key and the spent
// output that key implies; a batch that queues behind its known tree's
// parked batches is checked under that tree, exactly as its release would.
// It returns what the release needs to let the check stand.
func (v *Verifier) prePark(tx *transaction.Transaction, claim [33]byte, known bool, c *checked) (_ *preSig, r *Refusal) {
	var (
		key   *ec.PublicKey
		raw   []byte
		lock  *script.Script
		value = tx.Outputs[0].Satoshis
	)
	if t := c.tree; c.queued && t != nil {
		// A refusal under a known tree names its owner, as the pipeline's do.
		defer func() {
			if r != nil {
				r.Publisher, r.HasPublisher = t.Publisher, true
			}
		}()
		vout := tx.Inputs[0].SourceTxOutIndex
		if int(vout) >= t.M {
			return nil, refuse(ReasonNotFunding, errors.New("output past the tree's funding outputs"))
		}
		key, raw, lock, value = t.FlowKey, t.flowKey[:], t.Lock, t.Value(vout)
	} else {
		k, r := v.claimKey(claim, known)
		if r != nil {
			return nil, r
		}
		key, raw, lock = k.key, k.raw[:], k.lock
	}
	if r := v.checkCarrier(tx, key, raw, lock, value); r != nil {
		return nil, r
	}
	return &preSig{lock: lock, value: value}, nil
}

// checkCarrier is the pipeline's steps 5 and 6 over a given spent output:
// the carrier's shape and non-finality, output 0 a record under key (whose
// compressed bytes are raw) carrying the whole value, and the ONE input
// signature. It attaches the spent output to input 0.
func (v *Verifier) checkCarrier(tx *transaction.Transaction, key *ec.PublicKey, raw []byte, lock *script.Script, value uint64) *Refusal {
	in := tx.Inputs[0]
	in.SourceTransaction = nil
	in.SetSourceTxOutput(&transaction.TransactionOutput{Satoshis: value, LockingScript: lock})
	if _, err := carrier.ParseCarrierUnder(tx, key, raw, value); err != nil {
		return carrierRefusal(err)
	}
	return v.checkSignature(tx, key, lock, value)
}

// carrierRefusal maps a ParseCarrierUnder error to its reason.
func carrierRefusal(err error) *Refusal {
	switch {
	case errors.Is(err, carrier.ErrMineable):
		return refuse(ReasonMineable, err)
	case errors.Is(err, carrier.ErrNotRecord):
		return refuse(ReasonNotRecord, err)
	case errors.Is(err, carrier.ErrFee):
		return refuse(ReasonFee, err)
	case errors.Is(err, carrier.ErrLock):
		return refuse(ReasonNotFunding, err)
	default:
		return refuse(ReasonShape, err)
	}
}

// checkSignature makes the one ECDSA verification of input 0, whose spent
// output (lock and value) is attached, on the configured path.
func (v *Verifier) checkSignature(tx *transaction.Transaction, key *ec.PublicKey, lock *script.Script, value uint64) *Refusal {
	v.counters.Signatures.Add(1)
	var err error
	if v.path == PathInterpreter {
		err = verifyInterpreter(tx, lock, value)
	} else {
		err = verifyDirect(tx, key)
	}
	if err != nil {
		return refuse(ReasonSignature, err)
	}
	return nil
}
