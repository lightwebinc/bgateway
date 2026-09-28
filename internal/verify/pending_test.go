package verify

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/record"
)

// Regression: a carrier with a bad signature that spends an output of a real
// tree left the tree unheld, so every copy re-ran the whole tree check. The
// tree is now pending after the first copy: later copies skip the check, and
// the first carrier that verifies (here a txid-only one, with no tree
// attached) promotes it.
func TestForgedCopiesCheckTreeOnce(t *testing.T) {
	ctx := context.Background()
	f := newFx(t, 81, "pending owner", 16)
	for _, path := range []Path{PathDirect, PathInterpreter} {
		v := newV(t, f, path)
		donor := f.carrier(t, 1, f.record(t, 2, nil))
		bad := forged(t, f.carrier(t, 0, f.record(t, 1, nil)), donor)
		for i := 0; i < 5; i++ {
			_, err := v.Verify(ctx, bad)
			if reasonOf(err) != ReasonSignature {
				t.Fatalf("%v: copy %d: %v", path, i, err)
			}
			var r *Refusal
			if !errors.As(err, &r) || !r.HasPublisher || r.Publisher != [33]byte(f.id.PubKey().Compressed()) {
				t.Fatalf("%v: refusal not attributed to the tree's owner", path)
			}
		}
		cs := v.Counters()
		if cs.TreeChecks.Load() != 1 || cs.PendingHits.Load() != 4 || cs.Signatures.Load() != 5 {
			t.Fatalf("%v: checks %d, pending hits %d, signatures %d", path, cs.TreeChecks.Load(), cs.PendingHits.Load(), cs.Signatures.Load())
		}
		if v.Cache().Len() != 0 || v.Pending().Len() != 1 || cs.TreesVerified.Load() != 0 {
			t.Fatalf("%v: held %d, pending %d", path, v.Cache().Len(), v.Pending().Len())
		}
		// A signed carrier on the pending tree, sent txid-only: promoted.
		if _, err := v.Verify(ctx, v2BEEF(t, f.carrier(t, 2, f.record(t, 3, nil)))); err != nil {
			t.Fatalf("%v: signed carrier on a pending tree: %v", path, err)
		}
		if v.Cache().Len() != 1 || v.Pending().Len() != 0 || cs.TreesVerified.Load() != 1 || cs.TreeChecks.Load() != 1 {
			t.Fatalf("%v: not promoted: held %d, pending %d, verified %d", path, v.Cache().Len(), v.Pending().Len(), cs.TreesVerified.Load())
		}
		// Held now: the forged copy is a cache hit, still refused, still
		// no tree check; the output it names stays unspent.
		if _, err := v.Verify(ctx, bad); reasonOf(err) != ReasonSignature || cs.TreeChecks.Load() != 1 {
			t.Fatalf("%v: forged copy on the held tree: %v", path, err)
		}
		if v.Cache().Spent(*f.tree.TxID(), 0) {
			t.Fatalf("%v: a forged carrier spent an output", path)
		}
	}
}

// A pending tree binds its publisher: a claim for another identity is refused
// without a second tree check.
func TestPendingTreeWrongClaim(t *testing.T) {
	ctx := context.Background()
	f := newFx(t, 83, "pending claim owner", 4)
	other := newFxOn(t, f.chain, "pending claim stranger", 4)
	v := newV(t, f, PathDirect)
	donor := f.carrier(t, 1, f.record(t, 2, nil))
	if _, err := v.Verify(ctx, forged(t, f.carrier(t, 0, f.record(t, 1, nil)), donor)); reasonOf(err) != ReasonSignature {
		t.Fatal(err)
	}
	if _, err := v.AddTree(ctx, f.tree, other.id.PubKey()); reasonOf(err) != ReasonWrongPublisher {
		t.Fatalf("pending tree added for a stranger: %v", err)
	}
	if _, err := v.AddTree(ctx, f.tree, f.id.PubKey()); err != nil {
		t.Fatal(err)
	}
	if cs := v.Counters(); cs.TreeChecks.Load() != 1 || cs.TreesVerified.Load() != 1 || v.Pending().Len() != 0 {
		t.Fatalf("AddTree of a pending tree: checks %d, verified %d, pending %d", cs.TreeChecks.Load(), cs.TreesVerified.Load(), v.Pending().Len())
	}
}

// A flood of distinct valid trees whose carriers never verify only churns
// the pending cache: the held tree stays, nothing is evicted from the held
// cache, and the pending cache stays within its bounds.
func TestPendingFloodNeverEvictsHeld(t *testing.T) {
	ctx := context.Background()
	c := lab.NewChain(85, 12)
	c.GrindBits = 1
	live := newFxOn(t, c, "flood live", 4)
	var flood []*fx
	for i := 0; i < 6; i++ {
		flood = append(flood, newFxOn(t, c, fmt.Sprintf("flood %d", i), 4))
	}
	v := newV(t, live, PathDirect, func(o *Options) {
		o.Cache = NewTreeCache(1, 4)
		o.Pending = NewPendingCache(2, 1, 1<<20)
	})
	if _, err := v.Verify(ctx, atomicBEEF(t, live.carrier(t, 0, live.record(t, 1, nil)))); err != nil {
		t.Fatal(err)
	}
	for _, g := range flood {
		donor := g.carrier(t, 1, g.record(t, 2, nil))
		if _, err := v.Verify(ctx, forged(t, g.carrier(t, 0, g.record(t, 1, nil)), donor)); reasonOf(err) != ReasonSignature {
			t.Fatal(err)
		}
		if v.Pending().Len() > 2 {
			t.Fatalf("pending cache holds %d of 2", v.Pending().Len())
		}
	}
	if _, st := v.Cache().Get(*live.tree.TxID()); st != Present || v.Cache().Evicted() != 0 || v.Cache().Len() != 1 {
		t.Fatalf("held tree lost to a flood (state %d, evicted %d)", st, v.Cache().Evicted())
	}
	if v.Pending().Evicted() != 4 {
		t.Fatalf("pending evictions %d, want 4", v.Pending().Evicted())
	}
	if _, err := v.Verify(ctx, v2BEEF(t, live.carrier(t, 1, live.record(t, 2, nil)))); err != nil {
		t.Fatalf("live tree after the flood: %v", err)
	}
}

func TestPendingCacheBounds(t *testing.T) {
	pa, pb := [33]byte{2, 'a'}, [33]byte{2, 'b'}
	mk := func(b byte, pub [33]byte, values int) *Tree {
		t := &Tree{Txid: chainhash.Hash{b}, Publisher: pub, M: 4, Lock: &script.Script{1, 2, 3}}
		if values > 0 {
			t.values = make([]uint64, values)
		}
		return t
	}
	// Bounds as applied: non-positive takes the defaults, and the quota is
	// never above the entry bound.
	for _, b := range []struct {
		trees, per int
		bytes      int64
		wt, wp     int
		wb         int64
	}{
		{0, 0, 0, DefaultMaxPending, DefaultMaxPendingPerPublisher, DefaultMaxPendingBytes},
		{-1, -1, -1, DefaultMaxPending, DefaultMaxPendingPerPublisher, DefaultMaxPendingBytes},
		{5, 9, 1000, 5, 5, 1000},
		{16, 3, 1 << 20, 16, 3, 1 << 20},
	} {
		gt, gp, gb := NewPendingCache(b.trees, b.per, b.bytes).Bounds()
		if gt != b.wt || gp != b.wp || gb != b.wb {
			t.Fatalf("NewPendingCache(%d, %d, %d).Bounds() = %d, %d, %d", b.trees, b.per, b.bytes, gt, gp, gb)
		}
	}
	// Per-publisher quota: a's third tree evicts a's own oldest, never b's.
	c := NewPendingCache(8, 2, 1<<20)
	c.Put(mk(1, pb, 0))
	for i := byte(10); i < 13; i++ {
		c.Put(mk(i, pa, 0))
	}
	if c.Get(chainhash.Hash{1}) == nil || c.Get(chainhash.Hash{10}) != nil || c.Len() != 3 || c.Evicted() != 1 {
		t.Fatalf("quota: len %d evicted %d", c.Len(), c.Evicted())
	}
	// Entry bound: least recently used first (b was just read).
	c = NewPendingCache(2, 2, 1<<20)
	c.Put(mk(1, pa, 0))
	c.Put(mk(2, pb, 0))
	c.Get(chainhash.Hash{1})
	c.Put(mk(3, pb, 0))
	if c.Get(chainhash.Hash{2}) != nil || c.Get(chainhash.Hash{1}) == nil || c.Len() != 2 {
		t.Fatal("entry bound did not evict the least recently used")
	}
	// Byte bound: a large tree pushes small ones out, and one larger than the
	// whole bound is not held at all.
	c = NewPendingCache(100, 100, 3*treeOverhead)
	c.Put(mk(1, pa, 0))
	c.Put(mk(2, pb, 0))
	if !c.Put(mk(3, pa, 128)) || c.Bytes() > 3*treeOverhead || c.Get(chainhash.Hash{3}) == nil {
		t.Fatalf("byte bound: %d bytes", c.Bytes())
	}
	if c.Put(mk(4, pb, 1024)) || c.Oversize() != 1 || c.Get(chainhash.Hash{4}) != nil {
		t.Fatal("tree larger than the bound was held")
	}
	c.Remove(chainhash.Hash{3})
	if c.Get(chainhash.Hash{3}) != nil {
		t.Fatal("remove")
	}
	var total int64
	for _, e := range c.entries {
		total += e.size
	}
	if total != c.Bytes() {
		t.Fatalf("byte accounting %d != %d", total, c.Bytes())
	}
}

// The outpoint is refused before any tree work when it names the
// registration output, the change, or an output past the attached tree.
func TestOutpointRefusedBeforeTreeWork(t *testing.T) {
	ctx := context.Background()
	f := newFx(t, 87, "outpoint", 4)
	v := newV(t, f, PathDirect)
	if len(f.tree.Outputs) != f.m+2 {
		t.Fatal("fixture has no change output")
	}
	rec := f.record(t, 1, nil)
	for _, vout := range []uint32{uint32(f.m), uint32(f.m + 1), uint32(f.m + 5), carrier.MaxTreeOutputs} {
		k := transaction.NewTransaction()
		k.LockTime = carrier.LockTime
		k.AddInput(&transaction.TransactionInput{
			SourceTXID: f.tree.TxID(), SourceTxOutIndex: vout, SourceTransaction: f.tree, SequenceNumber: carrier.Sequence,
			UnlockingScript: pushScript(t, append(make([]byte, 70), 0x41)),
		})
		k.AddOutput(f.recordOut(t, f.flow, 1, rec))
		obj, err := k.AtomicBEEF(false)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := v.Verify(ctx, obj); reasonOf(err) != ReasonNotFunding {
			t.Fatalf("vout %d: %v", vout, err)
		}
	}
	if cs := v.Counters(); cs.TreeChecks.Load() != 0 || cs.Signatures.Load() != 0 {
		t.Fatalf("tree checks %d, signatures %d", cs.TreeChecks.Load(), cs.Signatures.Load())
	}
	// Held: the registration output and the change are still not postage,
	// even signed by the flow key, and cost no signature.
	if _, err := v.Verify(ctx, atomicBEEF(t, f.carrier(t, 0, rec))); err != nil {
		t.Fatal(err)
	}
	for _, vout := range []uint32{uint32(f.m), uint32(f.m + 1)} {
		k := f.manual(t, vout, 0, carrier.LockTime, f.recordOut(t, f.flow, f.tree.Outputs[vout].Satoshis, f.record(t, 9, nil)))
		if _, err := v.Verify(ctx, v2BEEF(t, k)); reasonOf(err) != ReasonNotFunding {
			t.Fatalf("held tree, vout %d: %v", vout, err)
		}
	}
	if cs := v.Counters(); cs.Signatures.Load() != 1 || v.Cache().SpentCount(*f.tree.TxID()) != 1 {
		t.Fatalf("signatures %d, spent %d", cs.Signatures.Load(), v.Cache().SpentCount(*f.tree.TxID()))
	}
}

// A carrier that arrives with a Merkle proof of its own is refused: a
// carrier is never mined, so the proof is forged.
func TestProvenCarrierRefused(t *testing.T) {
	ctx := context.Background()
	f := newFx(t, 89, "proven", 4)
	v := newV(t, f, PathDirect)
	if _, err := v.Verify(ctx, atomicBEEF(t, f.carrier(t, 0, f.record(t, 1, nil)))); err != nil {
		t.Fatal(err)
	}
	k := f.carrier(t, 1, f.record(t, 2, nil))
	b := transaction.NewBeefV2()
	b.BUMPs = []*transaction.MerklePath{f.tree.MerklePath}
	parent := *f.tree.TxID()
	b.Transactions[parent] = &transaction.BeefTx{DataFormat: transaction.TxIDOnly, KnownTxID: &parent}
	proven := k.ShallowClone()
	proven.MerklePath = f.tree.MerklePath
	id := proven.TxID()
	b.Transactions[*id] = &transaction.BeefTx{DataFormat: transaction.RawTxAndBumpIndex, Transaction: proven, BumpIndex: 0}
	b.NewestTxID = id
	obj, err := b.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	_, err = v.Verify(ctx, obj)
	if reasonOf(err) != ReasonShape || !errors.Is(err, carrier.ErrProven) {
		t.Fatalf("proven carrier: %v", err)
	}
	if v.Counters().Signatures.Load() != 1 {
		t.Fatal("proven carrier reached the signature")
	}
	// The same carrier without the proof verifies.
	if _, err := v.Verify(ctx, v2BEEF(t, k)); err != nil {
		t.Fatal(err)
	}
}

// The batch's carrier txid is the one the parse computed, and it is the
// carrier's own on both BEEF forms.
func TestBatchCarrierTxid(t *testing.T) {
	ctx := context.Background()
	f := newFx(t, 91, "txid", 4)
	v := newV(t, f, PathDirect)
	k0 := f.carrier(t, 0, f.record(t, 1, nil))
	k1 := f.carrier(t, 1, f.record(t, 2, nil))
	for _, c := range []struct {
		k   *transaction.Transaction
		obj []byte
	}{{k0, atomicBEEF(t, k0)}, {k1, v2BEEF(t, k1)}} {
		b, err := v.Verify(ctx, c.obj)
		if err != nil {
			t.Fatal(err)
		}
		if b.Carrier != *c.k.TxID() {
			t.Fatalf("carrier txid %s, want %s", b.Carrier, c.k.TxID())
		}
	}
}

// Regression: forged copies whose record claims someone other than the tree's
// owner, on a real tree neither held nor pending, re-ran the whole tree check
// (BUMP and scan) on every copy, because only a tree that passed for its
// claim went pending. The claim-independent part of the first check (the
// registration's identity hash) is now remembered, so later wrong claims are
// refused by a hash compare: one tree check in all. The owner's own claim is
// never refuted by it.
func TestWrongClaimCopiesCheckTreeOnce(t *testing.T) {
	ctx := context.Background()
	f := newFx(t, 93, "refuted owner", 16)
	stranger := lab.Key("refuted stranger")
	donor := f.carrier(t, 1, f.record(t, 2, nil))
	claim := func(r *record.Record) { copy(r.Publisher[:], stranger.PubKey().Compressed()) }
	wrong := forged(t, f.carrier(t, 0, f.record(t, 1, claim)), donor)
	v := newV(t, f, PathDirect)
	const copies = 6
	for i := 0; i < copies; i++ {
		if _, err := v.Verify(ctx, wrong); reasonOf(err) != ReasonWrongPublisher {
			t.Fatalf("copy %d: %v", i, err)
		}
	}
	cs := v.Counters()
	if cs.TreeChecks.Load() != 1 || cs.RefutedHits.Load() != copies-1 || cs.Signatures.Load() != 0 || v.Pending().Len() != 0 {
		t.Fatalf("checks %d, refuted hits %d, signatures %d, pending %d", cs.TreeChecks.Load(), cs.RefutedHits.Load(), cs.Signatures.Load(), v.Pending().Len())
	}
	// A different wrong claim, and AddTree for a stranger: no tree check.
	other := forged(t, f.carrier(t, 0, f.record(t, 1, func(r *record.Record) { copy(r.Publisher[:], lab.Key("refuted third").PubKey().Compressed()) })), donor)
	if _, err := v.Verify(ctx, other); reasonOf(err) != ReasonWrongPublisher {
		t.Fatal(err)
	}
	if _, err := v.AddTree(ctx, f.tree, stranger.PubKey()); reasonOf(err) != ReasonWrongPublisher {
		t.Fatal(err)
	}
	if cs.TreeChecks.Load() != 1 || cs.RefutedHits.Load() != copies+1 {
		t.Fatalf("after other claims: checks %d, refuted hits %d", cs.TreeChecks.Load(), cs.RefutedHits.Load())
	}
	// The owner's claim passes the remembered identity: a forged carrier
	// under it pays the check once and goes pending, and a signed one
	// verifies.
	if _, err := v.Verify(ctx, forged(t, f.carrier(t, 0, f.record(t, 1, nil)), donor)); reasonOf(err) != ReasonSignature {
		t.Fatal(err)
	}
	if cs.TreeChecks.Load() != 2 || v.Pending().Len() != 1 {
		t.Fatalf("owner claim: checks %d, pending %d", cs.TreeChecks.Load(), v.Pending().Len())
	}
	if _, err := v.Verify(ctx, atomicBEEF(t, f.carrier(t, 2, f.record(t, 3, nil)))); err != nil {
		t.Fatal(err)
	}
	// A fresh verifier: the owner's signed carrier after wrong claims.
	v = newV(t, f, PathDirect)
	if _, err := v.Verify(ctx, wrong); reasonOf(err) != ReasonWrongPublisher {
		t.Fatal(err)
	}
	if _, err := v.Verify(ctx, atomicBEEF(t, f.carrier(t, 3, f.record(t, 4, nil)))); err != nil {
		t.Fatalf("owner after a refuted claim: %v", err)
	}
}

func TestRefutedCache(t *testing.T) {
	pub := [33]byte{2, 'o'}
	id := sha256.Sum256(pub[:])
	c := newRefutedCache(2)
	if c.refute(chainhash.Hash{1}, pub) != nil {
		t.Fatal("unknown tree refuted")
	}
	c.put(chainhash.Hash{1}, id, false)
	if c.refute(chainhash.Hash{1}, pub) != nil {
		t.Fatal("the registered identity refuted")
	}
	if r := c.refute(chainhash.Hash{1}, [33]byte{2, 'x'}); r == nil || r.Reason != ReasonWrongPublisher {
		t.Fatal("another identity not refuted")
	}
	// Dead: even the registered identity is refused.
	c.put(chainhash.Hash{2}, id, true)
	if c.refute(chainhash.Hash{2}, pub) == nil {
		t.Fatal("dead tree not refuted for its own identity")
	}
	// Bounded, least recently used first: tree 1 was just read, so tree 2
	// goes.
	c.refute(chainhash.Hash{1}, pub)
	c.put(chainhash.Hash{3}, id, false)
	if c.len() != 2 || c.refute(chainhash.Hash{2}, pub) != nil || c.refute(chainhash.Hash{1}, [33]byte{}) == nil {
		t.Fatalf("bound: len %d", c.len())
	}
}
