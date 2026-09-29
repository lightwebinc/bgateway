package verify

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/record"
)

// strangerForged is a txid-only carrier on f's tree output vout whose record
// claims f's publisher and whose output 0 is locked to f's flow key, signed
// over the right preimage by a stranger's flow key: what a forger naming a
// real publisher builds from public data alone.
func (f *fx) strangerForged(t testing.TB, vout uint32, seq uint64) []byte {
	t.Helper()
	stranger, err := carrier.NewFlowSigner(lab.Key("G2 stranger"))
	if err != nil {
		t.Fatal(err)
	}
	tx := transaction.NewTransaction()
	tx.LockTime = carrier.LockTime
	tx.AddInput(&transaction.TransactionInput{
		SourceTXID:              f.tree.TxID(),
		SourceTxOutIndex:        vout,
		SourceTransaction:       f.tree,
		SequenceNumber:          carrier.Sequence,
		UnlockingScriptTemplate: carrier.FlowUnlocker(context.Background(), stranger),
	})
	tx.AddOutput(f.recordOut(t, f.flow, f.tree.Outputs[vout].Satoshis, f.record(t, seq, nil)))
	if err := tx.Sign(); err != nil {
		t.Fatal(err)
	}
	return v2BEEF(t, tx)
}

// wrongValueV2 is f's own txid-only carrier on output vout, signed by f's
// flow key as a spend of sats satoshis (output 0 carries sats, so the fee
// looks zero) where the tree's output holds another value.
func (f *fx) wrongValueV2(t testing.TB, vout uint32, sats, seq uint64) []byte {
	t.Helper()
	tx := transaction.NewTransaction()
	tx.LockTime = carrier.LockTime
	tx.AddInput(&transaction.TransactionInput{
		SourceTXID:              f.tree.TxID(),
		SourceTxOutIndex:        vout,
		SequenceNumber:          carrier.Sequence,
		UnlockingScriptTemplate: carrier.FlowUnlocker(context.Background(), f.signer),
	})
	tx.Inputs[0].SetSourceTxOutput(&transaction.TransactionOutput{Satoshis: sats, LockingScript: f.tree.Outputs[vout].LockingScript})
	tx.AddOutput(f.recordOut(t, f.flow, sats, f.record(t, seq, nil)))
	if err := tx.Sign(); err != nil {
		t.Fatal(err)
	}
	return v2BEEF(t, tx)
}

// selfSigned is a txid-only carrier under the identity labelled who, signed
// by that identity's flow key, spending output 1 of a tree built here and
// never mined: it passes the check before parking under its own claim, and
// its tree never arrives.
func selfSigned(t testing.TB, who string, seq uint64) []byte {
	t.Helper()
	ctx := context.Background()
	id := lab.Key(who)
	s, err := carrier.NewFlowSigner(id)
	if err != nil {
		t.Fatal(err)
	}
	flow, err := carrier.FlowKey(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	lock, err := carrier.FundingLock(flow)
	if err != nil {
		t.Fatal(err)
	}
	h := chainhash.HashH([]byte(who))
	tree := transaction.NewTransaction()
	tree.AddInput(&transaction.TransactionInput{SourceTXID: &h, UnlockingScript: &script.Script{}, SequenceNumber: transaction.DefaultSequenceNumber})
	tree.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: lock})
	tree.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: lock})
	r := &record.Record{Topic: testTopic, Seq: seq, Mode: record.ModeStripEmit, Created: 1, Salt: [8]byte{byte(seq)}}
	copy(r.Publisher[:], id.PubKey().Compressed())
	r.Packets = [][]byte{{0x60, 0, 0, 0, byte(seq)}}
	rec, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	k, err := carrier.BuildCarrier(ctx, s, tree, 1, rec)
	if err != nil {
		t.Fatal(err)
	}
	return v2BEEF(t, k)
}

// TestRulingG2ForgerTakesNoShare: batches claiming a real publisher but
// signed by a stranger are refused for their signature before they park,
// and take none of that publisher's share of the park: with a quota of two,
// the publisher's two genuine txid-only batches still park and release when
// their tree arrives, each with the one signature check it passed before
// parking.
func TestRulingG2ForgerTakesNoShare(t *testing.T) {
	f := newFx(t, 91, "G2 publisher", 8)
	pub := [33]byte(f.id.PubKey().Compressed())
	v := newV(t, f, PathDirect, func(o *Options) {
		o.Park = ParkOptions{MaxAge: time.Hour, MaxPerPublisher: 2}
		o.Known = func(p [33]byte) bool { return p == pub }
	})
	ctx := context.Background()
	first, v2 := f.batches(t, 2)
	c := newCollector(16)
	for i := range 5 {
		v.VerifyTopicAsync(ctx, f.strangerForged(t, 3+uint32(i%4), uint64(100+i)), testTopic, c.done(100+i))
	}
	for range 5 {
		r := c.next(t)
		if reasonOf(r.err) != ReasonSignature {
			t.Fatalf("forgery %d: %v", r.tag, r.err)
		}
		var rf *Refusal
		if errors.As(r.err, &rf) && rf.HasPublisher {
			t.Fatal("a refusal before the tree is known names a publisher")
		}
	}
	if st := v.ParkStats(); st.Parked != 0 || st.Refused != 0 || st.Full != 0 {
		t.Fatalf("a forgery reached the park: %+v", st)
	}
	for i, o := range v2 {
		v.VerifyTopicAsync(ctx, o, testTopic, c.done(i+1))
	}
	c.none(t)
	if st := v.ParkStats(); st.Parked != 2 || st.Len != 2 || st.Full != 0 {
		t.Fatalf("genuine batches did not park: %+v", st)
	}
	v.VerifyTopicAsync(ctx, first, testTopic, c.done(0))
	for want := range 3 {
		if r := c.next(t); r.tag != want || r.err != nil {
			t.Fatalf("result %d: %d %v", want, r.tag, r.err)
		}
	}
	vc := v.Counters()
	// Five forgeries and two parked batches checked before parking, the
	// tree-carrying batch as it verified; the parked two stood on release.
	// The publisher's key was derived once, then remembered.
	if vc.Signatures.Load() != 8 || vc.SignaturesCarried.Load() != 2 || vc.ClaimKeyDerivations.Load() != 1 ||
		vc.Refused(ReasonSignature) != 5 || vc.Accepted.Load() != 3 {
		t.Fatalf("signatures %d, carried %d, derivations %d, refused %d, accepted %d", vc.Signatures.Load(),
			vc.SignaturesCarried.Load(), vc.ClaimKeyDerivations.Load(), vc.Refused(ReasonSignature), vc.Accepted.Load())
	}
	if st := v.ParkStats(); st.ReleasedVerified != 2 || st.Len != 0 {
		t.Fatalf("stats %+v", st)
	}
}

// TestPreParkRecordLockUnderAnotherKey: a record claiming the publisher on
// an output locked to someone else's key is refused before it parks.
func TestPreParkRecordLockUnderAnotherKey(t *testing.T) {
	f := newFx(t, 92, "G2 publisher", 8)
	v := newV(t, f, PathDirect)
	stranger, _ := carrier.ExpectedFlowKey(lab.Key("G2 stranger").PubKey())
	obj := v2BEEF(t, f.manual(t, 2, 0, carrier.LockTime, f.recordOut(t, stranger, 1, f.record(t, 5, nil))))
	c := newCollector(1)
	v.VerifyTopicAsync(context.Background(), obj, testTopic, c.done(1))
	if r := c.next(t); reasonOf(r.err) != ReasonNotRecord {
		t.Fatalf("got %v", r.err)
	}
	if v.ParkStats().Parked != 0 || v.Counters().Signatures.Load() != 0 {
		t.Fatal("parked, or a signature was checked")
	}
}

// TestPreParkHeldPublisherNoDerivation: a publisher with a tree already
// held needs no derivation: its flow key comes from that tree.
func TestPreParkHeldPublisherNoDerivation(t *testing.T) {
	f := newFx(t, 93, "G2 publisher", 8)
	g := newFxOn(t, f.chain, "G2 publisher", 8) // the same identity, a second tree
	v := newV(t, f, PathDirect)
	ctx := context.Background()
	if _, err := v.AddTree(ctx, f.tree, f.id.PubKey()); err != nil {
		t.Fatal(err)
	}
	gFirst, gv := g.batches(t, 3)
	c := newCollector(4)
	for i, o := range gv {
		v.VerifyTopicAsync(ctx, o, testTopic, c.done(i+1))
	}
	v.VerifyTopicAsync(ctx, gFirst, testTopic, c.done(0))
	for want := range 4 {
		if r := c.next(t); r.tag != want || r.err != nil {
			t.Fatalf("result %d: %d %v", want, r.tag, r.err)
		}
	}
	if vc := v.Counters(); vc.ClaimKeyDerivations.Load() != 0 || vc.SignaturesCarried.Load() != 3 {
		t.Fatalf("derivations %d, carried %d", vc.ClaimKeyDerivations.Load(), vc.SignaturesCarried.Load())
	}
}

// TestPreParkUnknownDerivationBudget: unknown claims share a derivation
// budget; past it a new unknown claim's batch is refused as park_full, a
// claim already derived still parks, and a known claim is not metered.
func TestPreParkUnknownDerivationBudget(t *testing.T) {
	f := newFx(t, 94, "G2 publisher", 8)
	known := [33]byte(lab.Key("G2 known claim").PubKey().Compressed())
	v := newV(t, f, PathDirect, func(o *Options) {
		o.UnknownDerivationRate, o.UnknownDerivationBurst = 1e-6, 2
		o.Known = func(p [33]byte) bool { return p == known }
		o.Park.MaxAge = time.Hour
	})
	ctx := context.Background()
	c := newCollector(8)
	v.VerifyTopicAsync(ctx, selfSigned(t, "G2 claim a", 1), testTopic, c.done(1))
	v.VerifyTopicAsync(ctx, selfSigned(t, "G2 claim b", 1), testTopic, c.done(2))
	v.VerifyTopicAsync(ctx, selfSigned(t, "G2 claim c", 1), testTopic, c.done(3))
	if r := c.next(t); r.tag != 3 || reasonOf(r.err) != ReasonParkFull {
		t.Fatalf("past the budget: %d %v", r.tag, r.err)
	}
	v.VerifyTopicAsync(ctx, selfSigned(t, "G2 claim a", 2), testTopic, c.done(4))
	v.VerifyTopicAsync(ctx, selfSigned(t, "G2 known claim", 1), testTopic, c.done(5))
	c.none(t)
	vc := v.Counters()
	if st := v.ParkStats(); st.Parked != 4 || vc.ClaimKeysLimited.Load() != 1 || vc.ClaimKeyDerivations.Load() != 3 {
		t.Fatalf("parked %d, limited %d, derivations %d", st.Parked, vc.ClaimKeysLimited.Load(), vc.ClaimKeyDerivations.Load())
	}
	if err := v.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestPreParkQueuedUnderKnownTree: a batch that would queue behind its known
// tree's parked batches is checked under that tree before it queues. A good
// one queues, and its parking releases the queue at once, in arrival order,
// each check standing. A bad signature is refused at once, naming the
// tree's owner, and never queues (its pass, having found the tree known,
// releases what waits).
func TestPreParkQueuedUnderKnownTree(t *testing.T) {
	f := newFx(t, 95, "G2 publisher", 8)
	v0 := newV(t, f, PathDirect)
	ctx := context.Background()
	tree, err := v0.AddTree(ctx, f.tree, f.id.PubKey())
	if err != nil {
		t.Fatal(err)
	}
	_, v2 := f.batches(t, 3)
	// parkThenHold parks v2[0] while the tree is unknown, then makes the
	// tree held without waking the park, so later arrivals queue.
	parkThenHold := func(c *collector) *Verifier {
		v := newV(t, f, PathDirect, func(o *Options) { o.Park.MaxAge = time.Hour })
		v.VerifyTopicAsync(ctx, v2[0], testTopic, c.done(1))
		c.none(t)
		v.Cache().Insert(tree)
		return v
	}
	t.Run("good", func(t *testing.T) {
		c := newCollector(4)
		v := parkThenHold(c)
		v.VerifyTopicAsync(ctx, v2[1], testTopic, c.done(2))
		for want := 1; want <= 2; want++ {
			if r := c.next(t); r.tag != want || r.err != nil {
				t.Fatalf("released %d: %d %v", want, r.tag, r.err)
			}
		}
		if vc, st := v.Counters(), v.ParkStats(); vc.Signatures.Load() != 2 || vc.SignaturesCarried.Load() != 2 || st.Parked != 2 {
			t.Fatalf("signatures %d, carried %d, parked %d", vc.Signatures.Load(), vc.SignaturesCarried.Load(), st.Parked)
		}
	})
	t.Run("forged", func(t *testing.T) {
		c := newCollector(4)
		v := parkThenHold(c)
		v.VerifyTopicAsync(ctx, f.forgedV2(t, 5, 50), testTopic, c.done(9))
		r := c.next(t)
		var rf *Refusal
		if r.tag != 9 || reasonOf(r.err) != ReasonSignature || !errors.As(r.err, &rf) || !rf.HasPublisher || rf.Publisher != tree.Publisher {
			t.Fatalf("queued forgery: %d %v", r.tag, r.err)
		}
		if r := c.next(t); r.tag != 1 || r.err != nil {
			t.Fatalf("released: %d %v", r.tag, r.err)
		}
		if vc, st := v.Counters(), v.ParkStats(); vc.Signatures.Load() != 2 || vc.SignaturesCarried.Load() != 1 || st.Parked != 1 {
			t.Fatalf("signatures %d, carried %d, parked %d", vc.Signatures.Load(), vc.SignaturesCarried.Load(), st.Parked)
		}
	})
}

// TestPreParkInterpreterPath: the check before parking runs on the
// configured signature path, and its result stands on release there too.
func TestPreParkInterpreterPath(t *testing.T) {
	f := newFx(t, 96, "G2 publisher", 8)
	v := newV(t, f, PathInterpreter)
	ctx := context.Background()
	first, v2 := f.batches(t, 2)
	c := newCollector(4)
	v.VerifyTopicAsync(ctx, f.strangerForged(t, 4, 40), testTopic, c.done(9))
	if r := c.next(t); reasonOf(r.err) != ReasonSignature {
		t.Fatalf("forgery: %v", r.err)
	}
	for i, o := range v2 {
		v.VerifyTopicAsync(ctx, o, testTopic, c.done(i+1))
	}
	v.VerifyTopicAsync(ctx, first, testTopic, c.done(0))
	for want := range 3 {
		if r := c.next(t); r.tag != want || r.err != nil {
			t.Fatalf("result %d: %d %v", want, r.tag, r.err)
		}
	}
	if vc := v.Counters(); vc.SignaturesCarried.Load() != 2 {
		t.Fatalf("carried %d", vc.SignaturesCarried.Load())
	}
}

// TestPreSigStands: the check stands only for exactly the assumed output.
func TestPreSigStands(t *testing.T) {
	a := script.Script{0x21, 1, 2, 3}
	b := script.Script{0x21, 1, 2, 4}
	p := &preSig{lock: &a, value: 5}
	if !p.stands(&a, 5) || p.stands(&b, 5) || p.stands(&a, 6) || p.stands(nil, 5) {
		t.Fatal("stands")
	}
	var none *preSig
	if none.stands(&a, 5) {
		t.Fatal("a missing check stood")
	}
}
