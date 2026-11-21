package verify

import (
	"bytes"
	"context"
	"errors"
	"math/big"
	"testing"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/record"
)

func newV(t testing.TB, f *fx, path Path, mods ...func(*Options)) *Verifier {
	t.Helper()
	o := Options{Tracker: f.chain.Store, Path: path}
	for _, m := range mods {
		m(&o)
	}
	v, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func reasonOf(err error) Reason {
	var r *Refusal
	if errors.As(err, &r) {
		return r.Reason
	}
	if err == nil {
		return ReasonNone
	}
	return numReasons
}

// derEncode writes r and s as DER without canonicalizing S.
func derEncode(r, s *big.Int) []byte {
	enc := func(x *big.Int) []byte {
		b := x.Bytes()
		if len(b) == 0 || b[0]&0x80 != 0 {
			b = append([]byte{0}, b...)
		}
		return append([]byte{0x02, byte(len(b))}, b...)
	}
	body := append(enc(r), enc(s)...)
	return append([]byte{0x30, byte(len(body))}, body...)
}

func pushScript(t testing.TB, data []byte) *script.Script {
	t.Helper()
	s := &script.Script{}
	if err := s.AppendPushData(data); err != nil {
		t.Fatal(err)
	}
	return s
}

// sigOf returns the DER signature and hash byte of a carrier's input 0.
func sigOf(t testing.TB, k *transaction.Transaction) (*ec.Signature, byte) {
	t.Helper()
	ch, err := k.Inputs[0].UnlockingScript.Chunks()
	if err != nil || len(ch) != 1 {
		t.Fatal("unlocking script shape")
	}
	d := ch[0].Data
	sig, err := ec.ParseDERSignature(d[:len(d)-1])
	if err != nil {
		t.Fatal(err)
	}
	return sig, d[len(d)-1]
}

type refusalCase struct {
	name    string
	prelude [][]byte // objects fed first, each must be accepted
	obj     []byte
	topic   string
	mods    []func(*Options)
	want    Reason
}

// refusalCases builds every hostile case once; the bytes are reused by both
// signature paths.
func refusalCases(t *testing.T) ([]refusalCase, *lab.HeaderStore) {
	f := newFx(t, 21, "verify publisher", 8)
	other := newFxOn(t, f.chain, "verify stranger", 4)

	k0 := f.carrier(t, 0, f.record(t, 1, nil))
	first := atomicBEEF(t, k0)
	k1 := f.carrier(t, 1, f.record(t, 2, nil))
	good := v2BEEF(t, k1)

	// Truncations and inflated lengths.
	trunc := first[:len(first)/2]
	inflated := append([]byte{}, good...)
	inflated[4] = 0xfe // BUMP count varint: 0xfe then four bytes
	inflated = append(inflated[:5], append([]byte{0xff, 0xff, 0xff, 0x7f}, inflated[5:]...)...)
	atomInfl := append([]byte{}, first...)
	atomInfl[40] = 0xff // BUMP count of the inner BEEF: 0xff then eight bytes
	atomInfl = append(atomInfl[:41], append(bytes.Repeat([]byte{0xff}, 8), atomInfl[41:]...)...)
	trailing := append(append([]byte{}, good...), 0)

	// Mineable carriers, signed by the real key.
	rec3 := f.record(t, 3, nil)
	final := f.manual(t, 2, transaction.DefaultSequenceNumber, carrier.LockTime, f.recordOut(t, f.flow, 1, rec3))
	early := f.manual(t, 2, 0, 0, f.recordOut(t, f.flow, 1, rec3))

	// Wrong publisher: the record claims the stranger (miss path and hit
	// path).
	strangerRec := f.record(t, 4, func(r *record.Record) { copy(r.Publisher[:], other.id.PubKey().Compressed()) })
	wrongMiss := atomicBEEF(t, f.carrier(t, 3, strangerRec))
	wrongHit := v2BEEF(t, f.carrier(t, 3, strangerRec))

	// Double spend: a second carrier on output 1, different salt.
	dbl := v2BEEF(t, f.carrier(t, 1, f.record(t, 99, nil)))

	// Altered record, not re-signed.
	altered := k1.ShallowClone()
	altRec := f.record(t, 2, func(r *record.Record) { r.Packets[0][0] = 0x61 })
	altered.Outputs[0] = f.recordOut(t, f.flow, 1, altRec)
	alteredObj := v2BEEF(t, altered)

	// Tree without a BUMP (full tree in a V2 BEEF, no proof).
	bare := f.tree.ShallowClone()
	bare.MerklePath = nil
	b2 := transaction.NewBeefV2()
	bareID := bare.TxID()
	b2.Transactions[*bareID] = &transaction.BeefTx{DataFormat: transaction.RawTx, Transaction: bare}
	kid := k0.TxID()
	b2.Transactions[*kid] = &transaction.BeefTx{DataFormat: transaction.RawTx, Transaction: k0}
	b2.NewestTxID = kid
	unproven, err := b2.Bytes()
	if err != nil {
		t.Fatal(err)
	}

	// Spending the registration output (vout M), signed by the flow key.
	notFunding := atomicBEEF(t, f.manual(t, uint32(f.m), 0, carrier.LockTime, f.recordOut(t, f.flow, 1, f.record(t, 5, nil))))
	// Output 0 carries less than the input (fee 1).
	fee := v2BEEF(t, f.manual(t, 4, 0, carrier.LockTime, f.recordOut(t, f.flow, 0, f.record(t, 6, nil))))
	// Output 0 locked to another key.
	strangerKey, _ := carrier.ExpectedFlowKey(other.id.PubKey())
	wrongLock := v2BEEF(t, f.manual(t, 4, 0, carrier.LockTime, f.recordOut(t, strangerKey, 1, f.record(t, 7, nil))))
	// Two outputs.
	twoOut := v2BEEF(t, f.manual(t, 4, 0, carrier.LockTime, f.recordOut(t, f.flow, 1, f.record(t, 8, nil)), f.recordOut(t, f.flow, 0, f.record(t, 9, nil))))
	// Output 0 a record PushDrop holding bytes that are not a batch record.
	garbage := v2BEEF(t, f.manual(t, 4, 0, carrier.LockTime, f.recordOut(t, f.flow, 1, []byte("not a batch record"))))
	garbageMiss := atomicBEEF(t, f.manual(t, 4, 0, carrier.LockTime, f.recordOut(t, f.flow, 1, []byte("not a batch record"))))

	// The steady path compares the record's publisher bytes with the held
	// tree's and does not parse them; a miss parses them strictly. A record
	// whose publisher bytes are not a point is refused as another publisher
	// on a hit and as a bad record on a miss, and a record under the right
	// key that breaks another record rule (mode 0) is a bad record on a hit.
	notPoint := bytes.Repeat([]byte{0xff}, record.PublisherSize)
	notPoint[0] = 0x02
	notPointRec := patchOnce(t, f.record(t, 10, nil), f.id.PubKey().Compressed(), notPoint)
	notPointHit := v2BEEF(t, f.manual(t, 5, 0, carrier.LockTime, f.recordOut(t, f.flow, 1, notPointRec)))
	notPointMiss := atomicBEEF(t, f.manual(t, 5, 0, carrier.LockTime, f.recordOut(t, f.flow, 1, notPointRec)))
	modeZero := v2BEEF(t, f.manual(t, 5, 0, carrier.LockTime, f.recordOut(t, f.flow, 1,
		patchOnce(t, f.record(t, 11, nil), []byte{record.KeySeq, 11, record.KeyMode, byte(record.ModeStripEmit)}, []byte{record.KeySeq, 11, record.KeyMode, 0}))))

	// Signature forms.
	sig, _ := sigOf(t, k1)
	der := sig.Serialize()
	highS := derEncode(sig.R, new(big.Int).Sub(ec.S256().N, sig.S))
	padded := derEncode(sig.R, sig.S)
	padded = append([]byte{0x30, padded[1] + 1, 0x02, padded[3] + 1, 0x00}, padded[4:]...)
	sigHigh := withUnlock(t, k1, pushScript(t, append(highS, 0x41)))
	sigPadded := withUnlock(t, k1, pushScript(t, append(padded, 0x41)))
	sigNone := withUnlock(t, k1, pushScript(t, append(append([]byte{}, der...), 0x42)))
	sigTwo := withUnlock(t, k1, func() *script.Script {
		s := pushScript(t, append(append([]byte{}, der...), 0x41))
		_ = s.AppendPushData([]byte{1, 2})
		return s
	}())
	sigEmpty := withUnlock(t, k1, &script.Script{})
	// A valid signature by the stranger over the same carrier.
	strangerSig, err := func() ([]byte, error) {
		c := k1.ShallowClone()
		c.Inputs[0].SourceTransaction = f.tree
		d, err := c.CalcInputSignatureHash(0, carrier.SigHash)
		if err != nil {
			return nil, err
		}
		s, err := other.id.Sign(d)
		if err != nil {
			return nil, err
		}
		return append(s.Serialize(), 0x41), nil
	}()
	if err != nil {
		t.Fatal(err)
	}
	sigStranger := withUnlock(t, k1, pushScript(t, strangerSig))

	// Delivery a different chain proves: bad proof with an empty tracker.
	emptyTracker := func(o *Options) { o.Tracker = lab.NewHeaderStore() }

	// Retired: a one-tree cache, then another tree evicts it.
	otherFirst := atomicBEEF(t, other.carrier(t, 0, other.record(t, 1, nil)))
	oneTree := func(o *Options) { o.Cache = NewTreeCache(1, 8) }

	blockAll := func(o *Options) { o.Admit = func([33]byte) bool { return false } }
	panics := func(o *Options) { o.Admit = func([33]byte) bool { panic("hostile hook") } }
	small := func(o *Options) { o.MaxObject = len(first) - 1 }

	return []refusalCase{
		{name: "accepted atomic", obj: first, want: ReasonNone},
		{name: "accepted v2 after atomic", prelude: [][]byte{first}, obj: good, want: ReasonNone},
		{name: "empty", obj: nil, want: ReasonMalformed},
		{name: "not BEEF", obj: []byte("hello, router"), want: ReasonMalformed},
		{name: "oversize", obj: first, mods: []func(*Options){small}, want: ReasonOversize},
		{name: "truncated", obj: trunc, want: ReasonMalformed},
		{name: "inflated BUMP count v2", obj: inflated, want: ReasonMalformed},
		{name: "inflated BUMP count atomic", obj: atomInfl, want: ReasonMalformed},
		{name: "trailing byte", prelude: [][]byte{first}, obj: trailing, want: ReasonMalformed},
		// The accepted objects again, one count of a transaction written wide:
		// go-sdk would give each the id of the one written canonically.
		{name: "carrier input count wide", prelude: [][]byte{first}, obj: widened(t, good, k1, "inputs"), want: ReasonMalformed},
		{name: "carrier script length wide", prelude: [][]byte{first}, obj: widened(t, good, k1, "script"), want: ReasonMalformed},
		{name: "carrier output count wide", prelude: [][]byte{first}, obj: widened(t, good, k1, "outputs"), want: ReasonMalformed},
		{name: "tree output count wide", obj: widened(t, first, f.tree, "outputs"), want: ReasonMalformed},
		{name: "txid-only unknown tree", obj: good, want: ReasonTreeMiss},
		{name: "unproven tree", obj: unproven, want: ReasonUnproven},
		{name: "bad proof", obj: first, mods: []func(*Options){emptyTracker}, want: ReasonBadProof},
		{name: "wrong publisher on miss", obj: wrongMiss, want: ReasonWrongPublisher},
		{name: "wrong publisher on hit", prelude: [][]byte{first}, obj: wrongHit, want: ReasonWrongPublisher},
		{name: "double spend", prelude: [][]byte{first, good}, obj: dbl, want: ReasonDoubleSpend},
		{name: "replay", prelude: [][]byte{first, good}, obj: good, want: ReasonDoubleSpend},
		{name: "replay atomic", prelude: [][]byte{first}, obj: first, want: ReasonDoubleSpend},
		{name: "mineable final input", obj: atomicBEEF(t, final), want: ReasonMineable},
		{name: "mineable early locktime", prelude: [][]byte{first}, obj: v2BEEF(t, early), want: ReasonMineable},
		{name: "altered record", prelude: [][]byte{first}, obj: alteredObj, want: ReasonSignature},
		{name: "spends registration output", obj: notFunding, want: ReasonNotFunding},
		{name: "fee", prelude: [][]byte{first}, obj: fee, want: ReasonFee},
		{name: "output under another key", prelude: [][]byte{first}, obj: wrongLock, want: ReasonNotRecord},
		{name: "two outputs", prelude: [][]byte{first}, obj: twoOut, want: ReasonShape},
		{name: "record garbage on hit", prelude: [][]byte{first}, obj: garbage, want: ReasonRecord},
		{name: "record garbage on miss", obj: garbageMiss, want: ReasonRecord},
		{name: "record key not a point on hit", prelude: [][]byte{first}, obj: notPointHit, want: ReasonWrongPublisher},
		{name: "record key not a point on miss", obj: notPointMiss, want: ReasonRecord},
		{name: "record mode zero on hit", prelude: [][]byte{first}, obj: modeZero, want: ReasonRecord},
		{name: "topic mismatch", obj: first, topic: "tm_bgw_other", want: ReasonTopic},
		{name: "topic match", obj: first, topic: testTopic, want: ReasonNone},
		{name: "blocked publisher", obj: first, mods: []func(*Options){blockAll}, want: ReasonBlocked},
		{name: "panic recovered", obj: first, mods: []func(*Options){panics}, want: ReasonPanic},
		{name: "retired tree", prelude: [][]byte{first, otherFirst}, obj: good, mods: []func(*Options){oneTree}, want: ReasonTreeRetired},
		{name: "high S", prelude: [][]byte{first}, obj: sigHigh, want: ReasonSignature},
		{name: "padded DER", prelude: [][]byte{first}, obj: sigPadded, want: ReasonSignature},
		{name: "SIGHASH_NONE", prelude: [][]byte{first}, obj: sigNone, want: ReasonSignature},
		{name: "two pushes", prelude: [][]byte{first}, obj: sigTwo, want: ReasonSignature},
		{name: "empty unlock", prelude: [][]byte{first}, obj: sigEmpty, want: ReasonSignature},
		{name: "stranger signature", prelude: [][]byte{first}, obj: sigStranger, want: ReasonSignature},
	}, f.chain.Store
}

// TestRefusals runs every case down both signature paths and requires the
// same outcome from each.
func TestRefusals(t *testing.T) {
	ctx := context.Background()
	cases, store := refusalCases(t)
	for _, c := range cases {
		for _, path := range []Path{PathDirect, PathInterpreter} {
			t.Run(c.name+"/"+path.String(), func(t *testing.T) {
				o := Options{Path: path, Tracker: store}
				for _, m := range c.mods {
					m(&o)
				}
				v, err := New(o)
				if err != nil {
					t.Fatal(err)
				}
				for i, p := range c.prelude {
					if _, err := v.Verify(ctx, p); err != nil {
						t.Fatalf("prelude %d refused: %v", i, err)
					}
				}
				if c.topic != "" {
					_, err = v.VerifyTopic(ctx, c.obj, c.topic)
				} else {
					_, err = v.Verify(ctx, c.obj)
				}
				if got := reasonOf(err); got != c.want {
					t.Fatalf("want %s, got %s (%v)", c.want, got, err)
				}
				if c.want != ReasonNone && v.Counters().Refused(c.want) != 1 {
					t.Fatalf("counter for %s is %d", c.want, v.Counters().Refused(c.want))
				}
			})
		}
	}
}

func TestAcceptedBatch(t *testing.T) {
	ctx := context.Background()
	f := newFx(t, 31, "accept", 4)
	for _, path := range []Path{PathDirect, PathInterpreter} {
		v := newV(t, f, path)
		rec := f.record(t, 5, nil)
		k := f.carrier(t, 2, rec)
		b, err := v.Verify(ctx, atomicBEEF(t, k))
		if err != nil {
			t.Fatal(err)
		}
		want, _ := record.Decode(rec)
		if b.Publisher != want.Publisher || b.Topic != testTopic || b.Seq != 5 || b.Mode != record.ModeStripEmit ||
			len(b.Packets) != 2 || !bytes.Equal(b.Packets[0], want.Packets[0]) ||
			b.Tree != *f.tree.TxID() || b.Output != 2 || b.Carrier != *k.TxID() ||
			b.Registration.ModifierRoot[0] != 7 || !b.PublisherKey.IsEqual(f.id.PubKey()) {
			t.Fatalf("batch wrong: %+v", b)
		}
		c := v.Counters()
		if c.Accepted.Load() != 1 || c.TreesVerified.Load() != 1 || c.Signatures.Load() != 1 {
			t.Fatal("counters wrong")
		}
		// The next batch is a cache hit; the tree is not verified again.
		if _, err := v.Verify(ctx, v2BEEF(t, f.carrier(t, 3, f.record(t, 6, nil)))); err != nil {
			t.Fatal(err)
		}
		if c.TreesVerified.Load() != 1 || c.CacheHits.Load() != 1 || v.Cache().SpentCount(*f.tree.TxID()) != 2 {
			t.Fatal("cache not used")
		}
	}
}

func TestAddTreeAfterUnknown(t *testing.T) {
	ctx := context.Background()
	f := newFx(t, 41, "lookup", 4)
	v := newV(t, f, PathDirect)
	obj := v2BEEF(t, f.carrier(t, 0, f.record(t, 1, nil)))
	if _, err := v.Verify(ctx, obj); reasonOf(err) != ReasonTreeMiss {
		t.Fatalf("want tree_miss: %v", err)
	}
	stranger := lab.Key("not the owner").PubKey()
	if _, err := v.AddTree(ctx, f.tree, stranger); reasonOf(err) != ReasonWrongPublisher {
		t.Fatalf("tree accepted for a stranger: %v", err)
	}
	if _, err := v.AddTree(ctx, f.tree, f.id.PubKey()); err != nil {
		t.Fatal(err)
	}
	if _, err := v.Verify(ctx, obj); err != nil {
		t.Fatalf("after lookup: %v", err)
	}
}

func TestVerifyDelivery(t *testing.T) {
	ctx := context.Background()
	f := newFx(t, 51, "delivery", 4)
	v := newV(t, f, PathDirect)
	obj := atomicBEEF(t, f.carrier(t, 0, f.record(t, 1, nil)))
	sub, err := carrier.Submission(testTopic, obj, carrier.MaxObjectOpen)
	if err != nil {
		t.Fatal(err)
	}
	// Framing: short, long, and a TopicID the record does not name.
	d := objfmt.EncodeBEEFDelivery(objfmt.TopicID(testTopic), sub)
	for name, rec := range map[string][]byte{
		"short":       d[:len(d)-1],
		"long":        append(append([]byte{}, d...), 0),
		"topic":       objfmt.EncodeBEEFDelivery(objfmt.TopicID("tm_bgw_other"), sub),
		"header only": d[:36],
	} {
		if _, err := v.VerifyDelivery(ctx, rec); reasonOf(err) != ReasonDelivery {
			t.Fatalf("%s: %v", name, err)
		}
	}
	b, err := v.VerifyDelivery(ctx, d)
	if err != nil || b.Topic != testTopic {
		t.Fatalf("good delivery: %v", err)
	}
	// A bare object: the record's topic must hash to the TopicID.
	obj2 := v2BEEF(t, f.carrier(t, 1, f.record(t, 2, nil)))
	if _, err := v.VerifyDelivery(ctx, objfmt.EncodeBEEFDelivery(objfmt.TopicID("tm_bgw_x"), obj2)); reasonOf(err) != ReasonTopic {
		t.Fatalf("bare object under another TopicID: %v", err)
	}
	obj3 := v2BEEF(t, f.carrier(t, 2, f.record(t, 3, nil)))
	if _, err := v.VerifyDelivery(ctx, objfmt.EncodeBEEFDelivery(objfmt.TopicID(testTopic), obj3)); err != nil {
		t.Fatalf("bare object: %v", err)
	}
}

// TestTruncationsNeverPanic feeds every prefix of an Atomic BEEF and a V2
// object, and random single-byte corruptions, to a verifier that holds the
// tree; no input may panic or be accepted.
func TestTruncationsNeverPanic(t *testing.T) {
	ctx := context.Background()
	f := newFx(t, 61, "hostile", 4)
	first := atomicBEEF(t, f.carrier(t, 0, f.record(t, 1, nil)))
	next := v2BEEF(t, f.carrier(t, 1, f.record(t, 2, nil)))
	for _, path := range []Path{PathDirect, PathInterpreter} {
		v := newV(t, f, path)
		for _, obj := range [][]byte{first, next} {
			for n := 0; n < len(obj); n++ {
				if _, err := v.Verify(ctx, obj[:n]); err == nil || reasonOf(err) == ReasonPanic {
					t.Fatalf("prefix %d of %d: %v", n, len(obj), err)
				}
			}
		}
		if v.Counters().Refused(ReasonPanic) != 0 {
			t.Fatal("panic recovered")
		}
		rng := lab.Rand(7)
		for i := 0; i < 3000; i++ {
			obj := append([]byte{}, next...)
			j := rng.IntN(len(obj))
			obj[j] ^= byte(1 + rng.IntN(255))
			if _, err := v.Verify(ctx, obj); err == nil || reasonOf(err) == ReasonPanic {
				t.Fatalf("corruption at %d accepted or panicked: %v", j, err)
			}
		}
	}
}

// TestPathsAgreeOnSignatureMutations mutates the signature push of a valid
// carrier at random and requires the direct path and the interpreter to give
// the same verdict every time.
func TestPathsAgreeOnSignatureMutations(t *testing.T) {
	f := newFx(t, 71, "agreement", 2)
	k := f.carrier(t, 0, f.record(t, 1, nil))
	lock := f.tree.Outputs[0].LockingScript
	ch, _ := k.Inputs[0].UnlockingScript.Chunks()
	orig := ch[0].Data
	sig, _ := sigOf(t, k)
	highS := append(derEncode(sig.R, new(big.Int).Sub(ec.S256().N, sig.S)), 0x41)
	rng := lab.Rand(99)
	accepted := 0
	check := func(unlock *script.Script) {
		t.Helper()
		a := k.ShallowClone()
		a.Inputs[0].SourceTransaction = nil
		a.Inputs[0].UnlockingScript = unlock
		a.Inputs[0].SetSourceTxOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: lock})
		b := a.ShallowClone()
		b.Inputs[0].SetSourceTxOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: lock})
		errD := verifyDirect(a, f.flow)
		errI := verifyInterpreter(b, lock, 1)
		if (errD == nil) != (errI == nil) {
			t.Fatalf("paths disagree on %x: direct %v, interpreter %v", []byte(*unlock), errD, errI)
		}
		if errD == nil {
			accepted++
		}
	}
	check(k.Inputs[0].UnlockingScript)
	check(pushScript(t, highS))
	for i := 0; i < 2000; i++ {
		d := append([]byte{}, orig...)
		switch rng.IntN(4) {
		case 0:
			d[rng.IntN(len(d))] ^= byte(1 + rng.IntN(255))
		case 1:
			d = d[:rng.IntN(len(d))]
		case 2:
			j := rng.IntN(len(d))
			d = append(d[:j], append([]byte{byte(rng.IntN(256))}, d[j:]...)...)
		case 3:
			d[1+rng.IntN(5)] = byte(rng.IntN(256)) // header and length bytes
		}
		if len(d) == 0 || bytes.Equal(d, orig) {
			continue
		}
		check(pushScript(t, d))
	}
	if accepted != 1 {
		t.Fatalf("%d variants accepted, want only the original", accepted)
	}
}

func TestCacheEvictionAndSpentSet(t *testing.T) {
	c := NewTreeCache(2, 2)
	mk := func(b byte) *Tree { return &Tree{Txid: [32]byte{b}, M: 70} }
	for b := byte(1); b <= 3; b++ {
		c.Insert(mk(b))
	}
	if _, st := c.Get([32]byte{1}); st != Retired || c.Evicted() != 1 || c.Len() != 2 {
		t.Fatal("LRU tree not retired")
	}
	if st, ok := c.MarkSpent([32]byte{3}, 69); st != Present || !ok {
		t.Fatal("mark")
	}
	if st, ok := c.MarkSpent([32]byte{3}, 69); st != Present || ok {
		t.Fatal("double mark")
	}
	if !c.Spent([32]byte{3}, 70) {
		t.Fatal("out of range output reads unspent")
	}
	// Re-inserting a held tree keeps its spent set.
	c.Insert(mk(3))
	if !c.Spent([32]byte{3}, 69) {
		t.Fatal("insert reset the spent set")
	}
	// The retired ring is bounded.
	c.Insert(mk(4))
	c.Insert(mk(5))
	if _, st := c.Get([32]byte{1}); st != Absent {
		t.Fatal("retired ring unbounded")
	}
}

// patchOnce returns b with its one occurrence of old replaced by repl (same
// length), failing the test unless old occurs exactly once.
func patchOnce(t testing.TB, b, old, repl []byte) []byte {
	t.Helper()
	if len(old) != len(repl) || bytes.Count(b, old) != 1 {
		t.Fatalf("patch: %d occurrences", bytes.Count(b, old))
	}
	return bytes.Replace(b, old, repl, 1)
}

// widened returns obj with tx's bytes, which it holds once, rewritten with
// one count in three bytes, 0xfd and two, where one byte is its shortest
// form: the input count ("inputs"), input 0's script length ("script") or
// the output count ("outputs"). The transaction is the same; only its
// encoding is not.
func widened(t testing.TB, obj []byte, tx *transaction.Transaction, which string) []byte {
	t.Helper()
	raw := tx.Bytes()
	at, n := 4, len(tx.Inputs)
	switch which {
	case "script":
		at, n = 4+1+36, len(*tx.Inputs[0].UnlockingScript)
	case "outputs":
		at = 4 + 1
		for _, in := range tx.Inputs {
			at += 36 + 1 + len(*in.UnlockingScript) + 4
		}
		n = len(tx.Outputs)
	}
	if len(tx.Inputs) >= 0xfd || n >= 0xfd || raw[at] != byte(n) || bytes.Count(obj, raw) != 1 {
		t.Fatalf("widen %s: not a one-byte count, or not held once", which)
	}
	wide := append(append(append([]byte{}, raw[:at]...), 0xfd, byte(n), 0), raw[at+1:]...)
	return bytes.Replace(obj, raw, wide, 1)
}
