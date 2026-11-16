package carrier

import (
	"bytes"
	"context"
	"errors"
	"testing"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	"github.com/bsv-blockchain/go-sdk/transaction/template/pushdrop"
	"github.com/bsv-blockchain/go-sdk/wallet"
	bcverify "github.com/lightwebinc/bcommon/verify"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/tags"
)

type fixture struct {
	chain    *lab.Chain
	identity *ec.PrivateKey
	signer   Signer
	tree     *transaction.Transaction
	m        int
}

func newFixture(t testing.TB, s func(*ec.PrivateKey) (Signer, error), m int) *fixture {
	t.Helper()
	ctx := context.Background()
	c := lab.NewChain(11, lab.DefaultDepth)
	id := lab.Key("carrier test publisher")
	signer, err := s(id)
	if err != nil {
		t.Fatal(err)
	}
	src, unlock, err := c.Fund(lab.Key("carrier test funder"), 1_000_000)
	if err != nil {
		t.Fatal(err)
	}
	var root [32]byte
	root[0] = 0x5a
	tree, err := BuildTree(ctx, signer, TreeParams{
		Outputs:      m,
		Satoshis:     1,
		Registration: Registration{ModifierRoot: root, SubnetPrefix: [8]byte{0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1}},
		Change:       src.Outputs[0].LockingScript,
	}, Funding{Source: src, Vout: 0, Unlocker: unlock})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Mine(tree); err != nil {
		t.Fatal(err)
	}
	return &fixture{chain: c, identity: id, signer: signer, tree: tree, m: m}
}

func protoSigner(k *ec.PrivateKey) (Signer, error) { return NewSigner(k) }
func flowSigner(k *ec.PrivateKey) (Signer, error)  { return NewFlowSigner(k) }

func (f *fixture) record(t testing.TB, seq uint64, packets int) []byte {
	t.Helper()
	r := &record.Record{Topic: "tm_bgw_lab", Seq: seq, Mode: record.ModeStripEmit, Created: 1, Salt: [8]byte{byte(seq)}}
	copy(r.Publisher[:], f.identity.PubKey().Compressed())
	for i := 0; i < packets; i++ {
		p := make([]byte, 1280)
		p[0] = 0x60
		p[1] = byte(i)
		r.Packets = append(r.Packets, p)
	}
	b, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestFlowKeyDerivationsAgree(t *testing.T) {
	ctx := context.Background()
	id := lab.Key("derivation")
	pw, _ := NewSigner(id)
	fs, _ := NewFlowSigner(id)
	a, err := FlowKey(ctx, pw)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := FlowKey(ctx, fs)
	c, err := ExpectedFlowKey(id.PubKey())
	if err != nil {
		t.Fatal(err)
	}
	if !a.IsEqual(b) || !a.IsEqual(c) {
		t.Fatal("publisher, flow-signer and reader derivations disagree")
	}
	if a.IsEqual(id.PubKey()) {
		t.Fatal("flow key equals the identity key")
	}
	other, _ := ExpectedFlowKey(lab.Key("someone else").PubKey())
	if a.IsEqual(other) {
		t.Fatal("two publishers share a flow key")
	}
	// FlowSigner refuses anything outside the flow derivation.
	_, err = fs.GetPublicKey(ctx, wallet.GetPublicKeyArgs{EncryptionArgs: wallet.EncryptionArgs{
		ProtocolID: wallet.Protocol{SecurityLevel: 1, Protocol: "someother"}, KeyID: tags.KeyIDFlow, Counterparty: tags.Counterparty}}, "")
	if !errors.Is(err, ErrScope) {
		t.Fatalf("scope not enforced: %v", err)
	}
}

// TestLocksMatchPushDropTemplate holds the hand-built locks byte-identical to
// go-sdk's pushdrop.Lock without a field signature.
func TestLocksMatchPushDropTemplate(t *testing.T) {
	ctx := context.Background()
	id := lab.Key("parity")
	cw, err := wallet.NewCompletedProtoWallet(id)
	if err != nil {
		t.Fatal(err)
	}
	pd := &pushdrop.PushDrop{Wallet: cw, Originator: Originator}
	flow, _ := ExpectedFlowKey(id.PubKey())
	reg := NewRegistration(id.PubKey(), [32]byte{1}, [8]byte{2})
	big := bytes.Repeat([]byte{0xa8}, 70000) // forces OP_PUSHDATA4
	cases := []struct {
		name   string
		fields [][]byte
		mine   func() (*script.Script, error)
	}{
		{"funding", [][]byte{[]byte(tags.Funding)}, func() (*script.Script, error) { return FundingLock(flow) }},
		{"registration", [][]byte{[]byte(tags.Registration), reg.IdentityHash[:], reg.ModifierRoot[:], reg.SubnetPrefix[:]},
			func() (*script.Script, error) { return RegistrationLock(flow, reg) }},
		{"record", [][]byte{big}, func() (*script.Script, error) { return RecordLock(flow, big) }},
	}
	for _, c := range cases {
		want, err := pd.Lock(ctx, c.fields, tags.Protocol, tags.KeyIDFlow, tags.Counterparty, tags.ForSelf, false, pushdrop.LockBefore)
		if err != nil {
			t.Fatal(err)
		}
		got, err := c.mine()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(*got, *want) {
			t.Fatalf("%s: lock differs from pushdrop.Lock", c.name)
		}
		// go-sdk's own decoder reads it back.
		d := pushdrop.Decode(got)
		if d == nil || !d.LockingPublicKey.IsEqual(flow) || len(d.Fields) != len(c.fields) {
			t.Fatalf("%s: pushdrop.Decode disagrees", c.name)
		}
	}
}

func TestDecodePushDropStrict(t *testing.T) {
	flow, _ := ExpectedFlowKey(lab.Key("strict").PubKey())
	good, _ := FundingLock(flow)
	if _, ok := DecodeFunding(good); !ok {
		t.Fatal("good funding lock refused")
	}
	extra := append(append(script.Script{}, *good...), script.OpTRUE)
	nonMinimal := append(script.Script{}, (*good)[:35]...)
	nonMinimal = append(nonMinimal, script.OpPUSHDATA1, 3, 'g', 'w', 1, script.OpDROP)
	offCurve := append(script.Script{}, *good...)
	offCurve[1] = 0x02
	for i := 2; i < 34; i++ {
		offCurve[i] = 0xff
	}
	for name, s := range map[string]*script.Script{"trailing op": &extra, "non-minimal push": &nonMinimal, "non-canonical key": &offCurve} {
		if _, ok := DecodeFunding(s); ok {
			t.Fatalf("%s accepted", name)
		}
	}
	if _, _, ok := DecodeRegistration(good); ok {
		t.Fatal("funding lock read as a registration")
	}
}

func TestTreeShape(t *testing.T) {
	f := newFixture(t, protoSigner, 16)
	m, key, err := TreeOutputs(f.tree)
	if err != nil || m != 16 {
		t.Fatalf("TreeOutputs %d %v", m, err)
	}
	want, _ := ExpectedFlowKey(f.identity.PubKey())
	if !key.IsEqual(want) {
		t.Fatal("tree key is not the reader-derived flow key")
	}
	reg, rkey, ok := DecodeRegistration(f.tree.Outputs[m].LockingScript)
	if !ok || !rkey.IsEqual(want) {
		t.Fatal("registration output missing")
	}
	if *reg != NewRegistration(f.identity.PubKey(), reg.ModifierRoot, reg.SubnetPrefix) || reg.ModifierRoot[0] != 0x5a {
		t.Fatal("registration fields wrong")
	}
	if len(f.tree.Outputs) != m+2 {
		t.Fatalf("want change output, have %d outputs", len(f.tree.Outputs))
	}
	ok2, err := f.tree.MerklePath.Verify(context.Background(), f.tree.TxID(), f.chain.Store)
	if err != nil || !ok2 {
		t.Fatal("tree BUMP does not verify")
	}
}

func TestCarrierVerifies(t *testing.T) {
	for name, s := range map[string]func(*ec.PrivateKey) (Signer, error){"protowallet": protoSigner, "flowsigner": flowSigner} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			f := newFixture(t, s, 4)
			rec := f.record(t, 1, 3)
			k, err := BuildCarrier(ctx, f.signer, f.tree, 2, rec)
			if err != nil {
				t.Fatal(err)
			}
			if k.LockTime != LockTime || k.Inputs[0].SequenceNumber != Sequence {
				t.Fatal("carrier is not non-final")
			}
			in, _ := k.TotalInputSatoshis()
			if in != k.TotalOutputSatoshis() {
				t.Fatal("fee is not zero")
			}
			p, err := ParseCarrier(k)
			if err != nil {
				t.Fatal(err)
			}
			want, _ := ExpectedFlowKey(f.identity.PubKey())
			if !bytes.Equal(p.Record, rec) || p.Outpoint.Index != 2 || p.Outpoint.Txid != *f.tree.TxID() ||
				p.SpentKey == nil || !p.SpentKey.IsEqual(want) || !p.OutputKey.IsEqual(want) {
				t.Fatalf("parsed carrier wrong: %+v", p)
			}
			if _, err := record.Decode(p.Record); err != nil {
				t.Fatal(err)
			}
			ok, err := checkCarrier(ctx, k, f.chain.Store)
			if err != nil || !ok {
				t.Fatalf("SPV refused a good carrier: %v", err)
			}
		})
	}
}

func TestCarrierRefusals(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, protoSigner, 4)
	rec := f.record(t, 1, 1)
	if _, err := BuildCarrier(ctx, f.signer, f.tree, 4, rec); !errors.Is(err, ErrLock) {
		t.Fatalf("spending the registration output: %v", err)
	}
	stranger, _ := NewSigner(lab.Key("stranger"))
	if _, err := BuildCarrier(ctx, stranger, f.tree, 0, rec); !errors.Is(err, ErrKey) {
		t.Fatalf("spending another publisher's tree: %v", err)
	}
	if _, err := BuildCarrier(ctx, f.signer, f.tree, 99, rec); !errors.Is(err, ErrParams) {
		t.Fatalf("out of range output: %v", err)
	}
}

func TestMineableCarrierDetected(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, protoSigner, 2)
	k, err := BuildCarrier(ctx, f.signer, f.tree, 0, f.record(t, 1, 1))
	if err != nil {
		t.Fatal(err)
	}
	final := k.ShallowClone()
	final.Inputs[0].SequenceNumber = transaction.DefaultSequenceNumber
	if _, err := ParseCarrier(final); !errors.Is(err, ErrMineable) {
		t.Fatalf("final input: %v", err)
	}
	early := k.ShallowClone()
	early.LockTime = 0
	if _, err := ParseCarrier(early); !errors.Is(err, ErrMineable) {
		t.Fatalf("zero locktime: %v", err)
	}
	odd := k.ShallowClone()
	odd.Inputs[0].SequenceNumber = 5
	if _, err := ParseCarrier(odd); !errors.Is(err, ErrShape) {
		t.Fatalf("sequence 5: %v", err)
	}
	// SPV alone does not read finality: it accepts the mineable variant's
	// scripts only if the signature still covers it, which it does not.
	if ok, _ := checkCarrier(ctx, final, f.chain.Store); ok {
		t.Fatal("changing nSequence left the signature valid")
	}
}

func TestTamperedOutputBreaksSignature(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, protoSigner, 2)
	k, err := BuildCarrier(ctx, f.signer, f.tree, 1, f.record(t, 7, 2))
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := checkCarrier(ctx, k, f.chain.Store); !ok || err != nil {
		t.Fatalf("baseline: %v", err)
	}
	tampered := k.ShallowClone()
	s := append(script.Script{}, *tampered.Outputs[0].LockingScript...)
	s[len(s)-2] ^= 0x01 // a byte of the record, just before OP_DROP
	tampered.Outputs[0] = &transaction.TransactionOutput{Satoshis: tampered.Outputs[0].Satoshis, LockingScript: &s}
	if ok, _ := checkCarrier(ctx, tampered, f.chain.Store); ok {
		t.Fatal("a changed record kept a valid input signature")
	}
	value := k.ShallowClone()
	value.Outputs[0] = &transaction.TransactionOutput{Satoshis: 0, LockingScript: k.Outputs[0].LockingScript}
	if ok, _ := checkCarrier(ctx, value, f.chain.Store); ok {
		t.Fatal("a changed output value kept a valid input signature")
	}
	if _, err := ParseCarrier(value); !errors.Is(err, ErrFee) {
		t.Fatalf("value change not reported as a fee: %v", err)
	}
}

func TestBEEFForms(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, protoSigner, 16)
	k, err := BuildCarrier(ctx, f.signer, f.tree, 0, f.record(t, 1, 1))
	if err != nil {
		t.Fatal(err)
	}
	atomic, err := AtomicBEEF(k)
	if err != nil {
		t.Fatal(err)
	}
	v2, err := BEEFTxidOnly(k)
	if err != nil {
		t.Fatal(err)
	}
	if len(v2) >= len(atomic) {
		t.Fatalf("txid-only form (%d) is not smaller than atomic (%d)", len(v2), len(atomic))
	}
	t.Logf("1 x 1280 B packet, 16-output tree at depth %d: atomic %d B, V2 txid-only %d B", lab.DefaultDepth, len(atomic), len(v2))

	// Atomic: the tree travels with its proof; SPV verifies directly.
	got, _, err := DecodeBEEF(atomic, MaxObjectOpen)
	if err != nil {
		t.Fatal(err)
	}
	if *got.TxID() != *k.TxID() || got.Inputs[0].SourceTransaction == nil {
		t.Fatal("atomic BEEF lost the carrier or its tree")
	}
	if ok, err := checkCarrier(ctx, got, f.chain.Store); !ok || err != nil {
		t.Fatalf("atomic BEEF carrier does not verify: %v", err)
	}

	// V2 txid-only: the tree is a txid; the reader attaches its cached tree.
	got2, beef, err := DecodeBEEF(v2, MaxObjectOpen)
	if err != nil {
		t.Fatal(err)
	}
	if *got2.TxID() != *k.TxID() || got2.Inputs[0].SourceTransaction != nil {
		t.Fatal("V2 carrier should arrive without its tree")
	}
	bt := beef.Transactions[*f.tree.TxID()]
	if bt == nil || bt.DataFormat != transaction.TxIDOnly || len(beef.BUMPs) != 0 {
		t.Fatal("tree is not a txid-only entry")
	}
	if _, err := checkCarrier(ctx, got2, f.chain.Store); err == nil {
		t.Fatal("verified without the tree")
	}
	got2.Inputs[0].SourceTransaction = f.tree
	if ok, err := checkCarrier(ctx, got2, f.chain.Store); !ok || err != nil {
		t.Fatalf("V2 carrier with cached tree does not verify: %v", err)
	}

	// An unproven tree cannot make an atomic BEEF.
	unproven := k.ShallowClone()
	treeCopy := f.tree.ShallowClone()
	treeCopy.MerklePath = nil
	unproven.Inputs[0].SourceTransaction = treeCopy
	if _, err := AtomicBEEF(unproven); !errors.Is(err, ErrUnproven) {
		t.Fatalf("unproven tree: %v", err)
	}
}

func TestSubmissionAndDelivery(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, protoSigner, 2)
	k, _ := BuildCarrier(ctx, f.signer, f.tree, 0, f.record(t, 1, 1))
	obj, err := BEEFTxidOnly(k)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := Submission("tm_bgw_lab", obj, MaxObjectOpen)
	if err != nil {
		t.Fatal(err)
	}
	rec, n, err := objfmt.DecodeBEEFRecord(sub)
	if err != nil || n != len(sub) || len(rec.Topics) != 1 || rec.Topics[0] != "tm_bgw_lab" || !bytes.Equal(rec.Object, obj) {
		t.Fatalf("submission record does not round-trip: %v", err)
	}
	del := objfmt.EncodeBEEFDelivery(objfmt.TopicID("tm_bgw_lab"), sub)
	topic, payload, _, err := objfmt.DecodeBEEFDelivery(del)
	if err != nil || topic != objfmt.TopicID("tm_bgw_lab") || !bytes.Equal(payload, sub) {
		t.Fatal("delivery record does not round-trip")
	}
	if _, err := Submission("tm_bgw_lab", obj, len(obj)-1); !errors.Is(err, ErrShape) {
		t.Fatal("object bound not enforced")
	}
	if _, err := Submission("tm_bgw_lab", []byte{0xde, 0xad, 0xbe, 0xef}, MaxObjectOpen); !errors.Is(err, ErrShape) {
		t.Fatal("non-BEEF object accepted")
	}
}

func BenchmarkBuildCarrier8x1280(b *testing.B) {
	ctx := context.Background()
	f := newFixture(b, flowSigner, 1)
	rec := f.record(b, 1, 8)
	for b.Loop() {
		if _, err := BuildCarrier(ctx, f.signer, f.tree, 0, rec); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSPVVerifyCarrier8x1280(b *testing.B) {
	ctx := context.Background()
	f := newFixture(b, flowSigner, 1)
	k, err := BuildCarrier(ctx, f.signer, f.tree, 0, f.record(b, 1, 8))
	if err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		if ok, err := checkCarrier(ctx, k, f.chain.Store); !ok || err != nil {
			b.Fatal(err)
		}
	}
}

// checkCarrier runs SPV over a carrier the way a reader does, through
// bcommon's verify.Check: every proof against the header store, then the
// scripts. A carrier is not final by design (nLockTime 4102444800), so
// go-sdk's spv.Verify, which refuses a non-final transaction from v1.7.2,
// is not the check for it.
func checkCarrier(ctx context.Context, tx *transaction.Transaction, tracker chaintracker.ChainTracker) (bool, error) {
	v, err := bcverify.Check(ctx, tx, tracker)
	return v == bcverify.Passed, err
}
