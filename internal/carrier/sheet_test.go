package carrier

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	bcarrier "github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/pushdrop"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/tags"
)

var testKey = [16]byte{0x5a, 1, 2, 3}

func testWallet(t *testing.T, label string) Signer {
	t.Helper()
	w, err := wallet.NewCompletedProtoWallet(lab.Key(label))
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func testSheet(t *testing.T, s Signer, p SheetParams) (*transaction.Transaction, Funding) {
	t.Helper()
	c := lab.NewChain(17, 8)
	src, unlock, err := c.Fund(lab.Key("sheet funder"), 1000)
	if err != nil {
		t.Fatal(err)
	}
	if p.Change == nil && p.Fee != 0 {
		p.Change = src.Outputs[0].LockingScript
	}
	f := Funding{Source: src, Vout: 0, Unlocker: unlock}
	tx, err := BuildSheet(context.Background(), s, p, f)
	if err != nil {
		t.Fatal(err)
	}
	return tx, f
}

// TestStampLockMatchesBcommon: a sheet's stamps carry, byte for byte, the
// lock bcommon builds through a wallet under the sheet's derivation and the
// funding tag, and bcommon's reader takes it with the same key.
func TestStampLockMatchesBcommon(t *testing.T) {
	ctx := context.Background()
	cw, err := wallet.NewCompletedProtoWallet(lab.Key("bcommon parity"))
	if err != nil {
		t.Fatal(err)
	}
	sheet, _ := testSheet(t, cw, SheetParams{Outputs: 3, Satoshis: 1, Key: testKey})
	p := bcarrier.Params{
		Derivation: pushdrop.Derivation{Protocol: tags.Protocol, KeyID: "record"},
		Funding:    &pushdrop.Derivation{Protocol: tags.Protocol, KeyID: "5a010203000000000000000000000000"},
		FundingTag: []byte(tags.Funding),
	}
	want, err := bcarrier.FundingLock(ctx, cw, Originator, p)
	if err != nil {
		t.Fatal(err)
	}
	if got := sheet.Outputs[0].LockingScript; !bytes.Equal(*got, *want) {
		t.Fatalf("stamp lock differs from bcommon's:\n got %x\nwant %x", *got, *want)
	}
	m, key, err := SheetOutputs(sheet)
	if err != nil || m != 3 {
		t.Fatalf("%d stamps: %v", m, err)
	}
	theirs, ok := bcarrier.DecodeFunding(want, []byte(tags.Funding))
	if !ok || !theirs.IsEqual(key) {
		t.Fatal("bcommon's reader does not take the stamp lock")
	}
	mine, ok := DecodeFunding(want)
	if !ok || !mine.IsEqual(key) {
		t.Fatal("the strict reader does not take bcommon's lock")
	}
}

func TestDecodeFundingStrict(t *testing.T) {
	sheet, _ := testSheet(t, testWallet(t, "strict"), SheetParams{Outputs: 1, Satoshis: 1, Key: testKey})
	good := sheet.Outputs[0].LockingScript
	if _, ok := DecodeFunding(good); !ok {
		t.Fatal("good stamp lock refused")
	}
	extra := append(append(script.Script{}, *good...), script.OpTRUE)
	nonMinimal := append(script.Script{}, (*good)[:35]...)
	nonMinimal = append(nonMinimal, script.OpPUSHDATA1, 3, 'g', 'w', 1, script.OpDROP)
	offCurve := append(script.Script{}, *good...)
	offCurve[1] = 0x02
	for i := 2; i < 34; i++ {
		offCurve[i] = 0xff
	}
	otherTag := append(script.Script{}, *good...)
	otherTag[len(otherTag)-2] = 4
	for name, s := range map[string]*script.Script{"trailing op": &extra, "non-minimal push": &nonMinimal, "non-canonical key": &offCurve, "another tag": &otherTag} {
		if _, ok := DecodeFunding(s); ok {
			t.Fatalf("%s accepted", name)
		}
	}
	if _, ok := DecodeFunding(nil); ok {
		t.Fatal("nil script accepted")
	}
}

// SheetParams.Fee is withheld from the change, and only from the change:
// without a change script the remainder is the fee already.
func TestBuildSheetFee(t *testing.T) {
	ctx := context.Background()
	s := testWallet(t, "fee publisher")
	sheet, f := testSheet(t, s, SheetParams{Outputs: 4, Satoshis: 2, Key: testKey, Fee: 300})
	change := f.Source.Outputs[0].LockingScript
	// 4 x 2 = 8 in stamps, 300 fee, 692 change.
	if len(sheet.Outputs) != 5 || sheet.Outputs[4].Satoshis != 692 || sheet.TotalOutputSatoshis() != 700 {
		t.Fatalf("outputs %d, change %d, total %d", len(sheet.Outputs), sheet.Outputs[4].Satoshis, sheet.TotalOutputSatoshis())
	}
	if m, _, err := SheetOutputs(sheet); err != nil || m != 4 {
		t.Fatalf("%d stamps: %v", m, err)
	}
	// A fee that takes the whole remainder leaves no change output.
	sheet, err := BuildSheet(ctx, s, SheetParams{Outputs: 4, Satoshis: 2, Key: testKey, Change: change, Fee: 992}, f)
	if err != nil || len(sheet.Outputs) != 4 {
		t.Fatalf("exact fee: %v", err)
	}
	for name, p := range map[string]SheetParams{
		"fee past the funding": {Outputs: 4, Satoshis: 2, Key: testKey, Change: change, Fee: 993},
		"overflowing fee":      {Outputs: 4, Satoshis: 2, Key: testKey, Change: change, Fee: ^uint64(0)},
		"overflowing value":    {Outputs: 4, Satoshis: ^uint64(0) / 2, Key: testKey},
		"no stamps":            {Satoshis: 1, Key: testKey},
		"too many stamps":      {Outputs: MaxSheetOutputs + 1, Satoshis: 1, Key: testKey},
		"empty stamps":         {Outputs: 1, Key: testKey},
	} {
		if _, err := BuildSheet(ctx, s, p, f); !errors.Is(err, ErrParams) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if _, err := BuildSheet(ctx, nil, SheetParams{Outputs: 1, Satoshis: 1}, f); !errors.Is(err, ErrParams) {
		t.Fatalf("nil signer: %v", err)
	}
	if _, err := BuildSheet(ctx, s, SheetParams{Outputs: 1, Satoshis: 1}, Funding{}); !errors.Is(err, ErrParams) {
		t.Fatalf("no funding: %v", err)
	}
	// Without a change script the fee is ignored: the remainder is the fee.
	sheet, err = BuildSheet(ctx, s, SheetParams{Outputs: 4, Satoshis: 2, Key: testKey, Fee: 5000}, f)
	if err != nil || len(sheet.Outputs) != 4 || sheet.TotalOutputSatoshis() != 8 {
		t.Fatalf("no change: %v", err)
	}
}

// TestSheetOutputs: the run of stamps ends at the first output that is not
// one, and a stamp under a second key is refused.
func TestSheetOutputs(t *testing.T) {
	s := testWallet(t, "outputs publisher")
	sheet, _ := testSheet(t, s, SheetParams{Outputs: 3, Satoshis: 1, Key: testKey, Fee: 10})
	if m, _, err := SheetOutputs(sheet); err != nil || m != 3 || len(sheet.Outputs) != 4 {
		t.Fatalf("%d stamps of %d outputs: %v", m, len(sheet.Outputs), err)
	}
	other, _ := testSheet(t, s, SheetParams{Outputs: 1, Satoshis: 1, Key: [16]byte{9}})
	sheet.Outputs[3].LockingScript = other.Outputs[0].LockingScript
	if _, _, err := SheetOutputs(sheet); !errors.Is(err, ErrKey) {
		t.Fatalf("second key: %v", err)
	}
	sheet.Outputs[0], sheet.Outputs[3] = sheet.Outputs[3], sheet.Outputs[0]
	if m, _, err := SheetOutputs(sheet); !errors.Is(err, ErrKey) {
		t.Fatalf("second key first: %d %v", m, err)
	}
	notStamp := &transaction.Transaction{Outputs: []*transaction.TransactionOutput{{Satoshis: 1, LockingScript: &script.Script{script.OpTRUE}}}}
	for name, tx := range map[string]*transaction.Transaction{"no outputs": {}, "not a stamp": notStamp} {
		if _, _, err := SheetOutputs(tx); !errors.Is(err, ErrLock) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if _, _, err := SheetOutputs(nil); !errors.Is(err, ErrParams) {
		t.Fatalf("nil sheet: %v", err)
	}
}

// TestBEEFTxidOnly: the txid-only form names the sheet and carries neither
// its bytes nor a BUMP, and decodes to the spending transaction.
func TestBEEFTxidOnly(t *testing.T) {
	sheet, _ := testSheet(t, testWallet(t, "beef publisher"), SheetParams{Outputs: 2, Satoshis: 1, Key: testKey})
	k := transaction.NewTransaction()
	k.AddInputFromTx(sheet, 0, nil)
	k.Inputs[0].UnlockingScript = &script.Script{}
	k.AddOutput(&transaction.TransactionOutput{LockingScript: &script.Script{script.OpTRUE}})
	obj, err := BEEFTxidOnly(k)
	if err != nil {
		t.Fatal(err)
	}
	got, id, beef, err := DecodeBEEFWithID(obj, MaxObjectOpen)
	if err != nil {
		t.Fatal(err)
	}
	if *id != *k.TxID() || *got.TxID() != *id || got.Inputs[0].SourceTransaction != nil {
		t.Fatal("the carrier should arrive whole and without its sheet")
	}
	bt := beef.Transactions[*sheet.TxID()]
	if bt == nil || bt.DataFormat != transaction.TxIDOnly || len(beef.BUMPs) != 0 {
		t.Fatal("the sheet is not a txid-only entry")
	}
	if _, _, _, err := DecodeBEEFWithID(obj, len(obj)-1); !errors.Is(err, ErrShape) {
		t.Fatalf("object bound: %v", err)
	}
	if _, _, _, err := DecodeBEEFWithID([]byte("not beef"), MaxObjectOpen); !errors.Is(err, ErrShape) {
		t.Fatalf("not BEEF: %v", err)
	}
	if _, err := BEEFTxidOnly(transaction.NewTransaction()); !errors.Is(err, ErrShape) {
		t.Fatalf("no input: %v", err)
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
