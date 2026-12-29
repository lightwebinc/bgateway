package stamp_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bcommon/verify"

	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/seal"
	"github.com/lightwebinc/bgateway/internal/stamp"
)

const orig = "bgateway.test"

// memSeen is a record of stamps used, in memory.
type memSeen struct{ m map[postage.Outpoint][32]byte }

func (s *memSeen) Lookup(o postage.Outpoint) ([32]byte, bool) { c, ok := s.m[o]; return c, ok }
func (s *memSeen) Add(o postage.Outpoint, c [32]byte, _ uint32) error {
	if _, ok := s.m[o]; !ok {
		s.m[o] = c
	}
	return nil
}
func (s *memSeen) Sync() error   { return nil }
func (s *memSeen) Floor() uint32 { return 0 }

type gateway struct {
	key *ec.PrivateKey
	w   wallet.Interface
	id  [33]byte
}

func newGateway(t *testing.T, b byte) gateway {
	t.Helper()
	k, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{b}, 32))
	w, err := wallet.NewCompletedProtoWallet(k)
	if err != nil {
		t.Fatal(err)
	}
	g := gateway{key: k, w: w}
	copy(g.id[:], k.PubKey().Compressed())
	return g
}

// sheet mints a proven sheet of n stamps of value sat for g at height.
func sheet(t *testing.T, g gateway, key [16]byte, n int, sat uint64, height uint32) *transaction.Transaction {
	t.Helper()
	lock, err := carrier.FundingLock(context.Background(), g.w, orig, stamp.Params(key))
	if err != nil {
		t.Fatal(err)
	}
	nowhere := chainhash.Hash(bytes.Repeat([]byte{byte(height)}, 32))
	tx := transaction.NewTransaction()
	tx.AddInput(&transaction.TransactionInput{SourceTXID: &nowhere, UnlockingScript: &script.Script{},
		SequenceNumber: transaction.MaxTxInSequenceNum})
	for range n {
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: sat, LockingScript: lock})
	}
	return goldentest.Proven(tx, height)
}

func mint(t *testing.T, g gateway, r *record.Batch, sh *transaction.Transaction, vout uint32) []byte {
	t.Helper()
	r.Publisher = g.id
	payload, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	car, err := carrier.Mint(context.Background(), g.w, orig, stamp.Params(r.SheetKey), payload, sh, vout)
	if err != nil {
		t.Fatal(err)
	}
	return car.Bytes()
}

// TestSealedLink is the sealed link's path in one process: the receiver offers a
// one-time key on its own stamp, the sender seals packets to it on its own,
// and a verifier that holds only headers and the two sheets checks both, once.
func TestSealedLink(t *testing.T) {
	ctx := context.Background()
	sender, receiver := newGateway(t, 0x51), newGateway(t, 0x52)
	network := sha256.Sum256([]byte("tm_lab_net"))
	var sKey, rKey [16]byte
	copy(sKey[:], bytes.Repeat([]byte{0x0a}, 16))
	copy(rKey[:], bytes.Repeat([]byte{0x0b}, 16))
	sSheet, rSheet := sheet(t, sender, sKey, 3, 5, 200), sheet(t, receiver, rKey, 1, 5, 201)
	tr := &goldentest.Tracker{Roots: map[uint32]string{200: sSheet.TxID().String(), 201: rSheet.TxID().String()}, Tip: 205}
	p := stamp.Profile()
	v := &postage.Verifier{Headers: tr, MaxBytes: stamp.MaxProof,
		Policy: postage.Policy{MinValue: 1, MaxAge: 144, MinConf: 1, Seen: &memSeen{m: map[postage.Outpoint][32]byte{}}}}

	add := func(sh *transaction.Transaction) *postage.Sheet {
		t.Helper()
		proof, err := sh.AtomicBEEF(false)
		if err != nil {
			t.Fatal(err)
		}
		held, code, why := v.AddSheet(ctx, proof, p)
		if code != verify.Verified {
			t.Fatalf("AddSheet: %s (%s)", code, why)
		}
		return held
	}
	sHeld, rHeld := add(sSheet), add(rSheet)

	// The receiver's offer.
	rPriv, rPub, err := seal.OneTime()
	if err != nil {
		t.Fatal(err)
	}
	offer := mint(t, receiver, &record.Batch{Network: network, Seq: 1, SheetKey: rKey, Type: record.TypeOffer,
		Body: record.Offer{OneTime: rPub, Receiver: rPub, NotAfter: 1_900_000_000}.Bytes()}, rSheet, 0)
	st, code, why := v.CheckOn(ctx, rHeld, offer, p)
	if code != verify.Verified {
		t.Fatalf("offer: %s (%s)", code, why)
	}
	got, err := record.DecodeBatch(st.Payload)
	if err != nil || got.Publisher != receiver.id {
		t.Fatalf("offer record: %v", err)
	}
	held, err := record.ParseOffer(got.Body)
	if err != nil || held.OneTime != rPub {
		t.Fatalf("offer body: %v", err)
	}

	// The sender seals to it.
	ePriv, ePub, err := seal.OneTime()
	if err != nil {
		t.Fatal(err)
	}
	names := seal.Names{SenderOneTime: ePub, ReceiverOneTime: held.OneTime, Sender: sender.id, Receiver: got.Publisher, Network: network}
	sk, err := seal.Derive(ePriv, held.OneTime, names)
	if err != nil {
		t.Fatal(err)
	}
	packets := [][]byte{bytes.Repeat([]byte{0x60}, 40), bytes.Repeat([]byte{0x45}, 1280)}
	plain, err := record.EncodePackets(packets, 17)
	if err != nil {
		t.Fatal(err)
	}
	ref := seal.KeyRef(ePub, held.OneTime)
	const seq = 7
	body, err := sk.Seal(nil, seq, seal.AAD(record.Magic2, sender.id, network, record.TypeIPPackets, seal.Suite, ref), plain)
	if err != nil {
		t.Fatal(err)
	}
	batch := &record.Batch{Network: network, Seq: seq, SheetKey: sKey, Type: record.TypeIPPackets, Suite: record.SuiteOneTime, KeyRef: ref, Body: body}
	car := mint(t, sender, batch, sSheet, 0)

	// Any router checks it; only the receiver opens it.
	st, code, why = v.CheckOn(ctx, sHeld, car, p)
	if code != verify.Verified {
		t.Fatalf("batch: %s (%s)", code, why)
	}
	in, err := record.DecodeBatch(st.Payload)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(st.Payload, packets[1]) {
		t.Fatal("a sealed record shows a packet")
	}
	e, offerRef, err := seal.SplitKeyRef(in.KeyRef)
	if err != nil || offerRef != seal.OfferRef(rPub) {
		t.Fatalf("key reference: %v", err)
	}
	rk, err := seal.Derive(rPriv, e, seal.Names{SenderOneTime: e, ReceiverOneTime: rPub, Sender: in.Publisher, Receiver: receiver.id, Network: in.Network})
	if err != nil {
		t.Fatal(err)
	}
	aad := seal.AAD(record.Magic2, in.Publisher, in.Network, in.Type, in.Suite, in.KeyRef)
	opened, err := rk.Open(in.Seq, aad, in.Body)
	if err != nil {
		t.Fatal(err)
	}
	back, err := record.DecodePackets(opened)
	if err != nil || len(back) != 2 || !bytes.Equal(back[1], packets[1]) {
		t.Fatalf("packets: %v", err)
	}

	// Seen again: the same carrier is a duplicate, another carrier on the
	// stamp is a double use.
	if _, code, _ := v.CheckOn(ctx, sHeld, car, p); code != verify.RefusedReplay {
		t.Fatalf("the same carrier again: %s, want %s", code, verify.RefusedReplay)
	}
	other := *batch
	other.Seq = seq + 1
	if _, code, _ := v.CheckOn(ctx, sHeld, mint(t, sender, &other, sSheet, 0), p); code != verify.RefusedFork {
		t.Fatalf("another carrier on a used stamp: %s, want %s", code, verify.RefusedFork)
	}

	// Nothing but the two one-time keys opens it: another network, another
	// sender name, another seq and a changed header all fail.
	wrong := names
	wrong.Network[0] ^= 1
	wk, err := seal.Derive(rPriv, e, wrong)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wk.Open(in.Seq, aad, in.Body); !errors.Is(err, seal.ErrOpen) {
		t.Fatal("a key for another network opened the body")
	}
	imp := seal.Names{SenderOneTime: e, ReceiverOneTime: rPub, Sender: receiver.id, Receiver: receiver.id, Network: in.Network}
	ik, err := seal.Derive(rPriv, e, imp)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ik.Open(in.Seq, aad, in.Body); !errors.Is(err, seal.ErrOpen) {
		t.Fatal("a key under another sender's name opened the body")
	}
	if _, err := rk.Open(in.Seq+1, aad, in.Body); !errors.Is(err, seal.ErrOpen) {
		t.Fatal("another seq opened the body")
	}
	if _, err := rk.Open(in.Seq, seal.AAD(record.Magic2, in.Publisher, in.Network, 3, in.Suite, in.KeyRef), in.Body); !errors.Is(err, seal.ErrOpen) {
		t.Fatal("another payload type opened the body")
	}
	rk.Forget()
	seal.Zero(rPriv)
	if _, err := rk.Open(in.Seq, aad, in.Body); !errors.Is(err, seal.ErrOpen) {
		t.Fatal("a forgotten key opened the body")
	}
}

// TestPolicy: a stamp under the face value floor, a sheet too old, and a
// record of the retired version are each refused.
func TestPolicy(t *testing.T) {
	ctx := context.Background()
	g := newGateway(t, 0x53)
	network := sha256.Sum256([]byte("tm_lab_net"))
	var key [16]byte
	sh := sheet(t, g, key, 1, 5, 200)
	proof, _ := sh.AtomicBEEF(false)
	p := stamp.Profile()
	body, _ := record.EncodePackets([][]byte{{0x45, 0}}, 0)
	car := mint(t, g, &record.Batch{Network: network, Seq: 1, SheetKey: key, Type: record.TypeIPPackets, Body: body}, sh, 0)
	root := map[uint32]string{200: sh.TxID().String()}

	dear := &postage.Verifier{Headers: &goldentest.Tracker{Roots: root, Tip: 205}, Policy: postage.Policy{MinValue: 6}}
	if _, code, _ := dear.AddSheet(ctx, proof, p); code != verify.RefusedValue {
		t.Fatalf("under the floor: %s, want %s", code, verify.RefusedValue)
	}
	old := &postage.Verifier{Headers: &goldentest.Tracker{Roots: root, Tip: 400}, Policy: postage.Policy{MaxAge: 144}}
	if _, code, _ := old.AddSheet(ctx, proof, p); code != verify.RefusedStale {
		t.Fatalf("too old: %s, want %s", code, verify.RefusedStale)
	}
	ok := &postage.Verifier{Headers: &goldentest.Tracker{Roots: root, Tip: 205}}
	held, code, why := ok.AddSheet(ctx, proof, p)
	if code != verify.Verified {
		t.Fatalf("AddSheet: %s (%s)", code, why)
	}
	if _, code, why := ok.CheckOn(ctx, held, car, p); code != verify.Verified {
		t.Fatalf("a clear batch: %s (%s)", code, why)
	}
	if v, is := record.IsBatch([]byte{0xa8, 0x00, 0x44, 'g', 'w', 'r', 0x01}); !is || v != 1 {
		t.Fatal("a version 1 record is not told as one")
	}
	if ours, err := p.Classify([]byte{0xa8, 0x00, 0x44, 'g', 'w', 'r', 0x01}); !ours || err == nil {
		t.Fatal("a version 1 record is not refused")
	}
}
