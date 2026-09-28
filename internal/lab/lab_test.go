package lab

import (
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
)

func TestMerkleProofVerifies(t *testing.T) {
	ctx := context.Background()
	for _, depth := range []int{1, 2, 20, 24, 32} {
		store := NewHeaderStore()
		rng := Rand(uint64(depth))
		txid := chainhash.DoubleHashH([]byte{byte(depth)})
		start := time.Now()
		mp, err := store.Place(txid, depth, 500, rng)
		if err != nil {
			t.Fatal(err)
		}
		if el := time.Since(start); el > 500*time.Millisecond {
			t.Errorf("depth %d took %v", depth, el)
		}
		ok, err := mp.Verify(ctx, &txid, store)
		if err != nil || !ok {
			t.Fatalf("depth %d: verify %v %v", depth, ok, err)
		}
		// The BUMP survives its binary encoding.
		again, err := transaction.NewMerklePathFromBinary(mp.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := again.Verify(ctx, &txid, store); err != nil || !ok {
			t.Fatalf("depth %d: re-parsed BUMP does not verify: %v", depth, err)
		}
		// Another txid, or the right txid at another height, does not verify.
		other := chainhash.DoubleHashH([]byte("other"))
		if ok, _ := mp.Verify(ctx, &other, store); ok {
			t.Fatalf("depth %d: foreign txid verified", depth)
		}
		mp.BlockHeight = 501
		if ok, _ := mp.Verify(ctx, &txid, store); ok {
			t.Fatalf("depth %d: wrong height verified", depth)
		}
	}
}

func TestMerkleProofBounds(t *testing.T) {
	for _, d := range []int{0, -1, MaxDepth + 1} {
		if _, _, err := MerkleProof(chainhash.Hash{}, d, 1, Rand(1)); err == nil {
			t.Fatalf("depth %d accepted", d)
		}
	}
}

func TestGrind(t *testing.T) {
	root := chainhash.DoubleHashH([]byte("root"))
	for _, bits := range []int{8, 10, 12} {
		h := NewHeader(chainhash.Hash{}, root, 1_790_000_000)
		if _, err := Grind(h, bits); err != nil {
			t.Fatal(err)
		}
		if got := LeadingZeroBits(h.Hash()); got < bits {
			t.Fatalf("ground to %d bits, want %d", got, bits)
		}
		if h.MerkleRoot != root || len(h.Bytes()) != 80 {
			t.Fatal("grind changed the root or the header size")
		}
	}
	if _, err := Grind(NewHeader(chainhash.Hash{}, root, 0), MaxGrindBits+1); err == nil {
		t.Fatal("grind bound not enforced")
	}
}

func TestLeadingZeroBits(t *testing.T) {
	var h chainhash.Hash
	if LeadingZeroBits(h) != 256 {
		t.Fatal("zero hash")
	}
	h[31] = 0x01
	if LeadingZeroBits(h) != 7 {
		t.Fatal("display order")
	}
	h[31], h[30] = 0, 0x40
	if LeadingZeroBits(h) != 9 {
		t.Fatal("second byte")
	}
}

func TestChainFundAndMine(t *testing.T) {
	ctx := context.Background()
	c := NewChain(7, 24)
	key := Key("lab funder")
	tx, unlocker, err := c.Fund(key, 1000)
	if err != nil || unlocker == nil {
		t.Fatal(err)
	}
	if tx.MerklePath == nil {
		t.Fatal("funded parent has no BUMP")
	}
	ok, err := tx.MerklePath.Verify(ctx, tx.TxID(), c.Store)
	if err != nil || !ok {
		t.Fatalf("coinbase BUMP: %v %v", ok, err)
	}
	h, ok2 := c.Store.Header(tx.MerklePath.BlockHeight)
	if !ok2 || LeadingZeroBits(h.Hash()) < c.GrindBits {
		t.Fatal("header not registered or not ground")
	}
	tip, _ := c.Store.CurrentHeight(ctx)
	if tip != tx.MerklePath.BlockHeight {
		t.Fatalf("tip %d, block %d", tip, tx.MerklePath.BlockHeight)
	}
}

func TestKeyDeterministic(t *testing.T) {
	a, b := Key("x"), Key("x")
	if a.PubKey().ToDERHex() != b.PubKey().ToDERHex() || Key("y").PubKey().ToDERHex() == a.PubKey().ToDERHex() {
		t.Fatal("Key is not a deterministic function of its label")
	}
}

func BenchmarkMerkleProofDepth24(b *testing.B) {
	rng := Rand(1)
	txid := chainhash.DoubleHashH([]byte("bench"))
	for b.Loop() {
		if _, _, err := MerkleProof(txid, 24, 1, rng); err != nil {
			b.Fatal(err)
		}
	}
}
