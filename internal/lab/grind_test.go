package lab

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-sdk/block"
)

// MineTarget grinds the block's header to nBits' target over the block's
// Merkle root, so the transaction's BUMP verifies against the chain.
func TestChainMineTarget(t *testing.T) {
	ctx := context.Background()
	c := NewChain(11, 16)
	lock, err := P2PKH(Key("mine target").PubKey())
	if err != nil {
		t.Fatal(err)
	}
	tx := Coinbase(lock, 1, 1)
	const bits = 0x1f00ffff // target 0x0000ffff00..., 16 leading zero bits
	h, height, res, err := c.MineTarget(ctx, tx, bits, 4)
	if err != nil {
		t.Fatal(err)
	}
	target, _ := TargetFromBits(bits)
	if h.Bits != bits || !MeetsTarget(h.Hash(), target) || LeadingZeroBits(h.Hash()) < 16 || res.Index == 0 {
		t.Fatalf("header %s bits %#x, %+v", h.Hash(), h.Bits, res)
	}
	if ok, err := tx.MerklePath.Verify(ctx, tx.TxID(), c.Store); err != nil || !ok || tx.MerklePath.BlockHeight != height {
		t.Fatalf("BUMP against the ground header: %v %v", ok, err)
	}
	if got, ok := c.Store.Header(height); !ok || got.Hash() != h.Hash() {
		t.Fatal("ground header not registered")
	}
	if _, _, err := c.MineWith(tx, func(h *block.Header) error { h.MerkleRoot[0] ^= 1; return nil }); err == nil {
		t.Fatal("MineWith accepted a changed Merkle root")
	}
}
