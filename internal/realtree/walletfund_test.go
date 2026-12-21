// Copyright (c) 2026 Lightweb Inc.

package realtree

import (
	"context"
	"errors"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bgateway/internal/fakenode"
)

// bank is a wallet for tests: a second home on the same node whose
// CreateAction pays the asked output from its coinbase and broadcasts it.
type bank struct {
	wallet.Interface
	t       *testing.T
	h       *Home
	n       Node
	network wallet.Network
	paid    int
}

func (b *bank) GetNetwork(context.Context, any, string) (*wallet.GetNetworkResult, error) {
	return &wallet.GetNetworkResult{Network: b.network}, nil
}

func (b *bank) CreateAction(ctx context.Context, args wallet.CreateActionArgs, _ string) (*wallet.CreateActionResult, error) {
	b.paid++
	tip, err := b.n.Asset.BestHeader(ctx)
	if err != nil {
		return nil, err
	}
	p := mintParams(1)
	payer := b.h.payer(b.n, tip.Height, &p, b.n.Settler)
	coin, err := b.h.wallet.Pool.Take(tip.Height)
	if err != nil {
		return nil, err
	}
	parent, err := payer.Parent(ctx, coin)
	if err != nil {
		return nil, err
	}
	out := args.Outputs[0]
	tx := transaction.NewTransaction()
	tx.AddInput(&transaction.TransactionInput{
		SourceTXID:              parent.TxID(),
		SourceTxOutIndex:        coin.Vout,
		SourceTransaction:       parent,
		SequenceNumber:          0xffffffff,
		UnlockingScriptTemplate: b.h.Signer().FundUnlocker(),
	})
	tx.AddOutput(&transaction.TransactionOutput{LockingScript: script.NewFromBytes(out.LockingScript), Satoshis: out.Satoshis})
	if err := tx.Sign(); err != nil {
		return nil, err
	}
	if err := b.n.Settler.Submit(ctx, tx); err != nil {
		return nil, err
	}
	beef, err := tx.AtomicBEEF(false)
	if err != nil {
		return nil, err
	}
	var id chainhash.Hash
	copy(id[:], tx.TxID()[:])
	return &wallet.CreateActionResult{Txid: id, Tx: beef}, nil
}

// nodeHeaders is the test node's headers as a chain tracker.
type nodeHeaders struct{ f *fakenode.Node }

func (c nodeHeaders) IsValidRootForHeight(_ context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	b, ok := c.f.At(height)
	return ok && b.Header.MerkleRoot == *root, nil
}

func (c nodeHeaders) CurrentHeight(context.Context) (uint32, error) { return c.f.Tip(), nil }

// TestFundFromWallet funds a home from a wallet: the payment is taken
// once it mines, a mainnet wallet is refused before it pays, and the
// coin mints a sheet.
func TestFundFromWallet(t *testing.T) {
	bh, f, n := fundedHome(t)
	f.AutoMine = true
	h, err := Init(homeDir(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	ctx := context.Background()
	w := &bank{t: t, h: bh, n: n, network: wallet.NetworkMainnet}
	p := mintParams(8)
	hc := nodeHeaders{f}

	if _, err := h.FundFromWallet(ctx, n, w, hc, 20000, p); !errors.Is(err, ErrMainnetWallet) {
		t.Fatalf("mainnet wallet: %v", err)
	}
	if w.paid != 0 {
		t.Fatal("a mainnet wallet was asked to pay")
	}
	if _, err := h.FundFromWallet(ctx, n, w, hc, 0, p); err == nil {
		t.Fatal("no amount: accepted")
	}

	w.network = wallet.NetworkTestnet
	res, err := h.FundFromWallet(ctx, n, w, hc, 20000, p)
	if err != nil {
		t.Fatal(err)
	}
	if res.Added != 1 || res.Sats != 20000 || res.Height == 0 || res.Txid == "" {
		t.Fatalf("fund: %+v", res)
	}
	if ps := h.Pool(res.Height); ps.Outputs != 1 || ps.Spendable != 20000 {
		t.Fatalf("pool: %+v", ps)
	}

	// The coin is real: it pays for a sheet.
	key := [16]byte{7}
	p.SheetKey = &key
	rec, err := h.Mint(ctx, n, p)
	if err != nil {
		t.Fatal(err)
	}
	if rec.SheetKey == "" || rec.Outputs != 8 {
		t.Fatalf("sheet: %+v", rec)
	}
}
