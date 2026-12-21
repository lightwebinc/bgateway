// Copyright (c) 2026 Lightweb Inc.

package realtree

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/walletfund"
	"github.com/lightwebinc/bgateway/internal/fakenode"
)

// bank is a wallet for tests: a second home on the same node whose
// CreateAction pays the asked output from its coinbase and broadcasts it.
type bank struct {
	wallet.Interface
	t          *testing.T
	h          *Home
	n          Node
	network    wallet.Network
	paid       int
	f          *fakenode.Node
	otherChain bool
	noTxid     bool
	wrongTx    bool   // answer the parent's transaction in place of the payment
	sayParent  bool   // name the parent's txid, answer the payment
	noBEEF     bool   // answer the txid alone
	after      func() // called once the payment is submitted
	last       string // the last payment's txid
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
	b.last = tx.TxID().String()
	if b.wrongTx {
		if beef, err = parent.AtomicBEEF(false); err != nil {
			return nil, err
		}
	}
	var id chainhash.Hash
	if !b.noTxid {
		copy(id[:], tx.TxID()[:])
	}
	if b.sayParent {
		copy(id[:], parent.TxID()[:])
	}
	if b.noBEEF {
		beef = nil
	}
	if b.after != nil {
		b.after()
	}
	return &wallet.CreateActionResult{Txid: id, Tx: beef}, nil
}

func (b *bank) GetHeaderForHeight(_ context.Context, a wallet.GetHeaderArgs, _ string) (*wallet.GetHeaderResult, error) {
	if b.otherChain {
		return &wallet.GetHeaderResult{Header: make([]byte, 80)}, nil
	}
	blk, ok := b.f.At(a.Height)
	if !ok {
		return nil, errors.New("no such block")
	}
	return &wallet.GetHeaderResult{Header: blk.Header.Bytes()}, nil
}

// nodeHeaders is the test node's headers as a chain tracker: down, or
// behind by one answer for each new height, when told to be.
type nodeHeaders struct {
	f      *fakenode.Node
	down   bool
	behind bool
	asked  map[uint32]bool
}

func (c *nodeHeaders) IsValidRootForHeight(_ context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	if c.down {
		return false, errors.New("connection refused")
	}
	if c.behind && !c.asked[height] {
		c.asked[height] = true
		return false, nil
	}
	b, ok := c.f.At(height)
	return ok && b.Header.MerkleRoot == *root, nil
}

func (c *nodeHeaders) CurrentHeight(context.Context) (uint32, error) {
	tip := c.f.Tip()
	if c.behind && !c.asked[tip] {
		return tip - 1, nil
	}
	return tip, nil
}

// TestFundFromWallet funds a home from a wallet. Nothing is paid unless
// node, wallet and header source are on one chain; a payment is taken once
// it mines, also when the header source is a block behind the node; one
// not mined in time is written down, not paid again, and taken later by
// its txid.
func TestFundFromWallet(t *testing.T) {
	bh, f, n := fundedHome(t)
	// The bank pays each time with a whole coinbase: give it two more.
	if _, err := bh.Fund(context.Background(), n, 8, 0); err != nil {
		t.Fatal(err)
	}
	f.Mine(100)
	dir := homeDir(t)
	h, err := Init(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	ctx := context.Background()
	w := &bank{t: t, h: bh, n: n, f: f, network: wallet.NetworkMainnet}
	p := mintParams(8)
	p.Timeout = 300 * time.Millisecond
	hc := &nodeHeaders{f: f, asked: map[uint32]bool{}}

	// Refused before the wallet is asked to pay.
	if _, err := h.FundFromWallet(ctx, n, w, hc, 20000, p); !errors.Is(err, ErrWallet) {
		t.Fatalf("mainnet wallet: %v", err)
	}
	w.network = "regtest"
	if _, err := h.FundFromWallet(ctx, n, w, hc, 20000, p); !errors.Is(err, ErrWallet) {
		t.Fatalf("a network that is not testnet: %v", err)
	}
	w.network, w.otherChain = wallet.NetworkTestnet, true
	if _, err := h.FundFromWallet(ctx, n, w, hc, 20000, p); !errors.Is(err, ErrWallet) {
		t.Fatalf("a wallet on another chain: %v", err)
	}
	w.otherChain, hc.down = false, true
	if _, err := h.FundFromWallet(ctx, n, w, hc, 20000, p); !errors.Is(err, ErrHeaders) {
		t.Fatalf("header source down: %v", err)
	}
	hc.down = false
	if _, err := h.FundFromWallet(ctx, n, w, hc, 0, p); err == nil {
		t.Fatal("no amount: accepted")
	}
	if w.paid != 0 {
		t.Fatalf("the wallet was asked to pay %d times before the checks passed", w.paid)
	}

	// No block comes: the payment is written down and not paid again.
	res, err := h.FundFromWallet(ctx, n, w, hc, 20000, p)
	var pending *walletfund.PendingError
	if !errors.As(err, &pending) || pending.Txid == "" || res == nil || res.Txid != pending.Txid {
		t.Fatalf("no block: %+v %v", res, err)
	}
	h.Close()
	if h, err = Open(dir); err != nil {
		t.Fatal(err)
	}
	if got := h.PendingFunds(); len(got) != 1 || got[0] != pending.Txid {
		t.Fatalf("waiting payments: %v", got)
	}
	f.Mine(1)
	if _, err := h.FundFromWallet(ctx, n, w, hc, 20000, p); !errors.Is(err, ErrPendingFund) || w.paid != 1 {
		t.Fatalf("a second funding while one waits: %v, paid %d", err, w.paid)
	}
	// Mined: it is not to be forgotten. Taken by its txid, once; a second
	// take adds nothing.
	f.Mine(1)
	if err := h.ForgetFund(ctx, n, pending.Txid); !errors.Is(err, ErrMined) {
		t.Fatalf("forget a mined payment: %v", err)
	}
	res, err = h.TakeFund(ctx, n, hc, pending.Txid)
	if err != nil || res.Added != 1 || res.Sats != 20000 || len(h.PendingFunds()) != 0 {
		t.Fatalf("take: %+v %v, waiting %v", res, err, h.PendingFunds())
	}
	if res, err = h.TakeFund(ctx, n, hc, pending.Txid); err != nil || res.Added != 0 {
		t.Fatalf("second take: %+v %v", res, err)
	}

	// A payment that never reaches a block (the wallet's transaction is
	// lost): the wait is ended by hand, and only while the node shows no
	// block for it. A wallet that answers no txid is named by its
	// transaction all the same.
	w.noTxid = true
	res, err = h.FundFromWallet(ctx, n, w, hc, 20000, p)
	if !errors.As(err, &pending) || strings.Trim(pending.Txid, "0") == "" || h.PendingFunds()[0] != pending.Txid {
		t.Fatalf("a wallet that answers no txid: %v, waiting %v", err, h.PendingFunds())
	}
	w.noTxid = false
	if h.st.Version != stateVersionPending {
		t.Fatalf("state version %d with a payment waiting", h.st.Version)
	}
	if err := h.ForgetFund(ctx, n, pending.Txid); err != nil || len(h.PendingFunds()) != 0 || h.st.Version != stateVersion {
		t.Fatalf("forget: %v, waiting %v, version %d", err, h.PendingFunds(), h.st.Version)
	}
	f.Mine(1) // it mines after all: taken by its txid, though no longer waited for
	if res, err = h.TakeFund(ctx, n, hc, pending.Txid); err != nil || res.Added != 1 {
		t.Fatalf("take after forget: %+v %v", res, err)
	}

	// A node that cannot be asked proves nothing: the wait is kept.
	w.noTxid = true
	if _, err = h.FundFromWallet(ctx, n, w, hc, 20000, p); !errors.As(err, &pending) {
		t.Fatal(err)
	}
	w.noTxid = false
	dead := n
	dead.Asset = &nodeapi.Asset{Base: "http://127.0.0.1:1"}
	if err := h.ForgetFund(ctx, dead, pending.Txid); err == nil || len(h.PendingFunds()) != 1 {
		t.Fatalf("forget with the node down: %v, waiting %v", err, h.PendingFunds())
	}
	f.Mine(1)
	if res, err = h.TakeFund(ctx, n, hc, pending.Txid); err != nil || res.Added != 1 || len(h.PendingFunds()) != 0 {
		t.Fatalf("take: %+v %v", res, err)
	}

	// A wallet that names one transaction and answers another: both names
	// are kept, so the one that was broadcast cannot be paid for twice.
	w.wrongTx = true
	res, err = h.FundFromWallet(ctx, n, w, hc, 20000, p)
	w.wrongTx = false
	if err == nil || len(h.PendingFunds()) != 1 || h.PendingFunds()[0] != w.last {
		t.Fatalf("two names: %v, waiting %v, paid in %s", err, h.PendingFunds(), w.last)
	}
	f.Mine(1)
	if res, err = h.TakeFund(ctx, n, hc, w.last); err != nil || res.Added != 1 || len(h.PendingFunds()) != 0 {
		t.Fatalf("take the one that was paid: %+v %v", res, err)
	}

	// The other way round: the name is a mined transaction that pays the
	// home nothing, the answer is the payment. The payment is taken, the
	// name waits, and taking it ends the wait.
	f.AutoMine = true
	w.sayParent = true
	res, err = h.FundFromWallet(ctx, n, w, hc, 20000, p)
	w.sayParent = false
	if err != nil || res.Txid != w.last || res.Added != 1 || len(h.PendingFunds()) != 1 || h.PendingFunds()[0] == w.last {
		t.Fatalf("named the parent: %+v %v, waiting %v", res, err, h.PendingFunds())
	}
	if _, err = h.FundFromWallet(ctx, n, w, hc, 20000, p); !errors.Is(err, ErrPendingFund) {
		t.Fatalf("paid with a name waiting: %v", err)
	}
	if _, err = h.TakeFund(ctx, n, hc, h.PendingFunds()[0]); !errors.Is(err, bwallet.ErrPaysNothing) || len(h.PendingFunds()) != 0 {
		t.Fatalf("take a name that pays nothing: %v, waiting %v", err, h.PendingFunds())
	}

	// A wallet that answers the txid and no transaction: the block is
	// waited for and the payment taken by its txid.
	w.noBEEF = true
	f.AutoMine = false
	p.Timeout = 5 * time.Second
	mined := make(chan struct{})
	w.after = func() { // the block comes a while after the wallet has paid
		go func() {
			defer close(mined)
			time.Sleep(150 * time.Millisecond)
			f.Mine(1)
		}()
	}
	res, err = h.FundFromWallet(ctx, n, w, hc, 20000, p)
	<-mined
	w.noBEEF, w.after = false, nil
	f.AutoMine = true
	p.Timeout = 300 * time.Millisecond
	if err != nil || res.Txid != w.last || res.Added != 1 || len(h.PendingFunds()) != 0 {
		t.Fatalf("no transaction answered: %+v %v, waiting %v", res, err, h.PendingFunds())
	}

	// A wallet that names nothing at all: the wait has no name, no take
	// ends it, and forgetting it does.
	w.noBEEF, w.noTxid = true, true
	_, err = h.FundFromWallet(ctx, n, w, hc, 20000, p)
	w.noBEEF, w.noTxid = false, false
	zero := strings.Repeat("0", 64)
	if err == nil || len(h.PendingFunds()) != 1 || h.PendingFunds()[0] != zero {
		t.Fatalf("nothing named: %v, waiting %v", err, h.PendingFunds())
	}
	if res, err = h.TakeFund(ctx, n, hc, w.last); err != nil || res.Added != 1 || len(h.PendingFunds()) != 1 {
		t.Fatalf("take beside a nameless wait: %+v %v, waiting %v", res, err, h.PendingFunds())
	}
	if err = h.ForgetFund(ctx, n, zero); err != nil || len(h.PendingFunds()) != 0 {
		t.Fatalf("forget the nameless wait: %v, waiting %v", err, h.PendingFunds())
	}

	// The usual run, with a header source one answer behind the node for
	// each new block: asked again, then taken.
	f.AutoMine = true
	p.Timeout = 2 * time.Second
	for at := uint32(0); at <= f.Tip(); at++ {
		hc.asked[at] = true // it holds the chain so far
	}
	hc.behind = true
	res, err = h.FundFromWallet(ctx, n, w, hc, 30000, p)
	if err != nil {
		t.Fatal(err)
	}
	if res.Added != 1 || res.Sats != 30000 || res.Height == 0 || len(h.PendingFunds()) != 0 {
		t.Fatalf("fund: %+v", res)
	}
	if ps := h.Pool(res.Height); ps.Outputs != 8 || ps.Spendable != 170000 {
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
