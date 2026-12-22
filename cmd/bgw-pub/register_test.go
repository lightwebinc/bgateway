package main

import (
	"bytes"
	"context"
	"errors"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/template/p2pkh"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/bca"
	"github.com/lightwebinc/bcommon/headers"
	"github.com/lightwebinc/bcommon/testchain"
)

// payWallet is a BRC-100 wallet on a test chain: it signs as its key does,
// pays from one coinbase coin, and lists what it paid into the
// registration basket with the chain's proof.
type payWallet struct {
	wallet.Interface
	t     *testing.T
	chain *testchain.Chain
	key   *ec.PrivateKey
	coin  *transaction.Transaction
	paid  *transaction.Transaction
	spent bool
}

func newPayWallet(t *testing.T, c *testchain.Chain, seed byte) *payWallet {
	t.Helper()
	k, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{seed}, 32))
	pw, err := wallet.NewCompletedProtoWallet(k)
	if err != nil {
		t.Fatal(err)
	}
	addr, _ := script.NewAddressFromPublicKey(k.PubKey(), true)
	lock, _ := p2pkh.Lock(addr)
	if _, err := c.Generate(1, addr.AddressString); err != nil {
		t.Fatal(err)
	}
	w := &payWallet{Interface: pw, t: t, chain: c, key: k}
	for _, id := range c.Txids() {
		tx := c.Tx(id)
		if tx.Inputs[0].SourceTxOutIndex == 0xffffffff && bytes.Equal(*tx.Outputs[0].LockingScript, *lock) {
			w.coin = tx
		}
	}
	if w.coin == nil {
		t.Fatal("no coinbase for the wallet")
	}
	w.coin.MerklePath, _, _ = c.Proof(w.coin.TxID().String())
	other, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{0x99}, 32))
	oa, _ := script.NewAddressFromPublicKey(other.PubKey(), true)
	if _, err := c.Generate(testchain.Maturity, oa.AddressString); err != nil {
		t.Fatal(err)
	}
	return w
}

func (w *payWallet) CreateAction(_ context.Context, args wallet.CreateActionArgs, _ string) (*wallet.CreateActionResult, error) {
	if len(args.Outputs) != 1 || args.Outputs[0].Basket != registrationBasket || args.Options == nil || args.Options.RandomizeOutputs == nil || *args.Options.RandomizeOutputs {
		w.t.Errorf("createAction: %+v", args)
	}
	addr, _ := script.NewAddressFromPublicKey(w.key.PubKey(), true)
	change, _ := p2pkh.Lock(addr)
	unlock, _ := p2pkh.Unlock(w.key, nil)
	tx := transaction.NewTransaction()
	tx.AddInputFromTx(w.coin, 0, unlock)
	lock := script.Script(args.Outputs[0].LockingScript)
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: args.Outputs[0].Satoshis, LockingScript: &lock})
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: w.coin.Outputs[0].Satoshis - 1 - 200, LockingScript: change})
	if err := tx.Sign(); err != nil {
		return nil, err
	}
	if err := w.chain.Send(tx); err != nil {
		return nil, err
	}
	beef, err := tx.AtomicBEEF(false)
	if err != nil {
		return nil, err
	}
	w.paid = tx
	return &wallet.CreateActionResult{Txid: *tx.TxID(), Tx: beef}, nil
}

func (w *payWallet) ListOutputs(_ context.Context, args wallet.ListOutputsArgs, _ string) (*wallet.ListOutputsResult, error) {
	if args.Basket != registrationBasket || args.Include != wallet.OutputIncludeEntireTransactions {
		w.t.Errorf("listOutputs: %+v", args)
	}
	if w.paid == nil || w.spent {
		return &wallet.ListOutputsResult{}, nil
	}
	tx := w.paid
	tx.MerklePath, _, _ = w.chain.Proof(tx.TxID().String())
	b, err := tx.BEEF()
	if err != nil {
		return nil, err
	}
	return &wallet.ListOutputsResult{TotalOutputs: 1, BEEF: b, Outputs: []wallet.Output{{
		Satoshis: 1, Spendable: true, Outpoint: transaction.Outpoint{Txid: *tx.TxID(), Index: 0},
	}}}, nil
}

func registerRun(t *testing.T, args ...string) (int, string) {
	t.Helper()
	var out, errs bytes.Buffer
	code := registerMain(context.Background(), args, &out, &errs)
	return code, out.String() + errs.String()
}

func TestRegisterFromWallet(t *testing.T) {
	c := testchain.New(200)
	srv := httptest.NewServer(c)
	defer srv.Close()
	src := "chaintracks:" + srv.URL + "/chaintracks/v2"
	w := newPayWallet(t, c, 0x41)
	stranger := newPayWallet(t, c, 0x42)
	realWallet := openWallet
	defer func() { openWallet = realWallet }()
	use := func(pw *payWallet) {
		openWallet = func(string) (wallet.Interface, error) { return pw, nil }
	}
	use(w)
	dir := filepath.Join(t.TempDir(), "reg")
	url := "json+http://127.0.0.1:3321"
	must := func(want int, words string, args ...string) string {
		t.Helper()
		code, out := registerRun(t, args...)
		if code != want || !strings.Contains(out, words) {
			t.Fatalf("register %v: exit %d (want %d), want %q in:\n%s", args, code, want, words, out)
		}
		return out
	}
	must(1, "-prefix is required", "-wallet", url, "-dir", dir)
	must(1, "not an IPv6 /64", "-wallet", url, "-dir", dir, "-prefix", "2001:db8::/48")
	must(1, "this host only", "-wallet", "auth+https://wallet.example", "-dir", dir, "-prefix", "2001:db8:0:5::/64")
	must(1, "go with -finish", "-wallet", url, "-dir", dir, "-prefix", "2001:db8:0:5::/64", "-header-source", src)
	must(1, "no registration in", "-wallet", url, "-dir", t.TempDir(), "-finish", "-header-source", src)
	out := must(0, "registration ", "-wallet", url, "-dir", dir, "-prefix", "2001:db8:0:5::/64", "-modifiers", "3")
	if !strings.Contains(out, w.paid.TxID().String()) {
		t.Fatalf("make:\n%s", out)
	}
	must(1, "registers once", "-wallet", url, "-dir", dir, "-prefix", "2001:db8:0:5::/64")
	must(1, "needs -header-source", "-wallet", url, "-dir", dir, "-finish")
	must(1, "-finish finishes one", "-wallet", url, "-dir", dir, "-finish", "-header-source", src, "-modifiers", "2")
	must(1, "public chain", "-wallet", url, "-dir", dir, "-finish", "-header-source", "woc:main", "-lab-bits", "1")
	// The paper's rule: a regtest header is under mainnet's floor, so the
	// header source itself refuses it.
	must(1, "the header at height", "-wallet", url, "-dir", dir, "-finish", "-header-source", src)
	use(stranger)
	must(1, "is not the registration's", "-wallet", url, "-dir", dir, "-finish", "-header-source", src, "-lab-bits", "1")
	use(w)
	w.spent = true
	must(1, "withdrawn", "-wallet", url, "-dir", dir, "-finish", "-header-source", src, "-lab-bits", "1")
	w.spent = false
	out = must(0, "2001:db8:0:5:", "-wallet", url, "-dir", dir, "-finish", "-header-source", src, "-lab-bits", "1")
	if n := strings.Count(out, "cert-"); n != 3 {
		t.Fatalf("finish: %d certificates:\n%s", n, out)
	}

	// Each certificate reads back and verifies on its own.
	rec, err := readRegistration(filepath.Join(dir, registrationFile))
	if err != nil || len(rec.Addresses) != 3 || rec.BUMP == "" || rec.Header == "" {
		t.Fatalf("record: %+v %v", rec, err)
	}
	hc, _ := headers.NewSource(src)
	hc.Network = headers.Regtest
	for i, a := range rec.Addresses {
		b, err := os.ReadFile(filepath.Join(dir, "cert-"+string(rune('0'+i))+".bin"))
		if err != nil || !bytes.HasPrefix(b, []byte("cac\x01")) {
			t.Fatalf("cert %d: %v", i, err)
		}
		cert, err := bca.ParseCert(b, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := bca.Verify(context.Background(), netip.MustParseAddr(a), w.key.PubKey(), cert, bca.Lab(bca.FromClient(hc), 1)); err != nil {
			t.Fatalf("cert %d: %v", i, err)
		}
		if err := bca.Verify(context.Background(), netip.MustParseAddr(a), stranger.key.PubKey(), cert, bca.Lab(bca.FromClient(hc), 1)); !errors.Is(err, bca.ErrKey) {
			t.Fatalf("cert %d under another key: %v", i, err)
		}
	}

	// A payment not mined yet: the wallet holds no proof.
	use(newPayWallet(t, c, 0x43))
	c.SetHold(true)
	held := filepath.Join(t.TempDir(), "held")
	must(0, "registration ", "-wallet", url, "-dir", held, "-prefix", "2001:db8:0:6::/64", "-modifiers", "1")
	must(1, "no proof", "-wallet", url, "-dir", held, "-finish", "-header-source", src, "-lab-bits", "1")
}
