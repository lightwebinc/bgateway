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
	// changeFirst puts the change at output 0, as a wallet that ignores
	// RandomizeOutputs might; failAfterSend pays and broadcasts, then
	// answers an error, as a call that timed out after the wallet acted.
	changeFirst, failAfterSend bool
	// zeroTxid names no transaction in a successful answer.
	zeroTxid bool
	// coinVout is the output of coin the next payment spends.
	coinVout uint32
	// history is every registration paid, all listed in the basket.
	history []transaction.Outpoint
	// noProof lists mined payments without their proof, as a wallet that
	// has not caught up.
	noProof bool
	// signed counts createSignature calls.
	signed int
}

func (w *payWallet) CreateSignature(ctx context.Context, args wallet.CreateSignatureArgs, o string) (*wallet.CreateSignatureResult, error) {
	w.signed++
	return w.Interface.CreateSignature(ctx, args, o)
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
	tx.AddInputFromTx(w.coin, w.coinVout, unlock)
	lock := script.Script(args.Outputs[0].LockingScript)
	reg := &transaction.TransactionOutput{Satoshis: args.Outputs[0].Satoshis, LockingScript: &lock}
	chg := &transaction.TransactionOutput{Satoshis: w.coin.Outputs[w.coinVout].Satoshis - 1 - 200, LockingScript: change}
	if w.changeFirst {
		reg, chg = chg, reg
	}
	tx.AddOutput(reg)
	tx.AddOutput(chg)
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
	vout := uint32(0)
	if w.changeFirst {
		vout = 1
	}
	w.history = append(w.history, transaction.Outpoint{Txid: *tx.TxID(), Index: vout})
	if w.failAfterSend {
		return nil, errors.New("context deadline exceeded")
	}
	if w.zeroTxid {
		return &wallet.CreateActionResult{Tx: beef}, nil
	}
	return &wallet.CreateActionResult{Txid: *tx.TxID(), Tx: beef}, nil
}

func (w *payWallet) ListOutputs(_ context.Context, args wallet.ListOutputsArgs, _ string) (*wallet.ListOutputsResult, error) {
	if args.Basket != registrationBasket || args.Include != wallet.OutputIncludeEntireTransactions {
		w.t.Errorf("listOutputs: %+v", args)
	}
	res := &wallet.ListOutputsResult{}
	if w.spent || len(w.history) == 0 {
		return res, nil
	}
	beef := transaction.NewBeefV2()
	for _, op := range w.history {
		tx := w.chain.Tx(op.Txid.String())
		tx.MerklePath, _, _ = w.chain.Proof(op.Txid.String())
		if w.noProof {
			tx.MerklePath = nil
		}
		if _, err := beef.MergeTransaction(tx); err != nil {
			return nil, err
		}
		res.Outputs = append(res.Outputs, wallet.Output{Satoshis: 1, Spendable: true, Outpoint: op})
	}
	b, err := beef.Bytes()
	if err != nil {
		return nil, err
	}
	res.BEEF, res.TotalOutputs = b, uint32(len(res.Outputs)) //nolint:gosec // a handful
	return res, nil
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
	spends := "asset:" + srv.URL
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
	must(1, "go with -finish", "-wallet", url, "-dir", dir, "-prefix", "2001:db8:0:5::/64", "-spends", spends)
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
	must(1, "-spends is required", "-wallet", url, "-dir", dir, "-finish", "-header-source", src)
	must(1, "the header at height", "-wallet", url, "-dir", dir, "-finish", "-header-source", src, "-spends", spends)
	must(1, "asset:URL needs", "-wallet", url, "-dir", dir, "-finish", "-header-source", src, "-spends", "asset:nowhere", "-lab-bits", "1")
	use(stranger)
	must(1, "is not the registration's", "-wallet", url, "-dir", dir, "-finish", "-header-source", src, "-spends", spends, "-lab-bits", "1")
	use(w)
	w.spent = true
	must(1, "withdrawn", "-wallet", url, "-dir", dir, "-finish", "-header-source", src, "-spends", spends, "-lab-bits", "1")
	w.spent = false
	out = must(0, "2001:db8:0:5:", "-wallet", url, "-dir", dir, "-finish", "-header-source", src, "-spends", spends, "-lab-bits", "1")
	if n := strings.Count(out, "cert-"); n != 3 {
		t.Fatalf("finish: %d certificates:\n%s", n, out)
	}

	// The acceptance is signed once and kept: a second -finish asks the
	// wallet for no signature.
	before := w.signed
	must(0, "2001:db8:0:5:", "-wallet", url, "-dir", dir, "-finish", "-header-source", src, "-spends", spends, "-lab-bits", "1")
	if w.signed != before {
		t.Fatalf("a second -finish signed %d more time(s)", w.signed-before)
	}
	// Each certificate reads back and verifies on its own.
	rec, err := readRegistration(filepath.Join(dir, registrationFile))
	if err != nil || len(rec.Addresses) != 3 || rec.BUMP == "" || rec.Header == "" || rec.Acceptance == "" {
		t.Fatalf("record: %+v %v", rec, err)
	}
	hc, _ := headers.NewSource(src)
	hc.Network = headers.Regtest
	for i, a := range rec.Addresses {
		b, err := os.ReadFile(filepath.Join(dir, "cert-"+string(rune('0'+i))+".bin"))
		if err != nil || !bytes.HasPrefix(b, []byte("cac\x02")) {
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

	// The chain, not the wallet, says whether the output is unspent: spent
	// on the chain while the wallet still lists it, it is refused.
	c.SpendElsewhere(w.paid.TxID().String(), 0, strings.Repeat("cd", 32))
	must(1, "withdrawn", "-wallet", url, "-dir", dir, "-finish", "-header-source", src, "-spends", spends, "-lab-bits", "1")

	// A wallet that answers an error after it has paid, with the change
	// first: the file is kept, and -finish finds the payment in the basket
	// by its modifiers, at output 1.
	odd := newPayWallet(t, c, 0x44)
	use(odd)
	// An earlier registration by the same wallet and identity, of another
	// prefix and modifiers, is in the basket too: the search must pass it.
	must(0, "registration ", "-wallet", url, "-dir", filepath.Join(t.TempDir(), "earlier"), "-prefix", "2001:db8:0:b::/64", "-modifiers", "2")
	odd.coin, odd.coinVout = odd.paid, 1
	odd.coin.MerklePath, _, _ = c.Proof(odd.paid.TxID().String())
	odd.changeFirst, odd.failAfterSend = true, true
	lost := filepath.Join(t.TempDir(), "lost")
	must(1, "may have paid anyway", "-wallet", url, "-dir", lost, "-prefix", "2001:db8:0:7::/64", "-modifiers", "2")
	if rec, err := readRegistration(filepath.Join(lost, registrationFile)); err != nil || rec.Txid != "" || !rec.Asked || len(rec.Modifiers) != 2 {
		t.Fatalf("after the error: %+v %v", rec, err)
	}
	must(1, "registers once", "-wallet", url, "-dir", lost, "-prefix", "2001:db8:0:7::/64")
	must(0, "found the registration in the wallet's basket", "-wallet", url, "-dir", lost, "-finish", "-header-source", src, "-spends", spends, "-lab-bits", "1")
	if rec, _ := readRegistration(filepath.Join(lost, registrationFile)); rec.Txid != odd.paid.TxID().String() || rec.Vout != 1 || len(rec.Addresses) != 2 {
		t.Fatalf("found: %+v", rec)
	}
	// The change first, and an answer: the txid and the registration's
	// output are both kept.
	first := newPayWallet(t, c, 0x46)
	first.changeFirst = true
	use(first)
	second := filepath.Join(t.TempDir(), "second")
	must(0, "registration ", "-wallet", url, "-dir", second, "-prefix", "2001:db8:0:a::/64", "-modifiers", "1")
	if rec, _ := readRegistration(filepath.Join(second, registrationFile)); rec.Txid != first.paid.TxID().String() || rec.Vout != 1 || rec.Tx == "" {
		t.Fatalf("change first: %+v", rec)
	}
	must(0, "2001:db8:0:a:", "-wallet", url, "-dir", second, "-finish", "-header-source", src, "-spends", spends, "-lab-bits", "1")
	// The same registration twice in the basket and no txid to go by: the
	// search refuses to choose.
	twin := filepath.Join(t.TempDir(), "twin")
	trec, _ := readRegistration(filepath.Join(lost, registrationFile))
	trec.Txid, trec.Tx, trec.Acceptance, trec.BUMP = "", "", "", ""
	if err := os.MkdirAll(twin, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := writeRegistration(filepath.Join(twin, registrationFile), &trec); err != nil {
		t.Fatal(err)
	}
	use(odd)
	lostTx := odd.paid
	cp := transaction.NewTransaction()
	unlock, _ := p2pkh.Unlock(odd.key, nil)
	lostTx.MerklePath, _, _ = c.Proof(lostTx.TxID().String())
	cp.AddInputFromTx(lostTx, 0, unlock)
	cp.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: lostTx.Outputs[1].LockingScript})
	cp.AddOutput(&transaction.TransactionOutput{Satoshis: lostTx.Outputs[0].Satoshis - 201, LockingScript: lostTx.Outputs[0].LockingScript})
	if err := cp.Sign(); err != nil {
		t.Fatal(err)
	}
	if err := c.Send(cp); err != nil {
		t.Fatal(err)
	}
	odd.history = append(odd.history, transaction.Outpoint{Txid: *cp.TxID(), Index: 0})
	must(1, "holds this registration twice", "-wallet", url, "-dir", twin, "-finish", "-header-source", src, "-spends", spends, "-lab-bits", "1")
	odd.history = odd.history[:len(odd.history)-1]

	// One that paid nothing: no output in the basket carries it.
	none := newPayWallet(t, c, 0x45)
	none.failAfterSend = true
	use(none)
	nothing := filepath.Join(t.TempDir(), "nothing")
	must(1, "may have paid anyway", "-wallet", url, "-dir", nothing, "-prefix", "2001:db8:0:8::/64", "-modifiers", "1")
	none.history = nil
	must(1, "holds no output carrying this registration", "-wallet", url, "-dir", nothing, "-finish", "-header-source", src, "-spends", spends, "-lab-bits", "1")

	// A wallet that pays and names no transaction: the file is kept, and
	// -finish finds it by the search.
	zero := newPayWallet(t, c, 0x47)
	zero.zeroTxid = true
	use(zero)
	unnamed := filepath.Join(t.TempDir(), "unnamed")
	must(1, "named no transaction", "-wallet", url, "-dir", unnamed, "-prefix", "2001:db8:0:c::/64", "-modifiers", "1")
	must(0, "found the registration in the wallet's basket", "-wallet", url, "-dir", unnamed, "-finish", "-header-source", src, "-spends", spends, "-lab-bits", "1")

	// A wallet that has not caught up with its own mined payment: the
	// chain's proof serves.
	slow := newPayWallet(t, c, 0x48)
	use(slow)
	lag := filepath.Join(t.TempDir(), "lag")
	must(0, "registration ", "-wallet", url, "-dir", lag, "-prefix", "2001:db8:0:d::/64", "-modifiers", "1")
	slow.noProof = true
	must(0, "using the chain's", "-wallet", url, "-dir", lag, "-finish", "-header-source", src, "-spends", spends, "-lab-bits", "1")

	// A payment not mined yet: the wallet holds no proof.
	use(newPayWallet(t, c, 0x43))
	c.SetHold(true)
	held := filepath.Join(t.TempDir(), "held")
	must(0, "registration ", "-wallet", url, "-dir", held, "-prefix", "2001:db8:0:6::/64", "-modifiers", "1")
	must(1, "no proof", "-wallet", url, "-dir", held, "-finish", "-header-source", src, "-spends", spends, "-lab-bits", "1")
}
