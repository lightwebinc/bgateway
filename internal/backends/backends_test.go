package backends

import (
	"context"
	"crypto/sha256"
	"testing"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script/interpreter"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"

	bcverify "github.com/lightwebinc/bcommon/verify"
	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/record"
)

type vector struct {
	digest []byte
	der    []byte
	pub    *ec.PublicKey
}

func newVector(t testing.TB) vector {
	t.Helper()
	priv := lab.Key("backends")
	d := sha256.Sum256([]byte("bgateway backends"))
	sig, err := priv.Sign(d[:])
	if err != nil {
		t.Fatal(err)
	}
	der, err := sig.ToDER()
	if err != nil {
		t.Fatal(err)
	}
	return vector{digest: d[:], der: der, pub: priv.PubKey()}
}

// verifyWith verifies v through go-sdk's own entry point with backend n
// installed.
func verifyWith(t *testing.T, n Name, v vector) bool {
	t.Helper()
	if !Install(n) {
		t.Skipf("backend %s not compiled in", n)
	}
	defer InstallDefault()
	sig, err := ec.FromDER(v.der)
	if err != nil {
		return false
	}
	return sig.Verify(v.digest, v.pub)
}

func TestBackendsAgree(t *testing.T) {
	good := newVector(t)
	altered := newVector(t)
	altered.digest = append([]byte(nil), altered.digest...)
	altered.digest[0] ^= 1
	otherKey := newVector(t)
	otherKey.pub = lab.Key("not the signer").PubKey()

	for _, n := range []Name{Default, Decred, BDK} {
		t.Run(string(n), func(t *testing.T) {
			if !verifyWith(t, n, good) {
				t.Fatal("valid signature refused")
			}
			if verifyWith(t, n, altered) {
				t.Fatal("signature over another digest accepted")
			}
			if verifyWith(t, n, otherKey) {
				t.Fatal("signature under another key accepted")
			}
		})
	}
}

func TestDecredVerifyDirect(t *testing.T) {
	v := newVector(t)
	pub := v.pub.Compressed()
	if !DecredVerify(v.digest, v.der, pub) {
		t.Fatal("compressed key refused")
	}
	if !DecredVerify(v.digest, v.der, v.pub.Uncompressed()) {
		t.Fatal("uncompressed key refused")
	}
	bad := append([]byte(nil), v.der...)
	bad[len(bad)-1] ^= 1
	hybrid := v.pub.Uncompressed()
	hybrid[0] = 0x06 | (hybrid[64] & 1)
	for name, c := range map[string][3][]byte{
		"altered signature": {v.digest, bad, pub},
		"short digest":      {v.digest[:31], v.der, pub},
		"hybrid key":        {v.digest, v.der, hybrid},
		"garbage key":       {v.digest, v.der, []byte{0x02, 1, 2}},
		"garbage signature": {v.digest, []byte{0x30, 0x00}, pub},
	} {
		if DecredVerify(c[0], c[1], c[2]) {
			t.Fatalf("%s accepted", name)
		}
	}
}

// TestInterpreterHook runs a whole carrier through SPV (the interpreter's
// OP_CHECKSIG) under each backend: a good carrier passes and a tampered one
// fails.
func carrierFixture(t *testing.T) (good, tampered *transaction.Transaction, store *lab.HeaderStore) {
	t.Helper()
	ctx := context.Background()
	c := lab.NewChain(3, 20)
	id := lab.Key("backends publisher")
	s, _ := carrier.NewFlowSigner(id)
	src, unlock, err := c.Fund(lab.Key("backends funder"), 10_000)
	if err != nil {
		t.Fatal(err)
	}
	tree, err := carrier.BuildTree(ctx, s, carrier.TreeParams{Outputs: 1, Satoshis: 1}, carrier.Funding{Source: src, Unlocker: unlock})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Mine(tree); err != nil {
		t.Fatal(err)
	}
	r := &record.Record{Topic: "tm_bgw_lab", Seq: 1, Mode: record.ModeStripEmit, Packets: [][]byte{{0x60, 0, 0, 0}}}
	copy(r.Publisher[:], id.PubKey().Compressed())
	rb, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	k, err := carrier.BuildCarrier(ctx, s, tree, 0, rb)
	if err != nil {
		t.Fatal(err)
	}
	bad := k.ShallowClone()
	bad.Outputs[0] = &transaction.TransactionOutput{Satoshis: 0, LockingScript: k.Outputs[0].LockingScript}
	return k, bad, c.Store
}

func TestInterpreterHook(t *testing.T) {
	ctx := context.Background()
	k, tampered, store := carrierFixture(t)
	for _, n := range []Name{Default, Decred, BDK} {
		t.Run(string(n), func(t *testing.T) {
			if !Install(n) {
				t.Skipf("backend %s not compiled in", n)
			}
			defer InstallDefault()
			if ok, err := checkCarrier(ctx, k, store); !ok || err != nil {
				t.Fatalf("good carrier refused: %v", err)
			}
			if ok, _ := checkCarrier(ctx, tampered, store); ok {
				t.Fatal("tampered carrier accepted")
			}
		})
	}
}

func BenchmarkVerify(b *testing.B) {
	v := newVector(b)
	sig, _ := ec.FromDER(v.der)
	for _, n := range Available() {
		b.Run(string(n), func(b *testing.B) {
			Install(n)
			defer InstallDefault()
			for b.Loop() {
				if !sig.Verify(v.digest, v.pub) {
					b.Fatal("refused")
				}
			}
		})
	}
}

// TestDecredHookIsCalled proves the injected verifier is the one go-sdk uses:
// a counting wrapper around DecredVerify sees the direct call.
func TestDecredHookIsCalled(t *testing.T) {
	v := newVector(t)
	calls := 0
	counting := func(m, s, p []byte) bool { calls++; return DecredVerify(m, s, p) }
	ec.InjectExternalVerifySignatureFn(counting)
	defer InstallDefault()
	sig, _ := ec.FromDER(v.der)
	if !sig.Verify(v.digest, v.pub) || calls != 1 {
		t.Fatalf("hook calls %d", calls)
	}
}

// TestInterpreterHookIsCalled proves OP_CHECKSIG inside SPV goes through the
// injected verifier.
func TestInterpreterHookIsCalled(t *testing.T) {
	k, _, store := carrierFixture(t)
	calls := 0
	interpreter.InjectExternalVerifySignatureFn(func(m, s, p []byte) bool { calls++; return DecredVerify(m, s, p) })
	defer InstallDefault()
	if ok, err := checkCarrier(context.Background(), k, store); !ok || err != nil || calls != 1 {
		t.Fatalf("ok %v err %v calls %d", ok, err, calls)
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
