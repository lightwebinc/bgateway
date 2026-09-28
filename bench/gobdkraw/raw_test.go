//go:build cgo

// Package gobdkraw measures whether go-sdk's wrapper adds to the native
// ECDSA figure: GoBDK's secp256k1.VerifySignature called directly on
// serialised bytes, against go-sdk's ec.Signature.Verify with the bdk
// backend installed (docs/measurements.md section 7). It is a module of its
// own because importing GoBDK directly from the root module would move GoBDK
// to a direct requirement in the root go.mod. Run it with bench/run.sh's
// gobdkraw stage, or here with GOWORK=off GOPROXY=off GOFLAGS=-mod=mod.
package gobdkraw

import (
	"crypto/sha256"
	"testing"

	bdksecp256k1 "github.com/bitcoin-sv/bdk/module/gobdk/secp256k1"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction/bdk"
)

func vec(tb testing.TB) (digest, der []byte, pub *ec.PublicKey, sig *ec.Signature) {
	tb.Helper()
	seed := sha256.Sum256([]byte("gobdkraw key"))
	priv, _ := ec.PrivateKeyFromBytes(seed[:])
	d := sha256.Sum256([]byte("gobdkraw message"))
	sig, err := priv.Sign(d[:])
	if err != nil {
		tb.Fatal(err)
	}
	der, err = sig.ToDER()
	if err != nil {
		tb.Fatal(err)
	}
	return d[:], der, priv.PubKey(), sig
}

// TestAgree: both entry points accept the vector and refuse a changed
// digest, so the benchmarks time real verifications.
func TestAgree(t *testing.T) {
	d, der, pub, sig := vec(t)
	if !bdksecp256k1.VerifySignature(d, der, pub.Compressed()) {
		t.Fatal("raw refused a good signature")
	}
	bdk.InstallSignatureBackend()
	defer bdk.ResetSignatureBackend()
	if !sig.Verify(d, pub) {
		t.Fatal("go-sdk refused a good signature")
	}
	bad := append([]byte{}, d...)
	bad[0] ^= 1
	if bdksecp256k1.VerifySignature(bad, der, pub.Compressed()) || sig.Verify(bad, pub) {
		t.Fatal("a changed digest verified")
	}
}

func BenchmarkRaw(b *testing.B) {
	d, der, pub, _ := vec(b)
	pk := pub.Compressed()
	b.ReportAllocs()
	for b.Loop() {
		if !bdksecp256k1.VerifySignature(d, der, pk) {
			b.Fatal("refused")
		}
	}
}

func BenchmarkSDK(b *testing.B) {
	d, _, pub, sig := vec(b)
	bdk.InstallSignatureBackend()
	defer bdk.ResetSignatureBackend()
	b.ReportAllocs()
	for b.Loop() {
		if !sig.Verify(d, pub) {
			b.Fatal("refused")
		}
	}
}
