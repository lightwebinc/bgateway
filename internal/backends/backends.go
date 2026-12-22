// Package backends selects the secp256k1 ECDSA verifier go-sdk uses, for
// signature checks made directly (ec.Signature.Verify) and inside the script
// interpreter (OP_CHECKSIG). The selection is process-wide; make it at startup
// or at the top of a benchmark, never while verification is running.
//
// The installer is bcommon's sigbackend. This package keeps the gateway's
// own names for the backends (the flag words and the benchmark labels) and
// adds one verifier of its own, which bcommon does not link:
//
//   - Default: go-sdk's built-in path (sigbackend.Go).
//   - Decred: decred's secp256k1, pure Go with a specialized field,
//     registered with sigbackend under "decred".
//   - BDK (build tag bdk, cgo): the BSV node's native libsecp256k1
//     (sigbackend.Native).
package backends

import (
	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	decredecdsa "github.com/decred/dcrd/dcrec/secp256k1/v4/ecdsa"

	"github.com/lightwebinc/bcommon/sigbackend"
)

// Name identifies a backend in a flag and in benchmark output.
type Name string

const (
	Default Name = "default"
	Decred  Name = "decred"
	BDK     Name = "bdk"
)

func init() {
	if err := sigbackend.Register(sigbackend.Backend(Decred), DecredVerify); err != nil {
		panic(err)
	}
}

// shared is the name bcommon's installer knows n by.
func shared(n Name) (sigbackend.Backend, bool) {
	switch n {
	case Default:
		return sigbackend.Go, true
	case Decred:
		return sigbackend.Backend(Decred), true
	case BDK:
		return sigbackend.Native, true
	}
	return "", false
}

// InstallDefault restores go-sdk's built-in verifier (and signer).
func InstallDefault() { _ = sigbackend.Install(sigbackend.Go) }

// InstallDecred puts DecredVerify in both of go-sdk's verification hooks.
// Signing stays on go-sdk's built-in signer.
func InstallDecred() { _ = sigbackend.Install(sigbackend.Backend(Decred)) }

// DecredVerify is the hook signature go-sdk expects: a 32-byte digest, a
// strict DER signature and a serialized public key. It parses the key first
// (33-byte compressed or 65-byte uncompressed only; decred's parser also
// takes the hybrid form, which is refused here), then the signature, and
// reports false on any parse failure. Low-S is not enforced here: go-sdk's
// interpreter applies that rule itself before it calls the hook.
func DecredVerify(message, signatureDER, publicKey []byte) bool {
	if len(message) != 32 {
		return false
	}
	switch {
	case len(publicKey) == 33 && (publicKey[0] == 0x02 || publicKey[0] == 0x03):
	case len(publicKey) == 65 && publicKey[0] == 0x04:
	default:
		return false
	}
	pub, err := secp256k1.ParsePubKey(publicKey)
	if err != nil {
		return false
	}
	sig, err := decredecdsa.ParseDERSignature(signatureDER)
	if err != nil {
		return false
	}
	return sig.Verify(message, pub)
}

// Available lists the backends compiled into this binary.
func Available() []Name {
	names := []Name{Default, Decred}
	if sigbackend.NativeAvailable() {
		names = append(names, BDK)
	}
	return names
}

// Install selects a backend by name and reports whether it exists here.
func Install(n Name) bool {
	b, ok := shared(n)
	return ok && sigbackend.Install(b) == nil
}
