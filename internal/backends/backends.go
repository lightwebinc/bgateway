// Package backends selects the secp256k1 ECDSA verifier go-sdk uses, for
// signature checks made directly (ec.Signature.Verify) and inside the script
// interpreter (OP_CHECKSIG). The selection is process-wide; make it at startup
// or at the top of a benchmark, never while verification is running.
//
//   - InstallDefault: go-sdk's built-in path (crypto/ecdsa over a generic
//     curve implementation).
//   - InstallDecred: decred's secp256k1, pure Go with a specialized field.
//   - InstallBDK (build tag bdk, cgo): the BSV node's native libsecp256k1
//     through go-sdk's transaction/bdk adapter.
package backends

import (
	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	decredecdsa "github.com/decred/dcrd/dcrec/secp256k1/v4/ecdsa"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script/interpreter"
)

// Name identifies a backend in benchmark output.
type Name string

const (
	Default Name = "default"
	Decred  Name = "decred"
	BDK     Name = "bdk"
)

// InstallDefault restores go-sdk's built-in verifier (and signer).
func InstallDefault() {
	ec.InjectExternalSignerFn(nil)
	ec.InjectExternalVerifySignatureFn(nil)
	interpreter.InjectExternalVerifySignatureFn(nil)
}

// InstallDecred injects DecredVerify into both of go-sdk's verification
// hooks. Signing stays on go-sdk's built-in signer.
func InstallDecred() {
	ec.InjectExternalSignerFn(nil)
	ec.InjectExternalVerifySignatureFn(DecredVerify)
	interpreter.InjectExternalVerifySignatureFn(DecredVerify)
}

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
	if bdkAvailable {
		names = append(names, BDK)
	}
	return names
}

// Install selects a backend by name and reports whether it exists here.
func Install(n Name) bool {
	switch n {
	case Default:
		InstallDefault()
	case Decred:
		InstallDecred()
	case BDK:
		if !bdkAvailable {
			return false
		}
		installBDK()
	default:
		return false
	}
	return true
}
