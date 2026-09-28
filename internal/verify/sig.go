package verify

import (
	"errors"
	"fmt"
	"math/big"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/script/interpreter"
	"github.com/bsv-blockchain/go-sdk/script/interpreter/scriptflag"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bgateway/internal/carrier"
)

// Path selects how the one input signature is verified.
type Path uint8

const (
	// PathDirect computes the BIP143-style FORKID sighash of input 0 with
	// go-sdk and verifies the signature against the tree's key: one sighash,
	// one ECDSA verify, no script engine.
	PathDirect Path = iota
	// PathInterpreter runs go-sdk's script interpreter over input 0 against
	// the funding lock, under strict flags.
	PathInterpreter
)

func (p Path) String() string {
	switch p {
	case PathDirect:
		return "direct"
	case PathInterpreter:
		return "interpreter"
	}
	return fmt.Sprintf("path_%d", uint8(p))
}

// ParsePath maps "direct" or "interpreter" to a Path.
func ParsePath(s string) (Path, error) {
	switch s {
	case "direct":
		return PathDirect, nil
	case "interpreter":
		return PathInterpreter, nil
	}
	return 0, fmt.Errorf("verify: unknown signature path %q", s)
}

// Signature refusals.
var (
	ErrSigForm  = errors.New("verify: unlocking script is not one canonical SIGHASH_ALL|FORKID signature push")
	ErrSigDER   = errors.New("verify: signature is not strict DER")
	ErrSigHighS = errors.New("verify: signature S is not low")
	ErrSigBad   = errors.New("verify: signature does not verify")
)

// interpreterFlags are the strict flags PathInterpreter runs under: FORKID
// sighash, post-Genesis and post-Chronicle rules, strict signature and key
// encoding, strict DER, low S, NULLFAIL, push-only unlocking, minimal data
// and a clean stack (which go-sdk allows only with BIP16).
const interpreterFlags = scriptflag.EnableSighashForkID |
	scriptflag.UTXOAfterGenesis |
	scriptflag.UTXOAfterChronicle |
	scriptflag.VerifyStrictEncoding |
	scriptflag.VerifyDERSignatures |
	scriptflag.VerifyLowS |
	scriptflag.VerifyNullFail |
	scriptflag.VerifySigPushOnly |
	scriptflag.VerifyMinimalData |
	scriptflag.VerifyCleanStack |
	scriptflag.Bip16

var halfOrder = new(big.Int).Rsh(ec.S256().N, 1)

// sigPush is the carrier contract both paths share: input 0's unlocking
// script is exactly one minimal data push of a DER signature (8 to 72 bytes)
// followed by the SIGHASH_ALL|FORKID byte. The hash type is a protocol rule,
// not an encoding rule: ALL is what makes the signature cover output 0 and
// so the record; a NONE or SINGLE signature would leave the record unsigned.
func sigPush(tx *transaction.Transaction) ([]byte, error) {
	s := tx.Inputs[0].UnlockingScript
	if s == nil || len(*s) < 10 || len(*s) > 74 {
		return nil, ErrSigForm
	}
	chunks, err := s.Chunks()
	if err != nil || len(chunks) != 1 {
		return nil, ErrSigForm
	}
	c := chunks[0]
	// 9 to 73 bytes is always a direct push: the op byte is the length.
	if int(c.Op) != len(c.Data) || len(c.Data) < 9 || len(c.Data) > 73 || len(*s) != 1+len(c.Data) {
		return nil, ErrSigForm
	}
	if c.Data[len(c.Data)-1] != byte(carrier.SigHash) {
		return nil, ErrSigForm
	}
	return c.Data, nil
}

// strictDER is BIP66's encoding rule for a signature without its hash-type
// byte: one SEQUENCE of two positive, minimally encoded INTEGERs and nothing
// else. go-sdk's ParseDERSignature tolerates a declared length that
// disagrees with the bytes, so the direct path applies the rule itself.
func strictDER(sig []byte) bool {
	n := len(sig)
	if n < 8 || n > 72 || sig[0] != 0x30 || int(sig[1]) != n-2 || sig[2] != 0x02 {
		return false
	}
	lenR := int(sig[3])
	if lenR == 0 || 5+lenR >= n || sig[4+lenR] != 0x02 {
		return false
	}
	lenS := int(sig[5+lenR])
	if lenS == 0 || lenR+lenS+6 != n {
		return false
	}
	if sig[4]&0x80 != 0 || (lenR > 1 && sig[4] == 0 && sig[5]&0x80 == 0) {
		return false
	}
	s := sig[6+lenR:]
	return s[0]&0x80 == 0 && (lenS == 1 || s[0] != 0 || s[1]&0x80 != 0)
}

// verifyDirect checks input 0's signature by hand. The input's source output
// must already be attached (the funding lock and value from the cache).
func verifyDirect(tx *transaction.Transaction, key *ec.PublicKey) error {
	full, err := sigPush(tx)
	if err != nil {
		return err
	}
	der := full[:len(full)-1]
	if !strictDER(der) {
		return ErrSigDER
	}
	sig, err := ec.ParseDERSignature(der)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrSigDER, err)
	}
	if sig.S.Cmp(halfOrder) > 0 {
		return ErrSigHighS
	}
	digest, err := tx.CalcInputSignatureHash(0, carrier.SigHash)
	if err != nil {
		return fmt.Errorf("%w: sighash: %v", ErrSigBad, err)
	}
	if !sig.Verify(digest, key) {
		return ErrSigBad
	}
	return nil
}

// verifyInterpreter checks input 0 by running the unlocking script against
// the funding lock in go-sdk's interpreter.
func verifyInterpreter(tx *transaction.Transaction, lock *script.Script, sats uint64) error {
	if _, err := sigPush(tx); err != nil {
		return err
	}
	prev := &transaction.TransactionOutput{Satoshis: sats, LockingScript: lock}
	if err := interpreter.NewEngine().Execute(
		interpreter.WithTx(tx, 0, prev),
		interpreter.WithFlags(interpreterFlags),
	); err != nil {
		return fmt.Errorf("%w: %v", ErrSigBad, err)
	}
	return nil
}
