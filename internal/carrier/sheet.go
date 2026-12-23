// Package carrier builds a sheet of stamps and frames the objects the plane
// carries.
//
// A sheet is mined: M outputs, the stamps, each locked to one key under the
// funding tag, and change. The key is derived from the publisher's identity
// key and the sheet's own 16-byte key (StampKey), so a reader recomputes it
// from what a batch record names (internal/stamp). A batch's carrier spends
// one stamp and is never mined; bcommon's carrier package mints it and
// bcommon's postage verifier checks it (internal/fabric, internal/link).
package carrier

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bgateway/internal/tags"
)

// MaxSheetOutputs bounds M.
const MaxSheetOutputs = 1 << 16

// Errors.
var (
	ErrShape    = errors.New("carrier: wrong transaction shape")
	ErrLock     = errors.New("carrier: output is not a stamp")
	ErrKey      = errors.New("carrier: key mismatch")
	ErrUnproven = errors.New("carrier: sheet carries no Merkle proof")
	ErrParams   = errors.New("carrier: invalid parameters")
)

// Funding is the output a sheet is funded from and how to sign for it.
type Funding struct {
	Source   *transaction.Transaction
	Vout     uint32
	Unlocker transaction.UnlockingScriptTemplate
}

// SheetParams shapes a sheet.
type SheetParams struct {
	// Outputs is M, the number of stamps (1 to MaxSheetOutputs).
	Outputs int
	// Satoshis is the value of each stamp (at least 1).
	Satoshis uint64
	// Key is the sheet's key: its stamps are locked to the key this names
	// (StampKey), one per sheet.
	Key [16]byte
	// Change, when not nil, receives whatever the funding output holds beyond
	// the stamps and Fee. When nil the remainder is the fee.
	Change *script.Script
	// Fee is withheld from the change for a sheet that is mined for real (a
	// lab chain needs none). It is ignored without Change, where the whole
	// remainder is the fee already.
	Fee uint64
}

// BuildSheet builds and signs a sheet: outputs 0 to M-1 are stamps under the
// sheet's key, and output M is change when SheetParams.Change is set and
// something remains after SheetParams.Fee.
func BuildSheet(ctx context.Context, s Signer, p SheetParams, f Funding) (*transaction.Transaction, error) {
	if s == nil {
		return nil, fmt.Errorf("%w: nil signer", ErrParams)
	}
	if p.Outputs < 1 || p.Outputs > MaxSheetOutputs || p.Satoshis < 1 {
		return nil, fmt.Errorf("%w: %d outputs of %d satoshis", ErrParams, p.Outputs, p.Satoshis)
	}
	if f.Source == nil || int(f.Vout) >= len(f.Source.Outputs) || f.Unlocker == nil {
		return nil, fmt.Errorf("%w: funding output missing", ErrParams)
	}
	if p.Satoshis > math.MaxUint64/uint64(p.Outputs) {
		return nil, fmt.Errorf("%w: sheet value overflows", ErrParams)
	}
	need := uint64(p.Outputs) * p.Satoshis
	fee := uint64(0)
	if p.Change != nil {
		fee = p.Fee
	}
	if need > math.MaxUint64-fee {
		return nil, fmt.Errorf("%w: sheet value and fee overflow", ErrParams)
	}
	have := f.Source.Outputs[f.Vout].Satoshis
	if have < need+fee {
		return nil, fmt.Errorf("%w: funding holds %d, sheet needs %d and a fee of %d", ErrParams, have, need, fee)
	}
	key, err := StampKey(ctx, s, p.Key)
	if err != nil {
		return nil, err
	}
	lock, err := FundingLock(key)
	if err != nil {
		return nil, err
	}
	tx := transaction.NewTransaction()
	tx.AddInputFromTx(f.Source, f.Vout, f.Unlocker)
	tx.Outputs = make([]*transaction.TransactionOutput, 0, p.Outputs+1)
	for i := 0; i < p.Outputs; i++ {
		// Every stamp shares one locking script; nothing mutates it.
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: p.Satoshis, LockingScript: lock})
	}
	if p.Change != nil && have > need+fee {
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: have - need - fee, LockingScript: p.Change})
	}
	if err := tx.Sign(); err != nil {
		return nil, fmt.Errorf("carrier: sign sheet: %w", err)
	}
	return tx, nil
}

// SheetOutputs returns M, the number of stamps at the head of sheet: the
// funding-tagged outputs before the change, all under one key, which it
// also returns.
//
// Output 0's lock is decoded and its key parsed once (the strict decred
// check included). Every further output is a stamp exactly when its
// locking script is byte-identical to output 0's: the strict reader admits
// one encoding per key, so byte equality is the same test as decoding the
// lock and comparing keys, at the cost of a memory compare instead of two
// point decompressions. The run ends at the first output that differs; that
// output alone is decoded, so a stamp under a second key is still
// refused.
func SheetOutputs(tree *transaction.Transaction) (int, *ec.PublicKey, error) {
	if tree == nil {
		return 0, nil, fmt.Errorf("%w: nil sheet", ErrParams)
	}
	if len(tree.Outputs) == 0 || tree.Outputs[0] == nil {
		return 0, nil, fmt.Errorf("%w: output 0 is not a stamp", ErrLock)
	}
	lock := tree.Outputs[0].LockingScript
	raw, f, ok := decodePushDropRaw(lock, 1)
	if !ok || string(f[0]) != tags.Funding {
		return 0, nil, fmt.Errorf("%w: output 0 is not a stamp", ErrLock)
	}
	key, ok := parseKey(raw)
	if !ok {
		return 0, nil, fmt.Errorf("%w: output 0 is not a stamp", ErrLock)
	}
	for i := 1; i < len(tree.Outputs); i++ {
		o := tree.Outputs[i]
		if o != nil && o.LockingScript != nil && bytes.Equal(*o.LockingScript, *lock) {
			if i >= MaxSheetOutputs {
				return 0, nil, fmt.Errorf("%w: more than %d stamps", ErrLock, MaxSheetOutputs)
			}
			continue
		}
		if o != nil {
			if k, ok := DecodeFunding(o.LockingScript); ok && !k.IsEqual(key) {
				return 0, nil, fmt.Errorf("%w: sheet output %d under a second key", ErrKey, i)
			}
		}
		return i, key, nil
	}
	return len(tree.Outputs), key, nil
}
