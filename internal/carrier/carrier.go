// Package carrier builds and reads bgateway's two transactions.
//
// The funding tree is mined: M outputs locked to the publisher's flow key
// under the funding tag, plus one BCA registration output. A batch carrier is
// never mined: input 0 spends one tree output with nSequence 0 under an
// nLockTime of 2100-01-01, so it is non-final and cannot be mined before then,
// the fee is zero, and output 0 is a PushDrop holding the batch record with no
// field signature. SPV still verifies a carrier through its proven tree
// where the check has no finality rule (bcommon's verify.Check, the overlay
// plane's SPV); go-sdk's spv.Verify refuses a non-final transaction from
// v1.7.2 whenever its chain tracker has a real chain tip.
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
	sighash "github.com/bsv-blockchain/go-sdk/transaction/sighash"
	"github.com/bsv-blockchain/go-sdk/wallet"
	bcarrier "github.com/lightwebinc/bcommon/carrier"

	"github.com/lightwebinc/bgateway/internal/tags"
)

// LockTime is 2100-01-01T00:00:00Z as a Unix time, bcommon's carrier lock
// time. With a non-final input a transaction carrying it cannot be mined
// before then.
const LockTime uint32 = bcarrier.LockTime

// Sequence is the carrier input's nSequence (bcommon's): non-final, so
// LockTime is in force.
const Sequence uint32 = bcarrier.Sequence

// SigHash is the carrier input's sighash type. ALL covers output 0, and so
// the record, which is why the record carries no signature of its own.
const SigHash = sighash.AllForkID

// MaxTreeOutputs bounds M.
const MaxTreeOutputs = 1 << 16

// Errors.
var (
	ErrShape     = errors.New("carrier: wrong transaction shape")
	ErrMineable  = errors.New("carrier: mineable (final input or early locktime)")
	ErrNotRecord = errors.New("carrier: output 0 is not a record PushDrop")
	ErrLock      = errors.New("carrier: spent output is not a funding output")
	ErrFee       = errors.New("carrier: fee is not zero")
	ErrKey       = errors.New("carrier: key mismatch")
	ErrUnproven  = errors.New("carrier: funding tree carries no Merkle proof")
	ErrParams    = errors.New("carrier: invalid parameters")
	// ErrProven is a carrier that arrives with a Merkle proof of its own. A
	// carrier is never mined, so the proof is forged and must never stand in
	// for the carrier's signature. It matches ErrShape too.
	ErrProven = fmt.Errorf("%w: the carrier carries a Merkle proof (a carrier is never mined)", ErrShape)
)

// Funding is the output a tree is funded from and how to sign for it.
type Funding struct {
	Source   *transaction.Transaction
	Vout     uint32
	Unlocker transaction.UnlockingScriptTemplate
}

// TreeParams shapes a funding tree.
type TreeParams struct {
	// Outputs is M, the number of funding outputs (1 to MaxTreeOutputs).
	Outputs int
	// Satoshis is the value of each funding output (at least 1).
	Satoshis uint64
	// Registration is the BCA registration the tree carries. IdentityHash is
	// filled from the signer's identity key when left zero.
	Registration Registration
	// SheetKey, when set, makes a version 2 sheet: its outputs are locked to
	// the key this names (StampKey), one per sheet, where a version 1 tree
	// uses the one flow key. Record version 2 spends it (internal/stamp). A
	// sheet carries stamps only: no registration output, since a station
	// registers once, under a key of its own (bcommon bca).
	SheetKey *[16]byte
	// RegistrationSatoshis is the registration output's value; zero means 1.
	RegistrationSatoshis uint64
	// Change, when not nil, receives whatever the funding output holds beyond
	// the tree's outputs and Fee. When nil the remainder is the fee.
	Change *script.Script
	// Fee is withheld from the change for a tree that is mined for real (a
	// lab chain needs none). It is ignored without Change, where the whole
	// remainder is the fee already.
	Fee uint64
}

// BuildTree builds and signs a funding tree: outputs 0 to M-1 are funding
// outputs under the flow key, output M is the registration output, and output
// M+1 is change when TreeParams.Change is set and something remains after
// TreeParams.Fee. A version 2 sheet (TreeParams.SheetKey) has no
// registration output, so its change is output M.
func BuildTree(ctx context.Context, s Signer, p TreeParams, f Funding) (*transaction.Transaction, error) {
	if s == nil {
		return nil, fmt.Errorf("%w: nil signer", ErrParams)
	}
	if p.Outputs < 1 || p.Outputs > MaxTreeOutputs || p.Satoshis < 1 {
		return nil, fmt.Errorf("%w: %d outputs of %d satoshis", ErrParams, p.Outputs, p.Satoshis)
	}
	if f.Source == nil || int(f.Vout) >= len(f.Source.Outputs) || f.Unlocker == nil {
		return nil, fmt.Errorf("%w: funding output missing", ErrParams)
	}
	sheet := p.SheetKey != nil
	regSats := p.RegistrationSatoshis
	switch {
	case sheet:
		regSats = 0
	case regSats == 0:
		regSats = 1
	}
	if p.Satoshis > (math.MaxUint64-regSats)/uint64(p.Outputs) {
		return nil, fmt.Errorf("%w: tree value overflows", ErrParams)
	}
	need := uint64(p.Outputs)*p.Satoshis + regSats
	fee := uint64(0)
	if p.Change != nil {
		fee = p.Fee
	}
	if need > math.MaxUint64-fee {
		return nil, fmt.Errorf("%w: tree value and fee overflow", ErrParams)
	}
	have := f.Source.Outputs[f.Vout].Satoshis
	if have < need+fee {
		return nil, fmt.Errorf("%w: funding holds %d, tree needs %d and a fee of %d", ErrParams, have, need, fee)
	}

	var flow *ec.PublicKey
	var err error
	if p.SheetKey != nil {
		flow, err = StampKey(ctx, s, *p.SheetKey)
	} else {
		flow, err = FlowKey(ctx, s)
	}
	if err != nil {
		return nil, err
	}
	fundLock, err := FundingLock(flow)
	if err != nil {
		return nil, err
	}
	var regLock *script.Script
	if !sheet {
		reg := p.Registration
		if reg.IdentityHash == ([32]byte{}) {
			id, err := IdentityKey(ctx, s)
			if err != nil {
				return nil, err
			}
			reg = NewRegistration(id, reg.ModifierRoot, reg.SubnetPrefix)
		}
		if regLock, err = RegistrationLock(flow, reg); err != nil {
			return nil, err
		}
	}

	tx := transaction.NewTransaction()
	tx.AddInputFromTx(f.Source, f.Vout, f.Unlocker)
	tx.Outputs = make([]*transaction.TransactionOutput, 0, p.Outputs+2)
	for i := 0; i < p.Outputs; i++ {
		// Every funding output shares one locking script; nothing mutates it.
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: p.Satoshis, LockingScript: fundLock})
	}
	if regLock != nil {
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: regSats, LockingScript: regLock})
	}
	if p.Change != nil && have > need+fee {
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: have - need - fee, LockingScript: p.Change})
	}
	if err := tx.Sign(); err != nil {
		return nil, fmt.Errorf("carrier: sign tree: %w", err)
	}
	return tx, nil
}

// TreeOutputs returns M, the number of funding outputs at the head of tree:
// the funding-tagged outputs before the registration output, all under one
// key, which it also returns.
//
// Output 0's lock is decoded and its key parsed once (the strict decred
// check included). Every further output is a funding output exactly when its
// locking script is byte-identical to output 0's: the strict reader admits
// one encoding per key, so byte equality is the same test as decoding the
// lock and comparing keys, at the cost of a memory compare instead of two
// point decompressions. The run ends at the first output that differs; that
// output alone is decoded, so a funding lock under a second key is still
// refused.
func TreeOutputs(tree *transaction.Transaction) (int, *ec.PublicKey, error) {
	m, key, _, err := treeRun(tree)
	return m, key, err
}

func treeRun(tree *transaction.Transaction) (int, *ec.PublicKey, []byte, error) {
	if tree == nil {
		return 0, nil, nil, fmt.Errorf("%w: nil tree", ErrParams)
	}
	if len(tree.Outputs) == 0 || tree.Outputs[0] == nil {
		return 0, nil, nil, fmt.Errorf("%w: output 0 is not a funding output", ErrLock)
	}
	lock := tree.Outputs[0].LockingScript
	raw, f, ok := decodePushDropRaw(lock, 1)
	if !ok || string(f[0]) != tags.Funding {
		return 0, nil, nil, fmt.Errorf("%w: output 0 is not a funding output", ErrLock)
	}
	key, ok := parseKey(raw)
	if !ok {
		return 0, nil, nil, fmt.Errorf("%w: output 0 is not a funding output", ErrLock)
	}
	for i := 1; i < len(tree.Outputs); i++ {
		o := tree.Outputs[i]
		if o != nil && o.LockingScript != nil && bytes.Equal(*o.LockingScript, *lock) {
			if i >= MaxTreeOutputs {
				return 0, nil, nil, fmt.Errorf("%w: more than %d funding outputs", ErrLock, MaxTreeOutputs)
			}
			continue
		}
		if o != nil {
			if k, ok := DecodeFunding(o.LockingScript); ok && !k.IsEqual(key) {
				return 0, nil, nil, fmt.Errorf("%w: tree output %d under a second key", ErrKey, i)
			}
		}
		return i, key, raw, nil
	}
	return len(tree.Outputs), key, raw, nil
}

// SameLock reports whether outputs a and b carry byte-identical locking
// scripts. A router uses it before any tree work to refuse a carrier whose
// outpoint names an output that is not funding-shaped (it differs from output
// 0's lock): the registration output, change, or anything else.
func SameLock(a, b *transaction.TransactionOutput) bool {
	return a != nil && b != nil && a.LockingScript != nil && b.LockingScript != nil &&
		bytes.Equal(*a.LockingScript, *b.LockingScript)
}

// TreeShape is a funding tree's layout as ReadTree finds it.
type TreeShape struct {
	// M is the number of funding outputs, outputs 0 to M-1. Only these may be
	// spent by a carrier.
	M int
	// FlowKey is the one key every funding output and the registration
	// output are locked to; FlowKeyBytes is its compressed form.
	FlowKey      *ec.PublicKey
	FlowKeyBytes [33]byte
	// Lock is the funding lock (output 0's); every funding output carries
	// exactly these bytes.
	Lock *script.Script
	// Registration is output M, the BCA registration under FlowKey. It is
	// not a funding output.
	Registration Registration
	// Change reports output M+1, the tree's change. It is not a funding
	// output. A tree has nothing after it.
	Change bool
}

// ReadTree reads a funding tree's layout: outputs 0 to M-1 funding outputs
// under one key (output 0 decoded, the rest compared to it byte for byte, as
// TreeOutputs), output M the registration under the same key (its key
// compared as bytes, not parsed again), and at most one more output, the
// change. It checks no proof and no derivation.
func ReadTree(tree *transaction.Transaction) (*TreeShape, error) {
	m, key, raw, err := treeRun(tree)
	if err != nil {
		return nil, err
	}
	if m > MaxTreeOutputs {
		return nil, fmt.Errorf("%w: %d funding outputs (max %d)", ErrShape, m, MaxTreeOutputs)
	}
	if m >= len(tree.Outputs) || tree.Outputs[m] == nil {
		return nil, fmt.Errorf("%w: no registration output after %d funding outputs", ErrShape, m)
	}
	rraw, reg, ok := decodeRegistrationRaw(tree.Outputs[m].LockingScript)
	if !ok || !bytes.Equal(rraw, raw) {
		return nil, fmt.Errorf("%w: output %d is not a registration under the tree's key", ErrShape, m)
	}
	extra := len(tree.Outputs) - m - 1
	if extra > 1 {
		return nil, fmt.Errorf("%w: %d outputs after the registration output (at most one, the change)", ErrShape, extra)
	}
	t := &TreeShape{M: m, FlowKey: key, Lock: tree.Outputs[0].LockingScript, Registration: *reg, Change: extra == 1}
	copy(t.FlowKeyBytes[:], raw)
	return t, nil
}

// flowUnlocker signs a carrier input through the Signer under the flow
// derivation, SIGHASH_ALL|FORKID, the way go-sdk's pushdrop.Unlocker does.
type flowUnlocker struct {
	ctx context.Context //nolint:containedctx // the template's Sign has no context parameter
	s   Signer
}

func (u *flowUnlocker) Sign(tx *transaction.Transaction, inputIndex uint32) (*script.Script, error) {
	digest, err := tx.CalcInputSignatureHash(inputIndex, SigHash)
	if err != nil {
		return nil, err
	}
	r, err := u.s.CreateSignature(u.ctx, wallet.CreateSignatureArgs{EncryptionArgs: flowArgs(), HashToDirectlySign: digest}, Originator)
	if err != nil {
		return nil, fmt.Errorf("carrier: sign input: %w", err)
	}
	sig := append(r.Signature.Serialize(), byte(SigHash))
	out := &script.Script{}
	if err := out.AppendPushData(sig); err != nil {
		return nil, err
	}
	return out, nil
}

func (u *flowUnlocker) EstimateLength(*transaction.Transaction, uint32) uint32 { return 74 }

// FlowUnlocker returns an unlocking template for any output locked to the
// signer's flow key (a funding output, the registration output): one
// SIGHASH_ALL|FORKID signature. A sweep uses it.
func FlowUnlocker(ctx context.Context, s Signer) transaction.UnlockingScriptTemplate {
	return &flowUnlocker{ctx: ctx, s: s}
}

// BuildCarrier builds and signs the carrier for record, spending funding
// output vout of tree: input 0 with nSequence 0, nLockTime 2100, output 0 the
// record PushDrop under the flow key carrying the whole input value (fee 0).
// record is taken as given; callers encode it with package record.
func BuildCarrier(ctx context.Context, s Signer, tree *transaction.Transaction, vout uint32, record []byte) (*transaction.Transaction, error) {
	if s == nil || tree == nil || int(vout) >= len(tree.Outputs) {
		return nil, fmt.Errorf("%w: signer, tree or output missing", ErrParams)
	}
	if len(record) < 2 {
		return nil, fmt.Errorf("%w: record of %d bytes", ErrParams, len(record))
	}
	spent := tree.Outputs[vout]
	lockKey, ok := DecodeFunding(spent.LockingScript)
	if !ok {
		return nil, fmt.Errorf("%w: tree output %d", ErrLock, vout)
	}
	flow, err := FlowKey(ctx, s)
	if err != nil {
		return nil, err
	}
	if !flow.IsEqual(lockKey) {
		return nil, fmt.Errorf("%w: tree output %d is not under this signer's flow key", ErrKey, vout)
	}
	out, err := RecordLock(flow, record)
	if err != nil {
		return nil, err
	}
	tx := transaction.NewTransaction()
	tx.LockTime = LockTime
	tx.AddInput(&transaction.TransactionInput{
		SourceTXID:              tree.TxID(),
		SourceTxOutIndex:        vout,
		SourceTransaction:       tree,
		SequenceNumber:          Sequence,
		UnlockingScriptTemplate: &flowUnlocker{ctx: ctx, s: s},
	})
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: spent.Satoshis, LockingScript: out})
	if err := tx.Sign(); err != nil {
		return nil, fmt.Errorf("carrier: sign carrier: %w", err)
	}
	return tx, nil
}

// Parsed is what a carrier says about itself.
type Parsed struct {
	// Outpoint is the tree output input 0 spends.
	Outpoint transaction.Outpoint
	// Record is output 0's record bytes. It aliases the transaction's script.
	Record []byte
	// OutputKey is the key output 0 is locked to.
	OutputKey *ec.PublicKey
	// Satoshis is output 0's value.
	Satoshis uint64
	// SpentKey is the funding output's key when input 0's source output is
	// attached (a BEEF with the tree, or a router that attached its cached
	// tree); nil otherwise.
	SpentKey *ec.PublicKey
}

// ParseCarrier checks a carrier's shape and returns what it carries: exactly
// one input and one output, the input non-final with nSequence 0 and the
// locktime exactly LockTime, output 0 a record PushDrop. When input 0's
// source output is attached it must be a funding output of the same value
// (fee 0). ParseCarrier verifies no signature and no proof, and it does not
// read a Merkle proof on the carrier: a caller that trusts one must refuse
// it first (ErrProven; ParseCarrierUnder, the router's parse, does).
func ParseCarrier(tx *transaction.Transaction) (*Parsed, error) {
	in, err := carrierShape(tx)
	if err != nil {
		return nil, err
	}
	key, rec, ok := DecodeRecordLock(tx.Outputs[0].LockingScript)
	if !ok {
		return nil, ErrNotRecord
	}
	p := &Parsed{
		Outpoint:  transaction.Outpoint{Txid: *in.SourceTXID, Index: in.SourceTxOutIndex},
		Record:    rec,
		OutputKey: key,
		Satoshis:  tx.Outputs[0].Satoshis,
	}
	if src := in.SourceTxOutput(); src != nil {
		k, ok := DecodeFunding(src.LockingScript)
		if !ok {
			return nil, ErrLock
		}
		if src.Satoshis != p.Satoshis {
			return nil, fmt.Errorf("%w: in %d, out %d", ErrFee, src.Satoshis, p.Satoshis)
		}
		p.SpentKey = k
	}
	return p, nil
}

// ParseCarrierUnder is ParseCarrier for a router that already holds the
// spent output: a funding output of value spent under key, whose compressed
// bytes are keyBytes, both verified when its tree was. It applies the same
// shape and finality rules, refuses a carrier that carries a Merkle proof of
// its own (ErrProven: a carrier is never mined, so the proof is forged),
// requires output 0 to be a record lock under exactly keyBytes (compared,
// not parsed: no point decompression) and the fee to be zero against spent.
// It does not read input 0's attached source output. OutputKey and SpentKey
// are key.
func ParseCarrierUnder(tx *transaction.Transaction, key *ec.PublicKey, keyBytes []byte, spent uint64) (*Parsed, error) {
	if key == nil || len(keyBytes) != 33 {
		return nil, fmt.Errorf("%w: no key", ErrParams)
	}
	in, err := carrierShape(tx)
	if err != nil {
		return nil, err
	}
	if tx.MerklePath != nil {
		return nil, ErrProven
	}
	rec, ok := DecodeRecordLockUnder(tx.Outputs[0].LockingScript, keyBytes)
	if !ok {
		return nil, ErrNotRecord
	}
	if sats := tx.Outputs[0].Satoshis; sats != spent {
		return nil, fmt.Errorf("%w: in %d, out %d", ErrFee, spent, sats)
	}
	return &Parsed{
		Outpoint:  transaction.Outpoint{Txid: *in.SourceTXID, Index: in.SourceTxOutIndex},
		Record:    rec,
		OutputKey: key,
		Satoshis:  tx.Outputs[0].Satoshis,
		SpentKey:  key,
	}, nil
}

// carrierShape is the shape and finality rules ParseCarrier and
// ParseCarrierUnder share.
func carrierShape(tx *transaction.Transaction) (*transaction.TransactionInput, error) {
	if tx == nil || len(tx.Inputs) != 1 || len(tx.Outputs) != 1 {
		return nil, fmt.Errorf("%w: want one input and one output", ErrShape)
	}
	in := tx.Inputs[0]
	if in == nil || in.SourceTXID == nil || tx.Outputs[0] == nil {
		return nil, fmt.Errorf("%w: nil input or output", ErrShape)
	}
	if in.SequenceNumber == transaction.DefaultSequenceNumber || tx.LockTime < LockTime {
		return nil, fmt.Errorf("%w: sequence %#x, locktime %d", ErrMineable, in.SequenceNumber, tx.LockTime)
	}
	if in.SequenceNumber != Sequence || tx.LockTime != LockTime {
		return nil, fmt.Errorf("%w: sequence %#x, locktime %d", ErrShape, in.SequenceNumber, tx.LockTime)
	}
	return in, nil
}
