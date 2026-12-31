package realtree

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/bwallet"
	bcarrier "github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/mint"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bcommon/producer"
	"github.com/lightwebinc/bcommon/publish"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/lab"
)

// Bounds on a minted sheet.
const (
	// MaxSheetOutputs bounds a sheet, whose proof a link carries whole and
	// a verifier bounds (stamp.MaxProof).
	MaxSheetOutputs = 1023
	// maxFeePasses bounds the fee loop (it converges in two).
	maxFeePasses = 6
)

// MintParams shapes one sheet.
type MintParams struct {
	// Outputs is M and Satoshis each stamp's value.
	Outputs  int
	Satoshis uint64
	// Topic is the topic the sheet is minted for, kept in its record.
	Topic string
	// LabBits is the lab work rule (bca.Lab) Prove verifies a pending
	// registration's first address under (Register); a mint does not read
	// it.
	LabBits int
	// SheetKey is the key the sheet's stamps are locked under (the fabric
	// and the unicast link spend them). Required.
	SheetKey *[16]byte
	// Interest mints a topic sheet in place of a batch sheet: topic
	// interest stamps (bcommon postage) made out to no door, which prove
	// this home's topics (TopicProof).
	Interest bool
	// Fees is the fee policy; the zero value is mint.LegacyFees (1 sat/byte,
	// floor 250), the rate every recorded tree was minted at.
	Fees mint.Fees
	// Timeout and Poll bound the wait for the proof (zero: producer's
	// defaults, 10 minutes and 5 s).
	Timeout, Poll time.Duration
	// Note receives progress lines; nil discards them.
	Note func(format string, args ...any)
	// Now is the clock; nil is time.Now.
	Now func() time.Time
}

func (p *MintParams) check() error {
	switch {
	case p.SheetKey == nil:
		return errors.New("realtree: a sheet needs a sheet key")
	case p.Outputs < 1 || p.Outputs > MaxSheetOutputs:
		return fmt.Errorf("realtree: %d outputs, want 1 to %d in a sheet", p.Outputs, MaxSheetOutputs)
	case p.Satoshis < 1:
		return errors.New("realtree: a stamp holds at least 1 satoshi")
	case p.Topic == "" || len(p.Topic) > 64:
		return fmt.Errorf("realtree: topic %q", p.Topic)
	}
	if p.Fees == (mint.Fees{}) {
		p.Fees = mint.LegacyFees
	}
	if p.Now == nil {
		p.Now = time.Now
	}
	return nil
}

func (p *MintParams) note(format string, args ...any) {
	if p.Note != nil {
		p.Note(format, args...)
	}
}

// trackedSettler remembers whether a submission was accepted, so a mint
// that fails afterwards knows whether its fee coin may have been spent.
type trackedSettler struct {
	publish.Settler
	submitted bool
}

func (t *trackedSettler) Submit(ctx context.Context, tx *transaction.Transaction) error {
	err := t.Settler.Submit(ctx, tx)
	// An unresolved submission was taken and may yet mine: it counts as
	// submitted, so its record is kept pending, never forgotten.
	if err == nil || errors.Is(err, publish.ErrUnresolved) {
		t.submitted = true
	}
	return err
}

// payer is the producer's Payer over the home's pool and key.
func (h *Home) payer(n Node, tip uint32, p *MintParams, s publish.Settler) *producer.Payer {
	sg := h.Signer()
	return &producer.Payer{
		Pool:    h.wallet.Pool,
		Tip:     tip,
		Keys:    map[string]*bwallet.Signer{sg.IdentityHex(): sg},
		Settler: s,
		Asset:   n.Asset,
		Fees:    p.Fees,
		Timeout: p.Timeout,
		Poll:    p.Poll,
		Note:    p.Note,
	}
}

// Mint mints one sheet and keeps it in the home (carrier.BuildSheet: M
// stamps under the sheet's key, change to the home's funding key), its fee
// taken from the pool through producer.Payer. The sheet is recorded as
// pending, settled through n.Settler and its proof awaited
// (Payer.SettleAndWait); then the header of the block that mined it is read
// and checked against the proof, and the sheet, proof and header kept.
//
// A tree whose settlement was never accepted is forgotten and its coin
// returned to the pool. One accepted but not yet proven when the wait ends
// stays pending, for Prove.
func (h *Home) Mint(ctx context.Context, n Node, p MintParams) (*TreeRecord, error) {
	if err := p.check(); err != nil {
		return nil, err
	}
	if n.Asset == nil || n.Settler == nil {
		return nil, errors.New("realtree: mint needs the node's asset API and a settlement leg")
	}
	for _, t := range h.st.Trees {
		if t.Pending {
			return nil, fmt.Errorf("realtree: tree %s is still pending; prove it first, or, if it will never mine, end it (bgw-pub chain prove -forget)", t.Txid)
		}
	}
	tip, err := n.Asset.BestHeader(ctx)
	if err != nil {
		return nil, fmt.Errorf("realtree: node tip: %w", err)
	}
	settler := &trackedSettler{Settler: n.Settler}
	payer := h.payer(n, tip.Height, &p, settler)
	before := h.wallet.Pool.Outputs()
	// A coin that covers the tree: the pool's first may be change too small
	// for it while a larger one waits behind. The tree's size is not known
	// before it is built, so a coin is asked for twice: first one that
	// covers a generous estimate of the fee (an output is under 64 bytes),
	// then, when none is that large, the largest that covers the least the
	// tree can cost, as a sole coin just large enough must still be found. The
	// fee loop settles the real fee, and refuses a coin that falls short.
	least := uint64(p.Outputs)*p.Satoshis + 1 + p.Fees.Floor //nolint:gosec // outputs checked above
	var in mint.Input
	err = bwallet.ErrNoSpendable
	if feeCap, ferr := p.Fees.For(1024 + 64*p.Outputs); ferr == nil && feeCap > p.Fees.Floor {
		in, err = payer.TakeAtLeast(ctx, least-p.Fees.Floor+feeCap)
	}
	if errors.Is(err, bwallet.ErrNoSpendable) {
		// The largest coin that can be spent, so that no smaller one is
		// tried while a larger would do.
		var sizes []uint64
		for _, o := range before {
			if o.Satoshis >= least {
				sizes = append(sizes, o.Satoshis)
			}
		}
		slices.Sort(sizes)
		sizes = slices.Compact(sizes)
		for i := len(sizes) - 1; i >= 0 && errors.Is(err, bwallet.ErrNoSpendable); i-- {
			in, err = payer.TakeAtLeast(ctx, sizes[i])
		}
		if errors.Is(err, bwallet.ErrNoSpendable) {
			err = fmt.Errorf("%w of at least %d sat (the sheet's value and its least fee)", bwallet.ErrNoSpendable, least)
		}
	}
	if err != nil {
		if ps := h.Pool(tip.Height); ps.MaturesAt > 0 {
			return nil, fmt.Errorf("%w (the next coinbase matures at height %d; the tip is %d)", err, ps.MaturesAt, tip.Height)
		}
		return nil, err
	}
	giveBack := true
	defer func() {
		if giveBack {
			payer.GiveBack()
		}
	}()
	taken, ok := takenOutput(before, in)
	if !ok {
		return nil, errors.New("realtree: the payer's fee input is not a pool coin")
	}
	// A sheet carries stamps only (the station registers once: Register).
	change, err := h.Signer().FundScript()
	if err != nil {
		return nil, err
	}
	tree, fee, err := buildTree(ctx, h.wallet, p, change, in)
	if err != nil {
		return nil, err
	}
	txid := tree.TxID().String()
	rec := TreeRecord{
		Txid: txid, Tx: tree.Hex(), Pending: true, FeeInput: &taken,
		Outputs: p.Outputs, Satoshis: p.Satoshis, Fee: fee,
		Topic: p.Topic, Minted: p.Now().UTC(),
	}
	rec.SheetKey, rec.Interest = hex.EncodeToString(p.SheetKey[:]), p.Interest
	h.st.Trees = append(h.st.Trees, rec)
	if err := h.save(); err != nil {
		h.st.Trees = h.st.Trees[:len(h.st.Trees)-1]
		return nil, err
	}
	p.note("sheet %s: %d stamps of %d sat, fee %d sat, %d bytes", txid, p.Outputs, p.Satoshis, fee, tree.Size())
	mp, height, err := payer.SettleAndWait(ctx, "sheet", tree)
	if err != nil {
		if !settler.submitted {
			h.forget(txid)
			if serr := h.save(); serr != nil {
				return nil, errors.Join(err, serr)
			}
			return nil, err
		}
		giveBack = false
		return nil, fmt.Errorf("%w; the sheet was settled and is kept pending (bgw-pub chain prove waits for it again)", err)
	}
	giveBack = false
	return h.finish(ctx, n, payer, txid, tree, mp, height, &p)
}

// Prove waits again for the proof of every pending tree and finishes each
// as Mint would have.
func (h *Home) Prove(ctx context.Context, n Node, p MintParams) ([]TreeRecord, error) {
	if p.LabBits == 0 {
		p.LabBits = 1
	}
	if p.Now == nil {
		p.Now = time.Now
	}
	if n.Asset == nil {
		return nil, errors.New("realtree: prove needs the node's asset API")
	}
	var out []TreeRecord
	for _, t := range h.Trees() {
		if !t.Pending {
			continue
		}
		tx, err := t.Transaction()
		if err != nil {
			return out, err
		}
		payer := h.payer(n, 0, &p, nil)
		mp, height, err := payer.Await(ctx, "sheet", tx)
		if err != nil {
			return out, err
		}
		r, err := h.finish(ctx, n, payer, t.Txid, tx, mp, height, &p)
		if r != nil {
			out = append(out, *r)
		}
		if err != nil {
			return out, err
		}
	}
	// The registration after the trees: a slow or stuck one holds no tree
	// back (chain register -forget ends one that will never mine).
	if r := h.st.Registration; r != nil && r.Pending {
		tx, err := hex.DecodeString(r.Tx)
		if err != nil {
			return out, err
		}
		reg, err := transaction.NewTransactionFromBytes(tx)
		if err != nil {
			return out, err
		}
		payer := h.payer(n, 0, &p, nil)
		mp, height, err := payer.Await(ctx, "registration", reg)
		if err != nil {
			return out, err
		}
		if _, err := h.finishRegistration(ctx, n, reg, mp, height, &p); err != nil {
			return out, err
		}
	}
	return out, nil
}

// finish completes a proven sheet: its change into the pool, the header of
// its block read and checked against the proof, the record written.
func (h *Home) finish(ctx context.Context, n Node, payer *producer.Payer, txid string, tree *transaction.Transaction, mp *transaction.MerklePath, height uint32, p *MintParams) (*TreeRecord, error) {
	rec, ok := h.tree(txid)
	if !ok {
		return nil, fmt.Errorf("realtree: tree %s is not in the home", txid)
	}
	tree.MerklePath = mp
	payer.Change(tree, height, mp)
	blockHash, err := n.Asset.HashAtHeight(ctx, height)
	if err != nil {
		return nil, fmt.Errorf("realtree: block at height %d: %w", height, err)
	}
	hdr, err := n.HeaderByHash(ctx, blockHash)
	if err != nil {
		return nil, err
	}
	root, err := mp.ComputeRoot(tree.TxID())
	if err != nil {
		return nil, fmt.Errorf("realtree: tree %s proof: %w", txid, err)
	}
	if *root != hdr.MerkleRoot {
		return nil, fmt.Errorf("%w: the tree's proof reaches %s, block %s at height %d commits to %s", ErrHeader, root, blockHash, height, hdr.MerkleRoot)
	}
	rec.Pending, rec.FeeInput = false, nil
	rec.BUMP, rec.Height, rec.Block, rec.Header = mp.Hex(), height, blockHash, hex.EncodeToString(hdr.Bytes())
	rec.ZeroBits = lab.LeadingZeroBits(hdr.Hash())
	if err := h.save(); err != nil {
		return nil, err
	}
	p.note("sheet %s: mined at height %d in block %s", txid, height, blockHash)
	return rec, nil
}

// buildTree runs the fee loop over carrier.BuildSheet: it signs the sheet
// with a fee, measures it, and signs again with the fee its size asks for,
// until the fee covers the size (the approach of bcommon's mint builders).
func buildTree(ctx context.Context, s carrier.Signer, p MintParams, change *script.Script, in mint.Input) (*transaction.Transaction, uint64, error) {
	if p.Interest {
		w, ok := s.(wallet.Interface)
		if !ok {
			return nil, 0, errors.New("realtree: a topic sheet needs the home's wallet")
		}
		lock, err := bcarrier.FundingLock(ctx, w, Originator, postage.InterestParams(*p.SheetKey, nil))
		if err != nil {
			return nil, 0, err
		}
		tree, err := mint.FundingTree(lock, p.Outputs, p.Satoshis, in, change, p.Fees)
		if err != nil {
			return nil, 0, err
		}
		var out uint64
		for _, o := range tree.Outputs {
			out += o.Satoshis
		}
		return tree, in.Tx.Outputs[in.Vout].Satoshis - out, nil
	}
	fee := p.Fees.Floor
	for pass := 0; pass < maxFeePasses; pass++ {
		tree, err := carrier.BuildSheet(ctx, s, carrier.SheetParams{
			Outputs: p.Outputs, Satoshis: p.Satoshis, Change: change, Fee: fee, Key: *p.SheetKey,
		}, carrier.Funding{Source: in.Tx, Vout: in.Vout, Unlocker: in.Unlocker})
		if err != nil {
			return nil, 0, err
		}
		m, _, err := carrier.SheetOutputs(tree)
		if err != nil || m != p.Outputs || len(tree.Outputs) > m+1 {
			return nil, 0, fmt.Errorf("realtree: built sheet does not read back as %d stamps and change: %v", p.Outputs, err)
		}
		need, err := p.Fees.For(tree.Size())
		if err != nil {
			return nil, 0, err
		}
		if need <= fee {
			return tree, fee, nil
		}
		if fee, err = p.Fees.For(tree.Size() + 2*len(tree.Inputs)); err != nil {
			return nil, 0, err
		}
	}
	return nil, 0, errors.New("realtree: the tree's fee did not converge")
}

// takenOutput finds the pool coin the payer took as in.
func takenOutput(before []bwallet.Output, in mint.Input) (bwallet.Output, bool) {
	if in.Tx == nil {
		return bwallet.Output{}, false
	}
	want := fmt.Sprintf("%s.%d", in.Tx.TxID(), in.Vout)
	for _, o := range before {
		if o.Outpoint() == want {
			return o, true
		}
	}
	return bwallet.Output{}, false
}

// forget removes a tree record (one that never reached the network).
func (h *Home) forget(txid string) {
	for i := range h.st.Trees {
		if h.st.Trees[i].Txid == txid {
			h.st.Trees = append(h.st.Trees[:i], h.st.Trees[i+1:]...)
			return
		}
	}
}
