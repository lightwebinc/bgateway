package realtree

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"time"

	"github.com/bsv-blockchain/go-sdk/block"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/bwallet"
	bcarrier "github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/mint"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bcommon/producer"
	"github.com/lightwebinc/bcommon/publish"

	"github.com/lightwebinc/bgateway/internal/bca"
	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/flowdesc"
	"github.com/lightwebinc/bgateway/internal/pubsink"
)

// Bounds on a minted tree.
const (
	// MaxOutputs bounds M: a tree's first batch carries the whole tree and
	// must fit the plane's open object bound (pubsink.MaxLabTreeOutputs).
	MaxOutputs = pubsink.MaxLabTreeOutputs
	// MaxSheetOutputs bounds a version 2 sheet, whose proof a link carries
	// whole and a verifier bounds (stamp.MaxProof).
	MaxSheetOutputs = 1023
	// maxFeePasses bounds the fee loop (it converges in two).
	maxFeePasses = 6
)

// MintParams shapes one tree.
type MintParams struct {
	// Outputs is M and Satoshis each funding output's value.
	Outputs  int
	Satoshis uint64
	// Topic names the flow descriptor the tree is registered in.
	Topic string
	// Prefix is the /64 the registration names: the certified address's
	// subnet.
	Prefix netip.Prefix
	// Modifiers is how many modifiers the registration commits to (1 to 32).
	Modifiers int
	// LabBits is the lab work rule (bca.Lab) the address is verified under
	// against the real header before the tree is kept: at most the header's
	// leading zero bits. A router's -bca-lab-bits must not exceed it.
	LabBits int
	// SheetKey, when set, mints a version 2 sheet under this key (record
	// version 2 and the unicast link spend it); nil mints a version 1 tree.
	SheetKey *[16]byte
	// Interest, with SheetKey, mints a topic sheet in place of a batch
	// sheet: topic interest stamps (bcommon postage) made out to no door,
	// which prove this home's topics (TopicProof).
	Interest bool
	// Fees is the fee policy; the zero value is mint.LegacyFees (1 sat/byte,
	// floor 250), the rate every recorded tree was minted at.
	Fees mint.Fees
	// Timeout and Poll bound the wait for the proof (zero: producer's
	// defaults, 10 minutes and 5 s).
	Timeout, Poll time.Duration
	// Rand draws the modifiers; nil is crypto/rand.
	Rand io.Reader
	// Note receives progress lines; nil discards them.
	Note func(format string, args ...any)
	// Now is the clock; nil is time.Now.
	Now func() time.Time
}

func (p *MintParams) check() error {
	switch {
	case p.Outputs < 1 || p.Outputs > MaxOutputs:
		return fmt.Errorf("realtree: %d outputs, want 1 to %d", p.Outputs, MaxOutputs)
	case p.SheetKey != nil && p.Outputs > MaxSheetOutputs:
		return fmt.Errorf("realtree: %d outputs, want 1 to %d in a version 2 sheet", p.Outputs, MaxSheetOutputs)
	case p.Interest && p.SheetKey == nil:
		return errors.New("realtree: a topic sheet needs a sheet key")
	case p.Satoshis < 1:
		return errors.New("realtree: a funding output holds at least 1 satoshi")
	case p.Topic == "" || len(p.Topic) > 64:
		return fmt.Errorf("realtree: topic %q", p.Topic)
	case p.SheetKey == nil && (!p.Prefix.IsValid() || !p.Prefix.Addr().Is6() || p.Prefix.Addr().Is4In6() || p.Prefix.Bits() != bca.PrefixSize*8 || p.Prefix.Masked() != p.Prefix):
		return fmt.Errorf("realtree: prefix %v is not an IPv6 /64", p.Prefix)
	case p.SheetKey == nil && (p.Modifiers < 1 || p.Modifiers > bca.MaxModifiers):
		return fmt.Errorf("realtree: %d modifiers, want 1 to %d", p.Modifiers, bca.MaxModifiers)
	case p.LabBits < 1 || p.LabBits > 256:
		return fmt.Errorf("realtree: lab bits %d, want 1 to 256", p.LabBits)
	}
	if p.Fees == (mint.Fees{}) {
		p.Fees = mint.LegacyFees
	}
	if p.Rand == nil {
		p.Rand = rand.Reader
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

// Mint mints one funding tree and keeps it in the home: bgateway's own tree
// (carrier.BuildTree: M funding outputs under the flow key, the BCA
// registration output, change to the home's funding key), its fee taken
// from the pool through producer.Payer. The tree is recorded as pending,
// settled through n.Settler and its proof awaited (Payer.SettleAndWait);
// then the header of the block that mined it is read and checked, the
// certified address derived from it and verified under bca.Lab(LabBits)
// with the header bound, and the tree, proof, header and address kept and
// written into the topic's flow descriptor.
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
			return nil, fmt.Errorf("realtree: tree %s is still pending; prove it first", t.Txid)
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
			err = fmt.Errorf("%w of at least %d sat (the tree's value and its least fee)", bwallet.ErrNoSpendable, least)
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
	sg := h.Signer()
	// A version 1 tree carries its registration; a version 2 sheet carries
	// stamps only (the station registers once: Register).
	var mods *bca.ModifierTree
	var reg carrier.Registration
	if p.SheetKey == nil {
		if mods, err = bca.GenerateModifiers(p.Rand, p.Modifiers); err != nil {
			return nil, err
		}
		reg = mods.Registration(sg.Identity, prefixBytes(p.Prefix))
	}
	change, err := sg.FundScript()
	if err != nil {
		return nil, err
	}
	tree, fee, err := buildTree(ctx, h.wallet, p, reg, change, in)
	if err != nil {
		return nil, err
	}
	txid := tree.TxID().String()
	rec := TreeRecord{
		Txid: txid, Tx: tree.Hex(), Pending: true, FeeInput: &taken,
		Outputs: p.Outputs, Satoshis: p.Satoshis, Fee: fee,
		Topic: p.Topic, Minted: p.Now().UTC(),
	}
	if p.SheetKey != nil {
		rec.SheetKey, rec.Interest = hex.EncodeToString(p.SheetKey[:]), p.Interest
	} else {
		rec.Prefix, rec.Modifiers = p.Prefix.String(), modifierHex(mods)
	}
	h.st.Trees = append(h.st.Trees, rec)
	if err := h.save(); err != nil {
		h.st.Trees = h.st.Trees[:len(h.st.Trees)-1]
		return nil, err
	}
	if p.SheetKey != nil {
		p.note("sheet %s: %d stamps of %d sat, fee %d sat, %d bytes", txid, p.Outputs, p.Satoshis, fee, tree.Size())
	} else {
		p.note("funding tree %s: %d outputs of %d sat, registration for %v, fee %d sat, %d bytes", txid, p.Outputs, p.Satoshis, p.Prefix, fee, tree.Size())
	}
	mp, height, err := payer.SettleAndWait(ctx, "funding tree", tree)
	if err != nil {
		if !settler.submitted {
			h.forget(txid)
			if serr := h.save(); serr != nil {
				return nil, errors.Join(err, serr)
			}
			return nil, err
		}
		giveBack = false
		return nil, fmt.Errorf("%w; the tree was settled and is kept pending (bgw-pub chain prove waits for it again)", err)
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
		mp, height, err := payer.Await(ctx, "funding tree", tx)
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

// finish completes a proven tree: its change into the pool, the header of
// its block read and checked, the certified address derived and verified,
// the record and the descriptor written.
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
	rec.ZeroBits = bca.LeadingZeroBits(bca.HeaderHash(hdr.Bytes()))
	if rec.SheetKey != "" {
		if err := h.save(); err != nil {
			return nil, err
		}
		p.note("sheet %s: mined at height %d in block %s", txid, height, blockHash)
		return rec, nil
	}
	cert, addr, err := rec.cert(h.Signer().Identity)
	if err != nil {
		return nil, err
	}
	rec.Address = addr.String()
	if err := h.save(); err != nil {
		return nil, err
	}
	params := bca.Lab(p.LabBits)
	params.Chain = oneHeader{height: height, h: hdr}
	verr := bca.Verify(ctx, addr, cert, params)
	if err := h.writeDescriptor(rec.Topic); err != nil {
		return rec, err
	}
	p.note("funding tree %s: mined at height %d in block %s (header hash %d leading zero bits); certified address %s", txid, height, blockHash, rec.ZeroBits, addr)
	if verr != nil {
		return rec, fmt.Errorf("realtree: tree %s is mined and kept, but its address %s does not verify under the lab rule of %d zero bits: %w", txid, addr, p.LabBits, verr)
	}
	return rec, nil
}

// oneHeader is a bca.HeaderSource holding one header, the one the node
// answered for the tree's block: Verify's chain check then binds the
// certified header to it.
type oneHeader struct {
	height uint32
	h      *block.Header
}

func (o oneHeader) Header(height uint32) (*block.Header, bool) {
	if height != o.height {
		return nil, false
	}
	c := *o.h
	return &c, true
}

// buildTree runs the fee loop over carrier.BuildTree: it signs the tree
// with a fee, measures it, and signs again with the fee its size asks for,
// until the fee covers the size (the approach of bcommon's mint builders).
func buildTree(ctx context.Context, s carrier.Signer, p MintParams, reg carrier.Registration, change *script.Script, in mint.Input) (*transaction.Transaction, uint64, error) {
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
		tree, err := carrier.BuildTree(ctx, s, carrier.TreeParams{
			Outputs: p.Outputs, Satoshis: p.Satoshis, Registration: reg, Change: change, Fee: fee, SheetKey: p.SheetKey,
		}, carrier.Funding{Source: in.Tx, Vout: in.Vout, Unlocker: in.Unlocker})
		if err != nil {
			return nil, 0, err
		}
		if p.SheetKey != nil {
			m, _, err := carrier.TreeOutputs(tree)
			if err != nil || m != p.Outputs || len(tree.Outputs) > m+1 {
				return nil, 0, fmt.Errorf("realtree: built sheet does not read back as %d stamps and change: %v", p.Outputs, err)
			}
		} else {
			sh, err := carrier.ReadTree(tree)
			if err != nil || sh.M != p.Outputs || sh.Registration != reg {
				return nil, 0, fmt.Errorf("realtree: built tree does not read back as a %d-output funding tree: %v", p.Outputs, err)
			}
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

func prefixBytes(p netip.Prefix) [bca.PrefixSize]byte {
	a := p.Addr().As16()
	return [bca.PrefixSize]byte(a[:bca.PrefixSize])
}

func modifierHex(t *bca.ModifierTree) []string {
	out := make([]string, t.Len())
	for i := range out {
		m := t.Modifier(i)
		out[i] = hex.EncodeToString(m[:])
	}
	return out
}

// cert rebuilds the certificate of the record's first address (modifier 0,
// collision count 0) from what the home keeps, with bca.Publisher, which
// checks the registration names identity, the modifier root and the
// prefix.
func (r *TreeRecord) cert(identity *ec.PublicKey) (*bca.Cert, netip.Addr, error) {
	tx, err := r.Transaction()
	if err != nil {
		return nil, netip.Addr{}, err
	}
	if tx.MerklePath == nil {
		return nil, netip.Addr{}, fmt.Errorf("realtree: tree %s has no proof yet", r.Txid)
	}
	raw, err := hex.DecodeString(r.Header)
	if err != nil {
		return nil, netip.Addr{}, fmt.Errorf("realtree: tree %s header: %w", r.Txid, err)
	}
	hdr, err := parseHeader(raw)
	if err != nil {
		return nil, netip.Addr{}, err
	}
	mods := make([]bca.Modifier, len(r.Modifiers))
	for i, s := range r.Modifiers {
		b, err := hex.DecodeString(s)
		if err != nil || len(b) != bca.ModifierSize {
			return nil, netip.Addr{}, fmt.Errorf("realtree: tree %s modifier %d is not %d bytes of hex", r.Txid, i, bca.ModifierSize)
		}
		mods[i] = bca.Modifier(b)
	}
	mt, err := bca.NewModifierTree(mods)
	if err != nil {
		return nil, netip.Addr{}, err
	}
	pfx, err := netip.ParsePrefix(r.Prefix)
	if err != nil {
		return nil, netip.Addr{}, fmt.Errorf("realtree: tree %s prefix: %w", r.Txid, err)
	}
	pub, err := bca.NewPublisher(identity, mt, tx, hdr, prefixBytes(pfx))
	if err != nil {
		return nil, netip.Addr{}, err
	}
	return pub.Current()
}

// topicFile is a safe file name for a topic's descriptor.
var topicFile = regexp.MustCompile(`^[a-z0-9_]{1,64}$`)

// DescriptorPath is where the home keeps topic's flow descriptor.
func (h *Home) DescriptorPath(topic string) string {
	name := topic
	if !topicFile.MatchString(topic) {
		name = "topic-" + hex.EncodeToString([]byte(topic))
	}
	return filepath.Join(h.dir, FlowsDir, name+".json")
}

// writeDescriptor writes topic's flow descriptor: the home's identity, every
// proven tree minted under the topic, and the first address of each of the
// most recent flowdesc.MaxRegistrations of them.
func (h *Home) writeDescriptor(topic string) error {
	id := h.Signer().Identity
	d := &flowdesc.Descriptor{Publisher: [33]byte(id.Compressed()), Topic: topic}
	var recs []*TreeRecord
	for i := range h.st.Trees {
		r := &h.st.Trees[i]
		// A version 2 sheet is no part of a flow descriptor: a version 1
		// router does not take it.
		if r.Topic == topic && r.Proven() && r.SheetKey == "" {
			recs = append(recs, r)
		}
	}
	if len(recs) == 0 {
		return nil
	}
	if len(recs) > flowdesc.MaxTrees {
		recs = recs[len(recs)-flowdesc.MaxTrees:]
	}
	for i, r := range recs {
		txid, err := chainhash.NewHashFromHex(r.Txid)
		if err != nil {
			return err
		}
		d.Trees = append(d.Trees, *txid)
		if i < len(recs)-flowdesc.MaxRegistrations {
			continue
		}
		cert, addr, err := r.cert(id)
		if err != nil {
			return err
		}
		reg, ad, err := bca.Describe(cert, addr)
		if err != nil {
			return err
		}
		d.Registrations = append(d.Registrations, reg)
		d.Addresses = append(d.Addresses, ad)
	}
	out, err := flowdesc.Encode(d)
	if err != nil {
		return err
	}
	dir := filepath.Join(h.dir, FlowsDir)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	return writeAtomic(h.DescriptorPath(topic), out, 0o600)
}
