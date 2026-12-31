package realtree

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/bcommon/bca"
	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/headerwork"
	"github.com/lightwebinc/bcommon/mint"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/publish"
)

// stateVersionRegistration is the version of a state file that holds the
// station's registration.
const stateVersionRegistration = 5

// RegistrationRecord is the station's one registration (bcommon bca): a
// transaction of its own, paid from the pool, whose registration output is
// locked to the station's registration key. Every sheet the station mints
// after it carries stamps only, so the certified addresses stay put while
// sheets come and go.
type RegistrationRecord struct {
	Txid string `json:"txid"`
	// Tx is the raw registering transaction, hex.
	Tx string `json:"tx"`
	// Pending and FeeInput are as a tree's (TreeRecord).
	Pending  bool            `json:"pending,omitempty"`
	FeeInput *bwallet.Output `json:"fee_input,omitempty"`
	// BUMP, Height, Block and Header are the proof and the block that mined
	// it; ZeroBits is that header hash's leading zero bits, the most a
	// checker's lab rule may ask.
	BUMP     string `json:"bump,omitempty"`
	Height   uint32 `json:"height,omitempty"`
	Block    string `json:"block,omitempty"`
	Header   string `json:"header,omitempty"`
	ZeroBits int    `json:"zero_bits,omitempty"`
	// Prefix is the /64 registered; Modifiers the committed modifiers, hex,
	// in order.
	Prefix    string   `json:"prefix"`
	Modifiers []string `json:"modifiers"`
	// Acceptance is the registration key's signature over the registration's
	// outpoint, hex (bca.SignOutpoint): every certificate carries it.
	Acceptance string    `json:"acceptance,omitempty"`
	Fee        uint64    `json:"fee"`
	Minted     time.Time `json:"minted"`
}

// Proven reports whether the registration carries its proof and header.
func (r *RegistrationRecord) Proven() bool { return !r.Pending && r.BUMP != "" && r.Header != "" }

// RegisterParams shapes the station's registration.
type RegisterParams struct {
	// Prefix is the /64 the addresses sit in.
	Prefix netip.Prefix
	// Modifiers is how many modifiers it commits to (1 to 32): one address
	// each.
	Modifiers int
	// LabBits is the lab rule the first address is checked under against
	// the node's header before the registration is kept.
	LabBits int
	// Fees, Timeout, Poll, Note and Now are as MintParams'; Rand draws the
	// modifiers (nil is crypto/rand).
	Fees          mint.Fees
	Timeout, Poll time.Duration
	Rand          io.Reader
	Note          func(format string, args ...any)
	Now           func() time.Time
}

func (p *RegisterParams) mintParams() (*MintParams, error) {
	switch {
	case !p.Prefix.IsValid() || !p.Prefix.Addr().Is6() || p.Prefix.Addr().Is4In6() || p.Prefix.Bits() != bca.PrefixSize*8 || p.Prefix.Masked() != p.Prefix:
		return nil, fmt.Errorf("realtree: prefix %v is not an IPv6 /64", p.Prefix)
	case p.Modifiers < 1 || p.Modifiers > bca.MaxModifiers:
		return nil, fmt.Errorf("realtree: %d modifiers, want 1 to %d", p.Modifiers, bca.MaxModifiers)
	case p.LabBits < 1 || p.LabBits > 256:
		return nil, fmt.Errorf("realtree: lab bits %d, want 1 to 256", p.LabBits)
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
	return &MintParams{Fees: p.Fees, Timeout: p.Timeout, Poll: p.Poll, Note: p.Note, Now: p.Now, LabBits: p.LabBits}, nil
}

// Registration returns the station's registration, if it has one.
func (h *Home) Registration() (RegistrationRecord, bool) {
	if h.st.Registration == nil {
		return RegistrationRecord{}, false
	}
	return *h.st.Registration, true
}

// Register mints the station's registration: one output of the bcommon bca
// profile, locked to the station's registration key and signed by it, the
// fee from the pool, change back to the pool. It is settled, its proof
// awaited, the header of its block read from the node, and the first
// address checked under the lab rule against that header before it is
// kept. A station registers once; a second Register is refused.
func (h *Home) Register(ctx context.Context, n Node, p RegisterParams) (*RegistrationRecord, error) {
	mp, err := p.mintParams()
	if err != nil {
		return nil, err
	}
	if n.Asset == nil || n.Settler == nil {
		return nil, errors.New("realtree: register needs the node's asset API and a settlement leg")
	}
	if r := h.st.Registration; r != nil {
		if r.Pending {
			return nil, fmt.Errorf("realtree: registration %s is still pending; prove it first", r.Txid)
		}
		return nil, fmt.Errorf("realtree: the station is registered already, in %s", r.Txid)
	}
	tip, err := n.Asset.BestHeader(ctx)
	if err != nil {
		return nil, fmt.Errorf("realtree: node tip: %w", err)
	}
	settler := &trackedSettler{Settler: n.Settler}
	payer := h.payer(n, tip.Height, mp, settler)
	before := h.wallet.Pool.Outputs()
	feeCap, err := p.Fees.For(1024)
	if err != nil {
		return nil, err
	}
	in, err := payer.TakeAtLeast(ctx, 1+feeCap)
	if err != nil {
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
	mods, err := bca.GenerateModifiers(p.Rand, p.Modifiers)
	if err != nil {
		return nil, err
	}
	sg := h.Signer()
	a := p.Prefix.Addr().As16()
	reg := bca.NewRegistration(sg.Identity, mods.Root(), [bca.PrefixSize]byte(a[:bca.PrefixSize]))
	lock, err := reg.Lock(ctx, h.wallet, Originator)
	if err != nil {
		return nil, fmt.Errorf("realtree: the registration's lock: %w", err)
	}
	change, err := sg.FundScript()
	if err != nil {
		return nil, err
	}
	tx, fee, err := buildRegistration(lock, change, in, p.Fees)
	if err != nil {
		return nil, err
	}
	txid := tx.TxID().String()
	mods16 := make([]string, mods.Len())
	for i := range mods16 {
		m := mods.Modifier(i)
		mods16[i] = hex.EncodeToString(m[:])
	}
	h.st.Registration = &RegistrationRecord{
		Txid: txid, Tx: tx.Hex(), Pending: true, FeeInput: &taken,
		Prefix: p.Prefix.String(), Modifiers: mods16, Fee: fee, Minted: p.Now().UTC(),
	}
	if err := h.save(); err != nil {
		h.st.Registration = nil
		return nil, err
	}
	p.note("registration %s: %d modifiers for %v, fee %d sat, %d bytes", txid, p.Modifiers, p.Prefix, fee, tx.Size())
	proof, height, err := payer.SettleAndWait(ctx, "registration", tx)
	if err != nil {
		if !settler.submitted {
			h.st.Registration = nil
			if serr := h.save(); serr != nil {
				return nil, errors.Join(err, serr)
			}
			return nil, err
		}
		giveBack = false
		return nil, fmt.Errorf("%w; the registration was settled and is kept pending (bgw-pub chain prove waits for it again)", err)
	}
	giveBack = false
	return h.finishRegistration(ctx, n, tx, proof, height, mp)
}

func (p *RegisterParams) note(format string, args ...any) {
	if p.Note != nil {
		p.Note(format, args...)
	}
}

// ForgetRegistration ends a pending registration that will never mine (it
// was dropped, double-spent, or the lab's chain was reset), so the station
// can register again. See neverMined for when it is refused. It reports
// whether the fee coin went back to the pool.
func (h *Home) ForgetRegistration(ctx context.Context, n Node) (bool, error) {
	r := h.st.Registration
	if r == nil || !r.Pending {
		return false, errors.New("realtree: no pending registration")
	}
	returned, err := h.neverMined(ctx, n, "registration", r.Txid, r.FeeInput)
	if err != nil {
		return false, err
	}
	h.st.Registration = nil
	return returned, h.save()
}

// ForgetTree ends a pending sheet that will never mine, as
// ForgetRegistration ends a registration, so another can be minted.
func (h *Home) ForgetTree(ctx context.Context, n Node, txid string) (bool, error) {
	txid = strings.ToLower(strings.TrimSpace(txid))
	if r := h.st.Registration; r != nil && r.Pending && r.Txid == txid {
		return false, fmt.Errorf("realtree: %s is the station's registration, not a sheet (chain register -forget)", txid)
	}
	t, ok := h.tree(txid)
	if !ok || !t.Pending {
		return false, fmt.Errorf("realtree: no pending sheet %s", txid)
	}
	returned, err := h.neverMined(ctx, n, "sheet", txid, t.FeeInput)
	if err != nil {
		return false, err
	}
	h.forget(txid)
	return returned, h.save()
}

// broadcaster is a settlement leg that keeps what it took and says what
// became of it (publish.Arcade).
type broadcaster interface {
	Status(ctx context.Context, txid string) (*publish.ArcadeStatus, error)
	Ping(ctx context.Context) error
}

var _ broadcaster = (*publish.Arcade)(nil)

// neverMined checks that the settled transaction txid can be forgotten, and
// gives its fee coin back to the pool when the node shows that unspent; it
// reports whether it did. It is refused while the node shows txid mined
// (prove finishes it), while the broadcaster holds it (it may still be
// sent), while the node holds it unmined (its fee coin spent by it), and
// while either cannot say, which a "not found" from an address that is no
// broadcaster's is not taken for. The node's word on the coin is asked last: a
// transaction the broadcaster let go of a moment ago is seen there.
func (h *Home) neverMined(ctx context.Context, n Node, what, txid string, fee *bwallet.Output) (returned bool, err error) {
	if n.Asset == nil {
		return false, fmt.Errorf("realtree: forgetting a %s needs the node's asset API", what)
	}
	switch _, _, err := n.Asset.Proof(ctx, txid); {
	case err == nil:
		return false, fmt.Errorf("%w: %s %s; prove it", ErrMined, what, txid)
	case !errors.Is(err, nodeapi.ErrNotMined) && !nodeapi.IsNotFound(err):
		return false, fmt.Errorf("realtree: the node could not say whether %s %s is mined, so it is kept: %w", what, txid, err)
	}
	if b, ok := n.Settler.(broadcaster); ok {
		switch st, err := b.Status(ctx, txid); {
		case errors.Is(err, publish.ErrArcadeUnknown):
			// Any server answers 404 to a path it does not have: the answer
			// counts only from one that shows it is a broadcaster.
			if err := b.Ping(ctx); err != nil {
				return false, fmt.Errorf("realtree: the broadcaster could not say whether it holds %s %s, so it is kept: no broadcaster answers at that address: %w", what, txid, err)
			}
		case err != nil:
			return false, fmt.Errorf("realtree: the broadcaster could not say whether it holds %s %s, so it is kept: %w", what, txid, err)
		case !st.Refused():
			return false, fmt.Errorf("realtree: the broadcaster holds %s %s as %q and may still send it; wait for it (chain prove)", what, txid, st.TxStatus)
		}
	}
	if fee == nil {
		return false, nil
	}
	by, err := n.Asset.Spender(ctx, fee.TxID, fee.Vout)
	switch {
	case err != nil:
		return false, fmt.Errorf("realtree: the node could not say whether the fee coin of %s %s is spent, so it is kept: %w", what, txid, err)
	case by == txid:
		return false, fmt.Errorf("realtree: the node holds %s %s unmined; wait for it (chain prove)", what, txid)
	case by != "":
		return false, nil // spent elsewhere
	}
	if _, err := h.wallet.Pool.Add(*fee); err != nil {
		return false, err
	}
	return true, nil
}

// buildRegistration is the registration transaction: the coin in, output 0
// the registration (1 sat), output 1 change; the fee loop of buildTree.
func buildRegistration(lock, change *script.Script, in mint.Input, fees mint.Fees) (*transaction.Transaction, uint64, error) {
	have := in.Tx.Outputs[in.Vout].Satoshis
	fee := fees.Floor
	for pass := 0; pass < maxFeePasses; pass++ {
		if have < 1+fee {
			return nil, 0, fmt.Errorf("realtree: the coin holds %d sat, the registration needs 1 and a fee of %d", have, fee)
		}
		tx := transaction.NewTransaction()
		tx.AddInputFromTx(in.Tx, in.Vout, in.Unlocker)
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: lock})
		if rest := have - 1 - fee; rest > 0 {
			tx.AddOutput(&transaction.TransactionOutput{Satoshis: rest, LockingScript: change})
		}
		if err := tx.Sign(); err != nil {
			return nil, 0, fmt.Errorf("realtree: sign the registration: %w", err)
		}
		need, err := fees.For(tx.Size())
		if err != nil {
			return nil, 0, err
		}
		if need <= fee {
			return tx, fee, nil
		}
		if fee, err = fees.For(tx.Size() + 2); err != nil {
			return nil, 0, err
		}
	}
	return nil, 0, errors.New("realtree: the registration's fee did not converge")
}

// finishRegistration completes a proven registration as finish does a tree:
// change into the pool, the block's header read and checked, the first
// address verified under the lab rule against it, the record kept.
func (h *Home) finishRegistration(ctx context.Context, n Node, tx *transaction.Transaction, proof *transaction.MerklePath, height uint32, p *MintParams) (*RegistrationRecord, error) {
	r := h.st.Registration
	if r == nil || r.Txid != tx.TxID().String() {
		return nil, fmt.Errorf("realtree: registration %s is not in the home", tx.TxID())
	}
	tx.MerklePath = proof
	payer := h.payer(n, height, p, nil)
	payer.Change(tx, height, proof)
	blockHash, err := n.Asset.HashAtHeight(ctx, height)
	if err != nil {
		return nil, fmt.Errorf("realtree: block at height %d: %w", height, err)
	}
	hdr, err := n.HeaderByHash(ctx, blockHash)
	if err != nil {
		return nil, err
	}
	root, err := proof.ComputeRoot(tx.TxID())
	if err != nil || *root != hdr.MerkleRoot {
		return nil, fmt.Errorf("%w: the registration's proof does not reach block %s at height %d: %v", ErrHeader, blockHash, height, err)
	}
	r.Pending, r.FeeInput = false, nil
	r.BUMP, r.Height, r.Block, r.Header = proof.Hex(), height, blockHash, hex.EncodeToString(hdr.Bytes())
	r.ZeroBits = headerwork.LeadingZeroBits(hdr.Hash())
	acc, err := bca.SignOutpoint(ctx, h.wallet, Originator, *tx.TxID(), 0)
	if err != nil {
		return nil, fmt.Errorf("realtree: the registration's acceptance: %w", err)
	}
	r.Acceptance = hex.EncodeToString(acc)
	if err := h.save(); err != nil {
		return nil, err
	}
	cert, addr, err := h.Certificate(0, 0)
	if err != nil {
		return r, err
	}
	store := headerwork.NewStore()
	store.RegisterHeader(height, hdr)
	verr := bca.Verify(ctx, addr, h.Signer().Identity, cert, bca.Lab(bca.FromStore(store), p.LabBits))
	p.note("registration %s: mined at height %d in block %s (header hash %d leading zero bits); first certified address %s", r.Txid, height, blockHash, r.ZeroBits, addr)
	if verr != nil {
		return r, fmt.Errorf("realtree: registration %s is mined and kept, but its address %s does not verify under the lab rule of %d zero bits: %w", r.Txid, addr, p.LabBits, verr)
	}
	return r, nil
}

// Certificate is the station's certificate for modifier mod at collision
// count count, with the address it certifies.
func (h *Home) Certificate(mod int, count uint8) (*bca.Cert, netip.Addr, error) {
	r := h.st.Registration
	if r == nil || !r.Proven() {
		return nil, netip.Addr{}, errors.New("realtree: the station has no proven registration")
	}
	raw, err := hex.DecodeString(r.Tx)
	if err != nil {
		return nil, netip.Addr{}, fmt.Errorf("realtree: registration: %w", err)
	}
	proof, err := transaction.NewMerklePathFromHex(r.BUMP)
	if err != nil {
		return nil, netip.Addr{}, fmt.Errorf("realtree: registration proof: %w", err)
	}
	hb, err := hex.DecodeString(r.Header)
	if err != nil || len(hb) != bca.HeaderSize {
		return nil, netip.Addr{}, fmt.Errorf("realtree: registration header: %v", err)
	}
	pfx, err := netip.ParsePrefix(r.Prefix)
	if err != nil {
		return nil, netip.Addr{}, fmt.Errorf("realtree: registration prefix: %w", err)
	}
	if r.Acceptance == "" {
		// A registration proven by a build from before the acceptance: the
		// home signs for its own outpoint now, once.
		txid := chainhash.DoubleHashH(raw)
		acc, err := bca.SignOutpoint(context.Background(), h.wallet, Originator, txid, 0)
		if err != nil {
			return nil, netip.Addr{}, fmt.Errorf("realtree: the registration's acceptance: %w", err)
		}
		r.Acceptance = hex.EncodeToString(acc)
		if err := h.save(); err != nil {
			return nil, netip.Addr{}, err
		}
	}
	acc, err := hex.DecodeString(r.Acceptance)
	if err != nil {
		return nil, netip.Addr{}, fmt.Errorf("realtree: registration acceptance: %w", err)
	}
	return NewCertificate(raw, proof, [bca.HeaderSize]byte(hb), pfx, r.Modifiers, h.Signer().Identity, acc, mod, count)
}

// NewCertificate is the certificate for modifier mod (of the hex modifiers
// mods, in order) at collision count count, of a registration in raw (a
// whole transaction) proven by proof into the block of header, for prefix
// and the identity key, carrying the registrant's acceptance of the
// registration's outpoint, with the address it certifies.
func NewCertificate(raw []byte, proof *transaction.MerklePath, header [bca.HeaderSize]byte, prefix netip.Prefix, mods []string, identity *ec.PublicKey, acceptance []byte, mod int, count uint8) (*bca.Cert, netip.Addr, error) {
	ms := make([]bca.Modifier, len(mods))
	for i, s := range mods {
		b, err := hex.DecodeString(s)
		if err != nil || len(b) != bca.ModifierSize {
			return nil, netip.Addr{}, fmt.Errorf("realtree: registration modifier %d is not %d bytes of hex", i, bca.ModifierSize)
		}
		ms[i] = bca.Modifier(b)
	}
	tree, err := bca.NewModifierTree(ms)
	if err != nil {
		return nil, netip.Addr{}, err
	}
	mp, err := tree.Proof(mod)
	if err != nil {
		return nil, netip.Addr{}, err
	}
	if !prefix.IsValid() || !prefix.Addr().Is6() || prefix.Bits() != bca.PrefixSize*8 {
		return nil, netip.Addr{}, fmt.Errorf("realtree: registration prefix %v is not an IPv6 /64", prefix)
	}
	a := prefix.Addr().As16()
	c := &bca.Cert{
		Modifier: tree.Modifier(mod), Prefix: [bca.PrefixSize]byte(a[:bca.PrefixSize]), CollisionCount: count,
		Header: header, Tx: raw, TxProof: proof, ModifierProof: mp, Acceptance: acceptance,
	}
	copy(c.PublicKey[:], identity.Compressed())
	addr, err := bca.Generate(c)
	if err != nil {
		return nil, netip.Addr{}, err
	}
	return c, addr, nil
}
