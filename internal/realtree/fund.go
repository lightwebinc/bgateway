package realtree

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	base58 "github.com/bsv-blockchain/go-sdk/compat/base58"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/walletfund"
)

// Originator is the name bgateway gives a wallet it asks to pay.
const Originator = "bgateway"

// MaxFundBlocks bounds one Fund call. Mining is a deliberate step, and a
// lab funding run needs one coinbase and the 100 blocks that mature it.
const MaxFundBlocks = 1000

// FundResult is what Fund did.
type FundResult struct {
	// TipBefore and TipAfter are the node's tip height around the mining.
	TipBefore, TipAfter uint32
	// Added is how many coinbase outputs paying the home entered the pool.
	Added int
	// Blocks are the hashes of the blocks mined.
	Blocks []string
}

// FundAddress is the address the home's coinbase is mined to (coinbase:
// only on a regtest chain you run (development and tests)): the
// testnet and regtest form (P2PKH version byte 0x6f, starting with m or n),
// which a lab node's generatetoaddress takes. A mainnet-encoded address
// (version 0x00, starting with 1) is refused, never mined to.
func (h *Home) FundAddress() (string, error) {
	sg := h.Signer()
	if sg.Mainnet {
		return "", errors.New("realtree: the home's signer is set for mainnet; a lab home mines to a testnet or regtest address")
	}
	addr, err := sg.FundAddress(false)
	if err != nil {
		return "", err
	}
	if err := checkLabAddress(addr); err != nil {
		return "", err
	}
	return addr, nil
}

// testnetP2PKH is the P2PKH version byte of testnet and regtest.
const testnetP2PKH = 0x6f

// checkLabAddress refuses anything but a testnet or regtest P2PKH address:
// 25 bytes of base58check (the checksum verified) with version byte 0x6f,
// which always renders starting with m or n.
func checkLabAddress(addr string) error {
	bad := fmt.Errorf("realtree: fund address %q is not a testnet or regtest P2PKH address (version 0x6f, starting with m or n)", addr)
	b, err := base58.Decode(addr)
	if err != nil || len(b) != 25 || b[0] != testnetP2PKH || (addr[0] != 'm' && addr[0] != 'n') {
		return bad
	}
	sum := chainhash.DoubleHashB(b[:21])
	if !bytes.Equal(sum[:4], b[21:]) {
		return bad
	}
	return nil
}

// Fund is coinbase: only on a regtest chain you run (development and
// tests). It mines blocks through the node's generatetoaddress, paying the home's
// funding key, and adds each block's coinbase outputs that pay it to the
// pool (bcommon's bwallet.FundFromCoinbase). A coinbase is spendable once
// bwallet.CoinbaseMaturity (100) blocks bury it, whoever mines them.
func (h *Home) Fund(ctx context.Context, n Node, blocks, batch int) (*FundResult, error) {
	if n.RPC == nil || n.Asset == nil {
		return nil, errors.New("realtree: fund needs the node's RPC and asset API")
	}
	if blocks < 1 || blocks > MaxFundBlocks {
		return nil, fmt.Errorf("realtree: fund %d blocks: want 1 to %d", blocks, MaxFundBlocks)
	}
	// bwallet derives the address it mines to from the signer's Mainnet
	// (false for the home); check that address before any block is mined.
	if _, err := h.FundAddress(); err != nil {
		return nil, err
	}
	tip, err := n.Asset.BestHeader(ctx)
	if err != nil {
		return nil, fmt.Errorf("realtree: node tip: %w", err)
	}
	res := &FundResult{TipBefore: tip.Height}
	res.Added, res.Blocks, err = bwallet.FundFromCoinbase(ctx, h.Signer(), h.wallet.Pool, n.RPC, n.Asset, blocks, batch)
	if tip2, terr := n.Asset.BestHeader(ctx); terr == nil {
		res.TipAfter = tip2.Height
	}
	if err != nil {
		return res, err
	}
	return res, nil
}

// PoolStatus is the home's coin at a tip height.
type PoolStatus struct {
	Outputs, Immature int
	Balance           uint64
	// Spendable is the value spendable at the tip; MaturesAt the height at
	// which the next immature coinbase becomes spendable (0 when none).
	Spendable uint64
	MaturesAt uint32
}

// Pool reports the home's coin at tip.
func (h *Home) Pool(tip uint32) PoolStatus {
	var st PoolStatus
	for _, o := range h.wallet.Pool.Outputs() {
		st.Outputs++
		st.Balance += o.Satoshis
		if o.Spendable(tip) {
			st.Spendable += o.Satoshis
			continue
		}
		st.Immature++
		if o.Coinbase {
			at := o.Height + bwallet.CoinbaseMaturity
			if st.MaturesAt == 0 || at < st.MaturesAt {
				st.MaturesAt = at
			}
		}
	}
	return st
}

// WalletFund is what FundFromWallet did.
type WalletFund struct {
	// Txid is the wallet's payment; Height the block that mined it.
	Txid   string
	Height uint32
	// Added is how many of its outputs entered the pool, Sats their value.
	Added int
	Sats  uint64
}

// RegtestBits is the target every header of a regtest chain carries.
const RegtestBits = "207fffff"

// ErrNotRegtest is a node whose tip is not a regtest header.
var ErrNotRegtest = errors.New("realtree: the node's chain is not regtest (its tip's target is not " + RegtestBits + "); a lab home takes coin only on a regtest chain you run")

// ErrWallet is a wallet a lab home does not take coin from: one that does
// not say it is on a test network, or that does not follow the node's
// chain.
var ErrWallet = errors.New("realtree: the wallet is not on the lab's chain")

// ErrHeaders is a header source that does not hold the node's chain.
var ErrHeaders = errors.New("realtree: the header source does not hold the node's chain")

// ErrPendingFund is a home with a wallet payment made and not yet taken.
var ErrPendingFund = errors.New("realtree: a wallet payment is waiting to be taken")

// settle is how long a mined payment's import is tried again while the
// header source catches up with the node.
const settle = 2 * time.Minute

// PendingFunds are the wallet payments made to the home and not yet in its
// pool, by txid.
func (h *Home) PendingFunds() []string { return slices.Clone(h.st.PendingFunds) }

// labChain checks, before any coin moves, that the node is a regtest chain
// and that wallet and header source both follow it. A locking script names
// no network, and a wallet says only "mainnet" or "testnet", so the proof
// that all three are on one chain is a block: the header one below the
// node's tip (buried, so a daemon a block behind still holds it), which the
// wallet must answer byte for byte and the header source must hold.
func (h *Home) labChain(ctx context.Context, n Node, w wallet.Interface, hc chaintracker.ChainTracker) (*nodeapi.Header, error) {
	tip, err := n.Asset.BestHeader(ctx)
	if err != nil {
		return nil, fmt.Errorf("realtree: node tip: %w", err)
	}
	if err := tip.Check(); err != nil {
		return nil, fmt.Errorf("realtree: node tip: %w", err)
	}
	if !strings.EqualFold(tip.Bits, RegtestBits) || tip.Height < 2 {
		return nil, ErrNotRegtest
	}
	at := tip.Height - 1
	hash, err := n.Asset.HashAtHeight(ctx, at)
	if err != nil {
		return nil, fmt.Errorf("realtree: node block %d: %w", at, err)
	}
	hd, err := n.Asset.Header(ctx, hash)
	if err != nil {
		return nil, fmt.Errorf("realtree: node header %d: %w", at, err)
	}
	if err := hd.Check(); err != nil || hd.Hash != tip.Prev || !strings.EqualFold(hd.Bits, RegtestBits) {
		return nil, fmt.Errorf("realtree: node header %d does not chain to its tip as a regtest header: %v", at, err)
	}
	root, err := chainhash.NewHashFromHex(hd.MerkleRoot)
	if err != nil {
		return nil, err
	}
	ok, err := hc.IsValidRootForHeight(ctx, root, at)
	if err != nil {
		return nil, fmt.Errorf("%w: block %d: %w", ErrHeaders, at, err)
	}
	if !ok {
		return nil, fmt.Errorf("%w: it holds another block at height %d, or none", ErrHeaders, at)
	}
	if w == nil {
		return tip, nil
	}
	net, err := w.GetNetwork(ctx, nil, Originator)
	if err != nil {
		return nil, fmt.Errorf("realtree: the wallet's network: %w", err)
	}
	if net == nil || net.Network != wallet.NetworkTestnet {
		return nil, fmt.Errorf("%w: it does not say it is on a test network", ErrWallet)
	}
	wh, err := w.GetHeaderForHeight(ctx, wallet.GetHeaderArgs{Height: at}, Originator)
	if err != nil {
		return nil, fmt.Errorf("%w: it has no header for block %d: %w", ErrWallet, at, err)
	}
	if wh == nil || len(wh.Header) != 80 || chainhash.DoubleHashH(wh.Header).String() != hd.Hash {
		return nil, fmt.Errorf("%w: its block %d is not the node's", ErrWallet, at)
	}
	return tip, nil
}

// FundFromWallet has a BRC-100 wallet pay sats to the home's funding key
// and takes the payment into the pool once it has mined, its proof checked
// against headers (bcommon's walletfund: Pay, then Import). It mines
// nothing and needs no node credentials: the wallet chooses its coin,
// broadcasts, and keeps its change.
//
// Before the wallet is asked to pay, the node must be a regtest chain and
// the wallet and the header source must both follow it (ErrNotRegtest,
// ErrWallet, ErrHeaders), and no earlier payment may be waiting
// (ErrPendingFund).
//
// A payment is written to the home as waiting before its block is waited
// for. One made and not in the pool when the wait ends is a
// *walletfund.PendingError naming its txid: the coin is at the home's key,
// and TakeFund takes it later. FundFromWallet does not pay again while it
// waits.
func (h *Home) FundFromWallet(ctx context.Context, n Node, w wallet.Interface, headers chaintracker.ChainTracker, sats uint64, p MintParams) (*WalletFund, error) {
	if n.Asset == nil || w == nil || headers == nil {
		return nil, errors.New("realtree: wallet funding needs the node's asset API, a wallet and a header source")
	}
	if sats == 0 {
		return nil, errors.New("realtree: wallet funding needs an amount")
	}
	if len(h.st.PendingFunds) > 0 {
		return nil, fmt.Errorf("%w: %s", ErrPendingFund, strings.Join(h.st.PendingFunds, ", "))
	}
	if _, err := h.FundAddress(); err != nil {
		return nil, err
	}
	tip, err := h.labChain(ctx, n, w, headers)
	if err != nil {
		return nil, err
	}
	lock, err := h.Signer().FundScript()
	if err != nil {
		return nil, err
	}
	pay, err := walletfund.Pay(ctx, w, Originator, lock, sats, "Fund a bgateway lab home")
	var pending *walletfund.PendingError
	if errors.As(err, &pending) && pending.Txid != "" {
		// The wallet made the payment and could not finish sending it: it
		// may still mine.
		h.st.PendingFunds = append(h.st.PendingFunds, pending.Txid)
		if serr := h.save(); serr != nil {
			return nil, errors.Join(err, serr)
		}
		return &WalletFund{Txid: pending.Txid}, err
	}
	if err != nil {
		return nil, err
	}
	res := &WalletFund{Txid: pay.Txid}
	h.st.PendingFunds = append(h.st.PendingFunds, pay.Txid)
	if err := h.save(); err != nil {
		return res, &walletfund.PendingError{Txid: pay.Txid, Err: err}
	}
	if p.Note != nil {
		p.Note("the wallet paid %d sat in %s; waiting for the block that mines it", sats, pay.Txid)
	}
	// The node shows a block before a header daemon beside it does: a
	// payment that is mined and not yet provable is asked for again.
	payer := h.payer(n, tip.Height, &p, nil)
	var im *bwallet.Import
	var until time.Time
	for {
		im, err = walletfund.Import(ctx, pay, lock, headers, payer, n.Asset)
		if err == nil || !errors.As(err, &pending) || ctx.Err() != nil {
			break
		}
		if _, _, perr := n.Asset.Proof(ctx, pay.Txid); perr != nil {
			break // not mined: the wait for its block ended
		}
		if until.IsZero() {
			until = time.Now().Add(settle)
		}
		if !time.Now().Before(until) {
			break
		}
		if p.Note != nil {
			p.Note("the payment is mined and its proof does not check yet (%v); asking again", pending.Err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
		}
	}
	if err != nil {
		return res, err
	}
	return h.take(res, im)
}

// take puts an imported payment in the pool and stops waiting for it.
func (h *Home) take(res *WalletFund, im *bwallet.Import) (*WalletFund, error) {
	res.Txid, res.Height, res.Sats = im.Txid, im.Height, im.Sats
	var err error
	if res.Added, err = h.wallet.Pool.Add(im.Outputs...); err != nil {
		return res, err
	}
	h.st.PendingFunds = slices.DeleteFunc(h.st.PendingFunds, func(id string) bool { return strings.EqualFold(id, im.Txid) })
	return res, h.save()
}

// TakeFund takes a mined payment to the home's funding key into the pool
// by its txid: one FundFromWallet made and could not take, or any other
// payment to that key on the lab's chain. The node must be a regtest chain
// the header source follows. A payment not mined yet is bwallet.ErrUnmined;
// one already in the pool adds nothing.
func (h *Home) TakeFund(ctx context.Context, n Node, headers chaintracker.ChainTracker, txid string) (*WalletFund, error) {
	if n.Asset == nil || headers == nil {
		return nil, errors.New("realtree: taking a payment needs the node's asset API and a header source")
	}
	if _, err := h.labChain(ctx, n, nil, headers); err != nil {
		return nil, err
	}
	lock, err := h.Signer().FundScript()
	if err != nil {
		return nil, err
	}
	im, err := bwallet.ImportTxid(ctx, txid, lock, n.Asset, headers)
	if err != nil {
		return nil, err
	}
	return h.take(&WalletFund{}, im)
}
