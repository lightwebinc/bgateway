package realtree

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	base58 "github.com/bsv-blockchain/go-sdk/compat/base58"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/bwallet"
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

// ErrMainnetWallet is a wallet on mainnet asked to fund a lab home.
var ErrMainnetWallet = errors.New("realtree: the wallet is on mainnet; a lab home takes coin only from a wallet on the lab's chain")

// FundFromWallet has a BRC-100 wallet pay sats to the home's funding key
// and takes the payment into the pool once it has mined, its proof checked
// against headers (bcommon's walletfund: Pay, then Import). It mines
// nothing and needs no node credentials: the wallet chooses its coin,
// broadcasts, and keeps its change.
//
// Two checks come before the wallet is asked to pay, because a locking
// script names no network and a wallet on another chain would pay its coin
// to a lab key: the node's tip must carry the regtest target
// (ErrNotRegtest), and the wallet must not say it is on mainnet
// (ErrMainnetWallet). A payment made and not in the pool when the wait
// ends is a *walletfund.PendingError naming its txid: the coin is at the
// home's key, and FundFromWallet is not asked again for it.
func (h *Home) FundFromWallet(ctx context.Context, n Node, w wallet.Interface, headers chaintracker.ChainTracker, sats uint64, p MintParams) (*WalletFund, error) {
	if n.Asset == nil || w == nil || headers == nil {
		return nil, errors.New("realtree: wallet funding needs the node's asset API, a wallet and a header source")
	}
	if sats == 0 {
		return nil, errors.New("realtree: wallet funding needs an amount")
	}
	if _, err := h.FundAddress(); err != nil {
		return nil, err
	}
	tip, err := n.Asset.BestHeader(ctx)
	if err != nil {
		return nil, fmt.Errorf("realtree: node tip: %w", err)
	}
	if !strings.EqualFold(tip.Bits, RegtestBits) {
		return nil, ErrNotRegtest
	}
	net, err := w.GetNetwork(ctx, nil, Originator)
	if err != nil {
		return nil, fmt.Errorf("realtree: the wallet's network: %w", err)
	}
	if net == nil || net.Network != wallet.NetworkTestnet {
		return nil, ErrMainnetWallet
	}
	lock, err := h.Signer().FundScript()
	if err != nil {
		return nil, err
	}
	pay, err := walletfund.Pay(ctx, w, Originator, lock, sats, "Fund a bgateway lab home")
	if err != nil {
		return nil, err
	}
	res := &WalletFund{Txid: pay.Txid}
	if p.Note != nil {
		p.Note("the wallet paid %d sat in %s; waiting for the block that mines it", sats, pay.Txid)
	}
	im, err := walletfund.Import(ctx, pay, lock, headers, h.payer(n, tip.Height, &p, nil), n.Asset)
	if err != nil {
		return res, err
	}
	res.Txid, res.Height, res.Sats = im.Txid, im.Height, im.Sats
	res.Added, err = h.wallet.Pool.Add(im.Outputs...)
	return res, err
}
