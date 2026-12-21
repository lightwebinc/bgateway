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
	"github.com/lightwebinc/bcommon/guard"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/producer"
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
		return nil, fmt.Errorf("realtree: node header %d does not chain to its tip as a regtest header (check: %v, hash %s, bits %s)", at, err, hd.Hash, hd.Bits)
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
// for. One made and not in the pool when FundFromWallet returns comes back
// as an error with its txid in the result (a *walletfund.PendingError when
// it is only a matter of time): the coin is at the home's key, and TakeFund
// takes it later. FundFromWallet does not pay again while it waits.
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
		if serr := h.wait(pending.Txid); serr != nil {
			return &WalletFund{Txid: pending.Txid}, serr
		}
		return &WalletFund{Txid: pending.Txid}, err
	}
	if err != nil {
		return nil, err
	}
	// The payment's name is its transaction's own hash: a wallet may answer
	// the transaction with no txid, or with another. When it names another,
	// that name is written down too and stays until the operator settles
	// it: which of the two was broadcast is not known here.
	said := strings.ToLower(pay.Txid)
	if len(pay.BEEF) > 0 {
		if _, _, id, perr := guard.ParseBEEF(pay.BEEF, guard.DefaultBound); perr == nil && id != nil {
			pay.Txid = id.String()
		}
	}
	pay.Txid = strings.ToLower(pay.Txid)
	res := &WalletFund{Txid: pay.Txid}
	two := said != pay.Txid && strings.Trim(said, "0") != ""
	if two {
		// One write for both: a failure names the transaction answered.
		h.st.PendingFunds = append(h.st.PendingFunds, said)
		if p.Note != nil {
			p.Note("the wallet named payment %s and answered transaction %s: both are written down as waiting", said, pay.Txid)
		}
	}
	if err := h.wait(pay.Txid); err != nil {
		return res, err
	}
	if p.Note != nil {
		p.Note("the wallet paid %d sat in %s; waiting for the block that mines it", sats, pay.Txid)
	}
	// The node shows a block before a header daemon beside it does: a
	// payment that is mined and not yet provable is asked for again, by
	// its txid. A wallet that answered no transaction is waited for here,
	// as Import waits only for a transaction it was handed.
	payer := h.payer(n, tip.Height, &p, nil)
	if len(pay.BEEF) == 0 && strings.Trim(pay.Txid, "0") != "" {
		poll := p.Poll
		if poll <= 0 {
			poll = 5 * time.Second
		}
		timeout := p.Timeout
		if timeout <= 0 {
			timeout = producer.DefaultTimeout
		}
		for until := time.Now().Add(timeout); ctx.Err() == nil && time.Now().Before(until); {
			if _, _, perr := n.Asset.Proof(ctx, pay.Txid); perr == nil {
				break
			}
			select {
			case <-ctx.Done():
			case <-time.After(poll):
			}
		}
	}
	im, err := walletfund.Import(ctx, pay, lock, headers, payer, n.Asset)
	for until := time.Now().Add(settle); err != nil && errors.As(err, &pending) && ctx.Err() == nil && time.Now().Before(until); {
		if _, _, perr := n.Asset.Proof(ctx, pay.Txid); perr != nil {
			break // not mined: the wait for its block ended
		}
		if p.Note != nil {
			p.Note("the payment is mined and is not taken yet (%v); asking again", pending.Err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
		}
		if ctx.Err() != nil {
			break
		}
		var terr error
		if im, terr = bwallet.ImportTxid(ctx, pay.Txid, lock, n.Asset, headers); terr == nil {
			err = nil
		} else if !walletfund.Behind(terr) && !walletfund.Behind(nodeapi.HeadersBehind(ctx, terr, headers)) {
			err = terr // it stands: not a matter of waiting
		}
	}
	switch {
	case err == nil:
		if two && p.Note != nil {
			p.Note("%s is in the pool; the other name, %s, still waits: take or forget it before the next payment", pay.Txid, said)
		}
		return h.take(res, im, pay.Txid)
	case errors.Is(err, bwallet.ErrPaysNothing), errors.Is(err, bwallet.ErrSpent):
		// Nothing of it can ever enter the pool: it is not waited for.
		if serr := h.unwait(pay.Txid); serr != nil {
			return res, errors.Join(err, serr)
		}
	}
	return res, err
}

// ErrNotRecorded is a wallet payment that was made and could not be
// written to the home as waiting: nothing stops a second payment but the
// operator.
var ErrNotRecorded = errors.New("realtree: the payment could not be written to the home as waiting")

// wait writes txid to the home as a payment made and not yet taken.
func (h *Home) wait(txid string) error {
	h.st.PendingFunds = append(h.st.PendingFunds, strings.ToLower(txid))
	if err := h.save(); err != nil {
		return &walletfund.PendingError{Txid: txid, Err: fmt.Errorf("%w: %w", ErrNotRecorded, err)}
	}
	return nil
}

// unwait stops waiting for the payments named.
func (h *Home) unwait(txids ...string) error {
	before := len(h.st.PendingFunds)
	h.st.PendingFunds = slices.DeleteFunc(h.st.PendingFunds, func(id string) bool {
		return slices.ContainsFunc(txids, func(t string) bool { return strings.EqualFold(id, strings.TrimSpace(t)) })
	})
	if len(h.st.PendingFunds) == before {
		return nil
	}
	return h.save()
}

// take puts an imported payment in the pool and stops waiting for it,
// under its own txid and any other name it was written down by.
func (h *Home) take(res *WalletFund, im *bwallet.Import, also ...string) (*WalletFund, error) {
	res.Txid, res.Height, res.Sats = im.Txid, im.Height, im.Sats
	var err error
	if res.Added, err = h.wallet.Pool.Add(im.Outputs...); err != nil {
		return res, err
	}
	return res, h.unwait(append(also, im.Txid)...)
}

// ErrMined is a waiting payment the node shows mined: it is taken, not
// forgotten.
var ErrMined = errors.New("realtree: the payment is mined: take it")

// ForgetFund stops waiting for a payment that will never be taken: one
// whose transaction never reached a block (dropped, or the lab's chain was
// reset since). It refuses a payment the node shows mined, which TakeFund
// takes. The coin of a forgotten payment that mines after all is still at
// the home's key, for TakeFund.
func (h *Home) ForgetFund(ctx context.Context, n Node, txid string) error {
	if n.Asset == nil {
		return errors.New("realtree: forgetting a payment needs the node's asset API")
	}
	txid = strings.ToLower(strings.TrimSpace(txid))
	if !slices.Contains(h.st.PendingFunds, txid) {
		return fmt.Errorf("realtree: no payment %s is waiting", txid)
	}
	if strings.Trim(txid, "0") != "" {
		// Only the node's own word that it has no block for it counts: a
		// node that cannot be asked proves nothing.
		switch _, _, err := n.Asset.Proof(ctx, txid); {
		case err == nil:
			return fmt.Errorf("%w: %s", ErrMined, txid)
		case !errors.Is(err, nodeapi.ErrNotMined) && !nodeapi.IsNotFound(err):
			return fmt.Errorf("realtree: the node could not say whether %s is mined, so it is kept waiting: %w", txid, err)
		}
	}
	return h.unwait(txid)
}

// TakeFund takes a mined payment to the home's funding key into the pool
// by its txid: one FundFromWallet made and could not take, or any other
// payment to that key on the lab's chain. The node must be a regtest chain
// the header source follows. A payment not mined yet is bwallet.ErrUnmined;
// one already in the pool adds nothing. One that is mined and pays the home
// nothing, or is spent, is an error and is no longer waited for. A waiting
// entry of all zeros (a wallet that named no transaction) is ended by
// ForgetFund alone.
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
	if errors.Is(err, bwallet.ErrPaysNothing) || errors.Is(err, bwallet.ErrSpent) {
		// Nothing of it can ever enter the pool: it is not waited for.
		return nil, errors.Join(err, h.unwait(txid))
	}
	if err != nil {
		return nil, err
	}
	return h.take(&WalletFund{}, im, txid)
}
