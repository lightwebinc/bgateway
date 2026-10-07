package realtree

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	base58 "github.com/bsv-blockchain/go-sdk/compat/base58"
	"github.com/lightwebinc/bcommon/bwallet"
)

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
