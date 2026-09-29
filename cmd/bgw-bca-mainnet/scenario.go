package main

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"

	"github.com/bsv-blockchain/go-sdk/block"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bgateway/internal/bca"
	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/lab"
)

// prefix is the certified /64, a documentation prefix (2001:db8::/32).
var prefix = [bca.PrefixSize]byte{0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0x01}

// modifierCount is the number of committed modifiers.
const modifierCount = 8

// scenario is one publisher on a lab chain: its identity, committed
// modifiers, and a registering funding tree whose funding parent is already
// mined (regtest bits, a few ground zero bits). Every part is a function of
// the seed, depth and output count.
type scenario struct {
	seed  uint64
	chain *lab.Chain
	id    *ec.PrivateKey
	mods  *bca.ModifierTree
	tree  *transaction.Transaction
}

// rngReader reads a lab.Rand stream as bytes.
type rngReader struct{ rng *rand.Rand }

func (r rngReader) Read(p []byte) (int, error) {
	for i := 0; i < len(p); i += 8 {
		var w [8]byte
		binary.LittleEndian.PutUint64(w[:], r.rng.Uint64())
		copy(p[i:], w[:])
	}
	return len(p), nil
}

// newScenario builds the chain, funds the publisher and builds (does not
// mine) its registering tree.
func newScenario(seed uint64, depth, outputs int) (*scenario, error) {
	c := lab.NewChain(seed, depth)
	label := fmt.Sprintf("bgw-bca-mainnet seed %d", seed)
	id := lab.Key(label)
	signer, err := carrier.NewFlowSigner(id)
	if err != nil {
		return nil, err
	}
	mods, err := bca.GenerateModifiers(rngReader{lab.Rand(seed ^ 0xbca)}, modifierCount)
	if err != nil {
		return nil, err
	}
	src, unlock, err := c.Fund(lab.Key(label+" funder"), 1_000_000)
	if err != nil {
		return nil, err
	}
	reg := mods.Registration(id.PubKey(), prefix)
	tree, err := carrier.BuildTree(context.Background(), signer,
		carrier.TreeParams{Outputs: outputs, Satoshis: 1, Registration: reg},
		carrier.Funding{Source: src, Vout: 0, Unlocker: unlock})
	if err != nil {
		return nil, err
	}
	return &scenario{seed: seed, chain: c, id: id, mods: mods, tree: tree}, nil
}

// mine mines the tree into the next block with finish setting the header's
// work, and returns the header.
func (s *scenario) mine(finish func(h *block.Header) error) (*block.Header, error) {
	h, _, err := s.chain.MineWith(s.tree, finish)
	return h, err
}

// cert is the first modifier's Cert for the mined tree under header.
func (s *scenario) cert(header []byte) (*bca.Cert, error) {
	mp, err := s.mods.Proof(0)
	if err != nil {
		return nil, err
	}
	return &bca.Cert{
		Modifier:      s.mods.Modifier(0),
		PublicKey:     s.id.PubKey().Compressed(),
		Tx:            s.tree.Bytes(),
		Header:        header,
		Prefix:        prefix,
		TxProof:       s.tree.MerklePath,
		ModifierProof: mp,
	}, nil
}

// labHeader is the header a lab chain would have mined over the same block:
// regtest bits, ground to bits leading zero bits.
func labHeader(h *block.Header, bits int) (*block.Header, error) {
	l := lab.NewHeader(h.PrevHash, h.MerkleRoot, h.Timestamp)
	if _, err := lab.Grind(l, bits); err != nil {
		return nil, err
	}
	return l, nil
}

// fixture is one grind's result, recorded so the tests check the mainnet
// rule on every run without grinding. Everything but the header's timestamp
// and nonce follows from the seed; those two are the grind's (deterministic)
// answer.
type fixture struct {
	Seed       uint64 `json:"seed"`
	Depth      int    `json:"depth"`
	Outputs    int    `json:"outputs"`
	Height     uint32 `json:"height"`
	Bits       string `json:"bits"`
	Tree       string `json:"tree"`
	Txid       string `json:"txid"`
	BUMP       string `json:"bump"`
	BlockRoot  string `json:"block_root"`
	Header     string `json:"header"`
	HeaderHash string `json:"header_hash"`
	ZeroBits   int    `json:"leading_zero_bits"`
	Index      uint64 `json:"grind_index"`
	Address    string `json:"address"`
}

func newFixture(s *scenario, depth, outputs int, h *block.Header, index uint64, addr string) fixture {
	return fixture{
		Seed:       s.seed,
		Depth:      depth,
		Outputs:    outputs,
		Height:     s.tree.MerklePath.BlockHeight,
		Bits:       fmt.Sprintf("%08x", h.Bits),
		Tree:       hex.EncodeToString(s.tree.Bytes()),
		Txid:       s.tree.TxID().String(),
		BUMP:       hex.EncodeToString(s.tree.MerklePath.Bytes()),
		BlockRoot:  h.MerkleRoot.String(),
		Header:     hex.EncodeToString(h.Bytes()),
		HeaderHash: h.Hash().String(),
		ZeroBits:   lab.LeadingZeroBits(h.Hash()),
		Index:      index,
		Address:    addr,
	}
}

func readFixture(path string) (fixture, error) {
	var f fixture
	b, err := os.ReadFile(path)
	if err != nil {
		return f, err
	}
	if err := json.Unmarshal(b, &f); err != nil {
		return f, fmt.Errorf("%s: %w", path, err)
	}
	return f, nil
}

// header decodes the recorded header.
func (f fixture) header() (*block.Header, error) {
	b, err := hex.DecodeString(f.Header)
	if err != nil {
		return nil, err
	}
	return block.NewHeaderFromBytes(b)
}

// finishFromFixture sets the recorded header's work fields on the header
// MineWith built, refusing if the recorded header is over another block.
func finishFromFixture(f fixture) func(h *block.Header) error {
	return func(h *block.Header) error {
		rec, err := f.header()
		if err != nil {
			return err
		}
		if rec.MerkleRoot != h.MerkleRoot || rec.PrevHash != h.PrevHash {
			return fmt.Errorf("recorded header is over block root %s, the seed builds %s", rec.MerkleRoot, h.MerkleRoot)
		}
		*h = *rec
		return nil
	}
}
