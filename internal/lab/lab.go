// Package lab is a synthetic chain for tests and benchmarks: a header store
// that go-sdk's SPV accepts as a chain tracker, Merkle proofs for a txid placed
// at a random index in a block of 2^depth leaves, 80-byte headers ground to a
// small proof of work, deterministic keys, and coinbase-like parents to fund
// from. Nothing here touches a network.
package lab

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"

	"github.com/bsv-blockchain/go-sdk/block"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	"github.com/bsv-blockchain/go-sdk/transaction/template/p2pkh"
	"github.com/decred/dcrd/dcrec/secp256k1/v4"
)

// MaxDepth bounds a synthetic block's tree height (2^32 leaves).
const MaxDepth = 32

// HeaderStore maps heights to Merkle roots (and, when registered, headers). It
// implements go-sdk's chaintracker.ChainTracker. It is safe for concurrent use.
type HeaderStore struct {
	mu      sync.RWMutex
	roots   map[uint32]chainhash.Hash
	headers map[uint32]*block.Header
	tip     uint32
}

var _ chaintracker.ChainTracker = (*HeaderStore)(nil)

// NewHeaderStore returns an empty store.
func NewHeaderStore() *HeaderStore {
	return &HeaderStore{roots: map[uint32]chainhash.Hash{}, headers: map[uint32]*block.Header{}}
}

// Register records root as the Merkle root at height.
func (s *HeaderStore) Register(height uint32, root chainhash.Hash) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.roots[height] = root
	if height > s.tip {
		s.tip = height
	}
}

// RegisterHeader records h at height, and its Merkle root with it.
func (s *HeaderStore) RegisterHeader(height uint32, h *block.Header) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := *h
	s.headers[height] = &c
	s.roots[height] = h.MerkleRoot
	if height > s.tip {
		s.tip = height
	}
}

// Header returns a copy of the header at height, if one was registered.
func (s *HeaderStore) Header(height uint32) (*block.Header, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	h, ok := s.headers[height]
	if !ok {
		return nil, false
	}
	c := *h
	return &c, true
}

// IsValidRootForHeight reports whether root is the registered root at height.
func (s *HeaderStore) IsValidRootForHeight(_ context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	if root == nil {
		return false, nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, ok := s.roots[height]
	return ok && r == *root, nil
}

// CurrentHeight returns the highest registered height.
func (s *HeaderStore) CurrentHeight(context.Context) (uint32, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.tip, nil
}

// MerkleProof places txid at a random index of a synthetic block of 2^depth
// leaves and returns a BUMP for it at height, with the root it proves. Only
// the depth sibling hashes on the path are generated (random), so depth 24 or
// 32 costs the same as depth 1 apart from the hashing along the path.
func MerkleProof(txid chainhash.Hash, depth int, height uint32, rng *rand.Rand) (*transaction.MerklePath, chainhash.Hash, error) {
	if depth < 1 || depth > MaxDepth {
		return nil, chainhash.Hash{}, fmt.Errorf("lab: depth %d outside [1, %d]", depth, MaxDepth)
	}
	if rng == nil {
		return nil, chainhash.Hash{}, errors.New("lab: nil rng")
	}
	index := rng.Uint64() & (uint64(1)<<depth - 1)
	isTxid := true
	leaf := txid
	path := make([][]*transaction.PathElement, depth)
	working := &leaf
	for h := 0; h < depth; h++ {
		var sib chainhash.Hash
		fillRandom(rng, sib[:])
		offset := (index >> h) ^ 1
		sibling := &transaction.PathElement{Offset: offset, Hash: &sib}
		if h == 0 {
			path[0] = []*transaction.PathElement{{Offset: index, Hash: &leaf, Txid: &isTxid}, sibling}
			if offset < index {
				path[0][0], path[0][1] = path[0][1], path[0][0]
			}
		} else {
			path[h] = []*transaction.PathElement{sibling}
		}
		if offset&1 == 1 {
			working = transaction.MerkleTreeParent(working, &sib)
		} else {
			working = transaction.MerkleTreeParent(&sib, working)
		}
	}
	return transaction.NewMerklePath(height, path), *working, nil
}

func fillRandom(rng *rand.Rand, b []byte) {
	for i := 0; i < len(b); i += 8 {
		var w [8]byte
		binary.LittleEndian.PutUint64(w[:], rng.Uint64())
		copy(b[i:], w[:])
	}
}

// Place places txid in a synthetic block at height, registers the root, and
// returns the BUMP.
func (s *HeaderStore) Place(txid chainhash.Hash, depth int, height uint32, rng *rand.Rand) (*transaction.MerklePath, error) {
	mp, root, err := MerkleProof(txid, depth, height, rng)
	if err != nil {
		return nil, err
	}
	s.Register(height, root)
	return mp, nil
}

// Header versions and bits for synthetic headers (regtest's minimum
// difficulty bits; the lab does not check them).
const (
	HeaderVersion = 0x20000000
	HeaderBits    = 0x207fffff
)

// NewHeader builds an 80-byte header whose Merkle root field is root.
func NewHeader(prev, root chainhash.Hash, timestamp uint32) *block.Header {
	return &block.Header{
		Version:    HeaderVersion,
		PrevHash:   prev,
		MerkleRoot: root,
		Timestamp:  timestamp,
		Bits:       HeaderBits,
	}
}

// LeadingZeroBits counts the leading zero bits of a block hash read as the
// proof-of-work number, that is in display order (the last byte of the
// internal order first), as a difficulty target compares it.
func LeadingZeroBits(h chainhash.Hash) int {
	n := 0
	for i := len(h) - 1; i >= 0; i-- {
		b := h[i]
		if b == 0 {
			n += 8
			continue
		}
		for mask := byte(0x80); mask != 0 && b&mask == 0; mask >>= 1 {
			n++
		}
		return n
	}
	return n
}

// MaxGrindBits bounds Grind so a test cannot ask for a search that never ends
// in practice.
const MaxGrindBits = 40

// Grind increments h's nonce (and, when the nonce wraps, its timestamp) until
// the double SHA-256 of the header has at least minBits leading zero bits. It
// returns the number of hashes tried.
func Grind(h *block.Header, minBits int) (uint64, error) {
	if minBits < 0 || minBits > MaxGrindBits {
		return 0, fmt.Errorf("lab: grind bits %d outside [0, %d]", minBits, MaxGrindBits)
	}
	buf := h.Bytes()
	var tries uint64
	for {
		binary.LittleEndian.PutUint32(buf[76:], h.Nonce)
		binary.LittleEndian.PutUint32(buf[68:], h.Timestamp)
		first := sha256.Sum256(buf)
		hash := chainhash.Hash(sha256.Sum256(first[:]))
		tries++
		if LeadingZeroBits(hash) >= minBits {
			return tries, nil
		}
		h.Nonce++
		if h.Nonce == 0 {
			h.Timestamp++
		}
	}
}

// Chain is a synthetic chain: each Mine call puts one transaction in a new
// block of 2^Depth leaves, grinds its header to GrindBits, registers the
// header and attaches the BUMP to the transaction.
type Chain struct {
	Store     *HeaderStore
	Depth     int
	GrindBits int

	mu     sync.Mutex
	rng    *rand.Rand
	height uint32
	prev   chainhash.Hash
	time   uint32
}

// DefaultDepth is a mainnet-like block of 2^20 transactions.
const DefaultDepth = 20

// NewChain starts a chain at height 1000 with a deterministic random source.
func NewChain(seed uint64, depth int) *Chain {
	return &Chain{
		Store:     NewHeaderStore(),
		Depth:     depth,
		GrindBits: 8,
		rng:       Rand(seed),
		height:    1000,
		time:      1_790_000_000,
	}
}

// Mine places tx in the next block, sets tx.MerklePath, and returns the
// block's header and height.
func (c *Chain) Mine(tx *transaction.Transaction) (*block.Header, uint32, error) {
	return c.MineWith(tx, func(h *block.Header) error {
		_, err := Grind(h, c.GrindBits)
		return err
	})
}

// MineWith is Mine with the header's work left to finish: it places tx in
// the next block, builds the header over the block's Merkle root (regtest
// bits, zero nonce), and calls finish, which may set any field but the
// Merkle root (a grinder sets the bits, nonce and timestamp; a test may set
// a header recorded earlier). It then registers the header and sets
// tx.MerklePath. finish must not call c's methods.
func (c *Chain) MineWith(tx *transaction.Transaction, finish func(h *block.Header) error) (*block.Header, uint32, error) {
	if tx == nil || finish == nil {
		return nil, 0, errors.New("lab: nil transaction or finish")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	height := c.height + 1
	mp, root, err := MerkleProof(*tx.TxID(), c.Depth, height, c.rng)
	if err != nil {
		return nil, 0, err
	}
	h := NewHeader(c.prev, root, c.time+600)
	if err := finish(h); err != nil {
		return nil, 0, err
	}
	if h.MerkleRoot != root {
		return nil, 0, errors.New("lab: finish changed the header's Merkle root")
	}
	c.Store.RegisterHeader(height, h)
	c.height, c.prev, c.time = height, h.Hash(), h.Timestamp
	tx.MerklePath = mp
	return h, height, nil
}

// Rand returns a deterministic random source for seed.
func Rand(seed uint64) *rand.Rand {
	return rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
}

// Key returns a deterministic private key for label: SHA-256 of the label and
// a counter, taking the first digest that is a valid nonzero scalar.
func Key(label string) *ec.PrivateKey {
	for ctr := uint32(0); ; ctr++ {
		h := sha256.New()
		h.Write([]byte(label))
		var c [4]byte
		binary.BigEndian.PutUint32(c[:], ctr)
		h.Write(c[:])
		d := h.Sum(nil)
		var s secp256k1.ModNScalar
		if overflow := s.SetByteSlice(d); overflow || s.IsZero() {
			continue
		}
		priv, _ := ec.PrivateKeyFromBytes(d)
		return priv
	}
}

// P2PKH returns the pay-to-public-key-hash lock for key.
func P2PKH(key *ec.PublicKey) (*script.Script, error) {
	addr, err := script.NewAddressFromPublicKey(key, true)
	if err != nil {
		return nil, err
	}
	return p2pkh.Lock(addr)
}

// Coinbase builds a coinbase-like transaction at height paying sats to lock:
// one input spending the null outpoint (index 0xffffffff) with the height in
// its script, as BIP-34 places it.
func Coinbase(lock *script.Script, sats uint64, height uint32) *transaction.Transaction {
	unlock := &script.Script{}
	var hb [4]byte
	binary.LittleEndian.PutUint32(hb[:], height)
	_ = unlock.AppendPushData(hb[:])
	_ = unlock.AppendPushData([]byte("bgateway lab"))
	tx := transaction.NewTransaction()
	tx.AddInput(&transaction.TransactionInput{
		SourceTXID:       &chainhash.Hash{},
		SourceTxOutIndex: 0xffffffff,
		UnlockingScript:  unlock,
		SequenceNumber:   transaction.DefaultSequenceNumber,
	})
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: sats, LockingScript: lock})
	return tx
}

// Fund mints a coinbase-like transaction paying sats to key's P2PKH, mines it
// on c (so it carries a BUMP), and returns it with an unlocker for output 0.
func (c *Chain) Fund(key *ec.PrivateKey, sats uint64) (*transaction.Transaction, transaction.UnlockingScriptTemplate, error) {
	lock, err := P2PKH(key.PubKey())
	if err != nil {
		return nil, nil, err
	}
	c.mu.Lock()
	next := c.height + 1
	c.mu.Unlock()
	tx := Coinbase(lock, sats, next)
	if _, _, err := c.Mine(tx); err != nil {
		return nil, nil, err
	}
	unlocker, err := p2pkh.Unlock(key, nil)
	if err != nil {
		return nil, nil, err
	}
	return tx, unlocker, nil
}
