package bca

import (
	"crypto/sha256"
	"fmt"
	"net/netip"
	"sync"

	"github.com/bsv-blockchain/go-sdk/block"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"
)

// Publisher is the address holder's side: its committed modifiers, the mined
// registering transaction, and which modifier and collision count are in
// use. It is safe for concurrent use.
type Publisher struct {
	key    []byte
	tree   *ModifierTree
	tx     []byte
	header []byte
	proof  *transaction.MerklePath
	prefix [PrefixSize]byte

	mu    sync.Mutex
	index int
	cc    uint8
}

// NewPublisher holds identity's BCA state for the mined registering
// transaction tx (tx.MerklePath set), mined in the block with header, under
// prefix. It checks that tx registers identity, tree's root and prefix.
func NewPublisher(identity *ec.PublicKey, tree *ModifierTree, tx *transaction.Transaction, header *block.Header, prefix [PrefixSize]byte) (*Publisher, error) {
	if identity == nil || tree == nil || tx == nil || header == nil {
		return nil, fmt.Errorf("%w: nil argument", ErrParams)
	}
	if tx.MerklePath == nil {
		return nil, fmt.Errorf("%w: registering transaction carries no Merkle proof", ErrTxProof)
	}
	raw := tx.Bytes()
	reg, _, err := findRegistration(raw)
	if err != nil {
		return nil, err
	}
	key := identity.Compressed()
	if sha256.Sum256(key) != reg.IdentityHash {
		return nil, fmt.Errorf("%w: transaction registers another key", ErrKey)
	}
	if reg.ModifierRoot != tree.Root() {
		return nil, fmt.Errorf("%w: transaction registers another modifier root", ErrModifierProof)
	}
	if reg.SubnetPrefix != prefix {
		return nil, fmt.Errorf("%w: transaction registers another prefix", ErrPrefix)
	}
	return &Publisher{key: key, tree: tree, tx: raw, header: header.Bytes(), proof: tx.MerklePath, prefix: prefix}, nil
}

func (p *Publisher) certLocked() (*Cert, error) {
	mp, err := p.tree.Proof(p.index)
	if err != nil {
		return nil, err
	}
	return &Cert{
		Modifier:       p.tree.Modifier(p.index),
		PublicKey:      p.key,
		Tx:             p.tx,
		Header:         p.header,
		Prefix:         p.prefix,
		CollisionCount: p.cc,
		TxProof:        p.proof,
		ModifierProof:  mp,
	}, nil
}

func (p *Publisher) currentLocked() (*Cert, netip.Addr, error) {
	c, err := p.certLocked()
	if err != nil {
		return nil, netip.Addr{}, err
	}
	a, err := Generate(c)
	if err != nil {
		return nil, netip.Addr{}, err
	}
	return c, a, nil
}

// Current returns the address in use and the Cert that certifies it (for the
// flow descriptor). The Cert shares its byte slices with the Publisher; do
// not modify them.
func (p *Publisher) Current() (*Cert, netip.Addr, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.currentLocked()
}

// Index is the position of the modifier in use.
func (p *Publisher) Index() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.index
}

// NextAddress rotates to the next committed modifier (collision count back
// to 0) and returns the new address. When every modifier has been used it
// refuses with ErrExhausted and stays on the last one: rotating further needs
// a new registering transaction.
func (p *Publisher) NextAddress() (*Cert, netip.Addr, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.index+1 >= p.tree.Len() {
		return nil, netip.Addr{}, fmt.Errorf("%w: %d modifiers", ErrExhausted, p.tree.Len())
	}
	p.index++
	p.cc = 0
	return p.currentLocked()
}

// Collision records that duplicate address detection found the current
// address in use and moves to the next collision count. After the third
// collision it refuses with ErrCollisionCount (RFC 3972 section 4,
// generation step 7); the caller may then rotate with NextAddress.
func (p *Publisher) Collision() (*Cert, netip.Addr, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cc >= MaxCollisionCount {
		return nil, netip.Addr{}, fmt.Errorf("%w: collision count %d exhausted", ErrCollisionCount, p.cc)
	}
	p.cc++
	return p.currentLocked()
}
