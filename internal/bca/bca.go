package bca

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math/bits"
	"net/netip"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
)

// PrefixSize is the subnet prefix's length: a /64.
const PrefixSize = 8

// PublicKeySize is a compressed secp256k1 key's length.
const PublicKeySize = 33

// MaxCollisionCount is the largest collision count. RFC 3972 section 4
// (generation step 7) and section 5 (verification step 1):
// after a third collision, stop and report, since it more likely signals an
// attack or a configuration error than chance.
const MaxCollisionCount = 2

// MaxTxProofHeight is log2(Mmax) with Mmax = 2^28, the most transactions a
// block may hold for this check: the longest transaction Merkle proof.
const MaxTxProofHeight = 28

// maxTxProofElements bounds the element count of a transaction Merkle proof
// (a single-transaction BUMP carries two leaves at level 0 and one per level
// above; this leaves room for compound proofs without letting one be large).
const maxTxProofElements = 1024

// Bits of the interface identifier's first byte (RFC 4291 / RFC 3972
// numbering, bit 0 the most significant): sec in bits 0 to 2, u in bit 6, g
// in bit 7. hashBits are the Hash1 bits that survive into the identifier.
const (
	secShift = 5
	uBit     = 0x02
	gBit     = 0x01
	hashBits = 0x1c
)

// Errors. Verify wraps exactly one of them; errors.Is names the refusal.
var (
	ErrCollisionCount = errors.New("bca: collision count outside 0 to 2")
	ErrPrefix         = errors.New("bca: prefix mismatch")
	ErrKey            = errors.New("bca: public key does not match the registration")
	ErrRegistration   = errors.New("bca: registration output missing or ambiguous")
	ErrMalformed      = errors.New("bca: malformed registering transaction")
	ErrHeader         = errors.New("bca: bad block header")
	ErrTxProof        = errors.New("bca: transaction Merkle proof does not reach the header")
	ErrChain          = errors.New("bca: header is not the chain's header at the proof's height")
	ErrModifierProof  = errors.New("bca: modifier proof does not reach the committed root")
	ErrWork           = errors.New("bca: header hash has too few leading zero bits")
	ErrMismatch       = errors.New("bca: interface identifier does not match Hash1")
	ErrParams         = errors.New("bca: invalid parameters")
	ErrExhausted      = errors.New("bca: every committed modifier has been used")
)

// Cert is a publisher's BCA parameters for one address, as its flow
// descriptor carries them.
type Cert struct {
	// Modifier is the committed modifier in use.
	Modifier Modifier
	// PublicKey is the publisher's compressed identity key (33 bytes).
	PublicKey []byte
	// Tx is the raw registering transaction (the funding tree).
	Tx []byte
	// Header is the 80-byte header of the block that mined Tx.
	Header []byte
	// Prefix is the subnet prefix, the address's /64.
	Prefix [PrefixSize]byte
	// CollisionCount is 0, 1 or 2.
	CollisionCount uint8
	// TxProof is Tx's Merkle proof (BUMP) in the block.
	TxProof *transaction.MerklePath
	// ModifierProof is Modifier's proof in the committed modifier tree.
	ModifierProof ModifierProof
}

// Hash1 is the leftmost 64 bits of SHA-256(modifier || header || prefix ||
// collision count || transaction).
func Hash1(c *Cert) [8]byte {
	d := hash1Digest(c)
	return [8]byte(d[:8])
}

// hash1Digest is the whole SHA-256 whose leftmost 64 bits are Hash1. It
// commits to every Cert field the address depends on, so CertChecker keys its
// verified-cert cache by it.
func hash1Digest(c *Cert) [32]byte {
	h := sha256.New()
	h.Write(c.Modifier[:])
	h.Write(c.Header)
	h.Write(c.Prefix[:])
	h.Write([]byte{c.CollisionCount})
	h.Write(c.Tx)
	var sum [32]byte
	h.Sum(sum[:0])
	return sum
}

// InterfaceID writes sec into Hash1's three leftmost bits and clears u and g.
func InterfaceID(hash1 [8]byte, sec uint8) [8]byte {
	iid := hash1
	iid[0] = sec<<secShift | iid[0]&hashBits
	return iid
}

// Address is prefix || iid.
func Address(prefix [PrefixSize]byte, iid [8]byte) netip.Addr {
	var a [16]byte
	copy(a[:8], prefix[:])
	copy(a[8:], iid[:])
	return netip.AddrFrom16(a)
}

// AddressSec reads sec from an address's interface identifier.
func AddressSec(a netip.Addr) uint8 { return a.As16()[8] >> secShift }

// Generate derives c's address: sec from the header's nBits, Hash1, the
// interface identifier, prefix || IID. It does not verify c's proofs.
func Generate(c *Cert) (netip.Addr, error) {
	if c == nil {
		return netip.Addr{}, fmt.Errorf("%w: nil cert", ErrParams)
	}
	if c.CollisionCount > MaxCollisionCount {
		return netip.Addr{}, fmt.Errorf("%w: %d", ErrCollisionCount, c.CollisionCount)
	}
	if len(c.Header) != HeaderSize {
		return netip.Addr{}, fmt.Errorf("%w: %d bytes", ErrHeader, len(c.Header))
	}
	if len(c.Tx) > MaxTxBytes {
		return netip.Addr{}, fmt.Errorf("%w: transaction of %d bytes", ErrMalformed, len(c.Tx))
	}
	nBits := uint32(c.Header[72]) | uint32(c.Header[73])<<8 | uint32(c.Header[74])<<16 | uint32(c.Header[75])<<24
	sec, err := Sec(nBits)
	if err != nil {
		return netip.Addr{}, err
	}
	return Address(c.Prefix, InterfaceID(Hash1(c), sec)), nil
}

// NextCollision returns a copy of c with the collision count taken to the
// next value, for use when duplicate address detection reports the address
// in use. After the third collision it refuses (ErrCollisionCount).
func NextCollision(c *Cert) (*Cert, error) {
	if c == nil {
		return nil, fmt.Errorf("%w: nil cert", ErrParams)
	}
	if c.CollisionCount >= MaxCollisionCount {
		return nil, fmt.Errorf("%w: collision count %d exhausted", ErrCollisionCount, c.CollisionCount)
	}
	n := *c
	n.CollisionCount++
	return &n, nil
}

// checkTxProof bounds a transaction Merkle proof before handing it to
// go-sdk's ComputeRoot, then compares the root with the header's.
func checkTxProof(mp *transaction.MerklePath, txid chainhash.Hash, header []byte) (err error) {
	if mp == nil || len(mp.Path) == 0 {
		return fmt.Errorf("%w: no proof", ErrTxProof)
	}
	if len(mp.Path) > MaxTxProofHeight {
		return fmt.Errorf("%w: height %d exceeds %d", ErrTxProof, len(mp.Path), MaxTxProofHeight)
	}
	n := 0
	for level, elems := range mp.Path {
		n += len(elems)
		if n > maxTxProofElements {
			return fmt.Errorf("%w: more than %d elements", ErrTxProof, maxTxProofElements)
		}
		for _, e := range elems {
			if e == nil || (e.Hash == nil && (e.Duplicate == nil || !*e.Duplicate)) {
				return fmt.Errorf("%w: empty element at level %d", ErrTxProof, level)
			}
			// ComputeRoot sizes the climb from level 0's largest offset;
			// bounding every offset keeps it within MaxTxProofHeight.
			if bits.Len64(e.Offset) > MaxTxProofHeight-level {
				return fmt.Errorf("%w: offset %d at level %d out of range", ErrTxProof, e.Offset, level)
			}
		}
	}
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%w: %v", ErrTxProof, r)
		}
	}()
	root, cerr := mp.ComputeRoot(&txid)
	if cerr != nil {
		return fmt.Errorf("%w: %v", ErrTxProof, cerr)
	}
	if !bytes.Equal(root[:], header[36:68]) {
		return fmt.Errorf("%w: computed root differs from the header's", ErrTxProof)
	}
	return nil
}

// Verify checks that addr is certified by c under p. The checks run in the
// paper's order, with the registered prefix beside the key check and the
// optional chain check beside the transaction proof:
//
//  1. collision count in 0 to 2;
//  2. c.Prefix is addr's /64, and addr is IPv6;
//  3. SHA-256(public key) equals the hash in Tx's one registration output,
//     and that output registers c.Prefix;
//  4. the header is 80 bytes;
//  5. TxProof takes Tx's txid to the header's Merkle root, height at most
//     log2(Mmax) = 28 (then p.Chain, when set, holds this exact header at
//     the proof's height);
//  6. ModifierProof takes Modifier to the registered modifier root, height at
//     most log2(Nmax) = 5;
//  7. the header's work per p, with sec read from addr;
//  8. Hash1 recomputed equals addr's IID ignoring the sec, u and g bits.
func Verify(ctx context.Context, addr netip.Addr, c *Cert, p Params) error {
	if c == nil {
		return fmt.Errorf("%w: nil cert", ErrParams)
	}
	// 1.
	if c.CollisionCount > MaxCollisionCount {
		return fmt.Errorf("%w: %d", ErrCollisionCount, c.CollisionCount)
	}
	// 2.
	if err := checkAddrPrefix(addr, c.Prefix); err != nil {
		return err
	}
	// 3 to 6.
	if err := verifyCert(ctx, c, p); err != nil {
		return err
	}
	// 7.
	if err := CheckWork(c.Header, AddressSec(addr), p); err != nil {
		return err
	}
	// 8.
	if !iidMatches(addr.As16(), Hash1(c)) {
		return fmt.Errorf("%w: %v", ErrMismatch, addr)
	}
	return nil
}

// checkAddrPrefix is Verify's step 2.
func checkAddrPrefix(addr netip.Addr, prefix [PrefixSize]byte) error {
	if !addr.Is6() || addr.Is4In6() {
		return fmt.Errorf("%w: %v is not an IPv6 address", ErrPrefix, addr)
	}
	a := addr.As16()
	if [PrefixSize]byte(a[:8]) != prefix {
		return fmt.Errorf("%w: address %v is not under the certified prefix", ErrPrefix, addr)
	}
	return nil
}

// iidMatches is Verify's step 8: a's IID equals hash1 ignoring sec, u and g.
func iidMatches(a [16]byte, hash1 [8]byte) bool {
	return a[8]&hashBits == hash1[0]&hashBits && [7]byte(a[9:16]) == [7]byte(hash1[1:8])
}

// verifyCert is Verify's steps 3 to 6: everything that depends on c alone and
// not on the address. Its outcome is a function of (public key, modifier,
// header, prefix, collision count, transaction), the proofs only witnessing
// it, which is what lets CertChecker cache it by the public key and Hash1's
// full digest.
func verifyCert(ctx context.Context, c *Cert, p Params) error {
	// 3.
	if len(c.PublicKey) != PublicKeySize || (c.PublicKey[0] != 0x02 && c.PublicKey[0] != 0x03) {
		return fmt.Errorf("%w: not a %d-byte compressed key", ErrKey, PublicKeySize)
	}
	reg, _, err := findRegistration(c.Tx)
	if err != nil {
		return err
	}
	if sha256.Sum256(c.PublicKey) != reg.IdentityHash {
		return fmt.Errorf("%w: identity hash differs", ErrKey)
	}
	if reg.SubnetPrefix != c.Prefix {
		return fmt.Errorf("%w: registration names a different prefix", ErrPrefix)
	}
	// 4.
	if len(c.Header) != HeaderSize {
		return fmt.Errorf("%w: %d bytes", ErrHeader, len(c.Header))
	}
	// 5.
	txid := chainhash.DoubleHashH(c.Tx)
	if err := checkTxProof(c.TxProof, txid, c.Header); err != nil {
		return err
	}
	if p.Chain != nil {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("%w: %v", ErrChain, err)
		}
		h, ok := p.Chain.Header(c.TxProof.BlockHeight)
		if !ok || h == nil {
			return fmt.Errorf("%w: no header at height %d", ErrChain, c.TxProof.BlockHeight)
		}
		if !bytes.Equal(h.Bytes(), c.Header) {
			return fmt.Errorf("%w: height %d holds another header", ErrChain, c.TxProof.BlockHeight)
		}
	}
	// 6.
	if !VerifyModifierProof(c.Modifier, c.ModifierProof, reg.ModifierRoot) {
		return fmt.Errorf("%w: index %d of %d", ErrModifierProof, c.ModifierProof.Index, c.ModifierProof.Size)
	}
	return nil
}
