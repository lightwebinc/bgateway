// Package seal is the sealing of a batch record's body between two gateways,
// suite 1: a key from two one-time secp256k1 keys (the receiver's, which it
// offers, and the sender's, which rides in the record), HKDF-SHA-256, and
// AES-256-GCM with the record's seq as the nonce.
//
// Neither one-time private key is ever written anywhere. Once both are gone
// nothing opens what was sealed, the identity keys included: the identities
// are bound into the key, they do not make it.
package seal

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	bguard "github.com/lightwebinc/bcommon/guard"
)

// Suite is the suite number this package implements.
const Suite byte = 1

// Domain is the salt of the key derivation.
const Domain = "ip gateway seal v1"

// KeyRefLen is the length of a key reference: the sender's one-time key, then
// OfferRefLen bytes naming the receiver's offer.
const (
	OfferRefLen = 16
	KeyRefLen   = 33 + OfferRefLen
)

// Errors.
var (
	// ErrKey is a key that is not a secp256k1 key in its one encoding.
	ErrKey = errors.New("seal: not a key")
	// ErrOpen is a body that does not open under the key.
	ErrOpen = errors.New("seal: the body does not open")
)

// Names is everything that names the traffic a key is for.
type Names struct {
	// SenderOneTime and ReceiverOneTime are the two one-time public keys.
	SenderOneTime, ReceiverOneTime [33]byte
	// Sender and Receiver are the two gateways' identity keys.
	Sender, Receiver [33]byte
	// Network is the network's TopicID.
	Network [32]byte
}

// OneTime makes a one-time key.
func OneTime() (*ec.PrivateKey, [33]byte, error) {
	var pub [33]byte
	k, err := ec.NewPrivateKey()
	if err != nil {
		return nil, pub, fmt.Errorf("seal: one-time key: %w", err)
	}
	copy(pub[:], k.PubKey().Compressed())
	return k, pub, nil
}

// Zero overwrites a private key's scalar, best effort: Go may have copied it
// before. Derive refuses a zeroed key.
func Zero(p *ec.PrivateKey) {
	if p != nil && p.D != nil {
		clear(p.D.Bits())
		p.D.SetInt64(0)
	}
}

// OfferRef names a receiver's offer inside a key reference.
func OfferRef(receiverOneTime [33]byte) [OfferRefLen]byte {
	h := sha256.Sum256(receiverOneTime[:])
	var r [OfferRefLen]byte
	copy(r[:], h[:])
	return r
}

// KeyRef is the key reference of a record sealed under these one-time keys.
func KeyRef(senderOneTime, receiverOneTime [33]byte) []byte {
	ref := OfferRef(receiverOneTime)
	return append(append(make([]byte, 0, KeyRefLen), senderOneTime[:]...), ref[:]...)
}

// SplitKeyRef returns the two parts of a suite 1 key reference.
func SplitKeyRef(ref []byte) (senderOneTime [33]byte, offer [OfferRefLen]byte, err error) {
	if len(ref) != KeyRefLen {
		return senderOneTime, offer, fmt.Errorf("%w: key reference of %d bytes", ErrKey, len(ref))
	}
	copy(senderOneTime[:], ref[:33])
	copy(offer[:], ref[33:])
	return senderOneTime, offer, nil
}

// Key is one sealing key. It is not safe for use while Forget runs.
type Key struct {
	aead cipher.AEAD
}

// Derive agrees the key: mine is this side's one-time private key and theirs
// the other side's one-time public key, which must be the two n names. Both
// sides derive the same key.
func Derive(mine *ec.PrivateKey, theirs [33]byte, n Names) (*Key, error) {
	if mine == nil {
		return nil, fmt.Errorf("%w: no one-time private key", ErrKey)
	}
	// A zeroed key still carries its public half, and multiplying by zero
	// gives a point anyone can compute: refuse it, and take the public half
	// from the scalar, never from what the key says of itself.
	if mine.D == nil || mine.D.Sign() == 0 {
		return nil, fmt.Errorf("%w: the one-time private key was destroyed", ErrKey)
	}
	d := mine.D.FillBytes(make([]byte, 32))
	fresh, freshPub := ec.PrivateKeyFromBytes(d)
	clear(d)
	var own [33]byte
	copy(own[:], freshPub.Compressed())
	defer Zero(fresh)
	if !(own == n.SenderOneTime && theirs == n.ReceiverOneTime) && !(own == n.ReceiverOneTime && theirs == n.SenderOneTime) {
		return nil, fmt.Errorf("%w: the one-time keys are not the two the names carry", ErrKey)
	}
	for _, k := range [][]byte{n.SenderOneTime[:], n.ReceiverOneTime[:], n.Sender[:], n.Receiver[:]} {
		if _, err := bguard.ParsePubKey(k); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrKey, err)
		}
	}
	peer, err := bguard.ParsePubKey(theirs[:])
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrKey, err)
	}
	point, err := fresh.DeriveSharedSecret(peer)
	if err != nil {
		return nil, fmt.Errorf("seal: agree: %w", err)
	}
	if point == nil || point.X == nil || point.Y == nil || (point.X.Sign() == 0 && point.Y.Sign() == 0) {
		return nil, fmt.Errorf("%w: the two keys agree on no point", ErrKey)
	}
	x := point.Compressed()[1:] // the 32-byte x coordinate
	prk, err := hkdf.Extract(sha256.New, x, []byte(Domain))
	clear(x)
	if err != nil {
		return nil, fmt.Errorf("seal: extract: %w", err)
	}
	info := make([]byte, 0, 1+4*33+32)
	info = append(info, Suite)
	info = append(info, n.SenderOneTime[:]...)
	info = append(info, n.ReceiverOneTime[:]...)
	info = append(info, n.Sender[:]...)
	info = append(info, n.Receiver[:]...)
	info = append(info, n.Network[:]...)
	okm, err := hkdf.Expand(sha256.New, prk, string(info), 32)
	clear(prk)
	if err != nil {
		return nil, fmt.Errorf("seal: expand: %w", err)
	}
	k := &Key{}
	block, err := aes.NewCipher(okm)
	clear(okm)
	if err != nil {
		return nil, fmt.Errorf("seal: cipher: %w", err)
	}
	if k.aead, err = cipher.NewGCM(block); err != nil {
		return nil, fmt.Errorf("seal: cipher: %w", err)
	}
	return k, nil
}

// Forget drops the key and makes it unusable. The cipher's own copy of the
// key is left to the collector: Go gives no way to clear it.
func (k *Key) Forget() { k.aead = nil }

// AAD is the associated data of a sealed body: the record magic, publisher,
// network, payload type, suite and key reference, in that order.
func AAD(magic string, publisher [33]byte, network [32]byte, payloadType, suite byte, keyRef []byte) []byte {
	a := make([]byte, 0, len(magic)+33+32+2+len(keyRef))
	a = append(a, magic...)
	a = append(a, publisher[:]...)
	a = append(a, network[:]...)
	a = append(a, payloadType, suite)
	return append(a, keyRef...)
}

func nonce(seq uint64) []byte {
	n := make([]byte, 12)
	binary.BigEndian.PutUint64(n[4:], seq)
	return n
}

// Seal appends the sealed body to dst. A seq is used once under a key: the
// caller never passes one again, whatever became of the record.
func (k *Key) Seal(dst []byte, seq uint64, aad, body []byte) ([]byte, error) {
	if k == nil || k.aead == nil {
		return nil, fmt.Errorf("%w: the key was forgotten", ErrOpen)
	}
	return k.aead.Seal(dst, nonce(seq), body, aad), nil
}

// Open returns the body, or ErrOpen.
func (k *Key) Open(seq uint64, aad, sealed []byte) ([]byte, error) {
	if k == nil || k.aead == nil {
		return nil, fmt.Errorf("%w: the key was forgotten", ErrOpen)
	}
	b, err := k.aead.Open(nil, nonce(seq), sealed, aad)
	if err != nil {
		return nil, ErrOpen
	}
	return b, nil
}
