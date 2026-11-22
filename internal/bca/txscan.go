package bca

import (
	"bytes"
	"encoding/binary"
	"fmt"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/tags"
)

// MaxTxBytes bounds the registering transaction a verifier will read: the
// authenticated object bound, which a tree of MaxTreeOutputs outputs fits.
const MaxTxBytes = carrier.MaxObjectAuthenticated

// Smallest encodings, used to bound declared counts against the bytes that
// remain before anything is sized from them.
const (
	minInput  = 32 + 4 + 1 + 4 // outpoint, empty script length, sequence
	minOutput = 8 + 1          // value, empty script length
)

// txReader walks a raw (standard, not extended) transaction.
type txReader struct {
	b   []byte
	off int
}

func (r *txReader) left() int { return len(r.b) - r.off }

func (r *txReader) take(n uint64) ([]byte, error) {
	if n > uint64(r.left()) {
		return nil, fmt.Errorf("%w: %d bytes declared, %d remain", ErrMalformed, n, r.left())
	}
	s := r.b[r.off : r.off+int(n)]
	r.off += int(n)
	return s, nil
}

// varint reads a Bitcoin VarInt and refuses one written wider than its value
// needs, as bcommon's guard and a node's ReadCompactSize do: a transaction's
// id is the hash of its bytes, and a count written wide is another byte
// string for the same transaction, which no node relays or mines.
func (r *txReader) varint() (uint64, error) {
	p, err := r.take(1)
	if err != nil {
		return 0, err
	}
	var w []byte
	var least uint64 // the smallest value the width is the shortest form of
	switch p[0] {
	case 0xfd:
		w, err = r.take(2)
		least = 0xfd
	case 0xfe:
		w, err = r.take(4)
		least = 0x10000
	case 0xff:
		w, err = r.take(8)
		least = 0x100000000
	default:
		return uint64(p[0]), nil
	}
	if err != nil {
		return 0, err
	}
	var v [8]byte
	copy(v[:], w)
	n := binary.LittleEndian.Uint64(v[:])
	if n < least {
		return 0, fmt.Errorf("%w: the count %d at offset %d is not written in its shortest form", ErrMalformed, n, r.off-len(w)-1)
	}
	return n, nil
}

// outputScripts returns the locking scripts of a raw transaction, aliasing b.
// Every declared count and length is bounded against the bytes present before
// it sizes anything, and the transaction must end exactly at its locktime.
// A transaction with no inputs (so also the extended format's marker) is
// refused: a registering transaction always spends something.
func outputScripts(b []byte) ([][]byte, error) {
	if len(b) > MaxTxBytes {
		return nil, fmt.Errorf("%w: transaction of %d bytes exceeds %d", ErrMalformed, len(b), MaxTxBytes)
	}
	r := &txReader{b: b}
	if _, err := r.take(4); err != nil {
		return nil, err
	}
	nIn, err := r.varint()
	if err != nil {
		return nil, err
	}
	if nIn == 0 || nIn > uint64(r.left()/minInput) {
		return nil, fmt.Errorf("%w: %d inputs in %d bytes", ErrMalformed, nIn, r.left())
	}
	for i := uint64(0); i < nIn; i++ {
		if _, err := r.take(36); err != nil {
			return nil, err
		}
		n, err := r.varint()
		if err != nil {
			return nil, err
		}
		if _, err := r.take(n); err != nil {
			return nil, err
		}
		if _, err := r.take(4); err != nil {
			return nil, err
		}
	}
	nOut, err := r.varint()
	if err != nil {
		return nil, err
	}
	if nOut == 0 || nOut > uint64(r.left()/minOutput) {
		return nil, fmt.Errorf("%w: %d outputs in %d bytes", ErrMalformed, nOut, r.left())
	}
	outs := make([][]byte, 0, nOut)
	for i := uint64(0); i < nOut; i++ {
		if _, err := r.take(8); err != nil {
			return nil, err
		}
		n, err := r.varint()
		if err != nil {
			return nil, err
		}
		s, err := r.take(n)
		if err != nil {
			return nil, err
		}
		outs = append(outs, s)
	}
	if _, err := r.take(4); err != nil {
		return nil, err
	}
	if r.left() != 0 {
		return nil, fmt.Errorf("%w: %d trailing bytes", ErrMalformed, r.left())
	}
	return outs, nil
}

// registrationPush is the registration tag as the lock pushes it (a direct
// push: the tag is shorter than OP_PUSHDATA1's threshold). It pre-filters
// outputs so a tree of 65536 funding outputs is not decoded script by script.
var registrationPush = append([]byte{byte(len(tags.Registration))}, tags.Registration...)

// findRegistration returns the one registration output of a raw transaction.
// None, or more than one, is refused.
func findRegistration(tx []byte) (*carrier.Registration, *ec.PublicKey, error) {
	outs, err := outputScripts(tx)
	if err != nil {
		return nil, nil, err
	}
	var reg *carrier.Registration
	var key *ec.PublicKey
	for i, s := range outs {
		if !bytes.Contains(s, registrationPush) {
			continue
		}
		r, k, ok := carrier.DecodeRegistration(script.NewFromBytes(s))
		if !ok {
			continue
		}
		if reg != nil {
			return nil, nil, fmt.Errorf("%w: second registration output at %d", ErrRegistration, i)
		}
		reg, key = r, k
	}
	if reg == nil {
		return nil, nil, fmt.Errorf("%w: no registration output", ErrRegistration)
	}
	return reg, key, nil
}
