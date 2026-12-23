package treesource

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// The BEEF guard walks an object's structure before go-sdk's parser sees it:
// every declared count and length is bounded against the bytes that remain,
// every count and script length inside a transaction is in its shortest
// form, nothing is allocated, and the walk must end exactly at the last
// byte. It admits Atomic BEEF (BRC-95) around BEEF V1 (BRC-62) or V2
// (BRC-96), and a bare V1 or V2.

// ErrGuard is the guard's refusal.
var ErrGuard = errors.New("treesource: BEEF structure refused by the guard")

const (
	beefV1     uint32 = 0xEFBE0001
	beefV2     uint32 = 0xEFBE0002
	beefAtomic uint32 = 0x01010101

	maxBumpHeight = 64
	minInputSize  = 32 + 4 + 1 + 4
	minOutputSize = 8 + 1
	minTxSize     = 4 + 1 + minInputSize + 1 + 4
)

type walker struct {
	b   []byte
	off int
}

func (w *walker) rem() int { return len(w.b) - w.off }

func (w *walker) skip(n uint64) error {
	if n > uint64(w.rem()) {
		return fmt.Errorf("%w: %d bytes declared at offset %d, %d remain", ErrGuard, n, w.off, w.rem())
	}
	w.off += int(n)
	return nil
}

func (w *walker) byte1() (byte, error) {
	if w.rem() < 1 {
		return 0, fmt.Errorf("%w: truncated at offset %d", ErrGuard, w.off)
	}
	c := w.b[w.off]
	w.off++
	return c, nil
}

func (w *walker) u32() (uint32, error) {
	if w.rem() < 4 {
		return 0, fmt.Errorf("%w: truncated at offset %d", ErrGuard, w.off)
	}
	v := binary.LittleEndian.Uint32(w.b[w.off:])
	w.off += 4
	return v, nil
}

func (w *walker) varint() (uint64, error) {
	c, err := w.byte1()
	if err != nil {
		return 0, err
	}
	var n int
	switch c {
	case 0xfd:
		n = 2
	case 0xfe:
		n = 4
	case 0xff:
		n = 8
	default:
		return uint64(c), nil
	}
	if w.rem() < n {
		return 0, fmt.Errorf("%w: truncated varint at offset %d", ErrGuard, w.off)
	}
	var v uint64
	for i := n - 1; i >= 0; i-- {
		v = v<<8 | uint64(w.b[w.off+i])
	}
	w.off += n
	return v, nil
}

// compact reads a VarInt inside a transaction and refuses one written wider
// than its value needs, as bcommon's guard and a node's ReadCompactSize do.
// go-sdk computes a transaction's id from the transaction written again in
// its one canonical form, so a count written wide would be a second byte
// string under the same id, one its bytes do not hash to. The BEEF's own
// counts and a BUMP's numbers are read with varint, as the guard reads them.
func (w *walker) compact() (uint64, error) {
	at := w.off
	v, err := w.varint()
	if err != nil {
		return 0, err
	}
	switch width := w.off - at; {
	case width == 3 && v < 0xfd, width == 5 && v <= 0xffff, width == 9 && v <= 0xffffffff:
		return 0, fmt.Errorf("%w: count %d at offset %d is not written in its shortest form", ErrGuard, v, at)
	}
	return v, nil
}

// count reads a count and bounds it by the remaining bytes at minEach bytes
// per element; txCount reads one inside a transaction, held to its shortest
// form.
func (w *walker) count(minEach int) (uint64, error) {
	n, err := w.varint()
	return w.fits(n, err, minEach)
}

func (w *walker) txCount(minEach int) (uint64, error) {
	n, err := w.compact()
	return w.fits(n, err, minEach)
}

func (w *walker) fits(n uint64, err error, minEach int) (uint64, error) {
	if err != nil {
		return 0, err
	}
	if n > uint64(w.rem()/minEach) {
		return 0, fmt.Errorf("%w: count %d exceeds what %d bytes can hold", ErrGuard, n, w.rem())
	}
	return n, nil
}

func (w *walker) tx() error {
	if w.rem() < minTxSize {
		return fmt.Errorf("%w: transaction truncated at offset %d", ErrGuard, w.off)
	}
	w.off += 4
	nIn, err := w.txCount(minInputSize)
	if err != nil {
		return err
	}
	// Zero inputs is refused: no bgateway transaction has none, and it is
	// the extended-format marker's shape, which go-sdk would read differently.
	if nIn == 0 {
		return fmt.Errorf("%w: transaction with no inputs", ErrGuard)
	}
	for i := uint64(0); i < nIn; i++ {
		if err := w.skip(36); err != nil {
			return err
		}
		l, err := w.compact()
		if err != nil {
			return err
		}
		if err := w.skip(l); err != nil {
			return err
		}
		if err := w.skip(4); err != nil {
			return err
		}
	}
	nOut, err := w.txCount(minOutputSize)
	if err != nil {
		return err
	}
	for i := uint64(0); i < nOut; i++ {
		if err := w.skip(8); err != nil {
			return err
		}
		l, err := w.compact()
		if err != nil {
			return err
		}
		if err := w.skip(l); err != nil {
			return err
		}
	}
	return w.skip(4)
}

func (w *walker) bump() error {
	if _, err := w.varint(); err != nil {
		return err
	}
	h, err := w.byte1()
	if err != nil {
		return err
	}
	if h == 0 || h > maxBumpHeight {
		return fmt.Errorf("%w: BUMP tree height %d", ErrGuard, h)
	}
	for lv := 0; lv < int(h); lv++ {
		n, err := w.count(2)
		if err != nil {
			return err
		}
		for i := uint64(0); i < n; i++ {
			if _, err := w.varint(); err != nil {
				return err
			}
			flags, err := w.byte1()
			if err != nil {
				return err
			}
			if flags > 3 {
				return fmt.Errorf("%w: BUMP leaf flags %#x", ErrGuard, flags)
			}
			if flags&1 == 0 {
				if err := w.skip(32); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (w *walker) beef() error {
	v, err := w.u32()
	if err != nil {
		return err
	}
	if v != beefV1 && v != beefV2 {
		return fmt.Errorf("%w: BEEF version %#x", ErrGuard, v)
	}
	nb, err := w.count(2)
	if err != nil {
		return err
	}
	for i := uint64(0); i < nb; i++ {
		if err := w.bump(); err != nil {
			return err
		}
	}
	// A V2 entry is at least a txid-only entry (33 bytes); a V1 entry is a
	// whole transaction and its has-BUMP byte.
	minEntry := 33
	if v == beefV1 {
		minEntry = minTxSize + 1
	}
	ntx, err := w.count(minEntry)
	if err != nil {
		return err
	}
	if ntx == 0 {
		return fmt.Errorf("%w: BEEF with no transactions", ErrGuard)
	}
	for i := uint64(0); i < ntx; i++ {
		if v == beefV1 {
			if err := w.tx(); err != nil {
				return err
			}
			has, err := w.byte1()
			if err != nil {
				return err
			}
			if has > 1 {
				return fmt.Errorf("%w: has-BUMP byte %d", ErrGuard, has)
			}
			if has == 1 {
				idx, err := w.varint()
				if err != nil {
					return err
				}
				if idx >= nb {
					return fmt.Errorf("%w: BUMP index %d of %d", ErrGuard, idx, nb)
				}
			}
			continue
		}
		format, err := w.byte1()
		if err != nil {
			return err
		}
		switch format {
		case 0:
			err = w.tx()
		case 1:
			var idx uint64
			if idx, err = w.varint(); err == nil {
				if idx >= nb {
					err = fmt.Errorf("%w: BUMP index %d of %d", ErrGuard, idx, nb)
				} else {
					err = w.tx()
				}
			}
		case 2:
			err = w.skip(32)
		default:
			err = fmt.Errorf("%w: V2 data format %d", ErrGuard, format)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// guardBEEF walks obj and refuses anything whose declared lengths overrun it
// or that leaves trailing bytes.
func guardBEEF(obj []byte) error {
	w := &walker{b: obj}
	if len(obj) >= 4 && binary.LittleEndian.Uint32(obj) == beefAtomic {
		if err := w.skip(36); err != nil {
			return err
		}
	}
	if err := w.beef(); err != nil {
		return err
	}
	if w.rem() != 0 {
		return fmt.Errorf("%w: %d trailing bytes", ErrGuard, w.rem())
	}
	return nil
}
