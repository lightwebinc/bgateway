package record

import (
	"encoding/binary"
	"fmt"
	"unicode/utf8"
)

// guard walks one CBOR data item structurally, without allocating, before any
// decoder sees the bytes. It is the parse guard: every declared length and
// count is bounded against the bytes actually present and against the record
// limits, and the constructions the record forbids (indefinite lengths, tags,
// floats, simple values other than false, true and null, reserved additional
// information) are refused here. The decoder's own limits and the top-level
// recover in callers are second layers only.
//
// It returns the number of bytes the item occupies. The caller checks that
// the item consumes the whole input.
func guard(b []byte) (int, error) {
	return guardItem(b, 0, 1)
}

// guardItem checks the item at b[off:] at nesting depth depth (the top-level
// item is depth 1) and returns the offset just past it.
func guardItem(b []byte, off, depth int) (int, error) {
	if depth > maxNestedLevels {
		return 0, fmt.Errorf("%w: nesting deeper than %d", ErrBounds, maxNestedLevels)
	}
	major, arg, next, err := head(b, off)
	if err != nil {
		return 0, err
	}
	remaining := uint64(len(b) - next)
	switch major {
	case 0, 1: // unsigned and negative integers: the head is the whole item
		return next, nil
	case 2, 3: // byte and text strings
		if arg > remaining {
			return 0, fmt.Errorf("%w: string of %d bytes with %d present", ErrMalformed, arg, remaining)
		}
		end := next + int(arg)
		if major == 3 && !utf8.Valid(b[next:end]) {
			return 0, fmt.Errorf("%w: invalid UTF-8 text", ErrMalformed)
		}
		return end, nil
	case 4: // array
		if arg > MaxPackets {
			return 0, fmt.Errorf("%w: array of %d elements (max %d)", ErrBounds, arg, MaxPackets)
		}
		if arg > remaining { // every element is at least one byte
			return 0, fmt.Errorf("%w: array of %d elements with %d bytes present", ErrMalformed, arg, remaining)
		}
		for i := uint64(0); i < arg; i++ {
			if next, err = guardItem(b, next, depth+1); err != nil {
				return 0, err
			}
		}
		return next, nil
	case 5: // map
		if arg > maxMapPairs {
			return 0, fmt.Errorf("%w: map of %d pairs (max %d)", ErrBounds, arg, maxMapPairs)
		}
		if 2*arg > remaining { // every key and value is at least one byte
			return 0, fmt.Errorf("%w: map of %d pairs with %d bytes present", ErrMalformed, arg, remaining)
		}
		for i := uint64(0); i < 2*arg; i++ {
			if next, err = guardItem(b, next, depth+1); err != nil {
				return 0, err
			}
		}
		return next, nil
	case 6:
		return 0, fmt.Errorf("%w: tag %d", ErrTag, arg)
	default: // 7: simple values and floats
		ai := b[off] & 0x1f
		switch {
		case ai >= 25 && ai <= 27:
			return 0, ErrFloat
		case ai == 20 || ai == 21 || ai == 22: // false, true, null
			return next, nil
		default:
			return 0, fmt.Errorf("%w: simple value %d", ErrSimple, arg)
		}
	}
}

// head decodes the initial byte and argument of the item at b[off:]. It
// refuses reserved additional information (28 to 30) and indefinite lengths
// (31, which for major type 7 is the break code). Float arguments (major 7,
// additional information 25 to 27) are returned for the caller to refuse.
func head(b []byte, off int) (major byte, arg uint64, next int, err error) {
	if off >= len(b) {
		return 0, 0, 0, fmt.Errorf("%w: truncated at offset %d", ErrMalformed, off)
	}
	major = b[off] >> 5
	ai := b[off] & 0x1f
	next = off + 1
	var n int
	switch {
	case ai < 24:
		return major, uint64(ai), next, nil
	case ai == 24:
		n = 1
	case ai == 25:
		n = 2
	case ai == 26:
		n = 4
	case ai == 27:
		n = 8
	case ai == 31:
		return 0, 0, 0, ErrIndefinite
	default:
		return 0, 0, 0, fmt.Errorf("%w: reserved additional information %d", ErrMalformed, ai)
	}
	if len(b)-next < n {
		return 0, 0, 0, fmt.Errorf("%w: truncated head at offset %d", ErrMalformed, off)
	}
	switch n {
	case 1:
		arg = uint64(b[next])
	case 2:
		arg = uint64(binary.BigEndian.Uint16(b[next:]))
	case 4:
		arg = uint64(binary.BigEndian.Uint32(b[next:]))
	case 8:
		arg = binary.BigEndian.Uint64(b[next:])
	}
	return major, arg, next + n, nil
}
