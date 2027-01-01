// Package record is the bgateway batch record: the payload a carrier's
// signed record output holds, carrying a batch from one publisher on one
// network (batch.go), and the bodies a batch carries (body.go).
//
// The record is a deterministic CBOR map (RFC 8949 section 4.2.1, core
// deterministic encoding) with integer keys. The codec is bcommon's
// deterministic CBOR (package github.com/lightwebinc/bcommon/cbor), whose
// decoder refuses anything that is not canonical. Decoding is strict: the
// input must be the exact deterministic encoding of what it decodes to, and
// indefinite lengths, duplicate keys, tags and floats are refused. Every
// bound is checked before anything is allocated: the raw length first, then
// a structural walk of the bytes (guard.go), which holds the record's own
// bounds (packets, map pairs, nesting), then the decoder's.
package record

import (
	"errors"
	"fmt"

	"github.com/lightwebinc/bcommon/cbor"
)

// Bounds. A record that exceeds any of them is refused by Encode, DecodeBatch
// and Validate alike.
const (
	// MaxRecordSize bounds the encoded record: 1 MiB, the open-class object
	// bound on the plane.
	MaxRecordSize = 1 << 20
	// MaxPackets bounds the packets of one batch. It also bounds every CBOR
	// array anywhere in the record.
	MaxPackets = 256
	// MaxPacketSize bounds one inner packet (a 9000-byte jumbo frame's IP
	// packet).
	MaxPacketSize = 9000
	// PublisherSize is the length of a compressed identity key.
	PublisherSize = 33

	// maxMapPairs bounds every CBOR map in the record (the ten known keys
	// leave room for unknown ones).
	maxMapPairs = 64
	// maxNestedLevels bounds nesting as the record's specification counts
	// it: the record's map is level 1, a value directly inside it level 2.
	// The CBOR decoder counts from 0 (cbor.MaxDepth), so its depth 7 is
	// level 8 here; this bound is the lower one.
	maxNestedLevels = 8
)

// The decoder must read all that the guard admits: a negative constant does
// not compile here.
const _ uint = cbor.MaxDepth - (maxNestedLevels - 1)

// Errors. Every refusal wraps exactly one of these.
var (
	ErrTooLarge     = errors.New("record: too large")
	ErrMalformed    = errors.New("record: malformed CBOR")
	ErrIndefinite   = errors.New("record: indefinite length")
	ErrTag          = errors.New("record: CBOR tag")
	ErrFloat        = errors.New("record: float")
	ErrSimple       = errors.New("record: simple value")
	ErrBounds       = errors.New("record: bound exceeded")
	ErrDuplicateKey = errors.New("record: duplicate map key")
	ErrShape        = errors.New("record: wrong shape")
	ErrMagic        = errors.New("record: bad magic")
	ErrNonCanonical = errors.New("record: not the deterministic encoding")
	ErrField        = errors.New("record: invalid field")
)

// RawMessage is one CBOR data item exactly as it is encoded.
type RawMessage []byte

// checkUnknown requires an unknown value to be one well-formed item that the
// guard admits and that is already in deterministic form.
func checkUnknown(v RawMessage) error {
	_, err := unknownValue(v)
	return err
}

// unknownValue checks an unknown value as checkUnknown does and returns it
// decoded.
func unknownValue(v RawMessage) (cbor.Value, error) {
	if len(v) == 0 || len(v) > MaxRecordSize {
		return nil, fmt.Errorf("%w: unknown value of %d bytes", ErrMalformed, len(v))
	}
	n, err := guardItem(v, 0, 2) // an unknown value sits one level inside the record map
	if err != nil {
		return nil, err
	}
	if n != len(v) {
		return nil, fmt.Errorf("%w: %d trailing bytes in unknown value", ErrMalformed, len(v)-n)
	}
	// The decoder refuses what is not canonical, so a value it returns is
	// one whose encoding is exactly v.
	val, err := cbor.DecodeValue(v)
	if err != nil {
		return nil, classify(err)
	}
	if err := scalarKeys(val); err != nil {
		return nil, err
	}
	return val, nil
}

// scalarKeys refuses a map, anywhere in v, keyed by an array or a map: a
// value no reader can hold as a map key.
func scalarKeys(v cbor.Value) error {
	switch x := v.(type) {
	case []cbor.Value:
		for _, e := range x {
			if err := scalarKeys(e); err != nil {
				return err
			}
		}
	case cbor.Map:
		for _, p := range x {
			switch p.Key.(type) {
			case []cbor.Value, cbor.Map:
				return fmt.Errorf("%w: a map key that is an array or a map", ErrMalformed)
			}
			if err := scalarKeys(p.Val); err != nil {
				return err
			}
		}
	}
	return nil
}

// classify maps a CBOR decoder error onto the record's sentinels. The guard
// has already refused most of what the decoder would, so this is the second
// layer.
func classify(err error) error {
	switch {
	case errors.Is(err, cbor.ErrDuplicateKey):
		return fmt.Errorf("%w: %v", ErrDuplicateKey, err)
	case errors.Is(err, cbor.ErrNotCanonical), errors.Is(err, cbor.ErrKeyOrder):
		return fmt.Errorf("%w: %v", ErrNonCanonical, err)
	case errors.Is(err, cbor.ErrDepth):
		return fmt.Errorf("%w: %v", ErrBounds, err)
	case errors.Is(err, cbor.ErrUnsupported):
		// Past the guard, only a negative integer below -2^63.
		return fmt.Errorf("%w: %v", ErrShape, err)
	default:
		return fmt.Errorf("%w: %v", ErrMalformed, err)
	}
}
