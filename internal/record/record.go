// Package record is the bgateway batch record: the bytes a carrier's output 0
// pushes, carrying a batch of raw IP packets from one publisher on one topic.
//
// The record is a deterministic CBOR map (RFC 8949 section 4.2.1, core
// deterministic encoding) with integer keys:
//
//	0  magic     bytes  "bgw" 0x01
//	1  publisher bytes  compressed secp256k1 identity key (33)
//	2  topic     text   the network name; must equal the frame's topic
//	3  seq       uint   per publisher per topic, strictly increasing
//	4  mode      uint   1 BEEF-through preferred, 2 strip-and-emit, 3 either
//	5  packets   array  of bytes: raw IP packets, no link header
//	6  created   uint   publisher clock, unix microseconds, advisory
//	7  salt      bytes  8 random bytes, keep txids unique across equal batches
//
// Keys above 7 are preserved on decode and re-emitted on encode, and ignored
// by readers. Decoding is strict: the input must be the exact deterministic
// encoding of what it decodes to (it is re-encoded and compared byte for byte),
// and indefinite lengths, duplicate keys, tags and floats are refused. Every
// bound is checked before anything is allocated: the raw length first, then a
// structural walk of the bytes (guard.go), then the decoder's own limits.
package record

import (
	"bytes"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/fxamacker/cbor/v2"
)

// Bounds. A record that exceeds any of them is refused by Encode, Decode and
// Validate alike.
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
	// SaltSize is the length of the salt.
	SaltSize = 8
	// MaxTopicLen bounds the topic in bytes; it matches the BRC-149 topic
	// name bound.
	MaxTopicLen = 64

	// maxMapPairs bounds every CBOR map in the record (the eight known keys
	// leave room for unknown ones). fxamacker's floor for this limit is 16.
	maxMapPairs = 64
	// maxNestedLevels bounds nesting; the record itself uses two (the map and
	// the packets array). fxamacker's floor for this limit is 4.
	maxNestedLevels = 8
)

// Integer keys of the record map.
const (
	KeyMagic     = 0
	KeyPublisher = 1
	KeyTopic     = 2
	KeySeq       = 3
	KeyMode      = 4
	KeyPackets   = 5
	KeyCreated   = 6
	KeySalt      = 7
)

// Magic is key 0's value: "bgw" then the format version 0x01.
const Magic = "bgw\x01"

// Mode is how the publisher prefers a router to forward the batch.
type Mode uint8

const (
	// ModeBEEFThrough prefers forwarding the object with its proof intact.
	ModeBEEFThrough Mode = 1
	// ModeStripEmit prefers stripping the BEEF and emitting inner packets.
	ModeStripEmit Mode = 2
	// ModeEither leaves the choice to the router's policy.
	ModeEither Mode = 3
)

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
	// ErrPublisherMismatch is DecodeTrusted's refusal of a record whose
	// publisher bytes are not the ones the caller holds.
	ErrPublisherMismatch = errors.New("record: publisher is not the expected key")
)

// Record is a decoded batch record.
type Record struct {
	Publisher [PublisherSize]byte
	Topic     string
	Seq       uint64
	Mode      Mode
	Packets   [][]byte
	Created   uint64
	Salt      [SaltSize]byte
	// Unknown holds keys above 7 with their values exactly as encoded (each
	// value is itself deterministic CBOR). Encode re-emits them.
	Unknown map[uint64]cbor.RawMessage
}

var (
	encMode cbor.EncMode
	decMode cbor.DecMode
	// anyDecMode decodes an unknown value generically so that its canonical
	// form can be checked.
	anyDecMode cbor.DecMode
)

func init() {
	var err error
	if encMode, err = cbor.CoreDetEncOptions().EncMode(); err != nil {
		panic(err)
	}
	opts := cbor.DecOptions{
		DupMapKey:        cbor.DupMapKeyEnforcedAPF,
		IndefLength:      cbor.IndefLengthForbidden,
		TagsMd:           cbor.TagsForbidden,
		MaxArrayElements: MaxPackets,
		MaxMapPairs:      maxMapPairs,
		MaxNestedLevels:  maxNestedLevels,
		UTF8:             cbor.UTF8RejectInvalid,
	}
	if decMode, err = opts.DecMode(); err != nil {
		panic(err)
	}
	opts.MapKeyByteString = cbor.MapKeyByteStringAllowed
	if anyDecMode, err = opts.DecMode(); err != nil {
		panic(err)
	}
}

// Validate checks the record's own rules: every bound, the publisher key is a
// valid compressed secp256k1 point, the topic is valid UTF-8 of 1 to 64
// bytes, the mode is 1 to 3, there are 1 to 256 packets of 1 to 9000 bytes,
// and unknown keys are above 7 and hold deterministic CBOR.
func (r *Record) Validate() error {
	if r == nil {
		return fmt.Errorf("%w: nil record", ErrField)
	}
	// decred's parser is strict: x must be below the field prime and on the
	// curve. The 33-byte length admits only the compressed form.
	if _, err := secp256k1.ParsePubKey(r.Publisher[:]); err != nil {
		return fmt.Errorf("%w: publisher is not a compressed secp256k1 key", ErrField)
	}
	return r.validateRest()
}

// validateRest is every Validate rule except the publisher key parse.
func (r *Record) validateRest() error {
	if len(r.Topic) < 1 || len(r.Topic) > MaxTopicLen || !utf8.ValidString(r.Topic) {
		return fmt.Errorf("%w: topic must be valid UTF-8 of 1 to %d bytes", ErrField, MaxTopicLen)
	}
	if r.Mode < ModeBEEFThrough || r.Mode > ModeEither {
		return fmt.Errorf("%w: mode %d", ErrField, r.Mode)
	}
	if len(r.Packets) < 1 || len(r.Packets) > MaxPackets {
		return fmt.Errorf("%w: %d packets (1 to %d)", ErrBounds, len(r.Packets), MaxPackets)
	}
	for i, p := range r.Packets {
		if len(p) < 1 || len(p) > MaxPacketSize {
			return fmt.Errorf("%w: packet %d is %d bytes (1 to %d)", ErrBounds, i, len(p), MaxPacketSize)
		}
	}
	for k, v := range r.Unknown {
		if k <= KeySalt {
			return fmt.Errorf("%w: unknown key %d collides with a known key", ErrField, k)
		}
		if err := checkUnknown(v); err != nil {
			return fmt.Errorf("unknown key %d: %w", k, err)
		}
	}
	return nil
}

// checkUnknown requires an unknown value to be one well-formed item that the
// guard admits and that is already in deterministic form.
func checkUnknown(v cbor.RawMessage) error {
	if len(v) == 0 || len(v) > MaxRecordSize {
		return fmt.Errorf("%w: unknown value of %d bytes", ErrMalformed, len(v))
	}
	n, err := guardItem(v, 0, 2) // an unknown value sits one level inside the record map
	if err != nil {
		return err
	}
	if n != len(v) {
		return fmt.Errorf("%w: %d trailing bytes in unknown value", ErrMalformed, len(v)-n)
	}
	var generic any
	if err := anyDecMode.Unmarshal(v, &generic); err != nil {
		return classify(err)
	}
	canon, err := encMode.Marshal(generic)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrShape, err)
	}
	if !bytes.Equal(canon, v) {
		return ErrNonCanonical
	}
	return nil
}

// Encode validates r and returns its deterministic encoding.
func (r *Record) Encode() ([]byte, error) {
	if err := r.Validate(); err != nil {
		return nil, err
	}
	b, err := r.marshal()
	if err != nil {
		return nil, err
	}
	if len(b) > MaxRecordSize {
		return nil, fmt.Errorf("%w: %d bytes (max %d)", ErrTooLarge, len(b), MaxRecordSize)
	}
	return b, nil
}

func (r *Record) marshal() ([]byte, error) {
	m := make(map[uint64]any, 8+len(r.Unknown))
	m[KeyMagic] = []byte(Magic)
	m[KeyPublisher] = r.Publisher[:]
	m[KeyTopic] = r.Topic
	m[KeySeq] = r.Seq
	m[KeyMode] = uint64(r.Mode)
	m[KeyPackets] = r.Packets
	m[KeyCreated] = r.Created
	m[KeySalt] = r.Salt[:]
	for k, v := range r.Unknown {
		m[k] = v
	}
	b, err := encMode.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("record: encode: %w", err)
	}
	return b, nil
}

// Decode parses b as a batch record. It refuses anything that is not the
// exact deterministic encoding of a valid record. The returned record does not
// alias b.
func Decode(b []byte) (*Record, error) {
	return decode(b, nil)
}

// DecodeTrusted is Decode for a caller that already holds the publisher's
// compressed key, parsed and verified (the router's held tree, whose
// derivation bound that key). The record's publisher bytes must equal
// publisher exactly (ErrPublisherMismatch otherwise), and that comparison
// replaces the key parse; every other rule of Decode and Validate still
// runs, in the same order. A publisher that is not 33 bytes is refused
// (ErrField). Passing bytes that are not a valid key the caller verified
// voids the guarantee that an accepted record is valid: every other path
// uses Decode.
func DecodeTrusted(b, publisher []byte) (*Record, error) {
	if len(publisher) != PublisherSize {
		return nil, fmt.Errorf("%w: trusted publisher is %d bytes", ErrField, len(publisher))
	}
	return decode(b, publisher)
}

// decode is Decode, or DecodeTrusted when trusted is not nil.
func decode(b, trusted []byte) (*Record, error) {
	if len(b) > MaxRecordSize {
		return nil, fmt.Errorf("%w: %d bytes (max %d)", ErrTooLarge, len(b), MaxRecordSize)
	}
	n, err := guard(b)
	if err != nil {
		return nil, err
	}
	if n != len(b) {
		return nil, fmt.Errorf("%w: %d trailing bytes", ErrMalformed, len(b)-n)
	}
	if b[0]>>5 != 5 {
		return nil, fmt.Errorf("%w: not a map", ErrShape)
	}

	var raw map[uint64]cbor.RawMessage
	if err := decMode.Unmarshal(b, &raw); err != nil {
		return nil, classify(err)
	}

	r := &Record{}
	var magic, publisher, salt []byte
	var mode uint64
	fields := []struct {
		key uint64
		dst any
	}{
		{KeyMagic, &magic},
		{KeyPublisher, &publisher},
		{KeyTopic, &r.Topic},
		{KeySeq, &r.Seq},
		{KeyMode, &mode},
		{KeyPackets, &r.Packets},
		{KeyCreated, &r.Created},
		{KeySalt, &salt},
	}
	for _, f := range fields {
		v, ok := raw[f.key]
		if !ok {
			return nil, fmt.Errorf("%w: key %d missing", ErrShape, f.key)
		}
		if err := decMode.Unmarshal(v, f.dst); err != nil {
			return nil, fmt.Errorf("key %d: %w", f.key, classify(err))
		}
		delete(raw, f.key)
	}
	if string(magic) != Magic {
		return nil, ErrMagic
	}
	if len(publisher) != PublisherSize {
		return nil, fmt.Errorf("%w: publisher is %d bytes", ErrField, len(publisher))
	}
	copy(r.Publisher[:], publisher)
	if len(salt) != SaltSize {
		return nil, fmt.Errorf("%w: salt is %d bytes", ErrField, len(salt))
	}
	copy(r.Salt[:], salt)
	if mode > 0xff {
		return nil, fmt.Errorf("%w: mode %d", ErrField, mode)
	}
	r.Mode = Mode(mode)
	if len(raw) > 0 {
		r.Unknown = make(map[uint64]cbor.RawMessage, len(raw))
		for k, v := range raw {
			r.Unknown[k] = append(cbor.RawMessage(nil), v...)
		}
	}

	if trusted == nil {
		err = r.Validate()
	} else if !bytes.Equal(r.Publisher[:], trusted) {
		err = ErrPublisherMismatch
	} else {
		err = r.validateRest()
	}
	if err != nil {
		return nil, err
	}
	again, err := r.marshal()
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(again, b) {
		return nil, ErrNonCanonical
	}
	return r, nil
}

// classify maps a decoder error onto the record's sentinels. The guard has
// already refused most of what the decoder would, so this is the second layer.
func classify(err error) error {
	var dup *cbor.DupMapKeyError
	var typ *cbor.UnmarshalTypeError
	var syn *cbor.SyntaxError
	var semantic *cbor.SemanticError
	switch {
	case errors.As(err, &dup):
		return fmt.Errorf("%w: %v", ErrDuplicateKey, err)
	case errors.As(err, &typ):
		return fmt.Errorf("%w: %v", ErrShape, err)
	case errors.As(err, &syn):
		return fmt.Errorf("%w: %v", ErrMalformed, err)
	case errors.As(err, &semantic):
		return fmt.Errorf("%w: %v", ErrShape, err)
	default:
		return fmt.Errorf("%w: %v", ErrMalformed, err)
	}
}
