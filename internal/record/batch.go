package record

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/lightwebinc/bcommon/cbor"
	bguard "github.com/lightwebinc/bcommon/guard"
)

// The batch record (version 2 on the wire): the payload a carrier's signed record output
// holds under bcommon's carrier and postage packages. A deterministic CBOR
// map with integer keys:
//
//	0  magic         bytes       "gwr" 0x02
//	1  publisher     bytes 33    the sending gateway's identity key
//	2  network       bytes 32    the network's TopicID
//	3  seq           uint        per publisher and network, never repeats while it runs
//	4  sheet key     bytes 16    what the stamp's key is derived from
//	5  payload type  uint 0-255  what the body is
//	6  suite         uint 0-255  how the body is sealed; 0 is not sealed
//	7  key reference bytes 0-64  the suite's; empty when the suite is 0
//	8  body          bytes       the payload, sealed or not
//	9  created       uint        publisher clock, unix microseconds, advisory
//
// Keys 10 to 63 are kept on decode, written back on encode and ignored. A key
// of 64 or above that a reader does not know refuses the record, so a field a
// router must obey can be added later.

// Magic2 is key 0's value: the record is version 2 on the wire.
const Magic2 = "gwr\x02"

// Integer keys of the map.
const (
	K2Magic       = 0
	K2Publisher   = 1
	K2Network     = 2
	K2Seq         = 3
	K2SheetKey    = 4
	K2PayloadType = 5
	K2Suite       = 6
	K2KeyRef      = 7
	K2Body        = 8
	K2Created     = 9

	// MaxIgnorableKey is the highest key a reader may ignore.
	MaxIgnorableKey = 63
)

// Sizes of the version 2 fields.
const (
	NetworkSize  = 32
	SheetKeySize = 16
	MaxKeyRef    = 64
	// KeyRefSuite1 is suite 1's key reference: the sender's one-time key,
	// then 16 bytes naming the receiver's offer.
	KeyRefSuite1 = 33 + 16
	// KeyRefSuite2 is suite 2's key reference: the sender's run id, then
	// the period number, which is never zero.
	KeyRefSuite2 = RunIDSize + 4
	// RunIDSize is the length of a run id.
	RunIDSize = 16
	// SealOverhead is what suites 1 and 2 add to a body: the cipher's tag.
	SealOverhead = 16
)

// Payload types.
const (
	TypeReserved  uint8 = 0
	TypeIPPackets uint8 = 1
	TypeOffer     uint8 = 2
	// TypeHandover hands a member the secret of one period of the sender's
	// topic traffic (docs/topic-sealing.md). It is never suite 0.
	TypeHandover uint8 = 3
	// TypeProbe is a probe of a quiet link or its answer: always sealed.
	TypeProbe uint8 = 4
	// Payload type 5, TypeHop, is the hop carrier (hop.go).
)

// Sealing suites.
const (
	SuiteNone    uint8 = 0
	SuiteOneTime uint8 = 1
	// SuiteTopic seals a batch on the topic under a sender's period key.
	SuiteTopic uint8 = 2
)

// ErrCritical is a record with a key of 64 or above this reader does not
// know.
var ErrCritical = errors.New("record: unknown key that must be understood")

// Batch is a decoded version 2 record.
type Batch struct {
	Publisher [PublisherSize]byte
	Network   [NetworkSize]byte
	Seq       uint64
	SheetKey  [SheetKeySize]byte
	Type      uint8
	Suite     uint8
	KeyRef    []byte
	Body      []byte
	Created   uint64
	// Unknown holds keys 10 to 63 with their values exactly as encoded.
	Unknown map[uint64]RawMessage
}

// Validate checks the record's own rules. A body that is not sealed is
// checked as its payload type says; a sealed body is opaque here.
func (r *Batch) Validate() error {
	if r == nil {
		return fmt.Errorf("%w: nil record", ErrField)
	}
	if _, err := bguard.ParsePubKey(r.Publisher[:]); err != nil {
		return fmt.Errorf("%w: publisher: %v", ErrField, err)
	}
	return r.validateRest()
}

func (r *Batch) validateRest() error {
	if r.Seq == 0 {
		return fmt.Errorf("%w: seq is zero", ErrField)
	}
	if r.Type == TypeReserved {
		return fmt.Errorf("%w: payload type 0 is reserved", ErrField)
	}
	if len(r.KeyRef) > MaxKeyRef {
		return fmt.Errorf("%w: key reference of %d bytes (max %d)", ErrBounds, len(r.KeyRef), MaxKeyRef)
	}
	if len(r.Body) == 0 {
		return fmt.Errorf("%w: empty body", ErrField)
	}
	switch r.Suite {
	case SuiteNone:
		if len(r.KeyRef) != 0 {
			return fmt.Errorf("%w: a key reference without a suite", ErrField)
		}
	case SuiteOneTime:
		if len(r.KeyRef) != KeyRefSuite1 {
			return fmt.Errorf("%w: suite 1 key reference is %d bytes, want %d", ErrField, len(r.KeyRef), KeyRefSuite1)
		}
		if _, err := bguard.ParsePubKey(r.KeyRef[:33]); err != nil {
			return fmt.Errorf("%w: suite 1 one-time key: %v", ErrField, err)
		}
		if len(r.Body) <= SealOverhead {
			return fmt.Errorf("%w: suite 1 body of %d bytes cannot hold a sealed byte", ErrField, len(r.Body))
		}
	case SuiteTopic:
		if len(r.KeyRef) != KeyRefSuite2 {
			return fmt.Errorf("%w: suite 2 key reference is %d bytes, want %d", ErrField, len(r.KeyRef), KeyRefSuite2)
		}
		if [4]byte(r.KeyRef[RunIDSize:]) == ([4]byte{}) {
			return fmt.Errorf("%w: suite 2 period is zero", ErrField)
		}
		if len(r.Body) <= SealOverhead {
			return fmt.Errorf("%w: suite 2 body of %d bytes cannot hold a sealed byte", ErrField, len(r.Body))
		}
	}
	if r.Type == TypeHandover && r.Suite == SuiteNone {
		return fmt.Errorf("%w: a handover is always sealed", ErrField)
	}
	if r.Type == TypeOffer && r.Suite != SuiteNone {
		return fmt.Errorf("%w: an offer is never sealed", ErrField)
	}
	if r.Type == TypeProbe && r.Suite == SuiteNone {
		return fmt.Errorf("%w: a probe is always sealed", ErrField)
	}
	if r.Type == TypeHop && r.Suite == SuiteNone {
		return fmt.Errorf("%w: a hop carrier is always sealed", ErrField)
	}
	if r.Suite == SuiteNone {
		switch r.Type {
		case TypeIPPackets:
			if _, err := DecodePackets(r.Body); err != nil {
				return err
			}
		case TypeOffer:
			if _, err := ParseOffer(r.Body); err != nil {
				return err
			}
		}
	}
	for k, v := range r.Unknown {
		if k <= K2Created || k > MaxIgnorableKey {
			return fmt.Errorf("%w: unknown key %d is outside 10 to %d", ErrField, k, MaxIgnorableKey)
		}
		if err := checkUnknown(v); err != nil {
			return fmt.Errorf("unknown key %d: %w", k, err)
		}
	}
	return nil
}

// Encode validates r and returns its deterministic encoding.
func (r *Batch) Encode() ([]byte, error) {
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

func (r *Batch) marshal() ([]byte, error) {
	ref := r.KeyRef
	if ref == nil {
		ref = []byte{}
	}
	m := make(cbor.Map, 0, 10+len(r.Unknown))
	m = append(m,
		cbor.Pair{Key: uint64(K2Magic), Val: []byte(Magic2)},
		cbor.Pair{Key: uint64(K2Publisher), Val: r.Publisher[:]},
		cbor.Pair{Key: uint64(K2Network), Val: r.Network[:]},
		cbor.Pair{Key: uint64(K2Seq), Val: r.Seq},
		cbor.Pair{Key: uint64(K2SheetKey), Val: r.SheetKey[:]},
		cbor.Pair{Key: uint64(K2PayloadType), Val: uint64(r.Type)},
		cbor.Pair{Key: uint64(K2Suite), Val: uint64(r.Suite)},
		cbor.Pair{Key: uint64(K2KeyRef), Val: ref},
		cbor.Pair{Key: uint64(K2Body), Val: r.Body},
		cbor.Pair{Key: uint64(K2Created), Val: r.Created},
	)
	for k, raw := range r.Unknown {
		v, err := unknownValue(raw)
		if err != nil {
			return nil, fmt.Errorf("record: encode: unknown key %d: %w", k, err)
		}
		m = append(m, cbor.Pair{Key: k, Val: v})
	}
	b, err := cbor.Encode(m)
	if err != nil {
		return nil, fmt.Errorf("record: encode: %w", err)
	}
	return b, nil
}

// DecodeBatch parses b as a version 2 record. It refuses anything that is not
// the exact deterministic encoding of a valid record. The returned record
// does not alias b.
func DecodeBatch(b []byte) (*Batch, error) {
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
	v, err := cbor.DecodeValue(b)
	if err != nil {
		return nil, classify(err)
	}
	m, ok := v.(cbor.Map)
	if !ok {
		return nil, fmt.Errorf("%w: not a map", ErrShape)
	}
	r := &Batch{}
	var known [K2Created + 1]cbor.Value
	var have [K2Created + 1]bool
	for _, p := range m {
		k, ok := p.Key.(uint64)
		if !ok {
			return nil, fmt.Errorf("%w: map key is %T, not an unsigned integer", ErrShape, p.Key)
		}
		switch {
		case k <= K2Created:
			known[k], have[k] = p.Val, true
		case k > MaxIgnorableKey:
			return nil, fmt.Errorf("%w: key %d", ErrCritical, k)
		default:
			raw, err := cbor.Encode(p.Val)
			if err != nil {
				return nil, fmt.Errorf("key %d: %w", k, classify(err))
			}
			if r.Unknown == nil {
				r.Unknown = make(map[uint64]RawMessage)
			}
			r.Unknown[k] = raw
		}
	}
	for k := range known {
		if !have[k] {
			return nil, fmt.Errorf("%w: key %d missing", ErrShape, k)
		}
	}
	magic, ok0 := known[K2Magic].([]byte)
	publisher, ok1 := known[K2Publisher].([]byte)
	network, ok2 := known[K2Network].([]byte)
	seq, ok3 := known[K2Seq].(uint64)
	sheetKey, ok4 := known[K2SheetKey].([]byte)
	ptype, ok5 := known[K2PayloadType].(uint64)
	suite, ok6 := known[K2Suite].(uint64)
	keyRef, ok7 := known[K2KeyRef].([]byte)
	body, ok8 := known[K2Body].([]byte)
	created, ok9 := known[K2Created].(uint64)
	for i, ok := range []bool{ok0, ok1, ok2, ok3, ok4, ok5, ok6, ok7, ok8, ok9} {
		if !ok {
			return nil, fmt.Errorf("key %d: %w: %T", i, ErrShape, known[i])
		}
	}
	if string(magic) != Magic2 {
		return nil, ErrMagic
	}
	if len(publisher) != PublisherSize {
		return nil, fmt.Errorf("%w: publisher is %d bytes", ErrField, len(publisher))
	}
	if len(network) != NetworkSize {
		return nil, fmt.Errorf("%w: network is %d bytes", ErrField, len(network))
	}
	if len(sheetKey) != SheetKeySize {
		return nil, fmt.Errorf("%w: sheet key is %d bytes", ErrField, len(sheetKey))
	}
	if ptype > 0xff || suite > 0xff {
		return nil, fmt.Errorf("%w: payload type %d, suite %d", ErrField, ptype, suite)
	}
	copy(r.Publisher[:], publisher)
	copy(r.Network[:], network)
	copy(r.SheetKey[:], sheetKey)
	r.Seq, r.Created = seq, created
	r.Type, r.Suite = uint8(ptype), uint8(suite)
	r.KeyRef, r.Body = keyRef, body
	if err := r.Validate(); err != nil {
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

// batchPrefix is what follows the map head of every version 2 record: key 0,
// a 4-byte string, and the magic's first three bytes.
var batchPrefix = []byte{0x00, 0x44, 'g', 'w', 'r'}

// mapHead returns the length of the map head b starts with, or 0.
func mapHead(b []byte) int {
	switch {
	case len(b) == 0 || b[0]>>5 != 5:
		return 0
	case b[0]&0x1f < 24:
		return 1
	case b[0]&0x1f == 24:
		return 2
	}
	return 0
}

// IsBatch reports whether b starts as a batch record of any version, and that
// version. It decides nothing else: a carrier's record output is told from
// any other by it before the record is decoded.
func IsBatch(b []byte) (version byte, ok bool) {
	h := mapHead(b)
	if h == 0 || len(b) < h+len(batchPrefix)+1 || !bytes.Equal(b[h:h+len(batchPrefix)], batchPrefix) {
		return 0, false
	}
	return b[h+len(batchPrefix)], true
}

// Peek returns the publisher and the sheet key of an encoded version 2 record
// without decoding it. It is for a record DecodeBatch has accepted: on any
// other bytes it returns an error or fields that mean nothing.
func Peek(b []byte) (publisher [PublisherSize]byte, sheetKey [SheetKeySize]byte, err error) {
	publisher, _, sheetKey, err = PeekNetwork(b)
	return publisher, sheetKey, err
}

// PeekNetwork is Peek with the record's network (its TopicID), which a
// transit station meters by.
func PeekNetwork(b []byte) (publisher [PublisherSize]byte, network [NetworkSize]byte, sheetKey [SheetKeySize]byte, err error) {
	bad := fmt.Errorf("%w: not a version 2 record", ErrShape)
	if v, ok := IsBatch(b); !ok || v != 2 {
		return publisher, network, sheetKey, bad
	}
	off := mapHead(b) + len(batchPrefix) + 1
	// Keys 1 to 4 follow in order: each is one key byte, then its value.
	for k := byte(K2Publisher); k <= K2SheetKey; k++ {
		if off >= len(b) || b[off] != k {
			return publisher, network, sheetKey, bad
		}
		major, arg, next, herr := head(b, off+1)
		if herr != nil {
			return publisher, network, sheetKey, bad
		}
		end := next
		if major == 2 {
			if arg > uint64(len(b)-next) {
				return publisher, network, sheetKey, bad
			}
			end = next + int(arg)
		} else if major != 0 {
			return publisher, network, sheetKey, bad
		}
		switch {
		case k == K2Publisher && end-next == PublisherSize:
			copy(publisher[:], b[next:end])
		case k == K2Network && end-next == NetworkSize:
			copy(network[:], b[next:end])
		case k == K2SheetKey && end-next == SheetKeySize:
			copy(sheetKey[:], b[next:end])
		case k == K2Publisher || k == K2Network || k == K2SheetKey:
			return publisher, network, sheetKey, bad
		}
		off = end
	}
	return publisher, network, sheetKey, nil
}
