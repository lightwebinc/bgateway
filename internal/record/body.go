package record

import (
	"encoding/binary"
	"fmt"

	"github.com/lightwebinc/bcommon/cbor"
	bguard "github.com/lightwebinc/bcommon/guard"
)

// EncodePackets is the body of payload type 1 before sealing: a CBOR array
// of 1 to MaxPackets byte strings, each one IP packet of 1 to MaxPacketSize
// bytes, then pad zero bytes.
func EncodePackets(packets [][]byte, pad int) ([]byte, error) {
	if len(packets) < 1 || len(packets) > MaxPackets {
		return nil, fmt.Errorf("%w: %d packets (1 to %d)", ErrBounds, len(packets), MaxPackets)
	}
	if pad < 0 {
		return nil, fmt.Errorf("%w: negative padding", ErrBounds)
	}
	vals := make([]cbor.Value, len(packets))
	for i, p := range packets {
		if len(p) < 1 || len(p) > MaxPacketSize {
			return nil, fmt.Errorf("%w: packet %d is %d bytes (1 to %d)", ErrBounds, i, len(p), MaxPacketSize)
		}
		vals[i] = p
	}
	b, err := cbor.Encode(vals)
	if err != nil {
		return nil, fmt.Errorf("record: encode packets: %w", err)
	}
	if pad > MaxRecordSize-len(b) {
		return nil, fmt.Errorf("%w: body of %d bytes and %d of padding", ErrTooLarge, len(b), pad)
	}
	return append(b, make([]byte, pad)...), nil
}

// DecodePackets reads the body of payload type 1: the array, then zero or
// more zero bytes and nothing else. The packets do not alias b.
func DecodePackets(b []byte) ([][]byte, error) {
	if len(b) == 0 || len(b) > MaxRecordSize {
		return nil, fmt.Errorf("%w: body of %d bytes", ErrBounds, len(b))
	}
	if b[0]>>5 != 4 {
		return nil, fmt.Errorf("%w: the body is not an array", ErrShape)
	}
	n, err := guard(b)
	if err != nil {
		return nil, err
	}
	for _, z := range b[n:] {
		if z != 0 {
			return nil, fmt.Errorf("%w: padding that is not zero", ErrMalformed)
		}
	}
	v, err := cbor.DecodeValue(b[:n])
	if err != nil {
		return nil, classify(err)
	}
	arr, ok := v.([]cbor.Value)
	if !ok || len(arr) < 1 {
		return nil, fmt.Errorf("%w: %d packets (1 to %d)", ErrBounds, len(arr), MaxPackets)
	}
	out := make([][]byte, len(arr))
	for i, e := range arr {
		p, ok := e.([]byte)
		if !ok {
			return nil, fmt.Errorf("%w: packet %d is %T", ErrShape, i, e)
		}
		if len(p) < 1 || len(p) > MaxPacketSize {
			return nil, fmt.Errorf("%w: packet %d is %d bytes (1 to %d)", ErrBounds, i, len(p), MaxPacketSize)
		}
		out[i] = p
	}
	return out, nil
}

// OfferLen is the length of a key offer: the body of payload type 2.
const OfferLen = 1 + 33 + 4

// OfferVersion is the offer's version byte.
const OfferVersion = 1

// Offer is a key offer: a gateway's one-time key for sealed traffic to it on
// the record's network, until NotAfter (unix seconds).
type Offer struct {
	OneTime  [33]byte
	NotAfter uint32
}

// Bytes is the offer's encoding: the version, the key, NotAfter big-endian.
func (o Offer) Bytes() []byte {
	b := make([]byte, 0, OfferLen)
	b = append(b, OfferVersion)
	b = append(b, o.OneTime[:]...)
	return binary.BigEndian.AppendUint32(b, o.NotAfter)
}

// ParseOffer reads an offer. The key must be a key in its one encoding.
func ParseOffer(b []byte) (Offer, error) {
	var o Offer
	if len(b) != OfferLen || b[0] != OfferVersion {
		return o, fmt.Errorf("%w: not a version %d offer of %d bytes", ErrField, OfferVersion, OfferLen)
	}
	copy(o.OneTime[:], b[1:34])
	if _, err := bguard.ParsePubKey(o.OneTime[:]); err != nil {
		return o, fmt.Errorf("%w: offer key: %v", ErrField, err)
	}
	o.NotAfter = binary.BigEndian.Uint32(b[34:])
	return o, nil
}
