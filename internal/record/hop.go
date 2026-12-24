package record

import (
	"encoding/binary"
	"fmt"

	bguard "github.com/lightwebinc/bcommon/guard"
)

// The hop carrier (payload type 5): what a station sends to its neighbor on
// a hop link when the batch inside is another gateway's, on its way through
// transit. Its record is the station's own, sealed to the neighbor under
// suite 1 like any batch of a link; the body, before sealing, is a fixed
// header and one frame of the end-to-end stream between two gateways:
//
//	offset  size  field
//	0       1     version      0x01
//	1       1     hop limit    1 to 255: the links the frame may still cross
//	2       33    origin       the gateway the end-to-end stream is from
//	35      33    destination  the gateway it is for
//	68      33    previous     whoever sent the frame to the station now
//	                           sending it: the origin on the first two links
//	101     8     stream       the end-to-end stream's number, big-endian, not zero
//	109     1     frame kind   1 a sheet, 2 a carrier, 3 "send me this sheet"
//	110     n     object       the frame's object: 1 or more bytes; 32 for kind 3
//
// The origin's carrier travels unchanged inside, sealed end to end to the
// destination; a station checks it, never opens it. The previous key names
// one link back from the last: with it a gateway or station refuses a frame
// it passed on itself. Version 1 carries no more of the path.

// TypeHop is the payload type of a hop carrier. It is always sealed.
const TypeHop uint8 = 5

// Sizes of the hop carrier's body.
const (
	HopVersion = 1
	HopHeader  = 110
	// MaxHopObject bounds the frame object a hop carrier holds: its record,
	// sealed and encoded, stays within MaxRecordSize.
	MaxHopObject = MaxRecordSize - 1024
	// Frame kinds a hop carrier may hold: those of the link (package link),
	// and no other.
	HopSheet     = 1
	HopCarrier   = 2
	HopNeedSheet = 3
)

// Hop is the body of a hop carrier.
type Hop struct {
	Limit       uint8
	Origin      [33]byte
	Destination [33]byte
	Previous    [33]byte
	Stream      uint64
	Kind        uint8
	Object      []byte
}

func (h *Hop) check() error {
	switch {
	case h.Limit == 0:
		return fmt.Errorf("%w: hop limit 0", ErrField)
	case h.Stream == 0:
		return fmt.Errorf("%w: stream 0", ErrField)
	case h.Origin == h.Destination:
		return fmt.Errorf("%w: the origin is the destination", ErrField)
	case h.Kind != HopSheet && h.Kind != HopCarrier && h.Kind != HopNeedSheet:
		return fmt.Errorf("%w: frame kind %d", ErrField, h.Kind)
	case len(h.Object) == 0 || len(h.Object) > MaxHopObject:
		return fmt.Errorf("%w: an object of %d bytes (1 to %d)", ErrBounds, len(h.Object), MaxHopObject)
	case h.Kind == HopNeedSheet && len(h.Object) != 32:
		return fmt.Errorf("%w: a sheet asked for by %d bytes, not 32", ErrField, len(h.Object))
	}
	for _, k := range [][33]byte{h.Origin, h.Destination, h.Previous} {
		if _, err := bguard.ParsePubKey(k[:]); err != nil {
			return fmt.Errorf("%w: a key of the hop carrier: %v", ErrField, err)
		}
	}
	return nil
}

// Bytes encodes the body, or says why it cannot.
func (h *Hop) Bytes() ([]byte, error) {
	if err := h.check(); err != nil {
		return nil, err
	}
	b := make([]byte, HopHeader, HopHeader+len(h.Object))
	b[0], b[1] = HopVersion, h.Limit
	copy(b[2:], h.Origin[:])
	copy(b[35:], h.Destination[:])
	copy(b[68:], h.Previous[:])
	binary.BigEndian.PutUint64(b[101:], h.Stream)
	b[109] = h.Kind
	return append(b, h.Object...), nil
}

// ParseHop reads a hop carrier's body. Every key must be a valid key in its
// one encoding. The object does not alias b.
func ParseHop(b []byte) (Hop, error) {
	var h Hop
	if len(b) <= HopHeader {
		return h, fmt.Errorf("%w: a hop carrier of %d bytes", ErrBounds, len(b))
	}
	if b[0] != HopVersion {
		return h, fmt.Errorf("%w: hop carrier version %d", ErrField, b[0])
	}
	h.Limit = b[1]
	copy(h.Origin[:], b[2:35])
	copy(h.Destination[:], b[35:68])
	copy(h.Previous[:], b[68:101])
	h.Stream = binary.BigEndian.Uint64(b[101:109])
	h.Kind = b[109]
	h.Object = append([]byte(nil), b[HopHeader:]...)
	if err := h.check(); err != nil {
		return Hop{}, err
	}
	return h, nil
}
