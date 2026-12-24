package record

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"time"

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

// OfferRefLen is the length of the name of an offer inside another offer:
// seal.OfferRefLen.
const OfferRefLen = 16

// OfferLen is the length of a key offer: the body of payload type 2.
const OfferLen = 1 + 33 + 33 + OfferRefLen + 4

// OfferVersion is the offer's version byte.
const OfferVersion = 2

// Offer is a key offer: a gateway's one-time key for sealed traffic to it on
// the record's network, until NotAfter (unix seconds). It is made out to one
// gateway, Receiver, and no other takes it: the record that carries it is
// signed, so nobody can make it out to someone else. Answers names the
// receiver's offer this one was made after (seal.OfferRef of its one-time
// key), or is zero: an offer that answers one of mine was made by a peer
// that had read it.
type Offer struct {
	OneTime  [33]byte
	Receiver [33]byte
	Answers  [OfferRefLen]byte
	NotAfter uint32
}

// Bytes is the offer's encoding: the version, the one-time key, the
// receiver's identity key, Answers, NotAfter big-endian.
func (o Offer) Bytes() []byte {
	b := make([]byte, 0, OfferLen)
	b = append(b, OfferVersion)
	b = append(b, o.OneTime[:]...)
	b = append(b, o.Receiver[:]...)
	b = append(b, o.Answers[:]...)
	return binary.BigEndian.AppendUint32(b, o.NotAfter)
}

// ParseOffer reads an offer. Each key must be a key in its one encoding.
func ParseOffer(b []byte) (Offer, error) {
	var o Offer
	if len(b) != OfferLen || b[0] != OfferVersion {
		return o, fmt.Errorf("%w: not a version %d offer of %d bytes", ErrField, OfferVersion, OfferLen)
	}
	copy(o.OneTime[:], b[1:34])
	if _, err := bguard.ParsePubKey(o.OneTime[:]); err != nil {
		return o, fmt.Errorf("%w: offer key: %v", ErrField, err)
	}
	copy(o.Receiver[:], b[34:67])
	if _, err := bguard.ParsePubKey(o.Receiver[:]); err != nil {
		return o, fmt.Errorf("%w: offer receiver: %v", ErrField, err)
	}
	copy(o.Answers[:], b[67:67+OfferRefLen])
	o.NotAfter = binary.BigEndian.Uint32(b[67+OfferRefLen:])
	return o, nil
}

// A probe: the body of payload type 4 before sealing. Its first byte says
// which it is; a reader ignores the bytes after it, and skips a first byte
// it does not know.
const (
	// ProbeAsk asks the peer for a sign of life.
	ProbeAsk byte = 1
	// ProbeAnswer is that sign. It is never answered.
	ProbeAnswer byte = 2
	// MaxProbe bounds a probe's body.
	MaxProbe = 64
)

// KOfferProbe is the key of the batch record under which the record of an
// offer states its sender's probe interval, in milliseconds, as an unsigned
// integer. It is one of the keys a reader may ignore: an offer without it
// comes from a gateway that sends and answers no probe.
const KOfferProbe = 10

// OfferProbe is what an offer's record holds under KOfferProbe for the
// interval d.
func OfferProbe(d time.Duration) map[uint64]RawMessage {
	raw, _ := cbor.Encode(uint64(d.Milliseconds())) //nolint:gosec // an interval is not negative
	return map[uint64]RawMessage{KOfferProbe: raw}
}

// OfferedProbe is the probe interval the record of an offer states, and
// whether it states one.
func OfferedProbe(r *Batch) (time.Duration, bool) {
	v, err := unknownValue(r.Unknown[KOfferProbe])
	if err != nil {
		return 0, false
	}
	ms, ok := v.(uint64)
	// A larger count would wrap as a duration, and could land in bounds.
	if !ok || ms > uint64(math.MaxInt64/int64(time.Millisecond)) {
		return 0, false
	}
	return time.Duration(ms) * time.Millisecond, true //nolint:gosec // bounded above
}

// Probe is the body of a probe that asks, or of its answer.
func Probe(kind byte) []byte { return []byte{kind} }

// ParseProbe reads a probe's body: which it is.
func ParseProbe(b []byte) (byte, error) {
	if len(b) < 1 || len(b) > MaxProbe {
		return 0, fmt.Errorf("%w: a probe of %d bytes, 1 to %d", ErrBounds, len(b), MaxProbe)
	}
	return b[0], nil
}

// A handover: the body of payload type 3 before sealing. A sender gives one
// member, over the sealed link with it, the secret of one period of its
// topic traffic (docs/topic-sealing.md, section 6.1).
const (
	// HandoverVersion is the handover's version byte.
	HandoverVersion = 1
	// HandSize is the length of a hand secret.
	HandSize = 32
	// HandoverLen is the exact length of a handover.
	HandoverLen = 1 + RunIDSize + 4 + HandSize + 4
)

// Handover is one period's secret: the sender's run, the period (1 or
// more), the hand secret the period's key is derived from, and when the
// period ends (unix seconds).
type Handover struct {
	Run      [RunIDSize]byte
	Period   uint32
	Hand     [HandSize]byte
	NotAfter uint32
}

// KeyRef is the suite 2 key reference of the period the handover is for.
func (h *Handover) KeyRef() [KeyRefSuite2]byte {
	var r [KeyRefSuite2]byte
	copy(r[:], h.Run[:])
	binary.BigEndian.PutUint32(r[RunIDSize:], h.Period)
	return r
}

// Bytes is the handover's encoding: the version, the run id, the period,
// the hand secret, NotAfter, the integers big-endian.
func (h *Handover) Bytes() []byte {
	b := make([]byte, 0, HandoverLen)
	b = append(b, HandoverVersion)
	b = append(b, h.Run[:]...)
	b = binary.BigEndian.AppendUint32(b, h.Period)
	b = append(b, h.Hand[:]...)
	return binary.BigEndian.AppendUint32(b, h.NotAfter)
}

// ParseHandover reads a handover: exactly HandoverLen bytes, version 1, a
// period that is not zero.
func ParseHandover(b []byte) (Handover, error) {
	var h Handover
	if len(b) != HandoverLen || b[0] != HandoverVersion {
		return h, fmt.Errorf("%w: not a version %d handover of %d bytes", ErrField, HandoverVersion, HandoverLen)
	}
	copy(h.Run[:], b[1:1+RunIDSize])
	h.Period = binary.BigEndian.Uint32(b[1+RunIDSize:])
	if h.Period == 0 {
		return Handover{}, fmt.Errorf("%w: handover period is zero", ErrField)
	}
	copy(h.Hand[:], b[5+RunIDSize:])
	h.NotAfter = binary.BigEndian.Uint32(b[5+RunIDSize+HandSize:])
	return h, nil
}

// A site state: the body of payload type 5 before sealing. A gateway tells
// each gateway of its own site, over the sealed link with it, which topic
// batches it can open now (docs/site.md, "One forwarder for topic traffic").
const (
	// SiteStateVersion is the site state's version byte.
	SiteStateVersion = 1
	// SiteStateTag is the length of one tag.
	SiteStateTag = 16
	// MaxSiteStateTags bounds the tags of one site state.
	MaxSiteStateTags = 2048
	// siteStateHead is the version byte and the period length.
	siteStateHead = 1 + 4
)

// SiteState is a parsed site state.
type SiteState struct {
	// Period is the network's period as the sender holds it, in seconds.
	Period uint32
	// Tags name what the sender can open, each once, lowest first.
	Tags [][SiteStateTag]byte
}

// Bytes encodes the site state: the version byte, the period length in
// seconds (4 bytes, big-endian), then the tags, 16 bytes each.
func (s *SiteState) Bytes() ([]byte, error) {
	if s.Period == 0 || len(s.Tags) > MaxSiteStateTags {
		return nil, fmt.Errorf("%w: a site state of period %d with %d tags", ErrBounds, s.Period, len(s.Tags))
	}
	b := make([]byte, siteStateHead, siteStateHead+SiteStateTag*len(s.Tags))
	b[0] = SiteStateVersion
	binary.BigEndian.PutUint32(b[1:], s.Period)
	for i := range s.Tags {
		if i > 0 && bytes.Compare(s.Tags[i-1][:], s.Tags[i][:]) >= 0 {
			return nil, fmt.Errorf("%w: site state tags out of order", ErrField)
		}
		b = append(b, s.Tags[i][:]...)
	}
	return b, nil
}

// ParseSiteState reads a site state. Another version, a period of zero, a
// length that is not whole tags, too many tags, and tags that are not in
// rising order are all refused.
func ParseSiteState(b []byte) (SiteState, error) {
	var s SiteState
	switch {
	case len(b) < siteStateHead || (len(b)-siteStateHead)%SiteStateTag != 0 || (len(b)-siteStateHead)/SiteStateTag > MaxSiteStateTags:
		return s, fmt.Errorf("%w: a site state of %d bytes", ErrBounds, len(b))
	case b[0] != SiteStateVersion:
		return s, fmt.Errorf("%w: site state version %d", ErrField, b[0])
	}
	if s.Period = binary.BigEndian.Uint32(b[1:]); s.Period == 0 {
		return s, fmt.Errorf("%w: a site state with no period", ErrField)
	}
	s.Tags = make([][SiteStateTag]byte, (len(b)-siteStateHead)/SiteStateTag)
	for i := range s.Tags {
		copy(s.Tags[i][:], b[siteStateHead+i*SiteStateTag:])
		if i > 0 && bytes.Compare(s.Tags[i-1][:], s.Tags[i][:]) >= 0 {
			return s, fmt.Errorf("%w: site state tags out of order", ErrField)
		}
	}
	return s, nil
}
