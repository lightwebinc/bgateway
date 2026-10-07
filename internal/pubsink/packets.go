package pubsink

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net/netip"

	"github.com/lightwebinc/bgateway/internal/record"
)

// IPv6/UDP header sizes.
const (
	IPv6HeaderSize = 40
	UDPHeaderSize  = 8
	// MinSyntheticSize is the smallest synthetic packet: the two headers and
	// an 8-byte sequence number in the payload.
	MinSyntheticSize = IPv6HeaderSize + UDPHeaderSize + 8
)

// StandardSizes are the harness's synthetic packet sizes: a telemetry-sized packet,
// a mid-size one, and the IPv6 minimum MTU.
var StandardSizes = []int{64, 512, 1280}

// ErrPacket reports a packet that is not a well-formed IPv6/UDP packet.
var ErrPacket = errors.New("pubsink: not a valid IPv6/UDP packet")

// Documentation-range defaults (RFC 3849) for synthetic packets.
var (
	DefaultSrc = netip.MustParseAddr("2001:db8::1")
	DefaultDst = netip.MustParseAddr("2001:db8::2")
)

// SyntheticSource makes fixed-size IPv6/UDP packets with valid UDP
// checksums. The first 8 payload bytes are a big-endian sequence number,
// the rest a fixed fill, so every packet is distinct and reproducible.
type SyntheticSource struct {
	Size             int
	Src, Dst         netip.Addr
	SrcPort, DstPort uint16
	HopLimit         uint8
	n                uint64
}

// NewSyntheticSource returns a source of size-byte packets between the
// documentation-range defaults, ports 40000 to 4789 (any fixed pair would do).
func NewSyntheticSource(size int) (*SyntheticSource, error) {
	if size < MinSyntheticSize || size > record.MaxPacketSize {
		return nil, fmt.Errorf("%w: size %d outside %d to %d", ErrPacketSize, size, MinSyntheticSize, record.MaxPacketSize)
	}
	return &SyntheticSource{Size: size, Src: DefaultSrc, Dst: DefaultDst, SrcPort: 40000, DstPort: 4789, HopLimit: 64}, nil
}

// Count is the number of packets made so far.
func (s *SyntheticSource) Count() uint64 { return s.n }

// Next returns a fresh packet.
func (s *SyntheticSource) Next() []byte {
	p := make([]byte, s.Size)
	payloadLen := s.Size - IPv6HeaderSize
	p[0] = 0x60 // version 6, traffic class 0, flow label 0
	binary.BigEndian.PutUint16(p[4:6], uint16(payloadLen))
	p[6] = 17 // UDP
	p[7] = s.HopLimit
	src, dst := s.Src.As16(), s.Dst.As16()
	copy(p[8:24], src[:])
	copy(p[24:40], dst[:])
	u := p[IPv6HeaderSize:]
	binary.BigEndian.PutUint16(u[0:2], s.SrcPort)
	binary.BigEndian.PutUint16(u[2:4], s.DstPort)
	binary.BigEndian.PutUint16(u[4:6], uint16(payloadLen))
	binary.BigEndian.PutUint64(u[8:16], s.n)
	for i := 16; i < len(u); i++ {
		u[i] = byte(i)
	}
	binary.BigEndian.PutUint16(u[6:8], udp6Checksum(p))
	s.n++
	return p
}

// udp6Checksum computes the UDP checksum of an IPv6/UDP packet whose
// checksum field is zero (RFC 8200 section 8.1 pseudo-header). A computed
// zero is sent as 0xffff.
func udp6Checksum(p []byte) uint16 {
	u := p[IPv6HeaderSize:]
	var sum uint32
	sum = add16(sum, p[8:40]) // source and destination
	sum += uint32(len(u))>>16 + uint32(len(u))&0xffff
	sum += 17
	sum = add16(sum, u)
	c := ^fold(sum)
	if c == 0 {
		c = 0xffff
	}
	return c
}

func add16(sum uint32, b []byte) uint32 {
	for len(b) >= 2 {
		sum += uint32(b[0])<<8 | uint32(b[1])
		b = b[2:]
		if sum > 0xffff0000 {
			sum = sum&0xffff + sum>>16
		}
	}
	if len(b) == 1 {
		sum += uint32(b[0]) << 8
	}
	return sum
}

func fold(sum uint32) uint16 {
	for sum > 0xffff {
		sum = sum&0xffff + sum>>16
	}
	return uint16(sum)
}

// CheckUDP6 verifies that p is one complete IPv6 packet carrying UDP
// directly (no extension headers) with consistent lengths and a correct
// checksum.
func CheckUDP6(p []byte) error {
	if len(p) < IPv6HeaderSize+UDPHeaderSize {
		return fmt.Errorf("%w: %d bytes", ErrPacket, len(p))
	}
	if p[0]>>4 != 6 {
		return fmt.Errorf("%w: version %d", ErrPacket, p[0]>>4)
	}
	if int(binary.BigEndian.Uint16(p[4:6])) != len(p)-IPv6HeaderSize {
		return fmt.Errorf("%w: payload length field disagrees", ErrPacket)
	}
	if p[6] != 17 {
		return fmt.Errorf("%w: next header %d", ErrPacket, p[6])
	}
	u := p[IPv6HeaderSize:]
	if int(binary.BigEndian.Uint16(u[4:6])) != len(u) {
		return fmt.Errorf("%w: UDP length field disagrees", ErrPacket)
	}
	if binary.BigEndian.Uint16(u[6:8]) == 0 {
		return fmt.Errorf("%w: zero UDP checksum is not allowed on IPv6", ErrPacket)
	}
	// With the checksum in place the one's-complement sum over pseudo-header
	// and datagram is 0xffff.
	var sum uint32
	sum = add16(sum, p[8:40])
	sum += uint32(len(u))>>16 + uint32(len(u))&0xffff
	sum += 17
	sum = add16(sum, u)
	if fold(sum) != 0xffff {
		return fmt.Errorf("%w: bad UDP checksum", ErrPacket)
	}
	return nil
}

// SetSource rewrites an IPv6/UDP packet's source address to src and
// recomputes its UDP checksum. The packet must be IPv6 carrying UDP directly
// (no extension headers) with a payload length that matches, the shape
// SyntheticSource makes; anything else is refused unchanged.
func SetSource(p []byte, src netip.Addr) error {
	if !src.Is6() || src.Is4In6() {
		return fmt.Errorf("%w: source %v is not an IPv6 address", ErrPacket, src)
	}
	if len(p) < IPv6HeaderSize+UDPHeaderSize || p[0]>>4 != 6 || p[6] != 17 ||
		int(binary.BigEndian.Uint16(p[4:6])) != len(p)-IPv6HeaderSize {
		return fmt.Errorf("%w: only an IPv6 packet carrying UDP directly can take a certified source", ErrPacket)
	}
	a := src.As16()
	copy(p[8:24], a[:])
	u := p[IPv6HeaderSize:]
	u[6], u[7] = 0, 0
	binary.BigEndian.PutUint16(u[6:8], udp6Checksum(p))
	return nil
}
