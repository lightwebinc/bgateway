package packet

import (
	"encoding/binary"
	"errors"
	"net/netip"
)

// Builders for tests and the lab publisher: whole packets with valid IPv4
// header and upper-layer checksums.

// BuildUDP returns an IPv4 or IPv6 UDP packet from src to dst (both of one
// family) with hop limit hop.
func BuildUDP(src, dst netip.AddrPort, hop uint8, payload []byte) []byte {
	l4 := make([]byte, 8+len(payload))
	binary.BigEndian.PutUint16(l4[0:], src.Port())
	binary.BigEndian.PutUint16(l4[2:], dst.Port())
	binary.BigEndian.PutUint16(l4[4:], uint16(len(l4)))
	copy(l4[8:], payload)
	return build(src.Addr(), dst.Addr(), ProtoUDP, hop, l4, 6)
}

// BuildTCP returns a TCP segment (a bare 20-byte header with flags ACK, then
// payload) from src to dst.
func BuildTCP(src, dst netip.AddrPort, hop uint8, seq uint32, payload []byte) []byte {
	l4 := make([]byte, 20+len(payload))
	binary.BigEndian.PutUint16(l4[0:], src.Port())
	binary.BigEndian.PutUint16(l4[2:], dst.Port())
	binary.BigEndian.PutUint32(l4[4:], seq)
	l4[12] = 5 << 4
	l4[13] = 0x10
	binary.BigEndian.PutUint16(l4[14:], 65535)
	copy(l4[20:], payload)
	return build(src.Addr(), dst.Addr(), ProtoTCP, hop, l4, 16)
}

// build wraps l4 in an IP header and fills the upper-layer checksum at
// csumOff within l4.
func build(src, dst netip.Addr, proto, hop uint8, l4 []byte, csumOff int) []byte {
	var b []byte
	if src.Is4() {
		b = make([]byte, 20+len(l4))
		b[0] = 0x45
		binary.BigEndian.PutUint16(b[2:], uint16(len(b)))
		b[8] = hop
		b[9] = proto
		s, d := src.As4(), dst.As4()
		copy(b[12:], s[:])
		copy(b[16:], d[:])
		binary.BigEndian.PutUint16(b[10:], ^uint16(Checksum16(0, b[:20])))
	} else {
		b = make([]byte, 40+len(l4))
		b[0] = 0x60
		binary.BigEndian.PutUint16(b[4:], uint16(len(l4)))
		b[6] = proto
		b[7] = hop
		s, d := src.As16(), dst.As16()
		copy(b[8:], s[:])
		copy(b[24:], d[:])
	}
	off := len(b) - len(l4)
	copy(b[off:], l4)
	in, _ := Parse(b)
	c := ^uint16(Checksum16(pseudo(in, b), b[off:]))
	if c == 0 && proto == ProtoUDP {
		c = 0xffff
	}
	binary.BigEndian.PutUint16(b[off+csumOff:], c)
	return b
}

// pseudo is the pseudo-header sum for in's upper layer.
func pseudo(in Info, b []byte) uint32 {
	n := len(b) - in.L4
	var s uint32
	if in.Version == 4 {
		s = Checksum16(0, b[12:20])
		s += uint32(in.Proto) + uint32(n)
	} else {
		s = Checksum16(0, b[8:40])
		s += uint32(n>>16) + uint32(n&0xffff) + uint32(in.Proto)
	}
	for s > 0xffff {
		s = s&0xffff + s>>16
	}
	return s
}

// ErrNoChecksum is returned by L4ChecksumValid for a protocol without a
// pseudo-header checksum the function knows.
var ErrNoChecksum = errors.New("packet: no upper-layer checksum to check")

// L4ChecksumValid recomputes nothing: it sums the pseudo-header and the whole
// upper-layer segment, checksum field included, and reports whether the sum
// is 0xFFFF (a valid Internet checksum). It knows TCP, UDP and ICMPv6.
func L4ChecksumValid(b []byte) (bool, error) {
	in, err := Parse(b)
	if err != nil {
		return false, err
	}
	switch in.Proto {
	case ProtoTCP, ProtoUDP, ProtoICMPv6:
	default:
		return false, ErrNoChecksum
	}
	if in.Fragment {
		return false, ErrNoChecksum
	}
	return Checksum16(pseudo(in, b), b[in.L4:]) == 0xffff, nil
}
