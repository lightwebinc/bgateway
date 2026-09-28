// Package packet parses the headers of one raw inner IP packet (IPv4 or
// IPv6, no link header) for policy and rewriting. Every length a header
// declares is bounded against the bytes present before it is used; nothing
// is allocated.
package packet

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net/netip"
)

// Errors.
var (
	ErrShort    = errors.New("packet: truncated")
	ErrVersion  = errors.New("packet: not IPv4 or IPv6")
	ErrLength   = errors.New("packet: declared length is not the packet's length")
	ErrHeader   = errors.New("packet: malformed header")
	ErrChecksum = errors.New("packet: IPv4 header checksum")
	ErrExt      = errors.New("packet: too many IPv6 extension headers")
)

// MaxExtHeaders bounds the IPv6 extension-header walk.
const MaxExtHeaders = 8

// IP protocol numbers the parser knows.
const (
	ProtoHopByHop = 0
	ProtoICMP     = 1
	ProtoTCP      = 6
	ProtoUDP      = 17
	ProtoRouting  = 43
	ProtoFragment = 44
	ProtoAH       = 51
	ProtoICMPv6   = 58
	ProtoNoNext   = 59
	ProtoDstOpts  = 60
	ProtoSCTP     = 132
	ProtoUDPLite  = 136
)

// Info is what policy and rewriting need from a packet.
type Info struct {
	Version uint8
	Src     netip.Addr
	Dst     netip.Addr
	// Proto is the upper-layer protocol, after any IPv6 extension headers.
	Proto uint8
	// L4 is the offset of the upper-layer header.
	L4 int
	// HopLimit is the IPv4 TTL or the IPv6 hop limit.
	HopLimit uint8
	// Fragment is set for any fragment; Later for one past the first.
	Fragment bool
	Later    bool
	// HasPorts is set when the upper layer carries ports and they are
	// present (never for a later fragment).
	HasPorts bool
	SrcPort  uint16
	DstPort  uint16
	// SourceRouted is set when the packet names a later destination than its
	// header's: an IPv6 Routing header with segments left above 0, or an
	// IPv4 Loose or Strict Source Route option. Dst is then not the final
	// destination.
	SourceRouted bool
}

func hasPorts(proto uint8) bool {
	switch proto {
	case ProtoTCP, ProtoUDP, ProtoSCTP, ProtoUDPLite, 33 /* DCCP */ :
		return true
	}
	return false
}

// Parse reads b's headers. b must be exactly one packet: its declared total
// (IPv4) or payload (IPv6) length must match len(b).
func Parse(b []byte) (Info, error) {
	if len(b) < 1 {
		return Info{}, ErrShort
	}
	switch b[0] >> 4 {
	case 4:
		return parse4(b)
	case 6:
		return parse6(b)
	}
	return Info{}, ErrVersion
}

// Checksum16 is the Internet checksum (RFC 1071) of b, not complemented,
// folded to 16 bits, added to initial.
func Checksum16(initial uint32, b []byte) uint32 {
	s := initial
	for len(b) >= 2 {
		s += uint32(binary.BigEndian.Uint16(b))
		b = b[2:]
	}
	if len(b) == 1 {
		s += uint32(b[0]) << 8
	}
	for s > 0xffff {
		s = s&0xffff + s>>16
	}
	return s
}

func parse4(b []byte) (Info, error) {
	if len(b) < 20 {
		return Info{}, ErrShort
	}
	ihl := int(b[0]&0x0f) * 4
	if ihl < 20 || ihl > len(b) {
		return Info{}, fmt.Errorf("%w: IHL %d", ErrHeader, ihl)
	}
	if int(binary.BigEndian.Uint16(b[2:])) != len(b) {
		return Info{}, fmt.Errorf("%w: total length %d, have %d", ErrLength, binary.BigEndian.Uint16(b[2:]), len(b))
	}
	if Checksum16(0, b[:ihl]) != 0xffff {
		return Info{}, ErrChecksum
	}
	in := Info{
		Version:  4,
		Src:      netip.AddrFrom4([4]byte(b[12:16])),
		Dst:      netip.AddrFrom4([4]byte(b[16:20])),
		Proto:    b[9],
		L4:       ihl,
		HopLimit: b[8],
	}
	sr, err := sourceRoute4(b[20:ihl])
	if err != nil {
		return Info{}, err
	}
	in.SourceRouted = sr
	frag := binary.BigEndian.Uint16(b[6:])
	off := frag & 0x1fff
	in.Fragment = frag&0x2000 != 0 || off != 0
	in.Later = off != 0
	return ports(b, in)
}

func parse6(b []byte) (Info, error) {
	if len(b) < 40 {
		return Info{}, ErrShort
	}
	if int(binary.BigEndian.Uint16(b[4:]))+40 != len(b) {
		return Info{}, fmt.Errorf("%w: payload length %d, have %d", ErrLength, binary.BigEndian.Uint16(b[4:]), len(b)-40)
	}
	in := Info{
		Version:  6,
		Src:      netip.AddrFrom16([16]byte(b[8:24])),
		Dst:      netip.AddrFrom16([16]byte(b[24:40])),
		HopLimit: b[7],
	}
	next, off := b[6], 40
	for i := 0; ; i++ {
		switch next {
		case ProtoHopByHop, ProtoRouting, ProtoDstOpts, ProtoFragment, ProtoAH, 135, 139, 140:
		default:
			in.Proto, in.L4 = next, off
			return ports(b, in)
		}
		if i >= MaxExtHeaders {
			return Info{}, ErrExt
		}
		if next == ProtoHopByHop && i != 0 {
			return Info{}, fmt.Errorf("%w: hop-by-hop options not first", ErrHeader)
		}
		if len(b)-off < 8 {
			return Info{}, ErrShort
		}
		var n int
		switch next {
		case ProtoFragment:
			n = 8
			fo := binary.BigEndian.Uint16(b[off+2:])
			in.Fragment = true
			in.Later = fo>>3 != 0
		case ProtoAH:
			n = (int(b[off+1]) + 2) * 4
		case ProtoRouting:
			n = (int(b[off+1]) + 1) * 8
			if b[off+3] != 0 {
				in.SourceRouted = true
			}
		default:
			n = (int(b[off+1]) + 1) * 8
		}
		if n > len(b)-off {
			return Info{}, ErrShort
		}
		next = b[off]
		off += n
	}
}

// IPv4 option types that route a packet through listed hops.
const (
	optEnd  = 0x00
	optNOP  = 0x01
	optLSRR = 0x83
	optSSRR = 0x89
)

// sourceRoute4 walks the IPv4 options and reports a Loose or Strict Source
// Route option. Every option length is bounded against the bytes present.
func sourceRoute4(opts []byte) (bool, error) {
	sr := false
	for i := 0; i < len(opts); {
		switch opts[i] {
		case optEnd:
			return sr, nil
		case optNOP:
			i++
			continue
		}
		if len(opts)-i < 2 {
			return false, fmt.Errorf("%w: option 0x%02x truncated", ErrHeader, opts[i])
		}
		n := int(opts[i+1])
		if n < 2 || n > len(opts)-i {
			return false, fmt.Errorf("%w: option 0x%02x length %d", ErrHeader, opts[i], n)
		}
		if opts[i] == optLSRR || opts[i] == optSSRR {
			sr = true
		}
		i += n
	}
	return sr, nil
}

func ports(b []byte, in Info) (Info, error) {
	if !hasPorts(in.Proto) || in.Later {
		return in, nil
	}
	if len(b)-in.L4 < 4 {
		if in.Fragment {
			return in, nil
		}
		return Info{}, fmt.Errorf("%w: upper-layer header", ErrShort)
	}
	in.HasPorts = true
	in.SrcPort = binary.BigEndian.Uint16(b[in.L4:])
	in.DstPort = binary.BigEndian.Uint16(b[in.L4+2:])
	return in, nil
}
