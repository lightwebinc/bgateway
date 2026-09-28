package emit

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net/netip"

	"github.com/lightwebinc/bgateway/internal/policy"
	"github.com/lightwebinc/bgateway/internal/policy/packet"
)

// Rewrite errors. Each is a drop.
var (
	ErrHopExpired = errors.New("emit: hop limit expired")
	ErrNPTSubnet  = errors.New("emit: NPTv6 cannot translate subnet 0xFFFF")
	ErrNPTPrefix  = errors.New("emit: NPTv6 prefixes must be two IPv6 prefixes of one length, /1 to /48")
)

// onesAdd is 16-bit one's complement addition.
func onesAdd(a, b uint16) uint16 {
	s := uint32(a) + uint32(b)
	return uint16(s&0xffff + s>>16)
}

// prefixSum is the one's complement sum of the prefix's 16-bit words, host
// bits zero.
func prefixSum(p netip.Prefix) uint16 {
	a := p.Masked().Addr().As16()
	var s uint16
	for i := 0; i < 8; i++ {
		s = onesAdd(s, binary.BigEndian.Uint16(a[2*i:]))
	}
	return s
}

// NPTv6 is one RFC 6296 mapping between an inside and an outside prefix of
// the same length, /48 or shorter. The checksum-neutral adjustment is added
// to the 16-bit word at bits 48 to 63 (RFC 6296 section 3.4), so the
// interface identifier, and with it any BCA certification, is unchanged.
type NPTv6 struct {
	inside, outside netip.Prefix
	// adjOut is added when translating inside to outside; adjIn the other
	// way. Each is the one's complement difference of the prefix sums.
	adjOut, adjIn uint16
}

// NewNPTv6 builds a mapping.
func NewNPTv6(inside, outside netip.Prefix) (*NPTv6, error) {
	inside, outside = inside.Masked(), outside.Masked()
	if !inside.Addr().Is6() || !outside.Addr().Is6() || inside.Addr().Is4In6() || inside.Bits() != outside.Bits() ||
		inside.Bits() < 1 || inside.Bits() > 48 {
		return nil, fmt.Errorf("%w: %s, %s", ErrNPTPrefix, inside, outside)
	}
	si, so := prefixSum(inside), prefixSum(outside)
	return &NPTv6{inside: inside, outside: outside, adjOut: onesAdd(si, ^so), adjIn: onesAdd(so, ^si)}, nil
}

func translate(a netip.Addr, from, to netip.Prefix, adj uint16) (netip.Addr, bool, error) {
	if !from.Contains(a) {
		return a, false, nil
	}
	b := a.As16()
	w3 := binary.BigEndian.Uint16(b[6:])
	if w3 == 0xffff {
		return a, false, ErrNPTSubnet
	}
	t := to.Addr().As16()
	bits := from.Bits()
	for i := 0; i < 16 && bits > 0; i++ {
		m := byte(0xff)
		if bits < 8 {
			m = byte(0xff) << (8 - bits)
		}
		b[i] = t[i]&m | b[i]&^m
		bits -= 8
	}
	w3 = onesAdd(w3, adj)
	if w3 == 0xffff {
		w3 = 0
	}
	binary.BigEndian.PutUint16(b[6:], w3)
	return netip.AddrFrom16(b), true, nil
}

// Outbound translates an inside address to the outside prefix. ok is false
// when a is not inside.
func (n *NPTv6) Outbound(a netip.Addr) (netip.Addr, bool, error) {
	return translate(a, n.inside, n.outside, n.adjOut)
}

// Inbound translates an outside address back to the inside prefix.
func (n *NPTv6) Inbound(a netip.Addr) (netip.Addr, bool, error) {
	return translate(a, n.outside, n.inside, n.adjIn)
}

// Field names the address an NPTv6 rule rewrites.
type Field uint8

// Fields.
const (
	FieldSrc Field = iota
	FieldDst
)

// NPTRule applies one mapping, inside to outside, to one field.
type NPTRule struct {
	Map   *NPTv6
	Field Field
}

// Rewriter applies a policy's rewrite rules to packets in place.
type Rewriter struct {
	NPT []NPTRule
	// DSCP is written when 0 to 63; -1 leaves it.
	DSCP int
	// DecrementHop decrements the IPv4 TTL or IPv6 hop limit and drops the
	// packet when it would reach zero.
	DecrementHop bool
}

// NewRewriter compiles a policy's rewrite rule.
func NewRewriter(r policy.RewriteRule) (*Rewriter, error) {
	w := &Rewriter{DSCP: -1, DecrementHop: r.DecrementHopLimit == nil || *r.DecrementHopLimit}
	if r.DSCP != nil {
		if *r.DSCP < 0 || *r.DSCP > 63 {
			return nil, fmt.Errorf("emit: dscp %d", *r.DSCP)
		}
		w.DSCP = *r.DSCP
	}
	for _, n := range r.NPTv6 {
		in, err1 := netip.ParsePrefix(n.Inside)
		out, err2 := netip.ParsePrefix(n.Outside)
		if err1 != nil || err2 != nil {
			return nil, fmt.Errorf("%w: %s, %s", ErrNPTPrefix, n.Inside, n.Outside)
		}
		m, err := NewNPTv6(in, out)
		if err != nil {
			return nil, err
		}
		f := FieldSrc
		switch n.Field {
		case "src":
		case "dst":
			f = FieldDst
		default:
			return nil, fmt.Errorf("emit: nptv6 field %q", n.Field)
		}
		w.NPT = append(w.NPT, NPTRule{Map: m, Field: f})
	}
	return w, nil
}

// Apply rewrites pkt in place: NPTv6 (the first rule matching each field),
// DSCP, then the hop-limit decrement. An error is a drop, and pkt may then be
// partly rewritten.
func (w *Rewriter) Apply(pkt []byte) error {
	in, err := packet.Parse(pkt)
	if err != nil {
		return err
	}
	if in.Version == 6 {
		var done [2]bool
		for _, r := range w.NPT {
			if done[r.Field] {
				continue
			}
			off := 8
			a := in.Src
			if r.Field == FieldDst {
				off, a = 24, in.Dst
			}
			na, ok, err := r.Map.Outbound(a)
			if err != nil {
				return err
			}
			if ok {
				b := na.As16()
				copy(pkt[off:off+16], b[:])
				done[r.Field] = true
			}
		}
		if w.DSCP >= 0 {
			tc := pkt[0]&0x0f<<4 | pkt[1]>>4
			tc = byte(w.DSCP)<<2 | tc&0x03
			pkt[0] = 0x60 | tc>>4
			pkt[1] = tc<<4 | pkt[1]&0x0f
		}
		if w.DecrementHop {
			if pkt[7] <= 1 {
				return ErrHopExpired
			}
			pkt[7]--
		}
		return nil
	}
	if w.DSCP >= 0 {
		pkt[1] = byte(w.DSCP)<<2 | pkt[1]&0x03
	}
	if w.DecrementHop {
		if pkt[8] <= 1 {
			return ErrHopExpired
		}
		pkt[8]--
	}
	ihl := in.L4
	binary.BigEndian.PutUint16(pkt[10:], 0)
	binary.BigEndian.PutUint16(pkt[10:], ^uint16(packet.Checksum16(0, pkt[:ihl])))
	return nil
}
