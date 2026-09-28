package emit

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/lightwebinc/bgateway/internal/policy"
	"github.com/lightwebinc/bgateway/internal/policy/packet"
)

func randPrefix(rng *rand.Rand, bits int) netip.Prefix {
	var a [16]byte
	for i := range a {
		a[i] = byte(rng.Uint32())
	}
	return netip.PrefixFrom(netip.AddrFrom16(a), bits).Masked()
}

// randIn returns a random address inside p. For a prefix of /48 or shorter
// (a translatable one) bits 48 to 63 are never 0xFFFF, the subnet RFC 6296
// refuses.
func randIn(rng *rand.Rand, p netip.Prefix) netip.Addr {
	for {
		var a [16]byte
		for i := range a {
			a[i] = byte(rng.Uint32())
		}
		if rng.IntN(8) == 0 {
			a[6], a[7] = 0, 0 // exercise the subnet-zero case
		}
		if rng.IntN(16) == 0 {
			a[6], a[7] = 0xff, 0xfe
		}
		pa := p.Addr().As16()
		bits := p.Bits()
		for i := 0; i < 16 && bits > 0; i++ {
			m := byte(0xff)
			if bits < 8 {
				m = byte(0xff) << (8 - bits)
			}
			a[i] = pa[i]&m | a[i]&^m
			bits -= 8
		}
		if p.Bits() > 48 || binary.BigEndian.Uint16(a[6:]) != 0xffff {
			return netip.AddrFrom16(a)
		}
	}
}

// withHopByHop inserts an 8-byte hop-by-hop header, so the upper layer is
// not at offset 40.
func withHopByHop(b []byte) []byte {
	out := append(append(append([]byte{}, b[:40]...), b[6], 0, 1, 4, 0, 0, 0, 0), b[40:]...)
	out[6] = packet.ProtoHopByHop
	binary.BigEndian.PutUint16(out[4:], uint16(len(out)-40))
	return out
}

// TestNPTv6ChecksumNeutral is the RFC 6296 property: translating the inner
// source or destination of a TCP, UDP or ICMPv6 packet leaves its
// upper-layer checksum valid WITHOUT recomputing it, for random prefixes of
// every length from /1 to /48 and random addresses inside them, and the
// inbound mapping restores the original address.
func TestNPTv6ChecksumNeutral(t *testing.T) {
	rng := rand.New(rand.NewPCG(6296, 1))
	for i := 0; i < 20000; i++ {
		bits := 1 + rng.IntN(48)
		in, out := randPrefix(rng, bits), randPrefix(rng, bits)
		n, err := NewNPTv6(in, out)
		if err != nil {
			t.Fatal(err)
		}
		inside := randIn(rng, in)
		peer := randIn(rng, randPrefix(rng, 64))
		payload := make([]byte, rng.IntN(300))
		for j := range payload {
			payload[j] = byte(rng.Uint32())
		}
		field := Field(rng.IntN(2))
		src, dst := inside, peer
		if field == FieldDst {
			src, dst = peer, inside
		}
		sp, dp := uint16(rng.Uint32()), uint16(rng.Uint32())
		var pkt []byte
		switch rng.IntN(3) {
		case 0:
			pkt = packet.BuildUDP(netip.AddrPortFrom(src, sp), netip.AddrPortFrom(dst, dp), 64, payload)
		case 1:
			pkt = packet.BuildTCP(netip.AddrPortFrom(src, sp), netip.AddrPortFrom(dst, dp), 64, rng.Uint32(), payload)
		case 2:
			pkt = icmp6Echo(src, dst, payload)
		}
		if rng.IntN(4) == 0 {
			pkt = withHopByHop(pkt)
		}
		if ok, err := packet.L4ChecksumValid(pkt); !ok || err != nil {
			t.Fatalf("iteration %d: generated packet invalid: %v", i, err)
		}
		w := &Rewriter{NPT: []NPTRule{{Map: n, Field: field}}, DSCP: -1}
		before := append([]byte{}, pkt...)
		if err := w.Apply(pkt); err != nil {
			t.Fatalf("iteration %d: %v", i, err)
		}
		info, _ := packet.Parse(pkt)
		got := info.Src
		if field == FieldDst {
			got = info.Dst
		}
		if !out.Contains(got) {
			t.Fatalf("iteration %d: %s not in %s", i, got, out)
		}
		// The interface identifier is unchanged.
		ga, ia := got.As16(), inside.As16()
		if !bytes.Equal(ga[8:], ia[8:]) {
			t.Fatalf("iteration %d: IID changed", i)
		}
		if ok, err := packet.L4ChecksumValid(pkt); !ok || err != nil {
			t.Fatalf("iteration %d: /%d %s -> %s broke the checksum (%v)", i, bits, in, out, err)
		}
		back, ok, err := n.Inbound(got)
		if err != nil || !ok {
			t.Fatalf("iteration %d: inbound %v", i, err)
		}
		if back != inside {
			// 0x0000 and 0xFFFF are the same one's complement value; the
			// translator writes 0x0000, so only that difference is allowed.
			ba := back.As16()
			if !(binary.BigEndian.Uint16(ia[6:]) == 0 && binary.BigEndian.Uint16(ba[6:]) == 0xffff) {
				t.Fatalf("iteration %d: round trip %s -> %s -> %s", i, inside, got, back)
			}
		}
		if bytes.Equal(before, pkt) && in != out {
			t.Fatalf("iteration %d: nothing translated", i)
		}
	}
}

func icmp6Echo(src, dst netip.Addr, payload []byte) []byte {
	l4 := append([]byte{128, 0, 0, 0, 0, 1, 0, 1}, payload...)
	b := make([]byte, 40+len(l4))
	b[0] = 0x60
	binary.BigEndian.PutUint16(b[4:], uint16(len(l4)))
	b[6] = packet.ProtoICMPv6
	b[7] = 64
	s, d := src.As16(), dst.As16()
	copy(b[8:], s[:])
	copy(b[24:], d[:])
	copy(b[40:], l4)
	var ps uint32 = packet.Checksum16(0, b[8:40])
	ps += uint32(len(l4)) + packet.ProtoICMPv6
	c := ^uint16(packet.Checksum16(ps, l4))
	binary.BigEndian.PutUint16(b[42:], c)
	return b
}

func TestNPTv6Refusals(t *testing.T) {
	if _, err := NewNPTv6(netip.MustParsePrefix("2001:db8::/56"), netip.MustParsePrefix("2001:db9::/56")); !errors.Is(err, ErrNPTPrefix) {
		t.Fatal("/56 accepted")
	}
	if _, err := NewNPTv6(netip.MustParsePrefix("2001:db8::/48"), netip.MustParsePrefix("2001:db9::/40")); !errors.Is(err, ErrNPTPrefix) {
		t.Fatal("length mismatch accepted")
	}
	n, _ := NewNPTv6(netip.MustParsePrefix("2001:db8:1::/48"), netip.MustParsePrefix("2001:db8:99::/48"))
	if _, _, err := n.Outbound(netip.MustParseAddr("2001:db8:1:ffff::1")); !errors.Is(err, ErrNPTSubnet) {
		t.Fatal("subnet 0xFFFF translated")
	}
	if _, ok, _ := n.Outbound(netip.MustParseAddr("2001:db8:2::1")); ok {
		t.Fatal("outside address translated")
	}
}

func TestHopLimitAndDSCP(t *testing.T) {
	yes, dscp := true, 46
	w, err := NewRewriter(policy.RewriteRule{DSCP: &dscp, DecrementHopLimit: &yes})
	if err != nil {
		t.Fatal(err)
	}
	v4 := packet.BuildUDP(netip.MustParseAddrPort("192.0.2.1:1"), netip.MustParseAddrPort("198.51.100.1:2"), 2, []byte("x"))
	if err := w.Apply(v4); err != nil {
		t.Fatal(err)
	}
	in, err := packet.Parse(v4) // Parse checks the recomputed header checksum
	if err != nil || in.HopLimit != 1 || v4[1]>>2 != 46 {
		t.Fatalf("ipv4 %+v %v", in, err)
	}
	if ok, _ := packet.L4ChecksumValid(v4); !ok {
		t.Fatal("ipv4 udp checksum broken")
	}
	if err := w.Apply(v4); !errors.Is(err, ErrHopExpired) {
		t.Fatalf("ttl 1: %v", err)
	}
	v6 := packet.BuildUDP(netip.MustParseAddrPort("[2001:db8::1]:1"), netip.MustParseAddrPort("[2001:db8::2]:2"), 1, nil)
	v6[1] |= 0x30 // ECN bits set, must survive
	if err := w.Apply(v6); !errors.Is(err, ErrHopExpired) {
		t.Fatalf("hop 1: %v", err)
	}
	v6[7] = 64
	if err := w.Apply(v6); err != nil {
		t.Fatal(err)
	}
	tc := v6[0]&0x0f<<4 | v6[1]>>4
	if v6[7] != 63 || tc>>2 != 46 || tc&3 != 3 || v6[0]>>4 != 6 {
		t.Fatalf("ipv6 tc %#x hop %d", tc, v6[7])
	}
	no := false
	keep, _ := NewRewriter(policy.RewriteRule{DecrementHopLimit: &no})
	v6[7] = 1
	if err := keep.Apply(v6); err != nil || v6[7] != 1 {
		t.Fatal("decrement off still decremented")
	}
}

func TestUDPEmitterLoopback(t *testing.T) {
	ln, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	u, err := NewUDP(ln.LocalAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	pkt := packet.BuildUDP(netip.MustParseAddrPort("[2001:db8::1]:1"), netip.MustParseAddrPort("[2001:db8::2]:2"), 9, []byte("inner"))
	if err := u.Emit(pkt); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 2048)
	_ = ln.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, err := ln.Read(buf)
	if err != nil || !bytes.Equal(buf[:n], pkt) || u.Sent.Load() != 1 {
		t.Fatalf("received %x, %v", buf[:n], err)
	}
}

func TestStubs(t *testing.T) {
	if err := (NotBuilt{}).Forward("tm_bgw_lab", nil); !errors.Is(err, ErrBEEFThroughNotBuilt) {
		t.Fatal(err)
	}
	if _, err := OpenTUN("a-name-far-too-long-for-linux"); err == nil {
		t.Fatal("long TUN name accepted")
	}
}
