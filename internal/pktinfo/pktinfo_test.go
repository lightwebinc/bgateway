package pktinfo

import (
	"net/netip"
	"strings"
	"testing"
)

func packet(nh byte, l4 []byte) []byte {
	p := make([]byte, 40, 40+len(l4))
	p[0], p[6], p[7] = 0x60, nh, 64
	s, d := netip.MustParseAddr("2001:db8:a::1").As16(), netip.MustParseAddr("2001:db8:b::1").As16()
	copy(p[8:], s[:])
	copy(p[24:], d[:])
	return append(p, l4...)
}

func TestSummary(t *testing.T) {
	for _, tc := range []struct {
		pkt  []byte
		want string
	}{
		{packet(58, []byte{128, 0, 0, 0, 0, 7, 0, 3}), "ICMPv6 echo-request 2001:db8:a::1 > 2001:db8:b::1 id=7 seq=3"},
		{packet(58, []byte{129, 0, 0, 0, 0, 7, 0, 3}), "ICMPv6 echo-reply 2001:db8:a::1 > 2001:db8:b::1 id=7 seq=3"},
		{packet(58, []byte{135, 0, 0, 0, 0, 0, 0, 0}), "ICMPv6 neighbor-solicit"},
		{packet(17, []byte{0x1f, 0x90, 0x23, 0x28, 0, 8, 0, 0}), "UDP [2001:db8:a::1]:8080 > [2001:db8:b::1]:9000, 48 bytes"},
		{packet(50, nil), "next-header 50"},
		{[]byte{0x45, 0, 0, 20}, "IPv4 packet, 4 bytes"},
		{packet(58, []byte{128})[:41], "next-header 58"},
		{nil, "empty packet"},
	} {
		if got := Summary(tc.pkt); !strings.HasPrefix(got, tc.want) {
			t.Errorf("Summary = %q, want prefix %q", got, tc.want)
		}
	}
}
