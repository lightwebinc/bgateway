// Package pktinfo summarises an inner IP packet in one short phrase for the
// -trace lines of bgw-pub and bgw-router, so a person watching can tell a
// ping from a UDP datagram without a packet capture.
package pktinfo

import (
	"encoding/binary"
	"fmt"
	"net/netip"
)

// Summary is "PROTO SRC > DST" plus the ICMPv6 echo id and seq, or the UDP
// and TCP ports. It never fails: a packet it cannot read is described by
// its version and length.
func Summary(pkt []byte) string {
	if len(pkt) < 40 || pkt[0]>>4 != 6 {
		if len(pkt) > 0 {
			return fmt.Sprintf("IPv%d packet, %d bytes", pkt[0]>>4, len(pkt))
		}
		return "empty packet"
	}
	src := netip.AddrFrom16([16]byte(pkt[8:24]))
	dst := netip.AddrFrom16([16]byte(pkt[24:40]))
	l4 := pkt[40:]
	switch nh := pkt[6]; {
	case nh == 58 && len(l4) >= 8:
		kind := map[byte]string{128: "echo-request", 129: "echo-reply", 133: "router-solicit", 135: "neighbor-solicit", 136: "neighbor-advert", 143: "mld-report"}[l4[0]]
		if kind == "" {
			kind = fmt.Sprintf("type %d", l4[0])
		}
		if l4[0] == 128 || l4[0] == 129 {
			return fmt.Sprintf("ICMPv6 %s %s > %s id=%d seq=%d", kind, src, dst, binary.BigEndian.Uint16(l4[4:]), binary.BigEndian.Uint16(l4[6:]))
		}
		return fmt.Sprintf("ICMPv6 %s %s > %s", kind, src, dst)
	case (nh == 17 || nh == 6) && len(l4) >= 4:
		proto := map[byte]string{17: "UDP", 6: "TCP"}[nh]
		return fmt.Sprintf("%s [%s]:%d > [%s]:%d, %d bytes", proto, src, binary.BigEndian.Uint16(l4), dst, binary.BigEndian.Uint16(l4[2:]), len(pkt))
	default:
		return fmt.Sprintf("next-header %d %s > %s, %d bytes", nh, src, dst, len(pkt))
	}
}
