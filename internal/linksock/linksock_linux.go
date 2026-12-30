//go:build linux

package linksock

import "golang.org/x/sys/unix"

func setMSS(fd uintptr, mss int) error {
	return unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_MAXSEG, mss)
}

func info(fd uintptr) (Stall, bool) {
	ti, err := unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO)
	if err != nil {
		return Stall{}, false
	}
	return Stall{Unacked: ti.Unacked, Retrans: ti.Total_retrans, Sent: ti.Bytes_sent, Acked: ti.Bytes_acked, MSS: ti.Snd_mss, PMTU: ti.Pmtu}, true
}
