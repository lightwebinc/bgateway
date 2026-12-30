//go:build !linux

package linksock

import "syscall"

func setMSS(fd uintptr, mss int) error {
	return syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, syscall.TCP_MAXSEG, mss)
}

func info(uintptr) (Stall, bool) { return Stall{}, false }
