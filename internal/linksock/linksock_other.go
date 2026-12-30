//go:build !linux

package linksock

import (
	"errors"
	"syscall"
	"time"
)

// setMSS clamps where the kernel lets it. The BSD kernels (macOS among
// them) take TCP_MAXSEG only at or under the unconnected socket's own
// default (512 or 536 for IPv4, 1024 on macOS for IPv6) and refuse a larger
// one with EINVAL: there the socket is left to path MTU discovery, as with
// a setting of 0, rather than refused.
func setMSS(fd uintptr, mss int) error {
	err := syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, syscall.TCP_MAXSEG, mss)
	if errors.Is(err, syscall.EINVAL) {
		return nil
	}
	return err
}

func info(uintptr) (Stall, bool) { return Stall{}, false }

func setUserTimeout(uintptr, time.Duration) error { return nil }
