//go:build linux

package emit

import (
	"fmt"
	"os"
	"sync/atomic"
	"syscall"
	"unsafe"
)

// Linux TUN constants (linux/if_tun.h).
const (
	tunSetIff = 0x400454ca
	iffTun    = 0x0001
	iffNoPI   = 0x1000
	ifNameSiz = 16
)

// TUN writes inner packets to a Linux TUN device (no packet-information
// header), so they enter the kernel's IP stack as if received on that
// interface. Opening one needs CAP_NET_ADMIN (or a device made persistent
// for this user beforehand); tests do not open one.
type TUN struct {
	f      *os.File
	name   string
	Sent   atomic.Uint64
	Errors atomic.Uint64
}

// OpenTUN attaches to (or creates) the TUN interface name. The descriptor
// is non-blocking under Go's poller, so Close unblocks a pending Read.
func OpenTUN(name string) (*TUN, error) {
	if name == "" || len(name) >= ifNameSiz {
		return nil, fmt.Errorf("emit: TUN name %q must be 1 to %d bytes", name, ifNameSiz-1)
	}
	fd, err := syscall.Open("/dev/net/tun", syscall.O_RDWR|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("emit: /dev/net/tun: %w", err)
	}
	var ifr struct {
		name  [ifNameSiz]byte
		flags uint16
		_     [22]byte
	}
	copy(ifr.name[:], name)
	ifr.flags = iffTun | iffNoPI
	if _, _, e := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), tunSetIff, uintptr(unsafe.Pointer(&ifr))); e != 0 {
		_ = syscall.Close(fd)
		return nil, fmt.Errorf("emit: TUNSETIFF %s: %w", name, e)
	}
	if err := syscall.SetNonblock(fd, true); err != nil {
		_ = syscall.Close(fd)
		return nil, fmt.Errorf("emit: %w", err)
	}
	return &TUN{f: os.NewFile(uintptr(fd), name), name: name}, nil
}

// Name is the interface name.
func (t *TUN) Name() string { return t.name }

// Emit writes one packet.
func (t *TUN) Emit(pkt []byte) error {
	if _, err := t.f.Write(pkt); err != nil {
		t.Errors.Add(1)
		return fmt.Errorf("emit: %w", err)
	}
	t.Sent.Add(1)
	return nil
}

// Read reads one packet the kernel routed into the device (bgw-pub -tun).
func (t *TUN) Read(buf []byte) (int, error) { return t.f.Read(buf) }

// Close detaches from the device.
func (t *TUN) Close() error { return t.f.Close() }
