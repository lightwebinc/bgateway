//go:build linux

package linksock

import (
	"context"
	"net"
	"runtime"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestSize(t *testing.T) {
	for setting, want := range map[int]int{0: DefaultMSS, -1: 0, 1400: 1400} {
		if got := Size(setting); got != want {
			t.Errorf("Size(%d) = %d, want %d", setting, got, want)
		}
	}
	if Control(0) != nil {
		t.Error("Control(0) sets something")
	}
}

// mssOf is the segment size a connection sends with.
func mssOf(t *testing.T, c net.Conn) uint32 {
	t.Helper()
	rc, err := c.(*net.TCPConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var mss uint32
	if err := rc.Control(func(fd uintptr) {
		ti, e := unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO)
		if e != nil {
			t.Error(e)
			return
		}
		mss = ti.Snd_mss
	}); err != nil {
		t.Fatal(err)
	}
	return mss
}

// TestClampBothWays: a clamp at either end holds both ends' segments
// under it, since each end keeps to the size the other advertised.
func TestClampBothWays(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name         string
		listen, dial int
	}{{"listener", DefaultMSS, 0}, {"dialer", 0, DefaultMSS}, {"both", DefaultMSS, DefaultMSS}} {
		t.Run(tc.name, func(t *testing.T) {
			ln, err := (&net.ListenConfig{Control: Control(tc.listen)}).Listen(ctx, "tcp", "[::1]:0")
			if err != nil {
				t.Skip("no IPv6 loopback:", err)
			}
			defer ln.Close()
			got := make(chan net.Conn, 1)
			go func() {
				c, err := ln.Accept()
				if err != nil {
					close(got)
					return
				}
				got <- c
			}()
			c, err := (&net.Dialer{Control: Control(tc.dial)}).DialContext(ctx, "tcp", ln.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			s := <-got
			if s == nil {
				t.Fatal("no connection accepted")
			}
			defer s.Close()
			// The segment size carries no TCP options: timestamps take 12
			// bytes of it.
			for who, conn := range map[string]net.Conn{"dialer": c, "listener": s} {
				if mss := mssOf(t, conn); mss > DefaultMSS || mss < DefaultMSS-40 {
					t.Errorf("%s sends segments of %d, want at most %d", who, mss, DefaultMSS)
				}
			}
			if _, stalled := Stalled(c); stalled {
				t.Error("a sound connection reads as stalled")
			}
		})
	}
}

func TestStalledNotTCP(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	if _, stalled := Stalled(a); stalled {
		t.Error("a pipe reads as stalled")
	}
}

// TestMaxMSSApplies: the largest value a setting may hold is one Linux
// takes, so a configuration that passes its check opens its links.
func TestMaxMSSApplies(t *testing.T) {
	ln, err := (&net.ListenConfig{Control: Control(MaxMSS)}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("MaxMSS %d refused: %v", MaxMSS, err)
	}
	_ = ln.Close()
	if _, err := (&net.ListenConfig{Control: Control(MaxMSS + 1)}).Listen(context.Background(), "tcp", "127.0.0.1:0"); err == nil {
		t.Fatalf("%d taken: MaxMSS is not the kernel's bound", MaxMSS+1)
	}
}

func TestHint(t *testing.T) {
	for mss, want := range map[int]string{0: "is 0 here", 1400: "is 1400 here", DefaultMSS: "already held to 1220"} {
		if h := Hint(mss, "link.mss"); !strings.Contains(h, want) {
			t.Errorf("Hint(%d) = %q, want %q in it", mss, h, want)
		}
	}
}

// TestKeepAndHeard: Keep sets the kernel's watch on a connection, and
// Heard and RTO read the kernel's state of it (Linux).
func TestKeepAndHeard(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	got := make(chan net.Conn, 1)
	go func() { c, _ := ln.Accept(); got <- c }()
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	s := <-got
	defer func() { _ = s.Close() }()
	Keep(c)
	if _, err := s.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	h, ok := Heard(c)
	if runtime.GOOS != "linux" {
		if ok {
			t.Fatal("kernel state read off Linux")
		}
		return
	}
	if !ok || h > time.Second {
		t.Fatalf("heard %v ago (%v), want just now", h, ok)
	}
	if r, ok := RTO(c); !ok || r <= 0 {
		t.Fatalf("rto %v %v", r, ok)
	}
	if a, ok := Acked(s); !ok || a != 1 {
		t.Fatalf("acked %d %v, want 1", a, ok)
	}
}

// TestWatchFor: the kernel's watch is Dead, eight RTOs where longer, and
// never past MaxWatch.
func TestWatchFor(t *testing.T) {
	for _, c := range []struct{ rto, want time.Duration }{
		{0, Dead}, {200 * time.Millisecond, Dead}, {time.Second, 8 * time.Second}, {10 * time.Second, MaxWatch},
	} {
		if got := WatchFor(c.rto); got != c.want {
			t.Fatalf("WatchFor(%v) = %v, want %v", c.rto, got, c.want)
		}
	}
}

// TestRetime: the watch set on a connection is the one the kernel holds
// (Linux).
func TestRetime(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("TCP_USER_TIMEOUT is Linux's")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	read := func() int {
		rc, _ := c.(*net.TCPConn).SyscallConn()
		var v int
		_ = rc.Control(func(fd uintptr) { v, _ = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT) })
		return v
	}
	Keep(c)
	if v := read(); v != int(Watch(c)/time.Millisecond) {
		t.Fatalf("after Keep the kernel holds %d ms", v)
	}
	Retime(c, 9*time.Second)
	if v := read(); v != 9000 {
		t.Fatalf("after Retime the kernel holds %d ms, want 9000", v)
	}
}
