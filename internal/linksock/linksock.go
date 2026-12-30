// Package linksock sets up the TCP sockets that carry links between
// gateways, and reads why an opening went unanswered.
//
// A link's first exchange is tens of kilobytes each way in full segments.
// On a path narrower than the hosts' own links, TCP learns the path MTU
// from ICMPv6 "packet too big" (ICMP "fragmentation needed" on IPv4); where
// those are dropped on the way, the full segments never arrive and the
// link never forms. Clamping the segment size (TCP_MAXSEG) before the
// connection opens puts every segment, both ways, under the smallest MTU
// IPv6 allows, whatever the path does with ICMP: the clamp is advertised
// in the SYN and the SYN-ACK, so the peer keeps to it as well.
package linksock

import (
	"fmt"
	"net"
	"syscall"
	"time"
)

const (
	// DefaultMSS is the segment size a link's TCP is held to: the IPv6
	// minimum MTU (1280) less the IPv6 and TCP headers. Every IPv6 path
	// carries it; an IPv4 path of 1260 bytes or more does.
	DefaultMSS = 1220
	// MinMSS and MaxMSS bound an operator's value. Linux refuses a
	// TCP_MAXSEG over 32767.
	MinMSS = 536
	MaxMSS = 32767
)

// Size is the segment size a setting asks for, 0 for none: a setting of
// zero is DefaultMSS, a negative one none.
func Size(setting int) int {
	switch {
	case setting == 0:
		return DefaultMSS
	case setting < 0:
		return 0
	}
	return setting
}

// Control returns the dialer's or listener's Control that sets the segment
// size to mss before the socket connects or listens. With mss 0 it sets
// nothing and the kernel's path MTU discovery alone decides. A listener's
// value is taken by every connection it accepts.
func Control(mss int) func(network, address string, c syscall.RawConn) error {
	if mss <= 0 {
		return nil
	}
	return func(network, _ string, c syscall.RawConn) error {
		if network != "tcp" && network != "tcp4" && network != "tcp6" {
			return nil
		}
		var err error
		if e := c.Control(func(fd uintptr) { err = setMSS(fd, mss) }); e != nil {
			return e
		}
		if err != nil {
			return fmt.Errorf("linksock: segment size %d: %w", mss, err)
		}
		return nil
	}
}

// Hint is what a stalled opening's log line advises, given the segment
// size in force (mss, 0 for none) and the setting that holds it.
func Hint(mss int, setting string) string {
	switch {
	case mss == 0:
		return "A path that drops ICMP \"packet too big\" does this to segments over its MTU, and " + setting + " is 0 here: set it, or let the path pass the ICMP"
	case mss > DefaultMSS:
		return fmt.Sprintf("A path that drops ICMP \"packet too big\" does this to segments over its MTU; %s is %d here, above the %d every IPv6 path carries", setting, mss, DefaultMSS)
	}
	return fmt.Sprintf("The segment size is already held to %d, so the path is narrower still or stopped carrying after the connection opened", mss)
}

// Stall is the state of a connection whose data was sent and not
// acknowledged.
type Stall struct {
	Unacked, Retrans uint32 // segments in flight; retransmissions on the connection
	Sent, Acked      uint64 // bytes sent, and acknowledged
	MSS, PMTU        uint32 // the segment size in use, and the path MTU the kernel holds
	RTO              time.Duration
	// Heard is how long ago the kernel last took a data segment from the
	// peer, whatever the reading end has read.
	Heard time.Duration
}

func (s Stall) String() string {
	return fmt.Sprintf("%d of %d bytes sent acknowledged, %d segments unacknowledged, %d retransmitted, segment size %d, path MTU %d",
		s.Acked, s.Sent, s.Unacked, s.Retrans, s.MSS, s.PMTU)
}

// Stalled reports whether c's sent data sits unacknowledged after
// retransmission: what a path that drops large segments, or the ICMP that
// would explain them, leaves behind. Where the kernel's state cannot be
// read (not TCP, or not Linux) it reports false.
func Stalled(c net.Conn) (Stall, bool) {
	sc, ok := c.(syscall.Conn)
	if !ok {
		return Stall{}, false
	}
	rc, err := sc.SyscallConn()
	if err != nil {
		return Stall{}, false
	}
	var s Stall
	var got bool
	if e := rc.Control(func(fd uintptr) { s, got = info(fd) }); e != nil || !got {
		return Stall{}, false
	}
	return s, s.Unacked > 0 && s.Retrans > 0
}

// Dead is how long a connection Keep set up may go with nothing heard from
// the peer, or with data it sent unacknowledged, before the kernel ends it
// (ETIMEDOUT): keepalives from Dead/3 of quiet, then every Dead/6.
const Dead = 5 * time.Second

// Keep has the kernel end c when the peer is silent for Dead: TCP
// keepalives, and TCP_USER_TIMEOUT where the kernel has it (Linux), which
// also bounds how long sent data may sit unacknowledged. Nothing is done
// for a connection that is not TCP. It costs no stamp: it is how a
// connection with no beats of its own (the topic plane) learns of a dead
// path.
func Keep(c net.Conn) { KeepFor(c, Watch(c)) }

// MaxWatch bounds WatchFor: a path is never given longer than this.
const MaxWatch = 15 * time.Second

// Watch is how long the kernel's watch on c waits, from its
// retransmission timeout now (WatchFor).
func Watch(c net.Conn) time.Duration {
	r, _ := RTO(c)
	return WatchFor(r)
}

// WatchFor is Dead, or eight retransmission timeouts rto where that is
// longer, up to MaxWatch: a long or lossy path that retransmits is not
// ended as a cut one. The rto given must be one read while the connection
// was heard well: a stalled connection's grows with its backoff.
func WatchFor(rto time.Duration) time.Duration {
	return min(max(Dead, 8*rto), MaxWatch)
}

// Retime sets c's kernel watch (TCP_USER_TIMEOUT, Linux) to d, keeping
// its keepalives: the watch follows the path's retransmission timeout as
// it changes, not only the one it had when it connected.
func Retime(c net.Conn, d time.Duration) {
	sc, ok := c.(syscall.Conn)
	if !ok {
		return
	}
	if rc, err := sc.SyscallConn(); err == nil {
		_ = rc.Control(func(fd uintptr) { _ = setUserTimeout(fd, d) })
	}
}

// KeepFor is Keep with unacknowledged data allowed to sit for d: an
// opening waits longer, so that a stall on the path can still be read
// from the socket and told, and is set back to Dead once answered.
func KeepFor(c net.Conn, d time.Duration) {
	tc, ok := c.(*net.TCPConn)
	if !ok {
		return
	}
	_ = tc.SetKeepAliveConfig(net.KeepAliveConfig{Enable: true, Idle: Dead / 3, Interval: Dead / 6, Count: 4})
	if rc, err := tc.SyscallConn(); err == nil {
		_ = rc.Control(func(fd uintptr) { _ = setUserTimeout(fd, d) })
	}
}

// RTO is c's retransmission timeout as the kernel holds it, where it can be
// read (TCP on Linux).
func RTO(c net.Conn) (time.Duration, bool) {
	s, ok := state(c)
	return s.RTO, ok
}

// Acked is the bytes of c's stream the peer has acknowledged, where the
// kernel's state can be read (TCP on Linux): it is still read once the
// connection has failed, until it is closed.
func Acked(c net.Conn) (uint64, bool) {
	s, ok := state(c)
	return s.Acked, ok
}

func state(c net.Conn) (Stall, bool) {
	sc, ok := c.(syscall.Conn)
	if !ok {
		return Stall{}, false
	}
	rc, err := sc.SyscallConn()
	if err != nil {
		return Stall{}, false
	}
	var s Stall
	var got bool
	if e := rc.Control(func(fd uintptr) { s, got = info(fd) }); e != nil {
		return Stall{}, false
	}
	return s, got
}

// Heard is how long ago c's kernel last took a data segment from the peer
// (TCP on Linux). A segment held behind a lost one, which the reader cannot
// read yet, counts: so a path that is lossy but alive is told from one that
// is dead. Acknowledgments do not: they show only that the peer hears this
// end, and a relay that terminates TCP sends them for a peer that is gone.
func Heard(c net.Conn) (time.Duration, bool) {
	s, ok := state(c)
	return s.Heard, ok
}
