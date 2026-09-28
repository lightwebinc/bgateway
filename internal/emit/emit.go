package emit

import (
	"errors"
	"fmt"
	"net"
	"sync/atomic"
)

// Emitter writes one inner packet downstream.
type Emitter interface {
	Emit(pkt []byte) error
	Close() error
}

// Forwarder hands a verified BEEF object to a next hop (BEEF-through).
type Forwarder interface {
	Forward(topic string, object []byte) error
}

// ErrBEEFThroughNotBuilt is the BEEF-through stub's answer.
var ErrBEEFThroughNotBuilt = errors.New("emit: BEEF-through is not built (research track R1 builds strip-and-emit only)")

// NotBuilt is the BEEF-through stub.
type NotBuilt struct{}

// Forward always fails with ErrBEEFThroughNotBuilt.
func (NotBuilt) Forward(string, []byte) error { return ErrBEEFThroughNotBuilt }

// UDP sends each inner packet as the payload of one UDP datagram to a fixed
// address. It is for tests and lab use: the receiver sees the inner packet
// bytes exactly as they would leave a TUN device.
type UDP struct {
	conn   *net.UDPConn
	Sent   atomic.Uint64
	Errors atomic.Uint64
}

// NewUDP dials addr ("host:port").
func NewUDP(addr string) (*UDP, error) {
	ra, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, fmt.Errorf("emit: %w", err)
	}
	c, err := net.DialUDP("udp", nil, ra)
	if err != nil {
		return nil, fmt.Errorf("emit: %w", err)
	}
	return &UDP{conn: c}, nil
}

// Emit writes pkt as one datagram.
func (u *UDP) Emit(pkt []byte) error {
	if _, err := u.conn.Write(pkt); err != nil {
		u.Errors.Add(1)
		return fmt.Errorf("emit: %w", err)
	}
	u.Sent.Add(1)
	return nil
}

// Close closes the socket.
func (u *UDP) Close() error { return u.conn.Close() }

// Discard counts and drops packets (a router run with no downstream).
type Discard struct{ Sent atomic.Uint64 }

// Emit counts pkt.
func (d *Discard) Emit([]byte) error { d.Sent.Add(1); return nil }

// Close does nothing.
func (d *Discard) Close() error { return nil }
