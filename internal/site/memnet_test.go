package site

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"testing/synctest"
)

// memNet is a network in memory, for a test on a controlled clock: a
// goroutine that waits on a real socket keeps synctest's clock still, one
// that waits on a pipe does not.
type memNet struct {
	mu   sync.Mutex
	at   map[string]*memListener
	port int
}

// onClock runs f in a synctest bubble, with links dialed over a memNet of
// its own. Time in f is a clock that moves only when everything waits, so
// what f measures is what the code waited and not how fast the host is.
func onClock(t *testing.T, f func(t *testing.T, m *memNet)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		m := &memNet{at: map[string]*memListener{}, port: 10000}
		was := dialTCP
		t.Cleanup(func() { dialTCP = was })
		dialTCP = func(ctx context.Context, addr string, _ int) (net.Conn, error) { return m.dial(ctx, addr) }
		f(t, m)
	})
}

func (m *memNet) addrLocked() *net.TCPAddr {
	m.port++
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: m.port}
}

func (m *memNet) listen() *memListener {
	m.mu.Lock()
	defer m.mu.Unlock()
	l := &memListener{m: m, addr: m.addrLocked(), in: make(chan net.Conn), done: make(chan struct{})}
	m.at[l.addr.String()] = l
	return l
}

func (m *memNet) dial(ctx context.Context, addr string) (net.Conn, error) {
	m.mu.Lock()
	l, from := m.at[addr], m.addrLocked()
	m.mu.Unlock()
	if l == nil {
		return nil, errors.New("connection refused")
	}
	near, far := net.Pipe()
	select {
	case l.in <- memConn{far, l.addr, from}:
		return memConn{near, from, l.addr}, nil
	case <-l.done:
		return nil, errors.New("connection refused")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// memConn is one end of a pipe with the addresses a TCP connection has.
type memConn struct {
	net.Conn
	local, remote net.Addr
}

func (c memConn) LocalAddr() net.Addr  { return c.local }
func (c memConn) RemoteAddr() net.Addr { return c.remote }

type memListener struct {
	m    *memNet
	addr *net.TCPAddr
	in   chan net.Conn
	once sync.Once
	done chan struct{}
}

func (l *memListener) Addr() net.Addr { return l.addr }

func (l *memListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.in:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *memListener) Close() error {
	l.once.Do(func() {
		l.m.mu.Lock()
		delete(l.m.at, l.addr.String())
		l.m.mu.Unlock()
		close(l.done)
	})
	return nil
}
