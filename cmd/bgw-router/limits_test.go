package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"os"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lightwebinc/shard-common/objfmt"
)

func buildLimited(t *testing.T, p *pub, limit string, l Limits) *Router {
	t.Helper()
	r, err := build(with(func(c *config) {
		c.policy, c.headers, c.limit, c.maxTrees = p.policyFile(t), p.headersFile(t), limit, 4
	}), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	r.SetLimits(l)
	return r
}

func serveOn(t *testing.T, r *Router, ln net.Listener) (context.CancelFunc, chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Serve(ctx, ln) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	return cancel, done
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

// closedByPeer reports whether the router closed c within d.
func closedByPeer(c net.Conn, d time.Duration) bool {
	_ = c.SetReadDeadline(time.Now().Add(d))
	_, err := c.Read(make([]byte, 1))
	return err == io.EOF || (err != nil && !isTimeout(err))
}

func maxHeader(r *Router) []byte {
	h := make([]byte, objfmt.BEEFDeliveryHeaderSize)
	binary.BigEndian.PutUint32(h[32:], uint32(r.maxRecord()-objfmt.BEEFDeliveryHeaderSize))
	return h
}

// Regression: a 36-byte header made the router allocate the whole declared
// payload (up to about 8 MiB) before any payload arrived.
func TestHeaderOnlyConnectionsHoldLittle(t *testing.T) {
	p := newPub(t)
	r := buildLimited(t, p, "authenticated", Limits{MaxConns: 64})
	ln := listen(t)
	serveOn(t, r, ln)
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	const conns = 32
	for range conns {
		c, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		if _, err := c.Write(maxHeader(r)); err != nil {
			t.Fatal(err)
		}
	}
	perConn := int64(objfmt.BEEFDeliveryHeaderSize + readChunk)
	waitFor(t, "every header read", func() bool { return r.inFlight.Load() == conns*perConn })
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	grew := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	declared := int64(r.maxRecord()) * conns
	if grew > 16<<20 {
		t.Fatalf("%d header-only connections declaring %d bytes in all: heap grew %d MiB", conns, declared, grew>>20)
	}
}

// Regression: the in-flight budget ends a stream that would pass it.
func TestInFlightBudget(t *testing.T) {
	p := newPub(t)
	r := buildLimited(t, p, "open", Limits{MaxInFlight: 1})
	if r.Limits().MaxInFlight != int64(r.maxRecord()) {
		t.Fatalf("budget %d not raised to one record %d", r.Limits().MaxInFlight, r.maxRecord())
	}
	rec := p.delivery(t, 0, 1, true, udp6("[2001:db8:1::10]:1", "[2001:db8:2::20]:5000", 64, "x"))
	r.inFlight.Store(r.lim.MaxInFlight - 10)
	if err := r.ReadStream(context.Background(), bytes.NewReader(rec)); err == nil {
		t.Fatal("record read past the budget")
	}
	if r.budgetRefused.Load() != 1 || r.inFlight.Load() != r.lim.MaxInFlight-10 {
		t.Fatalf("budget refused %d, in flight %d", r.budgetRefused.Load(), r.inFlight.Load())
	}
	r.inFlight.Store(0)
	if err := r.ReadStream(context.Background(), bytes.NewReader(rec)); err != nil || r.records.Load() != 1 || r.inFlight.Load() != 0 {
		t.Fatalf("good record: %v, in flight %d", err, r.inFlight.Load())
	}
	// A record larger than one chunk grows under the budget and releases it.
	var big []byte
	for i := range 3 {
		big = append(big, p.delivery(t, uint32(1+i), uint64(2+i), true, udp6("[2001:db8:1::10]:1", "[2001:db8:2::20]:5000", 64, strings.Repeat("y", 1100)))...)
	}
	if err := r.ReadStream(context.Background(), bytes.NewReader(big)); err != nil || r.inFlight.Load() != 0 {
		t.Fatalf("records: %v, in flight %d", err, r.inFlight.Load())
	}
	// A payload of many chunks arrives whole; the buffer held is at most
	// twice the bytes present.
	payload := make([]byte, 5*readChunk+123)
	for i := range payload {
		payload[i] = byte(i * 7)
	}
	hdr := make([]byte, objfmt.BEEFDeliveryHeaderSize)
	got, held, err := r.readRecord(bytes.NewReader(payload), hdr, len(payload))
	if err != nil || !bytes.Equal(got[len(hdr):], payload) || held != int64(cap(got)) || held != int64(len(got)) || r.inFlight.Load() != held {
		t.Fatalf("chunked read: %v, held %d, len %d, in flight %d", err, held, len(got), r.inFlight.Load())
	}
	r.release(held)
	// A short payload releases what it reserved.
	if _, _, err := r.readRecord(bytes.NewReader(payload[:3*readChunk]), hdr, len(payload)); err == nil || r.inFlight.Load() != 0 {
		t.Fatalf("short read: %v, in flight %d", err, r.inFlight.Load())
	}
}

// Regression: connections had no deadlines, so idle or stalled peers were
// held for ever.
func TestIdleAndRecordDeadlines(t *testing.T) {
	p := newPub(t)
	r := buildLimited(t, p, "open", Limits{MaxConns: 8, IdleTimeout: 100 * time.Millisecond, RecordTimeout: 100 * time.Millisecond})
	ln := listen(t)
	serveOn(t, r, ln)

	idle, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer idle.Close()
	if !closedByPeer(idle, 3*time.Second) {
		t.Fatal("idle connection not closed")
	}
	stalled, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer stalled.Close()
	if _, err := stalled.Write(maxHeader(r)); err != nil {
		t.Fatal(err)
	}
	if !closedByPeer(stalled, 3*time.Second) {
		t.Fatal("stalled record not closed")
	}
	waitFor(t, "both timeouts counted", func() bool { return r.timeouts.Load() == 2 && r.inFlight.Load() == 0 && r.active.Load() == 0 })
	if r.framingErrors.Load() != 1 {
		t.Fatalf("framing errors %d (want 1, the stalled record)", r.framingErrors.Load())
	}
}

// Regression: connections were unbounded.
func TestConnectionCap(t *testing.T) {
	p := newPub(t)
	r := buildLimited(t, p, "open", Limits{MaxConns: 2})
	ln := listen(t)
	serveOn(t, r, ln)
	for range 2 {
		c, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
	}
	waitFor(t, "two streams", func() bool { return r.active.Load() == 2 })
	extra, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer extra.Close()
	if !closedByPeer(extra, 3*time.Second) || r.connsRefused.Load() != 1 {
		t.Fatalf("connection past the cap kept (refused %d)", r.connsRefused.Load())
	}
}

// flakyListener fails its first n accepts with EMFILE.
type flakyListener struct {
	net.Listener
	n int
}

func (l *flakyListener) Accept() (net.Conn, error) {
	if l.n > 0 {
		l.n--
		return nil, &net.OpError{Op: "accept", Net: "tcp", Err: os.NewSyscallError("accept4", syscall.EMFILE)}
	}
	return l.Listener.Accept()
}

// Regression: any accept error, EMFILE included, ended Serve and then the
// process.
func TestAcceptErrorRetried(t *testing.T) {
	p := newPub(t)
	r := buildLimited(t, p, "open", Limits{})
	ln := &flakyListener{Listener: listen(t), n: 3}
	serveOn(t, r, ln)
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	rec := p.delivery(t, 0, 1, true, udp6("[2001:db8:1::10]:1", "[2001:db8:2::20]:5000", 64, "x"))
	if _, err := c.Write(rec); err != nil {
		t.Fatal(err)
	}
	c.Close()
	waitFor(t, "record handled after accept errors", func() bool { return r.records.Load() == 1 })
	if r.acceptErrors.Load() != 3 {
		t.Fatalf("accept errors %d", r.acceptErrors.Load())
	}
}
