package link

import (
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// A write that runs past its limit, as on a busy stream whose path was cut,
// ends the stream and is counted as a stall; any other failed write is not.
func TestTimedCountsStall(t *testing.T) {
	a, b := net.Pipe()
	defer func() { _ = b.Close() }()
	var stalled atomic.Uint64
	ended := false
	w := &timed{w: a, d: a, limit: 20 * time.Millisecond, stalled: &stalled, end: func() { ended = true; _ = a.Close() }}
	if _, err := w.Write([]byte("nobody reads")); err == nil {
		t.Fatal("a write nobody read did not fail")
	}
	if !ended || stalled.Load() != 1 {
		t.Fatalf("ended %v, stalled %d", ended, stalled.Load())
	}
	if _, err := w.Write([]byte("closed")); err == nil || stalled.Load() != 1 {
		t.Fatalf("a write to a closed stream: %v, stalled %d", err, stalled.Load())
	}
}
