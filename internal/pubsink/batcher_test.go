package pubsink

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lightwebinc/bgateway/internal/record"
)

func pkt(n int) []byte { return make([]byte, n) }

func TestPolicyValidate(t *testing.T) {
	good := Policy{MaxPackets: 8, MaxBytes: 64 << 10, MaxWait: time.Millisecond}
	if err := good.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, p := range []Policy{
		{MaxPackets: 0, MaxBytes: 64 << 10, MaxWait: time.Millisecond},
		{MaxPackets: record.MaxPackets + 1, MaxBytes: 64 << 10, MaxWait: time.Millisecond},
		{MaxPackets: 8, MaxBytes: record.MaxPacketSize - 1, MaxWait: time.Millisecond},
		{MaxPackets: 8, MaxBytes: MaxBatchBytes + 1, MaxWait: time.Millisecond},
		{MaxPackets: 8, MaxBytes: 64 << 10, MaxWait: 0},
	} {
		if err := p.Validate(); !errors.Is(err, ErrPolicy) {
			t.Errorf("%+v: %v", p, err)
		}
	}
}

func TestBatcherTrips(t *testing.T) {
	t0 := time.Unix(1_800_000_000, 0)
	b, err := NewBatcher(Policy{MaxPackets: 4, MaxBytes: record.MaxPacketSize + 1000, MaxWait: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}

	// Count trip.
	for i := 0; i < 3; i++ {
		out, err := b.Add(pkt(100), t0.Add(time.Duration(i)*time.Microsecond))
		if err != nil || len(out) != 0 {
			t.Fatalf("add %d: %v %d", i, err, len(out))
		}
	}
	out, _ := b.Add(pkt(100), t0.Add(3*time.Microsecond))
	if len(out) != 1 || out[0].Trip != TripPackets || len(out[0].Packets) != 4 || out[0].Bytes != 400 {
		t.Fatalf("count trip: %+v", out)
	}
	if out[0].Window() != 3*time.Microsecond {
		t.Fatalf("window %v", out[0].Window())
	}

	// Bytes trip: the packet that would overflow opens the next window.
	if out, _ = b.Add(pkt(9000), t0); len(out) != 0 {
		t.Fatal("early trip")
	}
	out, _ = b.Add(pkt(1001), t0.Add(time.Millisecond))
	if len(out) != 1 || out[0].Trip != TripBytes || len(out[0].Packets) != 1 || b.Pending() != 1 {
		t.Fatalf("bytes trip: %+v pending %d", out, b.Pending())
	}

	// Wait trip.
	d, ok := b.Deadline()
	if !ok || !d.Equal(t0.Add(6*time.Millisecond)) {
		t.Fatalf("deadline %v %v", d, ok)
	}
	if _, ok := b.Expire(d.Add(-time.Nanosecond)); ok {
		t.Fatal("expired early")
	}
	bt, ok := b.Expire(d)
	if !ok || bt.Trip != TripWait || len(bt.Packets) != 1 {
		t.Fatalf("wait trip: %+v", bt)
	}

	// Flush.
	if _, err := b.Flush(t0); !errors.Is(err, ErrBatcherEmpty) {
		t.Fatal(err)
	}
	_, _ = b.Add(pkt(1), t0)
	if bt, err := b.Flush(t0); err != nil || bt.Trip != TripFlush {
		t.Fatal(bt, err)
	}

	// Size bounds.
	for _, n := range []int{0, record.MaxPacketSize + 1} {
		if _, err := b.Add(pkt(n), t0); !errors.Is(err, ErrPacketSize) {
			t.Fatalf("size %d: %v", n, err)
		}
	}

	// One packet can close two windows: bytes first, then count.
	one, _ := NewBatcher(Policy{MaxPackets: 1, MaxBytes: record.MaxPacketSize, MaxWait: time.Second})
	if out, _ := one.Add(pkt(10), t0); len(out) != 1 {
		t.Fatalf("maxPackets 1: %d", len(out))
	}
}

func TestBatcherRun(t *testing.T) {
	b, _ := NewBatcher(Policy{MaxPackets: 8, MaxBytes: 64 << 10, MaxWait: 20 * time.Millisecond})
	in := make(chan []byte)
	out := make(chan *Batch, 16)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dropped := 0
	done := make(chan error, 1)
	go func() { done <- b.Run(ctx, in, out, func([]byte, error) { dropped++ }) }()

	for i := 0; i < 8; i++ {
		in <- pkt(64)
	}
	if bt := <-out; bt.Trip != TripPackets || len(bt.Packets) != 8 {
		t.Fatalf("count batch: %v %d", bt.Trip, len(bt.Packets))
	}
	in <- pkt(64)
	in <- pkt(0) // dropped
	if bt := <-out; bt.Trip != TripWait || len(bt.Packets) != 1 {
		t.Fatalf("wait batch: %v %d", bt.Trip, len(bt.Packets))
	}
	in <- pkt(64)
	in <- pkt(64)
	close(in)
	if bt := <-out; bt.Trip != TripFlush || len(bt.Packets) != 2 {
		t.Fatalf("flush batch: %v %d", bt.Trip, len(bt.Packets))
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, ok := <-out; ok {
		t.Fatal("out not closed")
	}
	if dropped != 1 {
		t.Fatalf("dropped %d", dropped)
	}
}
