package pubsink

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/lightwebinc/bgateway/internal/record"
)

// MaxBatchBytes bounds a batch's packet bytes so the batch record, the
// carrier around it and the BEEF around that stay inside the 1 MiB open
// object bound (64 KiB of headroom for fields, length prefixes, the
// transaction and, on a tree's first batch, the tree and its BUMP).
const MaxBatchBytes = record.MaxRecordSize - 64<<10

// Errors.
var (
	ErrPolicy       = errors.New("pubsink: invalid batch policy")
	ErrPacketSize   = errors.New("pubsink: packet size outside 1 to 9000 bytes")
	ErrBatcherEmpty = errors.New("pubsink: no batch pending")
)

// Trip says what closed a batch.
type Trip uint8

// Trip reasons.
const (
	TripPackets Trip = iota + 1 // maxPackets reached
	TripBytes                   // the next packet would pass maxBytes
	TripWait                    // maxWait elapsed since the batch's first packet
	TripFlush                   // flushed at the end of input
)

func (t Trip) String() string {
	switch t {
	case TripPackets:
		return "packets"
	case TripBytes:
		return "bytes"
	case TripWait:
		return "wait"
	case TripFlush:
		return "flush"
	}
	return fmt.Sprintf("trip(%d)", uint8(t))
}

// Policy is the batch window (design section 3.1): a batch closes when it
// holds MaxPackets packets, when the next packet would take it past MaxBytes,
// or MaxWait after its first packet arrived, whichever comes first.
type Policy struct {
	MaxPackets int           // 1 to record.MaxPackets
	MaxBytes   int           // packet bytes, record.MaxPacketSize to MaxBatchBytes
	MaxWait    time.Duration // > 0
}

// Validate checks the policy's bounds.
func (p Policy) Validate() error {
	if p.MaxPackets < 1 || p.MaxPackets > record.MaxPackets {
		return fmt.Errorf("%w: maxPackets %d outside 1 to %d", ErrPolicy, p.MaxPackets, record.MaxPackets)
	}
	if p.MaxBytes < record.MaxPacketSize || p.MaxBytes > MaxBatchBytes {
		return fmt.Errorf("%w: maxBytes %d outside %d to %d", ErrPolicy, p.MaxBytes, record.MaxPacketSize, MaxBatchBytes)
	}
	if p.MaxWait <= 0 {
		return fmt.Errorf("%w: maxWait %v", ErrPolicy, p.MaxWait)
	}
	return nil
}

// Batch is one closed window.
type Batch struct {
	Packets [][]byte
	Bytes   int       // sum of packet lengths
	First   time.Time // when the first packet entered the window
	Closed  time.Time // when the window closed
	Trip    Trip
	// Source is when the batch's oldest packet was generated (AddAt, or a
	// Packet's Gen). It equals First when the source did not stamp it; the
	// gap between the two is time spent before the batcher (a source that
	// fell behind its offered rate).
	Source time.Time
	// MaxPackets is the policy's maxPackets the batch was closed under, so
	// a report groups by the configured size rather than the count reached.
	MaxPackets int
}

// Packet is a packet with the time its source generated it.
type Packet struct {
	Data []byte
	Gen  time.Time // zero means "when it reached the batcher"
}

// Window is how long the batch's oldest packet waited in the batcher.
func (b *Batch) Window() time.Duration { return b.Closed.Sub(b.First) }

// Batcher accumulates packets into batches. Its Add, Expire and Flush
// methods are clock-free (the caller passes now), so the trip logic is
// testable without timers; Run drives them from a channel with a timer.
// A Batcher is not safe for concurrent use.
type Batcher struct {
	p     Policy
	cur   [][]byte
	bytes int
	first time.Time
	src   time.Time
}

// NewBatcher returns a batcher for p.
func NewBatcher(p Policy) (*Batcher, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	return &Batcher{p: p}, nil
}

// Pending is the number of packets in the open window.
func (b *Batcher) Pending() int { return len(b.cur) }

// Deadline is when the open window's maxWait trips; ok is false when the
// window is empty.
func (b *Batcher) Deadline() (time.Time, bool) {
	if len(b.cur) == 0 {
		return time.Time{}, false
	}
	return b.first.Add(b.p.MaxWait), true
}

// Add puts pkt in the window at now and returns every batch that closed as a
// result: at most two (the window the packet would overflow by bytes, then
// the window the packet itself fills by count). The batcher keeps pkt; the
// caller must not reuse it.
func (b *Batcher) Add(pkt []byte, now time.Time) ([]*Batch, error) {
	return b.AddAt(pkt, now, now)
}

// AddAt is Add for a packet its source generated at gen (zero means now).
func (b *Batcher) AddAt(pkt []byte, gen, now time.Time) ([]*Batch, error) {
	if gen.IsZero() {
		gen = now
	}
	if len(pkt) < 1 || len(pkt) > record.MaxPacketSize {
		return nil, fmt.Errorf("%w: %d bytes", ErrPacketSize, len(pkt))
	}
	var out []*Batch
	if len(b.cur) > 0 && b.bytes+len(pkt) > b.p.MaxBytes {
		out = append(out, b.close(now, TripBytes))
	}
	if len(b.cur) == 0 {
		b.first, b.src = now, gen
	}
	b.cur = append(b.cur, pkt)
	b.bytes += len(pkt)
	if len(b.cur) >= b.p.MaxPackets {
		out = append(out, b.close(now, TripPackets))
	}
	return out, nil
}

// Expire closes the window when its maxWait has elapsed at now.
func (b *Batcher) Expire(now time.Time) (*Batch, bool) {
	d, ok := b.Deadline()
	if !ok || now.Before(d) {
		return nil, false
	}
	return b.close(now, TripWait), true
}

// Flush closes the window whatever it holds.
func (b *Batcher) Flush(now time.Time) (*Batch, error) {
	if len(b.cur) == 0 {
		return nil, ErrBatcherEmpty
	}
	return b.close(now, TripFlush), nil
}

func (b *Batcher) close(now time.Time, t Trip) *Batch {
	out := &Batch{Packets: b.cur, Bytes: b.bytes, First: b.first, Closed: now, Trip: t, Source: b.src, MaxPackets: b.p.MaxPackets}
	b.cur, b.bytes, b.first, b.src = nil, 0, time.Time{}, time.Time{}
	return out
}

// Run reads packets from in until it closes or ctx ends, sending each closed
// batch on out. When in closes the open window is flushed. Run closes out
// when it returns. A packet outside the size bounds is counted through
// dropped (which may be nil) and skipped.
func (b *Batcher) Run(ctx context.Context, in <-chan []byte, out chan<- *Batch, dropped func([]byte, error)) error {
	return run(ctx, b, in, func(p []byte) Packet { return Packet{Data: p} }, out, dropped)
}

// RunStamped is Run for packets that carry their generation time, which
// each Batch's Source then reports.
func (b *Batcher) RunStamped(ctx context.Context, in <-chan Packet, out chan<- *Batch, dropped func([]byte, error)) error {
	return run(ctx, b, in, func(p Packet) Packet { return p }, out, dropped)
}

func run[T any](ctx context.Context, b *Batcher, in <-chan T, conv func(T) Packet, out chan<- *Batch, dropped func([]byte, error)) error {
	defer close(out)
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	armed := false
	send := func(bt *Batch) error {
		select {
		case out <- bt:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	rearm := func() {
		if armed {
			timer.Stop()
			armed = false
		}
		if d, ok := b.Deadline(); ok {
			timer.Reset(time.Until(d))
			armed = true
		}
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case v, ok := <-in:
			if !ok {
				if bt, err := b.Flush(time.Now()); err == nil {
					if err := send(bt); err != nil {
						return err
					}
				}
				return nil
			}
			hadWindow := b.Pending() > 0
			pkt := conv(v)
			closed, err := b.AddAt(pkt.Data, pkt.Gen, time.Now())
			if err != nil {
				if dropped != nil {
					dropped(pkt.Data, err)
				}
				continue
			}
			for _, bt := range closed {
				if err := send(bt); err != nil {
					return err
				}
			}
			// Rearm only when the window changed identity: it opened, or a
			// batch closed. A packet joining an open window keeps its deadline.
			if !hadWindow || len(closed) > 0 {
				rearm()
			}
		case <-timer.C:
			armed = false
			if bt, ok := b.Expire(time.Now()); ok {
				if err := send(bt); err != nil {
					return err
				}
			}
			rearm()
		}
	}
}
