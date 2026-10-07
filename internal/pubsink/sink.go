package pubsink

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/record"
)

// Sink errors.
var (
	ErrFraming = errors.New("pubsink: delivery stream desynchronized")
)

// DefaultIdle is how long a lane connection may sit without a whole record
// before the sink drops it (the edge redials).
const DefaultIdle = 10 * time.Minute

// DefaultQueue is the per-connection handler queue depth. At the open
// object bound it holds at most 64 MiB.
const DefaultQueue = 64

// SinkConfig shapes a Sink.
type SinkConfig struct {
	// Topics are the names the consumer elected. A delivered TopicID must be
	// one of them, and the batch record's topic must hash to it, for the
	// receive line's topic_ok to be 1. Empty means any delivered TopicID is
	// expected (the record's topic must still hash to it).
	Topics []string
	// Limit is the object bound; zero means carrier.MaxObjectOpen. A
	// delivery payload may exceed it by at most objfmt.BEEFRecordMaxEnvelope.
	Limit int
	// Verifier, when set, is called on every object and timed. A
	// ParkingVerifier parks a txid-only object whose tree is not known yet;
	// its receive line is written when the outcome is known, with the time
	// it waited (parked_us).
	Verifier Verifier
	// Log receives the receive log; nil means no log.
	Log io.Writer
	// Now is the clock; nil means time.Now.
	Now func() time.Time
	// Host names this host in the log header; empty means os.Hostname.
	Host string
	// Idle is the per-record read deadline on a net.Conn; zero means
	// DefaultIdle.
	Idle time.Duration
	// Queue is how many read records may wait for the handler per
	// connection; zero means DefaultQueue.
	Queue int
	// Errors, when set, receives one human-readable line per verify failure
	// and per connection that ends on an error.
	Errors io.Writer
}

// SinkStats counts what a Sink has seen.
type SinkStats struct {
	Conns        uint64 // connections accepted or served
	Records      uint64 // whole delivery records read
	Batches      uint64 // records that decoded to a batch record
	ParseErrors  uint64 // records whose payload did not decode to a batch
	FramingDrops uint64 // connections dropped on a framing error
	Panics       uint64 // connections ended by a recovered panic
	VerifyOK     uint64
	VerifyFail   uint64
}

// Sink reads BRC-149 delivery records off a consumer's BEEF lane and logs
// one line per object.
type Sink struct {
	cfg    SinkConfig
	topics map[[32]byte]bool
	mu     sync.Mutex // serializes log writes
	conns  atomic.Uint64
	st     struct {
		records, batches, parse, framing, panics, vok, vfail atomic.Uint64
	}
}

// NewSink checks cfg and writes the receive log header.
func NewSink(cfg SinkConfig) (*Sink, error) {
	if cfg.Limit == 0 {
		cfg.Limit = carrier.MaxObjectOpen
	}
	if cfg.Limit < 1 || cfg.Limit > carrier.MaxObjectAuthenticated {
		return nil, fmt.Errorf("%w: object limit %d", carrier.ErrParams, cfg.Limit)
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Queue <= 0 {
		cfg.Queue = DefaultQueue
	}
	if cfg.Idle == 0 {
		cfg.Idle = DefaultIdle
	}
	if cfg.Host == "" {
		cfg.Host, _ = os.Hostname()
	}
	s := &Sink{cfg: cfg, topics: map[[32]byte]bool{}}
	for _, t := range cfg.Topics {
		s.topics[objfmt.TopicID(t)] = true
	}
	if cfg.Log != nil {
		verify := "skip"
		if cfg.Verifier != nil {
			verify = fmt.Sprintf("%T", cfg.Verifier)
		}
		if err := writeHeader(cfg.Log, logKindRecv, cfg.Host, strings.Join(cfg.Topics, ","),
			"limit", fmt.Sprint(cfg.Limit), "verifier", verify,
			"start_us", fmt.Sprint(cfg.Now().UnixMicro())); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// Stats returns the counters.
func (s *Sink) Stats() SinkStats {
	return SinkStats{
		Conns:        s.conns.Load(),
		Records:      s.st.records.Load(),
		Batches:      s.st.batches.Load(),
		ParseErrors:  s.st.parse.Load(),
		FramingDrops: s.st.framing.Load(),
		Panics:       s.st.panics.Load(),
		VerifyOK:     s.st.vok.Load(),
		VerifyFail:   s.st.vfail.Load(),
	}
}

// Serve accepts connections on ln until ctx ends, serving each on its own
// goroutine. The edge listener dials the consumer; the lane is one-way.
func (s *Sink) Serve(ctx context.Context, ln net.Listener) error {
	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()
	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		c, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer c.Close()
			stop := context.AfterFunc(ctx, func() { _ = c.Close() })
			defer stop()
			if err := s.ServeConn(ctx, c); err != nil && ctx.Err() == nil {
				s.errorf("sink: connection from %s: %v", c.RemoteAddr(), err)
			}
		}()
	}
}

// ServeConn reads delivery records from r until EOF, a framing error, or
// ctx ends. A framing error (a length out of bounds) ends the connection,
// because delivery records cannot be resynchronized; a payload that frames
// correctly but does not decode is logged and skipped.
//
// Reading and handling are split: this goroutine reads and stamps arrival,
// a second decodes, verifies and logs, through a queue of Queue records. So
// verify cost does not delay the arrival stamp of the records behind it
// until the queue is full, which is then a real capacity limit of the sink
// and shows in the latency tail. A panic in either is recovered as a second
// layer behind the parse guard: in the reader it ends the connection, in the
// handler it costs that one record.
func (s *Sink) ServeConn(ctx context.Context, r io.Reader) (err error) {
	conn := int(s.conns.Add(1))
	q := make(chan delivered, s.cfg.Queue)
	handled := make(chan struct{})
	go func() {
		defer close(handled)
		for d := range q {
			s.safeHandle(ctx, conn, d)
		}
	}()
	defer func() {
		if p := recover(); p != nil {
			s.st.panics.Add(1)
			err = fmt.Errorf("pubsink: sink connection %d: recovered: %v", conn, p)
		}
		close(q)
		<-handled
	}()
	nc, _ := r.(net.Conn)
	br := bufio.NewReaderSize(r, 256<<10)
	maxPayload := s.cfg.Limit + objfmt.BEEFRecordMaxEnvelope
	var hdr [objfmt.BEEFDeliveryHeaderSize]byte
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if nc != nil {
			_ = nc.SetReadDeadline(time.Now().Add(s.cfg.Idle))
		}
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		n := binary.BigEndian.Uint32(hdr[32:36])
		if n == 0 || uint64(n) > uint64(maxPayload) {
			s.st.framing.Add(1)
			return fmt.Errorf("%w: payload length %d outside 1 to %d", ErrFraming, n, maxPayload)
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(br, payload); err != nil {
			return err
		}
		d := delivered{payload: payload, arrival: s.cfg.Now()}
		s.st.records.Add(1)
		copy(d.topicID[:], hdr[:32])
		select {
		case q <- d:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

type delivered struct {
	topicID [32]byte
	payload []byte
	arrival time.Time
}

func (s *Sink) safeHandle(ctx context.Context, conn int, d delivered) {
	defer func() {
		if p := recover(); p != nil {
			s.st.panics.Add(1)
			s.st.parse.Add(1)
			e := RecvErr{ArrivalUs: uint64(d.arrival.UnixMicro()), PayloadBytes: len(d.payload), ContentID: objfmt.ContentID(d.payload), Reason: fmt.Sprint("recovered: ", p)}
			s.write(e.line())
		}
	}()
	s.handle(ctx, conn, d.topicID, d.payload, d.arrival)
}

// handle decodes one delivered payload into a receive line.
func (s *Sink) handle(ctx context.Context, conn int, topicID [32]byte, payload []byte, arrival time.Time) {
	cid := objfmt.ContentID(payload)
	fail := func(reason string) {
		s.st.parse.Add(1)
		e := RecvErr{ArrivalUs: uint64(arrival.UnixMicro()), PayloadBytes: len(payload), ContentID: cid, Reason: reason}
		s.write(e.line())
	}
	object, _, err := objfmt.SplitBEEFPayload(payload)
	if err != nil {
		fail("payload: " + err.Error())
		return
	}
	if len(object) > s.cfg.Limit || !objfmt.IsBEEFObject(object) {
		fail(fmt.Sprintf("object of %d bytes is not a BEEF object within the bound", len(object)))
		return
	}
	tx, _, err := carrier.DecodeBEEF(object, s.cfg.Limit)
	if err != nil {
		fail(err.Error())
		return
	}
	parsed, err := carrier.ParseCarrier(tx)
	if err != nil {
		fail(err.Error())
		return
	}
	rec, err := record.Decode(parsed.Record)
	if err != nil {
		fail("record: " + err.Error())
		return
	}
	s.st.batches.Add(1)
	e := RecvEntry{
		Pub:          PubTag(rec.Publisher),
		Seq:          rec.Seq,
		CreatedUs:    rec.Created,
		ArrivalUs:    uint64(arrival.UnixMicro()),
		Packets:      len(rec.Packets),
		ObjectBytes:  len(object),
		PayloadBytes: len(payload),
		Encoding:     encodingOf(object),
		ContentID:    cid,
		TopicOK:      objfmt.TopicID(rec.Topic) == topicID && (len(s.topics) == 0 || s.topics[topicID]),
		Verify:       "skip",
		Conn:         conn,
	}
	for _, p := range rec.Packets {
		e.PacketBytes += len(p)
	}
	if pv, ok := s.cfg.Verifier.(ParkingVerifier); ok {
		// The payload buffer is this record's own, so the object may be
		// retained while it is parked; the line is written on the outcome.
		pv.VerifyParked(ctx, topicID, object, func(o Outcome) {
			e := e
			e.VerifyNs = o.Cost.Nanoseconds()
			e.ParkedUs = o.Parked.Microseconds()
			if o.Parked > 0 && e.ParkedUs == 0 {
				e.ParkedUs = 1
			}
			s.verified(&e, o.Err, len(object))
			s.write(e.line())
		})
		return
	}
	if s.cfg.Verifier != nil {
		start := time.Now()
		verr := s.cfg.Verifier.Verify(ctx, topicID, object)
		e.VerifyNs = time.Since(start).Nanoseconds()
		s.verified(&e, verr, len(object))
	}
	s.write(e.line())
}

// verified records a verify outcome on e.
func (s *Sink) verified(e *RecvEntry, verr error, objectBytes int) {
	if verr != nil {
		e.Verify = "fail"
		e.VerifyReason = VerifyReason(verr)
		s.st.vfail.Add(1)
		s.errorf("sink: verify seq %d (%s, %d bytes): %v", e.Seq, e.Encoding, objectBytes, verr)
		return
	}
	e.Verify = "ok"
	s.st.vok.Add(1)
}

func (s *Sink) write(line string) {
	if s.cfg.Log == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, _ = io.WriteString(s.cfg.Log, line)
}

func (s *Sink) errorf(format string, args ...any) {
	if s.cfg.Errors == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, _ = fmt.Fprintf(s.cfg.Errors, format+"\n", args...)
}

func encodingOf(obj []byte) string {
	w, _ := objfmt.BEEFVersionWord(obj)
	switch w {
	case objfmt.AtomicBEEFMarker:
		return EncodingAtomic
	case objfmt.BEEFMarkerV2:
		return EncodingV2
	case objfmt.BEEFMarkerV1:
		return EncodingV1
	}
	return "unknown"
}
