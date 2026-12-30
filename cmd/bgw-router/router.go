package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/emit"
	"github.com/lightwebinc/bgateway/internal/pktinfo"
	"github.com/lightwebinc/bgateway/internal/policy"
	"github.com/lightwebinc/bgateway/internal/treesource"
)

// Router runs each delivery record through the check, Policy and Emit.
type Router struct {
	p   *policy.Policy
	rw  *emit.Rewriter
	out emit.Emitter
	fwd emit.Forwarder

	records        atomic.Uint64
	framingErrors  atomic.Uint64
	emitted        atomic.Uint64
	emitErrors     atomic.Uint64
	beefErrors     atomic.Uint64
	rwHopExpired   atomic.Uint64
	rwNPTSubnet    atomic.Uint64
	rwMalformed    atomic.Uint64
	seqRegressions atomic.Uint64
	timeouts       atomic.Uint64
	budgetRefused  atomic.Uint64
	connsRefused   atomic.Uint64
	acceptErrors   atomic.Uint64
	active         atomic.Int64

	lim      Limits
	inFlight atomic.Int64

	seqMu sync.Mutex
	seq   map[seqKey]uint64

	meter *meter

	// trace, when set, gets one line per record (SetTrace).
	trace *log.Logger

	// httpSrc is the HTTP sheet source, for its metrics (nil without
	// -tree-fetch-url).
	httpSrc *treesource.HTTPTreeSource
	// usage is the bflow usage tap (nil when off); feed polls the
	// funded-state feed into the policy's funded rule (nil when off).
	usage *usageTap
	feed  *fundedFeed
	// in is the intake: it frames each record and checks its batch.
	in *intake
	// certs is the certificate checker (nil without -cert).
	certs *certSet
	// maxObj bounds one object.
	maxObj int
}

type seqKey struct {
	pub   [33]byte
	topic string
}

// maxSeqKeys bounds the per-publisher sequence map.
const maxSeqKeys = 1 << 16

// Limits bound what delivery streams can make the router hold.
type Limits struct {
	// MaxConns bounds concurrent delivery connections; one past it is
	// accepted and closed at once (counted).
	MaxConns int
	// IdleTimeout bounds the wait for a record's header on a connection
	// (zero means no deadline).
	IdleTimeout time.Duration
	// RecordTimeout bounds reading the rest of a record once its header has
	// arrived (zero means no deadline).
	RecordTimeout time.Duration
	// MaxInFlight bounds the bytes held by records being read or handled,
	// across every stream. It is raised to one whole record at least. A
	// stream that would pass it is ended (counted).
	MaxInFlight int64
}

// Default limits.
const (
	DefaultMaxConns      = 64
	DefaultIdleTimeout   = 10 * time.Minute
	DefaultRecordTimeout = time.Minute
	DefaultMaxInFlight   = 64 << 20
)

// DefaultLimits returns the default limits.
func DefaultLimits() Limits {
	return Limits{MaxConns: DefaultMaxConns, IdleTimeout: DefaultIdleTimeout, RecordTimeout: DefaultRecordTimeout, MaxInFlight: DefaultMaxInFlight}
}

// NewRouter wires the stages with DefaultLimits; the intake is set by build.
// fwd may be nil (BEEF-through not built). maxObject bounds one object.
func NewRouter(p *policy.Policy, rw *emit.Rewriter, out emit.Emitter, fwd emit.Forwarder, maxObject int) *Router {
	if fwd == nil {
		fwd = emit.NotBuilt{}
	}
	r := &Router{p: p, rw: rw, out: out, fwd: fwd, seq: map[seqKey]uint64{}, maxObj: maxObject}
	r.SetLimits(DefaultLimits())
	var dst policy.DstRule
	if p != nil {
		dst = p.Config().InnerDst
	}
	r.meter = newMeter(DefaultMeterPublishers, newDstClasses(dst))
	return r
}

// SetMeterPublishers sets N, the number of publishers metered under their
// own label (the rest are "other"; zero meters every publisher as "other").
// It resets the labeled counters; call it before Serve or ReadStream.
func (r *Router) SetMeterPublishers(n int) {
	r.meter = newMeter(n, r.meter.classes)
}

// SetLimits replaces the limits; call it before Serve or ReadStream.
// Non-positive MaxConns and MaxInFlight take the defaults, and MaxInFlight is
// raised to one whole record.
func (r *Router) SetLimits(l Limits) {
	if l.MaxConns <= 0 {
		l.MaxConns = DefaultMaxConns
	}
	if l.MaxInFlight <= 0 {
		l.MaxInFlight = DefaultMaxInFlight
	}
	l.MaxInFlight = max(l.MaxInFlight, int64(r.maxRecord()))
	l.IdleTimeout = max(l.IdleTimeout, 0)
	l.RecordTimeout = max(l.RecordTimeout, 0)
	r.lim = l
}

// SetTrace writes one line per record to w: each refusal's reason, and each
// checked batch's carrier, age and inner packets with what became of them.
// Call it before Serve or ReadStream.
func (r *Router) SetTrace(w io.Writer) { r.trace = log.New(w, "", 0) }

// Limits returns the effective limits.
func (r *Router) Limits() Limits { return r.lim }

// Handle processes one whole delivery record, metering its outcome per
// publisher and destination prefix class. A batch whose sheet is not held
// parks in the intake and is finished later, from the goroutine that brings
// its sheet or expires it; rec is retained until then (ReadStream allocates
// each record afresh).
func (r *Router) Handle(ctx context.Context, rec []byte) {
	r.records.Add(1)
	r.in.handle(ctx, rec)
}

// finish applies policy B to a checked batch and emits it.
func (r *Router) finish(b *policy.Batch) {
	r.trackSeq(b)
	d := r.p.Decide(b)
	var sums []string
	var outcome []string
	if r.trace != nil {
		// Read before any rewrite changes the packets.
		for _, pkt := range b.Packets {
			sums = append(sums, pktinfo.Summary(pkt))
		}
		outcome = make([]string, len(b.Packets))
		defer func() { r.traceBatch(b, d, sums, outcome) }()
	}
	t := r.meter.newTally()
	var weight uint64
	for _, pkt := range b.Packets {
		weight += uint64(len(pkt))
	}
	classes := r.meter.classes
	if r.usage != nil && d.Action != policy.ActionDrop && !r.reserveUsage(b, d) {
		// The usage tap cannot hold this batch's keys: shed it rather than
		// forward service nobody can bill (usage.go).
		for i, pkt := range b.Packets {
			reason := pktUnmetered
			if v := d.Packets[i]; d.Action == policy.ActionStripEmit && !v.Allow {
				reason = pktReason(v.Reason) // refused by the policy already
			}
			t.refuse(classes.classify(pkt), reason, len(pkt))
		}
		t.refused = &refKey{stageForward, "unmetered"}
		d.Action = policy.ActionDrop
	}
	switch d.Action {
	case policy.ActionBEEFThrough:
		err := r.fwd.Forward(b.Topic, b.Object)
		if err != nil {
			r.beefErrors.Add(1)
			t.refused = &refKey{stageForward, "beef_through"}
		}
		for _, pkt := range b.Packets {
			if err != nil {
				t.refuse(classes.classify(pkt), pktForwardError, len(pkt))
			} else {
				t.forward(classes.classify(pkt), len(pkt))
			}
		}
	case policy.ActionStripEmit:
		for i, v := range d.Packets {
			pkt := b.Packets[i]
			// The class is the destination the publisher sent to, read
			// before any rewrite.
			class, n := classes.classify(pkt), len(pkt)
			if !v.Allow {
				t.refuse(class, pktReason(v.Reason), n)
				if outcome != nil {
					outcome[i] = "refused " + v.Reason.String()
				}
				continue
			}
			if err := r.rw.Apply(pkt); err != nil {
				switch {
				case errors.Is(err, emit.ErrHopExpired):
					r.rwHopExpired.Add(1)
					t.refuse(class, pktHopExpired, n)
				case errors.Is(err, emit.ErrNPTSubnet):
					r.rwNPTSubnet.Add(1)
					t.refuse(class, pktNPTSubnet, n)
				default:
					r.rwMalformed.Add(1)
					t.refuse(class, pktRewriteMalformed, n)
				}
				continue
			}
			if err := r.out.Emit(pkt); err != nil {
				r.emitErrors.Add(1)
				t.refuse(class, pktEmitError, n)
				continue
			}
			r.emitted.Add(1)
			t.forward(class, n)
			if outcome != nil {
				outcome[i] = "emitted"
			}
		}
	default:
		if t.refused != nil {
			break // shed above: its packets are already counted
		}
		for i, pkt := range b.Packets {
			t.refuse(classes.classify(pkt), pktReason(d.Packets[i].Reason), len(pkt))
		}
		t.refused = &refKey{stagePolicy, d.Reason.String()}
	}
	r.meter.accepted(b.Publisher, weight, t)
	if r.usage != nil {
		r.usage.add(b.Publisher, b.Topic, t)
	}
}

func traceNow() string { return time.Now().UTC().Format("15:04:05.000") }

// traceBatch writes the -trace line of one checked batch. age is the
// router's clock minus the publisher's created stamp, so it is a latency
// only when the two clocks agree.
func (r *Router) traceBatch(b *policy.Batch, d policy.Decision, sums, outcome []string) {
	var sb strings.Builder
	age := time.Duration(time.Now().UnixMicro()-int64(b.Created)) * time.Microsecond
	fmt.Fprintf(&sb, "%s checked carrier %s from publisher %x, stamp %s:%d, seq %d, age %v, %s",
		traceNow(), b.Carrier, b.Publisher[:8], b.Sheet.String()[:16], b.Output, b.Seq, age.Round(100*time.Microsecond), d.Action)
	for i, s := range sums {
		o := outcome[i]
		if o == "" {
			o = "not emitted"
		}
		fmt.Fprintf(&sb, "\n    %s: %s", s, o)
	}
	r.trace.Print(sb.String())
}

// reserveUsage reserves the usage keys of every destination class the
// decision would forward to (every packet for BEEF-through, the allowed
// ones for strip-and-emit).
func (r *Router) reserveUsage(b *policy.Batch, d policy.Decision) bool {
	var cls []int
	for i, pkt := range b.Packets {
		if d.Action == policy.ActionStripEmit && !d.Packets[i].Allow {
			continue
		}
		c := r.meter.classes.classify(pkt)
		if !slices.Contains(cls, c) {
			cls = append(cls, c)
		}
	}
	return len(cls) == 0 || r.usage.reserve(b.Publisher, b.Topic, cls)
}

// trackSeq meters sequence gaps (loss visible to the router) and regressions
// (reordering). Neither refuses a batch: the record of stamps used already
// refuses a replay, and lateness is the policy's age rule.
func (r *Router) trackSeq(b *policy.Batch) {
	k := seqKey{b.Publisher, b.Topic}
	r.seqMu.Lock()
	defer r.seqMu.Unlock()
	last, ok := r.seq[k]
	switch {
	case !ok:
		if len(r.seq) >= maxSeqKeys {
			clear(r.seq)
		}
	case b.Seq > last+1:
		r.meter.seqGap(b.Publisher, b.Topic, b.Seq-last-1)
	case b.Seq <= last:
		r.seqRegressions.Add(1)
		return
	}
	r.seq[k] = b.Seq
}

// maxRecord bounds one delivery record read from a stream.
func (r *Router) maxRecord() int {
	return objfmt.BEEFDeliveryHeaderSize + objfmt.BEEFRecordMaxEnvelope + r.maxObj
}

// readChunk is the most a stream reads into a record before growing it.
const readChunk = 64 << 10

var errBudget = errors.New("in-flight byte budget spent")

func (r *Router) reserve(n int64) bool {
	if r.inFlight.Add(n) > r.lim.MaxInFlight {
		r.inFlight.Add(-n)
		return false
	}
	return true
}

func (r *Router) release(n int64) { r.inFlight.Add(-n) }

type readDeadliner interface{ SetReadDeadline(time.Time) error }

func setDeadline(rd io.Reader, d time.Duration) {
	if dl, ok := rd.(readDeadliner); ok {
		var t time.Time
		if d > 0 {
			t = time.Now().Add(d)
		}
		_ = dl.SetReadDeadline(t)
	}
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// readRecord reads a record's n payload bytes after its header. The buffer
// grows only as bytes arrive (at most doubling what is held, and by at most
// readChunk ahead of the first bytes), so a declaration costs nothing until
// the peer sends; every growth is reserved against the in-flight budget
// first. It returns the record and the bytes reserved for it.
func (r *Router) readRecord(br io.Reader, hdr []byte, n int) ([]byte, int64, error) {
	total := len(hdr) + n
	c := min(total, len(hdr)+readChunk)
	if !r.reserve(int64(c)) {
		return nil, 0, errBudget
	}
	held := int64(c)
	rec := make([]byte, len(hdr), c)
	copy(rec, hdr)
	for len(rec) < total {
		if len(rec) == cap(rec) {
			nc := min(total, 2*cap(rec))
			if !r.reserve(int64(nc)) {
				r.release(held)
				return nil, 0, errBudget
			}
			grown := make([]byte, len(rec), nc)
			copy(grown, rec)
			r.release(held)
			held, rec = int64(nc), grown
		}
		m := min(cap(rec)-len(rec), readChunk)
		k, err := io.ReadFull(br, rec[len(rec):len(rec)+m])
		rec = rec[:len(rec)+k]
		if err != nil {
			r.release(held)
			return nil, 0, err
		}
	}
	return rec, held, nil
}

// ReadStream reads back-to-back delivery records from rd and handles each.
// The declared length is bounded before anything is allocated, and the
// record's buffer grows only as its bytes arrive, under the router's
// in-flight budget. When rd has read deadlines (a net.Conn), a header must
// arrive within IdleTimeout and the rest of its record within RecordTimeout.
// A bad declaration, a short read, a deadline or a spent budget ends the
// stream, since its framing is lost.
func (r *Router) ReadStream(ctx context.Context, rd io.Reader) error {
	br := bufio.NewReaderSize(rd, readChunk)
	var hdr [objfmt.BEEFDeliveryHeaderSize]byte
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		setDeadline(rd, r.lim.IdleTimeout)
		if k, err := io.ReadFull(br, hdr[:]); err != nil {
			if k == 0 && errors.Is(err, io.EOF) {
				return nil
			}
			if isTimeout(err) {
				r.timeouts.Add(1)
				if k == 0 {
					return fmt.Errorf("idle: %w", err)
				}
			}
			r.framingErrors.Add(1)
			return fmt.Errorf("delivery header: %w", err)
		}
		n := binary.BigEndian.Uint32(hdr[32:36])
		if n == 0 || uint64(n) > uint64(r.maxRecord()-objfmt.BEEFDeliveryHeaderSize) {
			r.framingErrors.Add(1)
			return fmt.Errorf("delivery record declares %d payload bytes", n)
		}
		setDeadline(rd, r.lim.RecordTimeout)
		rec, held, err := r.readRecord(br, hdr[:], int(n))
		if err != nil {
			switch {
			case errors.Is(err, errBudget):
				r.budgetRefused.Add(1)
			case isTimeout(err):
				r.timeouts.Add(1)
				r.framingErrors.Add(1)
			default:
				r.framingErrors.Add(1)
			}
			return fmt.Errorf("delivery payload: %w", err)
		}
		r.Handle(ctx, rec)
		r.release(held)
	}
}

// Serve accepts TCP connections on ln and reads each as a delivery stream
// until ctx ends. At most MaxConns streams run at once; a connection past
// that is closed at once. An accept error is retried with capped
// exponential backoff (a descriptor shortage must not end the router); only
// a closed listener ends Serve.
func (r *Router) Serve(ctx context.Context, ln net.Listener) error {
	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()
	var wg sync.WaitGroup
	defer wg.Wait()
	sem := make(chan struct{}, r.lim.MaxConns)
	var delay time.Duration
	for {
		c, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, net.ErrClosed) {
				return err
			}
			r.acceptErrors.Add(1)
			delay = min(max(2*delay, 5*time.Millisecond), time.Second)
			t := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				t.Stop()
				return nil
			case <-t.C:
			}
			continue
		}
		delay = 0
		select {
		case sem <- struct{}{}:
		default:
			r.connsRefused.Add(1)
			_ = c.Close()
			continue
		}
		wg.Add(1)
		r.active.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			defer r.active.Add(-1)
			defer c.Close()
			stop := context.AfterFunc(ctx, func() { _ = c.Close() })
			defer stop()
			_ = r.ReadStream(ctx, c)
		}()
	}
}

// WriteMetrics writes every counter in Prometheus text format.
func (r *Router) WriteMetrics(w io.Writer) {
	bw := bufio.NewWriter(w)
	defer bw.Flush()
	counter := func(name, help string, v uint64) {
		fmt.Fprintf(bw, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, v)
	}
	counter("bgw_router_records_total", "Delivery records read.", r.records.Load())
	counter("bgw_router_framing_errors_total", "Delivery streams ended by a framing error.", r.framingErrors.Load())
	counter("bgw_router_stream_timeouts_total", "Delivery streams ended by the idle or record read deadline.", r.timeouts.Load())
	counter("bgw_router_budget_refused_total", "Delivery streams ended because the in-flight byte budget was spent.", r.budgetRefused.Load())
	counter("bgw_router_connections_refused_total", "Delivery connections closed at once because the connection limit was reached.", r.connsRefused.Load())
	counter("bgw_router_accept_errors_total", "Accept errors retried with backoff.", r.acceptErrors.Load())
	fmt.Fprintf(bw, "# HELP bgw_router_connections Delivery connections open.\n# TYPE bgw_router_connections gauge\nbgw_router_connections %d\n", r.active.Load())
	fmt.Fprintf(bw, "# HELP bgw_router_inflight_bytes Bytes held by records being read or handled.\n# TYPE bgw_router_inflight_bytes gauge\nbgw_router_inflight_bytes %d\n", r.inFlight.Load())
	counter("bgw_router_policy_allowed_packets_total", "Inner packets policy B allowed.", r.p.AllowedPackets())
	fmt.Fprintf(bw, "# HELP bgw_router_policy_dropped_packets_total Inner packets policy B dropped, per reason.\n# TYPE bgw_router_policy_dropped_packets_total counter\n")
	for _, rs := range policy.Reasons() {
		fmt.Fprintf(bw, "bgw_router_policy_dropped_packets_total{reason=%q} %d\n", rs.String(), r.p.Dropped(rs))
	}
	fmt.Fprintf(bw, "# HELP bgw_router_rewrite_dropped_packets_total Inner packets dropped while rewriting, per reason.\n# TYPE bgw_router_rewrite_dropped_packets_total counter\n")
	fmt.Fprintf(bw, "bgw_router_rewrite_dropped_packets_total{reason=\"hop_expired\"} %d\n", r.rwHopExpired.Load())
	fmt.Fprintf(bw, "bgw_router_rewrite_dropped_packets_total{reason=\"npt_subnet\"} %d\n", r.rwNPTSubnet.Load())
	fmt.Fprintf(bw, "bgw_router_rewrite_dropped_packets_total{reason=\"malformed\"} %d\n", r.rwMalformed.Load())
	counter("bgw_router_emitted_packets_total", "Inner packets emitted.", r.emitted.Load())
	counter("bgw_router_emit_errors_total", "Inner packets the emitter failed to write.", r.emitErrors.Load())
	counter("bgw_router_beef_through_errors_total", "Batches policy sent BEEF-through that the forwarder refused (not built).", r.beefErrors.Load())
	counter("bgw_router_seq_regressions_total", "Batches that arrived at or below the last sequence number seen.", r.seqRegressions.Load())
	r.writeMeter(bw)
}
