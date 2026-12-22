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
	"github.com/lightwebinc/bgateway/internal/verify"
)

// Router runs each delivery record through Verify, Policy and Emit.
type Router struct {
	v   *verify.Verifier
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

	// noPark makes Handle use the synchronous verifier: a txid-only batch
	// whose tree is unknown is refused at once (the behavior without parking).
	noPark bool
	// httpSrc is the HTTP tree source, for its metrics (nil without
	// -tree-fetch-url).
	httpSrc *treesource.HTTPTreeSource
	// usage is the bflow usage tap (nil when off); feed polls the
	// funded-state feed into the policy's funded rule (nil when off).
	usage *usageTap
	feed  *fundedFeed
	// v2 is the version 2 intake (-v2); nil reads version 1.
	v2 *intake2
	// certs is the version 2 certificate checker (nil without -cert).
	certs *certs2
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

// NewRouter wires the stages with DefaultLimits. fwd may be nil (BEEF-through
// not built).
func NewRouter(v *verify.Verifier, p *policy.Policy, rw *emit.Rewriter, out emit.Emitter, fwd emit.Forwarder) *Router {
	if fwd == nil {
		fwd = emit.NotBuilt{}
	}
	r := &Router{v: v, p: p, rw: rw, out: out, fwd: fwd, seq: map[seqKey]uint64{}}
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
// verified batch's carrier, age and inner packets with what became of them.
// Call it before Serve or ReadStream.
func (r *Router) SetTrace(w io.Writer) { r.trace = log.New(w, "", 0) }

// Limits returns the effective limits.
func (r *Router) Limits() Limits { return r.lim }

// SetParking turns parking on (the default) or off. With it off, a txid-only
// batch whose tree is unknown is refused at once as tree_miss. Call it
// before Serve or ReadStream.
func (r *Router) SetParking(on bool) { r.noPark = !on }

// Handle processes one whole delivery record, metering its outcome per
// publisher and destination prefix class. A txid-only batch whose tree is
// not known yet parks in the verifier (verify.Park) and is finished later,
// from the goroutine that makes its tree known or expires it; rec is
// retained until then (ReadStream allocates each record afresh).
func (r *Router) Handle(ctx context.Context, rec []byte) {
	r.records.Add(1)
	if r.v2 != nil {
		r.v2.handle(ctx, rec)
		return
	}
	if r.noPark {
		b, err := r.v.VerifyDelivery(ctx, rec)
		r.finish(rec, b, err)
		return
	}
	r.v.VerifyDeliveryAsync(ctx, rec, func(b *verify.Batch, err error) { r.finish(rec, b, err) })
}

// finish applies policy B to a verified batch and emits it, or meters its
// refusal.
func (r *Router) finish(rec []byte, b *verify.Batch, err error) {
	if err != nil {
		// Counted by the verifier per reason, and here per publisher.
		var rf *verify.Refusal
		errors.As(err, &rf)
		r.meter.refused(rf, len(rec))
		if r.trace != nil {
			r.trace.Printf("%s refuse %s, %d bytes", traceNow(), err, len(rec))
		}
		return
	}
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

// traceBatch writes the -trace line of one verified batch. age is the
// router's clock minus the publisher's created stamp, so it is a latency
// only when the two clocks agree.
func (r *Router) traceBatch(b *verify.Batch, d policy.Decision, sums, outcome []string) {
	var sb strings.Builder
	age := time.Duration(time.Now().UnixMicro()-int64(b.Created)) * time.Microsecond
	fmt.Fprintf(&sb, "%s verified carrier %s from publisher %x, tree %s:%d, seq %d, age %v, %s",
		traceNow(), b.Carrier, b.Publisher[:8], b.Tree.String()[:16], b.Output, b.Seq, age.Round(100*time.Microsecond), d.Action)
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
func (r *Router) reserveUsage(b *verify.Batch, d policy.Decision) bool {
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
// (reordering). Neither refuses a batch: the spent set already refuses a
// replay, and lateness is the policy's age rule.
func (r *Router) trackSeq(b *verify.Batch) {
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
	return objfmt.BEEFDeliveryHeaderSize + objfmt.BEEFRecordMaxEnvelope + r.v.MaxObject()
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
		ln.Close()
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
			c.Close()
			continue
		}
		wg.Add(1)
		r.active.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			defer r.active.Add(-1)
			defer c.Close()
			stop := context.AfterFunc(ctx, func() { c.Close() })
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
	vc := r.v.Counters()
	counter("bgw_router_records_total", "Delivery records read.", r.records.Load())
	counter("bgw_router_framing_errors_total", "Delivery streams ended by a framing error.", r.framingErrors.Load())
	counter("bgw_router_stream_timeouts_total", "Delivery streams ended by the idle or record read deadline.", r.timeouts.Load())
	counter("bgw_router_budget_refused_total", "Delivery streams ended because the in-flight byte budget was spent.", r.budgetRefused.Load())
	counter("bgw_router_connections_refused_total", "Delivery connections closed at once because the connection limit was reached.", r.connsRefused.Load())
	counter("bgw_router_accept_errors_total", "Accept errors retried with backoff.", r.acceptErrors.Load())
	fmt.Fprintf(bw, "# HELP bgw_router_connections Delivery connections open.\n# TYPE bgw_router_connections gauge\nbgw_router_connections %d\n", r.active.Load())
	fmt.Fprintf(bw, "# HELP bgw_router_inflight_bytes Bytes held by records being read or handled.\n# TYPE bgw_router_inflight_bytes gauge\nbgw_router_inflight_bytes %d\n", r.inFlight.Load())
	counter("bgw_router_accepted_total", "Batches that passed verification.", vc.Accepted.Load())
	fmt.Fprintf(bw, "# HELP bgw_router_refused_total Batches refused by verification, per reason.\n# TYPE bgw_router_refused_total counter\n")
	for _, rs := range verify.Reasons() {
		fmt.Fprintf(bw, "bgw_router_refused_total{reason=%q} %d\n", rs.String(), vc.Refused(rs))
	}
	counter("bgw_router_signatures_total", "ECDSA verifications made: one per batch reaching the signature step, before it parks or as it verifies.", vc.Signatures.Load())
	counter("bgw_router_signatures_carried_total", "Batches released from the park whose signature, checked before they parked, stood for their tree's output (no second verification).", vc.SignaturesCarried.Load())
	counter("bgw_router_claim_key_derivations_total", "Claimed publishers' flow keys derived for the check before parking (no held tree or remembered key had one).", vc.ClaimKeyDerivations.Load())
	counter("bgw_router_claim_keys_limited_total", "Unknown claims' batches refused as park_full because the unknown claims' derivation budget was spent.", vc.ClaimKeysLimited.Load())
	counter("bgw_router_trees_verified_total", "Funding trees verified and newly held (inserted once a carrier spending them verifies).", vc.TreesVerified.Load())
	counter("bgw_router_tree_checks_total", "Tree verifications run (BUMP and derivation), concurrent misses coalesced; includes trees whose carrier then failed.", vc.TreeChecks.Load())
	counter("bgw_router_tree_cache_hits_total", "Batches whose tree was already held.", vc.CacheHits.Load())
	counter("bgw_router_trees_evicted_total", "Trees evicted from the cache (then retired).", r.v.Cache().Evicted())
	fmt.Fprintf(bw, "# HELP bgw_router_trees Trees held.\n# TYPE bgw_router_trees gauge\nbgw_router_trees %d\n", r.v.Cache().Len())
	pc := r.v.Pending()
	counter("bgw_router_tree_pending_hits_total", "Batches whose tree was pending (verified on an earlier miss whose carrier did not verify), so no tree check ran.", vc.PendingHits.Load())
	counter("bgw_router_tree_refuted_hits_total", "Batches whose publisher claim an earlier tree check on the same tree already refuted, so no tree check ran.", vc.RefutedHits.Load())
	counter("bgw_router_trees_pending_evicted_total", "Pending trees evicted to make room (safe: none of their outputs was spent).", pc.Evicted())
	fmt.Fprintf(bw, "# HELP bgw_router_trees_pending Trees verified but not yet spent by a signed carrier.\n# TYPE bgw_router_trees_pending gauge\nbgw_router_trees_pending %d\n", pc.Len())
	fmt.Fprintf(bw, "# HELP bgw_router_trees_pending_bytes Estimated bytes held by pending trees.\n# TYPE bgw_router_trees_pending_bytes gauge\nbgw_router_trees_pending_bytes %d\n", pc.Bytes())
	ps := r.v.ParkStats()
	counter("bgw_router_parked_total", "Batches parked: txid-only batches whose tree was not known yet, and batches queued behind them to keep arrival order.", ps.Parked)
	fmt.Fprintf(bw, "# HELP bgw_router_park_released_total Parked batches released when their tree arrived, by the outcome of their verification.\n# TYPE bgw_router_park_released_total counter\n")
	fmt.Fprintf(bw, "bgw_router_park_released_total{outcome=\"verified\"} %d\n", ps.ReleasedVerified)
	fmt.Fprintf(bw, "bgw_router_park_released_total{outcome=\"refused\"} %d\n", ps.ReleasedRefused)
	counter("bgw_router_park_expired_total", "Parked batches whose tree did not arrive within the park's age (refused as tree_miss).", ps.Expired)
	counter("bgw_router_park_full_total", "Parked batches evicted by a park bound (refused as park_full).", ps.Full)
	counter("bgw_router_park_refused_total", "Batches not parked: too large, or an unknown claim's batch with no room in its share (refused as park_full).", ps.Refused)
	fmt.Fprintf(bw, "# HELP bgw_router_parked Batches parked now.\n# TYPE bgw_router_parked gauge\nbgw_router_parked %d\n", ps.Len)
	fmt.Fprintf(bw, "# HELP bgw_router_parked_bytes Bytes the parked batches hold.\n# TYPE bgw_router_parked_bytes gauge\nbgw_router_parked_bytes %d\n", ps.Bytes)
	fmt.Fprintf(bw, "# HELP bgw_router_parked_unknown Batches parked now under claims the router cannot tie to a verified tree, the allow list or a flow descriptor.\n# TYPE bgw_router_parked_unknown gauge\nbgw_router_parked_unknown %d\n", ps.Unknown)
	counter("bgw_router_tree_fetches_total", "Tree fetches started on a miss (a tree source).", vc.TreeFetches.Load())
	counter("bgw_router_tree_fetch_failures_total", "Tree fetches that found no tree, or one that failed its tree check.", vc.TreeFetchFailures.Load())
	counter("bgw_router_trees_fetched_total", "Fetched trees that passed the tree check and released their parked batches.", vc.TreesFetched.Load())
	fmt.Fprintf(bw, "# HELP bgw_router_tree_fetch_queue Trees waiting for a fetch slot.\n# TYPE bgw_router_tree_fetch_queue gauge\nbgw_router_tree_fetch_queue %d\n", r.v.FetchQueueLen())
	counter("bgw_router_tree_fetch_enqueued_total", "Tree fetches queued because every fetch slot was busy.", vc.TreeFetchEnqueued.Load())
	counter("bgw_router_tree_fetch_dropped_full_total", "Tree fetches neither started nor queued because every slot was busy and the queue was full.", vc.TreeFetchDroppedFull.Load())
	counter("bgw_router_tree_fetch_retries_total", "Tree fetches started again after a failed one while batches still waited.", vc.TreeFetchRetries.Load())
	fmt.Fprintf(bw, "# HELP bgw_router_tree_fetch_abandoned_total Queued or retrying tree fetches given up, by reason: every batch parked on the tree was released or expired first, or the tree's attempts were spent.\n# TYPE bgw_router_tree_fetch_abandoned_total counter\n")
	fmt.Fprintf(bw, "bgw_router_tree_fetch_abandoned_total{reason=\"nothing_waits\"} %d\n", vc.TreeFetchAbandonedIdle.Load())
	fmt.Fprintf(bw, "bgw_router_tree_fetch_abandoned_total{reason=\"attempts_spent\"} %d\n", vc.TreeFetchAbandonedAttempts.Load())
	counter("bgw_router_callback_panics_total", "Panics recovered while finishing a batch released from the park.", vc.CallbackPanics.Load())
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
