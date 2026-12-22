package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/fabric"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/verify"
)

// Version 2 intake (-v2). A delivery record is framed here, its object is
// checked by the checker every version 2 station shares (internal/fabric),
// and a batch that passes goes through the same policy, rewrite, emit and
// metering as a version 1 batch.
//
// A batch whose sheet is not held and did not come with it parks, bounded
// like the version 1 park (-park-*), while the sheet is fetched
// (-tree-fetch-url, GET /tree/<txid>). It is checked again when the sheet
// arrives, by a fetch or inside another batch, and refused as miss when it
// does not within -park-max-age. A batch that arrives while others wait for
// its sheet is not held behind them: version 2 batches of one sheet may be
// emitted out of arrival order across a park.
//
// Stamps used are kept in one record (-stamps-log), written through every
// -stamps-sync. A stop between two syncs forgets the stamps used since the
// last one: those batches could be taken once more after a restart.

// Refusal reasons the intake adds to the checker's (fabric.Reason).
const (
	v2Delivery = "delivery"  // the delivery record does not frame
	v2ParkFull = "park_full" // no room to wait for the sheet
	v2Panic    = "panic"     // a panic was recovered
)

// DefaultStampsSync is how often the record of stamps used is made durable.
const DefaultStampsSync = time.Second

// fetchSlots is how many sheets are fetched at once.
const fetchSlots = 8

// minSheetBackoff is the wait before a sheet fetch's first retry; it doubles.
const minSheetBackoff = 10 * time.Millisecond

// held is one delivery record waiting for its sheet.
type held struct {
	rec, obj []byte
	id       [32]byte
	topic    string
}

// intake2 is the version 2 intake of a Router.
type intake2 struct {
	r     *Router
	chk   *fabric.Checker
	park  *verify.Park[*held]
	src   verify.TreeSource // nil: no fetch
	known func([33]byte) bool
	// maxRec bounds a delivery record.
	maxRec       int
	fetchTimeout time.Duration
	attempts     int
	log          *postage.Log // nil: stamps used are kept in memory only

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	slots  chan struct{}
	mu     sync.Mutex
	busy   map[chainhash.Hash]struct{}
	closed bool

	refused                            [fabric.NReasons]atomic.Uint64
	refDelivery, refParkFull, refPanic atomic.Uint64

	provenMu                                 sync.RWMutex
	proven                                   map[[33]byte]struct{}
	fetches, fetched, fetchErrors, fetchBusy atomic.Uint64
	fetchRefused, syncErrors                 atomic.Uint64
}

// memSeen is a record of stamps used that lives as long as the process.
type memSeen struct {
	mu sync.Mutex
	m  map[postage.Outpoint][32]byte
}

func (s *memSeen) Lookup(o postage.Outpoint) ([32]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.m[o]
	return c, ok
}

func (s *memSeen) Add(o postage.Outpoint, c [32]byte, _ uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[o] = c
	return nil
}

func (*memSeen) Sync() error   { return nil }
func (*memSeen) Floor() uint32 { return 0 }

// intake2Options configure newIntake2.
type intake2Options struct {
	Verifier     *postage.Verifier
	Log          *postage.Log
	Source       verify.TreeSource
	Known        func([33]byte) bool
	MaxObject    int
	Park         verify.ParkOptions
	FetchTimeout time.Duration
	Attempts     int
	SyncEvery    time.Duration
}

func newIntake2(r *Router, o intake2Options) (*intake2, error) {
	in := &intake2{
		r: r, src: o.Source, known: o.Known, log: o.Log,
		maxRec:       objfmt.BEEFDeliveryHeaderSize + objfmt.BEEFRecordMaxEnvelope + o.MaxObject,
		fetchTimeout: o.FetchTimeout, attempts: max(o.Attempts, 1),
		slots: make(chan struct{}, fetchSlots), busy: map[chainhash.Hash]struct{}{}, proven: map[[33]byte]struct{}{},
	}
	if in.known == nil {
		in.known = func([33]byte) bool { return false }
	}
	chk, err := fabric.New(fabric.Config{
		Verifier:  o.Verifier,
		MaxObject: o.MaxObject,
		Admit:     func(pub [33]byte, _ [32]byte) bool { return r.p.AdmitPublisher(pub) },
	})
	if err != nil {
		return nil, err
	}
	in.chk = chk
	in.park = verify.NewPark(o.Park, func(h *held, why verify.Reason) {
		if why == verify.ReasonParkFull {
			in.refuse(h.rec, v2ParkFull, nil)
			return
		}
		in.refuseReason(h.rec, &fabric.Refusal{Reason: fabric.Miss, Why: "the sheet did not arrive"})
	})
	in.ctx, in.cancel = context.WithCancel(context.Background())
	if o.Log != nil && o.SyncEvery > 0 {
		in.wg.Add(1)
		go in.syncLoop(o.SyncEvery)
	}
	return in, nil
}

func (in *intake2) syncLoop(every time.Duration) {
	defer in.wg.Done()
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-in.ctx.Done():
			return
		case <-t.C:
			if err := in.chk.Sync(); err != nil {
				in.syncErrors.Add(1)
			}
		}
	}
}

// split frames a delivery record: its object, the TopicID it was delivered
// under, and the topic's name when a submission record names it.
func (in *intake2) split(rec []byte) (*held, error) {
	if len(rec) > in.maxRec {
		return nil, fmt.Errorf("delivery record of %d bytes", len(rec))
	}
	id, payload, n, err := objfmt.DecodeBEEFDelivery(rec)
	if err != nil || n != len(rec) {
		return nil, fmt.Errorf("framing: %v (%d of %d bytes)", err, n, len(rec))
	}
	obj, topics, err := objfmt.SplitBEEFPayload(payload)
	if err != nil {
		return nil, err
	}
	h := &held{rec: rec, obj: obj, id: id}
	if topics == nil {
		return h, nil
	}
	for _, t := range topics {
		if objfmt.TopicID(t) == id {
			h.topic = t
			return h, nil
		}
	}
	return nil, errors.New("delivery TopicID names none of the record's topics")
}

// handle takes one whole delivery record. rec is retained while it is
// parked.
func (in *intake2) handle(ctx context.Context, rec []byte) {
	h, err := in.split(rec)
	if err != nil {
		in.refuse(rec, v2Delivery, nil)
		if in.r.trace != nil {
			in.r.trace.Printf("%s refuse delivery: %v, %d bytes", traceNow(), err, len(rec))
		}
		return
	}
	in.guarded(rec, func() { in.check(ctx, h, false) })
}

// guarded runs fn; a panic in it is metered as a refusal of rec, as the
// version 1 intake does, and does not end the process.
func (in *intake2) guarded(rec []byte, fn func()) {
	defer func() {
		if p := recover(); p != nil {
			in.refuse(rec, v2Panic, nil)
			if in.r.trace != nil {
				in.r.trace.Printf("%s refuse panic: %v, %d bytes", traceNow(), p, len(rec))
			}
		}
	}()
	fn()
}

// check checks h and finishes it: emitted, refused, or (unless released,
// which is a batch handed back by the park) parked for its sheet. It
// reports whether the batch passed.
func (in *intake2) check(ctx context.Context, h *held, released bool) bool {
	b, rf := in.chk.Check(ctx, h.obj, h.id)
	if rf != nil {
		if rf.Reason == fabric.Miss && !released {
			in.parkFor(h, rf)
			return false
		}
		in.refuseReason(h.rec, rf)
		// A refused batch may still have brought its sheet.
		if !released && rf.Sheet != (chainhash.Hash{}) && in.park.Waiting(rf.Sheet) && in.chk.Holds(rf.Sheet) {
			in.release(rf.Sheet)
		}
		return false
	}
	in.prove(b.Publisher)
	topic := h.topic
	if topic == "" {
		topic, _ = in.r.p.TopicName(b.Network)
	}
	in.r.finish(h.rec, &verify.Batch{
		Publisher: b.Publisher, Topic: topic, Seq: b.Seq, Mode: record.ModeEither,
		Packets: b.Packets, Created: b.Created, Tree: b.Sheet, Output: b.Vout, Carrier: b.Carrier, Object: h.obj,
	}, nil)
	// A sheet that came with this batch frees the batches waiting for it.
	if !released && in.park.Waiting(b.Sheet) {
		in.release(b.Sheet)
	}
	return true
}

// maxProven bounds the publishers remembered as proven here.
const maxProven = 4096

// prove remembers a publisher a batch of whose passed here.
func (in *intake2) prove(pub [33]byte) {
	in.provenMu.RLock()
	_, ok := in.proven[pub]
	in.provenMu.RUnlock()
	if ok {
		return
	}
	in.provenMu.Lock()
	if len(in.proven) < maxProven {
		in.proven[pub] = struct{}{}
	}
	in.provenMu.Unlock()
}

// isKnown reports whether a claim is one the park gives its own share: the
// policy lists the publisher, or a batch of the publisher's passed here.
// The claim itself is not proven when a batch parks: its sheet is what is
// missing. See docs/configuration.md, "Record version 2".
func (in *intake2) isKnown(pub [33]byte) bool {
	if in.known(pub) {
		return true
	}
	in.provenMu.RLock()
	defer in.provenMu.RUnlock()
	_, ok := in.proven[pub]
	return ok
}

func (in *intake2) parkFor(h *held, rf *fabric.Refusal) {
	if !in.park.Put(rf.Sheet, rf.Publisher, in.isKnown(rf.Publisher), int64(len(h.rec)), h) {
		in.refuse(h.rec, v2ParkFull, nil)
		return
	}
	// The sheet may have arrived between the check and the park.
	if in.chk.Holds(rf.Sheet) {
		in.release(rf.Sheet)
		return
	}
	in.fetch(rf.Sheet, rf.Publisher)
}

func (in *intake2) release(sheet chainhash.Hash) {
	in.park.Release(sheet, func(h *held) {
		ok := false
		in.guarded(h.rec, func() { ok = in.check(in.ctx, h, true) })
		in.park.Released(ok)
	})
}

// fetch asks the source for sheet while batches wait for it: one fetch per
// sheet at a time, fetchSlots at once. With every slot busy the sheet is
// not fetched now; the next batch that parks for it asks again.
func (in *intake2) fetch(sheet chainhash.Hash, pub [33]byte) {
	if in.src == nil {
		return
	}
	in.mu.Lock()
	if _, ok := in.busy[sheet]; ok || in.closed {
		in.mu.Unlock()
		return
	}
	select {
	case in.slots <- struct{}{}:
	default:
		in.mu.Unlock()
		in.fetchBusy.Add(1)
		return
	}
	in.busy[sheet] = struct{}{}
	in.wg.Add(1)
	in.mu.Unlock()
	go func() {
		defer in.wg.Done()
		defer func() { _ = recover() }() // a panic ends this fetch; its batches expire
		defer func() {
			in.mu.Lock()
			delete(in.busy, sheet)
			in.mu.Unlock()
			<-in.slots
		}()
		backoff := max(minSheetBackoff, in.park.Options().MaxAge/8)
		for i := 0; i < in.attempts && in.park.Waiting(sheet); i++ {
			if i > 0 {
				select {
				case <-in.ctx.Done():
					return
				case <-time.After(backoff):
				}
				backoff *= 2
			}
			in.fetches.Add(1)
			ctx, cancel := context.WithTimeout(in.ctx, in.fetchTimeout)
			tx, err := in.src.FetchTree(ctx, sheet, pub)
			cancel()
			if err != nil {
				in.fetchErrors.Add(1)
				if errors.Is(err, verify.ErrTreeNotFound) {
					return // the source does not have it: asking again will not help
				}
				continue
			}
			proof, err := tx.AtomicBEEF(false)
			if err != nil {
				in.fetchErrors.Add(1)
				return
			}
			if id, rf := in.chk.AddSheet(in.ctx, proof); rf != nil || id != sheet {
				// The batches waiting are refused as they expire.
				in.fetchRefused.Add(1)
				return
			}
			in.fetched.Add(1)
			in.release(sheet)
			return
		}
	}()
}

// refuseReason meters a refusal of the checker's. A refusal is counted
// against a publisher only when the publisher is proven, not just claimed.
func (in *intake2) refuseReason(rec []byte, rf *fabric.Refusal) {
	in.refused[rf.Reason].Add(1)
	var pub *[33]byte
	if !rf.Claimed && rf.Publisher != ([33]byte{}) {
		pub = &rf.Publisher
	}
	in.r.meter.refusedAs(rf.Reason.String(), pub, len(rec))
	if in.r.trace != nil {
		in.r.trace.Printf("%s refuse %s, %d bytes", traceNow(), rf, len(rec))
	}
}

func (in *intake2) refuse(rec []byte, reason string, pub *[33]byte) {
	switch reason {
	case v2Delivery:
		in.refDelivery.Add(1)
	case v2ParkFull:
		in.refParkFull.Add(1)
	case v2Panic:
		in.refPanic.Add(1)
	}
	in.r.meter.refusedAs(reason, pub, len(rec))
}

// drain waits until nothing is parked, or ctx ends.
func (in *intake2) drain(ctx context.Context) error { return in.park.Wait(ctx) }

// close stops fetches, refuses what is still parked, waits (bounded by
// ctx) for the goroutines, and makes the record of stamps used durable.
// A second call does nothing.
func (in *intake2) close(ctx context.Context) error {
	in.mu.Lock()
	was := in.closed
	in.closed = true
	in.mu.Unlock()
	if was {
		return nil
	}
	in.cancel()
	in.park.ExpireAll()
	done := make(chan struct{})
	go func() { in.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
	}
	_ = in.park.Wait(ctx)
	err := in.chk.Sync()
	if in.log != nil {
		err = errors.Join(err, in.log.Close())
	}
	return err
}

// writeMetrics writes the version 2 intake's counters.
func (in *intake2) writeMetrics(w io.Writer) {
	p := printer(w)
	p("# HELP bgw_router_v2_accepted_total Version 2 batches that passed the check.\n# TYPE bgw_router_v2_accepted_total counter\nbgw_router_v2_accepted_total %d\n", in.chk.Counters.Accepted.Load())
	p("# HELP bgw_router_v2_refused_total Version 2 batches refused before policy, per reason (a batch that parked and then passed is not counted).\n# TYPE bgw_router_v2_refused_total counter\n")
	for _, rs := range fabric.Reasons() {
		p("bgw_router_v2_refused_total{reason=%q} %d\n", rs.String(), in.refused[rs].Load())
	}
	p("bgw_router_v2_refused_total{reason=%q} %d\n", v2Delivery, in.refDelivery.Load())
	p("bgw_router_v2_refused_total{reason=%q} %d\n", v2ParkFull, in.refParkFull.Load())
	p("bgw_router_v2_refused_total{reason=%q} %d\n", v2Panic, in.refPanic.Load())
	counter := func(name, help string, v uint64) {
		p("# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, v)
	}
	gauge := func(name, help string, v int64) {
		p("# HELP %s %s\n# TYPE %s gauge\n%s %d\n", name, help, name, name, v)
	}
	counter("bgw_router_v2_sheets_total", "Sheets checked and held.", in.chk.Counters.Sheets.Load())
	counter("bgw_router_v2_sheets_evicted_total", "Sheets dropped for room.", in.chk.Counters.Evicted.Load())
	st := in.park.Stats()
	counter("bgw_router_v2_parked_total", "Batches parked for a sheet not held yet.", st.Parked)
	counter("bgw_router_v2_park_released_total", "Parked batches checked again when their sheet arrived and passed.", st.ReleasedVerified)
	counter("bgw_router_v2_park_released_refused_total", "Parked batches checked again when their sheet arrived and refused.", st.ReleasedRefused)
	counter("bgw_router_v2_park_expired_total", "Parked batches refused as miss: the sheet did not arrive in time.", st.Expired)
	gauge("bgw_router_v2_park_batches", "Batches parked now.", int64(st.Len))
	gauge("bgw_router_v2_park_bytes", "Bytes the parked batches hold.", st.Bytes)
	counter("bgw_router_v2_sheet_fetches_total", "Sheet fetches started, retries included.", in.fetches.Load())
	counter("bgw_router_v2_sheet_fetched_total", "Sheets fetched, checked and held.", in.fetched.Load())
	counter("bgw_router_v2_sheet_fetch_errors_total", "Sheet fetches that failed or found nothing.", in.fetchErrors.Load())
	counter("bgw_router_v2_sheet_fetch_refused_total", "Fetched sheets the check refused.", in.fetchRefused.Load())
	counter("bgw_router_v2_sheet_fetch_busy_total", "Sheet fetches not started because every slot was busy.", in.fetchBusy.Load())
	counter("bgw_router_v2_stamps_sync_errors_total", "Failures to make the record of stamps used durable.", in.syncErrors.Load())
	if in.log != nil {
		gauge("bgw_router_v2_stamps_recorded", "Stamps in the record of stamps used.", int64(in.log.Len()))
	}
}
