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
	"github.com/lightwebinc/bgateway/internal/park"
	"github.com/lightwebinc/bgateway/internal/policy"
	"github.com/lightwebinc/bgateway/internal/stampslog"
	"github.com/lightwebinc/bgateway/internal/treesource"
)

// The intake. A delivery record is framed here, its object is checked by the
// checker every station shares (internal/fabric), and a batch that passes
// goes through policy, rewrite, emit and metering.
//
// A batch whose sheet is not held and did not come with it parks, bounded
// (-park-*), while the sheet is fetched (-tree-fetch-url, GET /tree/<txid>).
// It parks, and a fetch starts for it, only once its publisher's signatures
// on it are checked, and the same carrier parks once at a time.
// It is checked again when the sheet arrives, by a fetch or inside another
// batch, and refused as sheet_miss when it does not within -park-max-age. A batch
// that arrives while others wait for its sheet is not held behind them:
// batches of one sheet may be emitted out of arrival order across a park.
//
// Stamps used are kept in one record (-stamps-log), written through every
// -stamps-sync. A stop between two syncs forgets the stamps used since the
// last one: those batches could be taken once more after a restart.
//
// Once a minute the headers are asked again about the sheets held whose
// block is near the tip, and with -stamps-log the sheets held are written to
// a file beside it, so a restart does not wait for them to be shown again.

// Refusal reasons the intake adds to the checker's (fabric.Reason).
const (
	reasonDelivery = "delivery"  // the delivery record does not frame
	reasonParkFull = "park_full" // no room to wait for the sheet
	reasonPanic    = "panic"     // a panic was recovered
)

// DefaultStampsSync is how often the record of stamps used is made durable.
const DefaultStampsSync = time.Second

// DefaultStampsMaxAge is -stamps-max-age: a day of blocks, as bgw-link and
// bgw-site keep.
const DefaultStampsMaxAge = 144

// DefaultSheetsEvery is how often the sheets held are checked against the
// headers again and written to their file.
const DefaultSheetsEvery = fabric.RecheckEvery

// sheetsFile is the sheets file's name beside -stamps-log.
const sheetsFile = ".sheets"

// sheetsLoad bounds the time a start gives the sheets file: what is not
// checked by then is left out, and shown again by its publisher.
const sheetsLoad = 10 * time.Second

// fetchSlots is how many sheets are fetched at once.
const fetchSlots = 8

// minSheetBackoff is the wait before a sheet fetch's first retry; it doubles.
const minSheetBackoff = 10 * time.Millisecond

// held is one delivery record waiting for its sheet.
type held struct {
	rec, obj []byte
	id       [32]byte
	topic    string
	// claim is set while it is parked: its publisher proved that it made it.
	claim *fabric.Claim
}

// intake is the intake of a Router.
type intake struct {
	r     *Router
	chk   *fabric.Checker
	park  *park.Park[*held]
	src   treesource.TreeSource // nil: no fetch
	known func([33]byte) bool
	// maxRec bounds a delivery record.
	maxRec       int
	fetchTimeout time.Duration
	attempts     int
	log          *stampslog.Record // nil: stamps used are kept in memory only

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
	stampsPruned, pruneErrors                atomic.Uint64
	sheetsLoaded, sheetsDropped, saveErrors  atomic.Uint64
	prune                                    func() // stops the record's prune
	sheetsPath                               string // "": the sheets held are not kept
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

// intakeOptions configure newIntake.
type intakeOptions struct {
	Verifier     *postage.Verifier
	Log          *stampslog.Record
	Source       treesource.TreeSource
	Known        func([33]byte) bool
	MaxObject    int
	Park         park.Options
	FetchTimeout time.Duration
	Attempts     int
	SyncEvery    time.Duration
	// MaxAge is how many blocks below the tip a sheet may lie; the record
	// of stamps used drops older ones (0 = any age, nothing dropped).
	MaxAge uint32
	// PruneEvery is how often the record is pruned (0 = stampslog.DefaultEvery).
	PruneEvery time.Duration
	// SheetsPath, when set, is the file the sheets held are kept in.
	SheetsPath string
	// SheetsEvery is how often the sheets held are checked against the
	// headers again and written (0 = DefaultSheetsEvery).
	SheetsEvery time.Duration
}

func newIntake(r *Router, o intakeOptions) (*intake, error) {
	in := &intake{
		r: r, src: o.Source, known: o.Known, log: o.Log,
		maxRec:       objfmt.BEEFDeliveryHeaderSize + objfmt.BEEFRecordMaxEnvelope + o.MaxObject,
		fetchTimeout: o.FetchTimeout, attempts: o.Attempts,
		slots: make(chan struct{}, fetchSlots), busy: map[chainhash.Hash]struct{}{}, proven: map[[33]byte]struct{}{},
	}
	if in.attempts <= 0 {
		in.attempts = DefaultFetchAttempts
	}
	if in.fetchTimeout <= 0 {
		in.fetchTimeout = treesource.DefaultFetchTimeout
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
	in.park = park.New(o.Park, func(h *held, why park.Reason) {
		if why == park.Full {
			in.refuse(h.rec, reasonParkFull, nil)
			return
		}
		in.refuseReason(h.rec, &fabric.Refusal{Reason: fabric.Miss, Why: "the sheet did not arrive"})
	})
	in.ctx, in.cancel = context.WithCancel(context.Background())
	if o.Log != nil && o.SyncEvery > 0 {
		in.wg.Add(1)
		go in.syncLoop(o.SyncEvery)
	}
	in.prune = func() {}
	if o.Log != nil && o.MaxAge > 0 {
		if n, err := stampslog.Forget(in.ctx, o.Log, o.Verifier.Headers, o.MaxAge); err != nil {
			in.cancel()
			in.wg.Wait()
			return nil, fmt.Errorf("the record of stamps used: %w", err)
		} else {
			in.stampsPruned.Add(uint64(n)) //nolint:gosec // a count
		}
		in.prune = stampslog.Start(in.ctx, o.Log, o.Verifier.Headers, o.MaxAge, o.PruneEvery, func(n int, err error) {
			if err != nil {
				in.pruneErrors.Add(1)
				return
			}
			in.stampsPruned.Add(uint64(n)) //nolint:gosec // a count
		})
	}
	in.sheetsPath = o.SheetsPath
	in.loadSheets()
	if o.SheetsEvery <= 0 {
		o.SheetsEvery = DefaultSheetsEvery
	}
	in.wg.Add(1)
	go in.sheetsLoop(o.SheetsEvery)
	return in, nil
}

// loadSheets holds again the sheets a run before this one kept. Whatever is
// wrong with the file, the router starts: a sheet that is not held is shown
// again.
func (in *intake) loadSheets() {
	if in.sheetsPath == "" {
		return
	}
	ctx, cancel := context.WithTimeout(in.ctx, sheetsLoad)
	defer cancel()
	held, refused, err := in.chk.LoadSheets(ctx, in.sheetsPath)
	in.sheetsLoaded.Add(uint64(held))     //nolint:gosec // a count
	in.sheetsDropped.Add(uint64(refused)) //nolint:gosec // a count
	if err != nil {
		in.sheetsDropped.Add(1)
		if in.r.trace != nil {
			in.r.trace.Printf("%s sheets file: %v", traceNow(), err)
		}
	}
}

func (in *intake) sheetsLoop(every time.Duration) {
	defer in.wg.Done()
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-in.ctx.Done():
			return
		case <-t.C:
			_, _ = in.chk.Recheck(in.ctx) // counted by the checker
			_ = in.saveSheets()
		}
	}
}

func (in *intake) saveSheets() error {
	if in.sheetsPath == "" {
		return nil
	}
	err := in.chk.SaveSheets(in.sheetsPath)
	if err != nil {
		in.saveErrors.Add(1)
		err = fmt.Errorf("sheets file: %w", err)
	}
	return err
}

func (in *intake) syncLoop(every time.Duration) {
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
func (in *intake) split(rec []byte) (*held, error) {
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
func (in *intake) handle(ctx context.Context, rec []byte) {
	h, err := in.split(rec)
	if err != nil {
		in.refuse(rec, reasonDelivery, nil)
		if in.r.trace != nil {
			in.r.trace.Printf("%s refuse delivery: %v, %d bytes", traceNow(), err, len(rec))
		}
		return
	}
	in.guarded(rec, func() { in.check(ctx, h, false) })
}

// guarded runs fn; a panic in it is metered as a refusal of rec and does not
// end the process.
func (in *intake) guarded(rec []byte, fn func()) {
	defer func() {
		if p := recover(); p != nil {
			in.refuse(rec, reasonPanic, nil)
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
func (in *intake) check(ctx context.Context, h *held, released bool) bool {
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
	in.r.finish(&policy.Batch{
		Publisher: b.Publisher, Topic: topic, Seq: b.Seq,
		Packets: b.Packets, Created: b.Created, Sheet: b.Sheet, Output: b.Vout, Carrier: b.Carrier, Object: h.obj,
	})
	// A sheet that came with this batch frees the batches waiting for it.
	if !released && in.park.Waiting(b.Sheet) {
		in.release(b.Sheet)
	}
	return true
}

// maxProven bounds the publishers remembered as proven here.
const maxProven = 4096

// prove remembers a publisher a batch of whose passed here.
func (in *intake) prove(pub [33]byte) {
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
// Every claim that parks is proven, but a key costs nothing to make: a
// policy that admits any publisher keeps the ones it has seen nothing of to
// a share together. See docs/configuration.md, "Park and sheet fetch".
func (in *intake) isKnown(pub [33]byte) bool {
	if in.known(pub) {
		return true
	}
	in.provenMu.RLock()
	defer in.provenMu.RUnlock()
	_, ok := in.proven[pub]
	return ok
}

func (in *intake) parkFor(h *held, rf *fabric.Refusal) {
	h.claim = rf.Claim
	switch in.park.Put(rf.Claim.Carrier, rf.Sheet, rf.Publisher, in.isKnown(rf.Publisher), int64(len(h.rec)), h) {
	case park.NoRoom:
		in.refuse(h.rec, reasonParkFull, nil)
		return
	case park.Waits:
		in.refuseReason(h.rec, &fabric.Refusal{Reason: fabric.Duplicate, Sheet: rf.Sheet, Publisher: rf.Publisher, Claimed: true,
			Why: "the same carrier waits for its sheet already"})
		return
	}
	// The sheet may have arrived between the check and the park.
	if in.chk.Holds(rf.Sheet) {
		in.release(rf.Sheet)
		return
	}
	in.fetch(rf.Sheet, rf.Claim)
}

func (in *intake) release(sheet chainhash.Hash) {
	in.park.Release(sheet, func(h *held) {
		ok := false
		in.guarded(h.rec, func() { ok = in.check(in.ctx, h, true) })
		in.park.Released(ok)
	})
}

// fetch asks the source for sheet while batches wait for it: one fetch per
// sheet at a time, fetchSlots at once. With every slot busy the sheet is
// not fetched now; the next batch that parks for it asks again. The sheet is
// held in the name of a publisher whose waiting batch is on it.
func (in *intake) fetch(sheet chainhash.Hash, by *fabric.Claim) {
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
			tx, err := in.src.FetchTree(ctx, sheet, by.Publisher)
			cancel()
			if err != nil {
				in.fetchErrors.Add(1)
				if errors.Is(err, treesource.ErrTreeNotFound) {
					return // the source does not have it: asking again will not help
				}
				continue
			}
			proof, err := tx.AtomicBEEF(false)
			if err != nil {
				in.fetchErrors.Add(1)
				return
			}
			claims := []*fabric.Claim{by}
			for _, h := range in.park.Values(sheet) {
				claims = append(claims, h.claim)
			}
			if id, rf := in.chk.AddSheet(in.ctx, proof, claims...); rf != nil || id != sheet {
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

// refuseReason meters a refusal of the checker's. It is counted under no
// publisher: a refused batch's publisher is claimed, not proven.
func (in *intake) refuseReason(rec []byte, rf *fabric.Refusal) {
	in.refused[rf.Reason].Add(1)
	in.r.meter.refusedAs(rf.Reason.String(), nil, len(rec))
	if in.r.trace != nil {
		in.r.trace.Printf("%s refuse %s, %d bytes", traceNow(), rf, len(rec))
	}
}

func (in *intake) refuse(rec []byte, reason string, pub *[33]byte) {
	switch reason {
	case reasonDelivery:
		in.refDelivery.Add(1)
	case reasonParkFull:
		in.refParkFull.Add(1)
	case reasonPanic:
		in.refPanic.Add(1)
	}
	in.r.meter.refusedAs(reason, pub, len(rec))
}

// drain waits until nothing is parked, or ctx ends.
func (in *intake) drain(ctx context.Context) error { return in.park.Wait(ctx) }

// close stops fetches, refuses what is still parked, waits (bounded by
// ctx) for the goroutines, and makes the record of stamps used durable.
// A second call does nothing.
func (in *intake) close(ctx context.Context) error {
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
	in.prune() // before the record closes
	err := errors.Join(in.chk.Sync(), in.saveSheets())
	if in.log != nil {
		err = errors.Join(err, in.log.Close())
	}
	return err
}

// writeMetrics writes the intake's counters.
func (in *intake) writeMetrics(w io.Writer) {
	p := printer(w)
	p("# HELP bgw_router_accepted_total Batches that passed the check.\n# TYPE bgw_router_accepted_total counter\nbgw_router_accepted_total %d\n", in.chk.Counters.Accepted.Load())
	p("# HELP bgw_router_refused_total Batches refused before policy, per reason (a batch that parked and then passed is not counted).\n# TYPE bgw_router_refused_total counter\n")
	for _, rs := range fabric.Reasons() {
		p("bgw_router_refused_total{reason=%q} %d\n", rs.String(), in.refused[rs].Load())
	}
	p("bgw_router_refused_total{reason=%q} %d\n", reasonDelivery, in.refDelivery.Load())
	p("bgw_router_refused_total{reason=%q} %d\n", reasonParkFull, in.refParkFull.Load())
	p("bgw_router_refused_total{reason=%q} %d\n", reasonPanic, in.refPanic.Load())
	counter := func(name, help string, v uint64) {
		p("# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, v)
	}
	gauge := func(name, help string, v int64) {
		p("# HELP %s %s\n# TYPE %s gauge\n%s %d\n", name, help, name, name, v)
	}
	counter("bgw_router_sheets_total", "Sheets checked and held.", in.chk.Counters.Sheets.Load())
	counter("bgw_router_sheets_evicted_total", "Sheets dropped for room.", in.chk.Counters.Evicted.Load())
	counter("bgw_router_sheets_reorged_total", "Sheets dropped because their block left the chain.", in.chk.Counters.Reorged.Load())
	counter("bgw_router_sheets_unasked_total", "Questions about held sheets' blocks the header source did not answer; the sheets stay held.", in.chk.Counters.Unasked.Load())
	n, size := in.chk.Held()
	gauge("bgw_router_sheets_held", "Sheets held now.", int64(n))
	gauge("bgw_router_sheets_held_bytes", "Bytes of the sheets held, as they travel.", size)
	if in.sheetsPath != "" {
		counter("bgw_router_sheets_loaded_total", "Sheets of the run before, checked again at the start and held.", in.sheetsLoaded.Load())
		counter("bgw_router_sheets_load_refused_total", "Entries of the sheets file not held at the start, a damaged file counted once.", in.sheetsDropped.Load())
		counter("bgw_router_sheets_save_errors_total", "Failures to write the sheets file.", in.saveErrors.Load())
	}
	st := in.park.Stats()
	counter("bgw_router_parked_total", "Batches parked for a sheet not held yet.", st.Parked)
	counter("bgw_router_park_released_total", "Parked batches checked again when their sheet arrived and passed.", st.ReleasedVerified)
	counter("bgw_router_park_released_refused_total", "Parked batches checked again when their sheet arrived and refused.", st.ReleasedRefused)
	counter("bgw_router_park_expired_total", "Parked batches refused as sheet_miss: the sheet did not arrive in time.", st.Expired)
	gauge("bgw_router_park_batches", "Batches parked now.", int64(st.Len))
	gauge("bgw_router_park_bytes", "Bytes the parked batches hold.", st.Bytes)
	counter("bgw_router_sheet_fetches_total", "Sheet fetches started, retries included.", in.fetches.Load())
	counter("bgw_router_sheet_fetched_total", "Sheets fetched, checked and held.", in.fetched.Load())
	counter("bgw_router_sheet_fetch_errors_total", "Sheet fetches that failed or found nothing.", in.fetchErrors.Load())
	counter("bgw_router_sheet_fetch_refused_total", "Fetched sheets the check refused.", in.fetchRefused.Load())
	counter("bgw_router_sheet_fetch_busy_total", "Sheet fetches not started because every slot was busy.", in.fetchBusy.Load())
	counter("bgw_router_stamps_sync_errors_total", "Failures to make the record of stamps used durable.", in.syncErrors.Load())
	counter("bgw_router_stamps_pruned_total", "Records of stamps used dropped as older than -stamps-max-age.", in.stampsPruned.Load())
	counter("bgw_router_stamps_prune_errors_total", "Failures to prune the record of stamps used.", in.pruneErrors.Load())
	if in.log != nil {
		gauge("bgw_router_stamps_recorded", "Stamps in the record of stamps used.", int64(in.log.Len()))
	}
}
