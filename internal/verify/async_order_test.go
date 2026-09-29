package verify

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/record"
)

// orderedCollector records the order results arrive in.
type orderedCollector struct {
	mu    sync.Mutex
	tags  []int
	errs  []error
	outs  []uint32
	slow  time.Duration
	total atomic.Int64
}

func (o *orderedCollector) done(tag int) func(*Batch, error) {
	return func(b *Batch, err error) {
		if o.slow > 0 {
			time.Sleep(o.slow)
		}
		o.mu.Lock()
		o.tags = append(o.tags, tag)
		o.errs = append(o.errs, err)
		if b != nil {
			o.outs = append(o.outs, b.Output)
		}
		o.mu.Unlock()
		o.total.Add(1)
	}
}

func (o *orderedCollector) wait(t *testing.T, n int) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for o.total.Load() < int64(n) {
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d results", o.total.Load(), n)
		}
		time.Sleep(time.Millisecond)
	}
}

// waitParked polls until the park holds n entries.
func waitParked(t *testing.T, v *Verifier, n int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for v.ParkStats().Len < n {
		if time.Now().After(deadline) {
			t.Fatalf("parked %d of %d", v.ParkStats().Len, n)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestParkOrderUnderConcurrentRelease is the review's ordering race: a
// fetch makes the tree pending and drains the parked batches on its own
// goroutine while later txid-only batches of the same tree keep arriving on
// another. Every batch must still be verified, and delivered, in arrival
// order: a later arrival joins the tree's queue instead of verifying
// alongside the drain. The slow callback widens the window the race needs.
func TestParkOrderUnderConcurrentRelease(t *testing.T) {
	const n = 40
	f := newFx(t, 81, "order publisher", n+1)
	_, v2 := f.batches(t, n)
	for round := range 8 {
		src := &treeSrc{tree: f.tree, gate: make(chan struct{})}
		v := newV(t, f, PathDirect, func(o *Options) { o.Source = src; o.Known = knowAll })
		c := &orderedCollector{slow: 200 * time.Microsecond}
		ctx := context.Background()
		for i, o := range v2 {
			if i == 3 {
				waitParked(t, v, 3)
				close(src.gate)
			}
			v.VerifyTopicAsync(ctx, o, testTopic, c.done(i+1))
		}
		c.wait(t, n)
		drain(t, v)
		c.mu.Lock()
		for i, tag := range c.tags {
			if tag != i+1 || c.errs[i] != nil {
				c.mu.Unlock()
				t.Fatalf("round %d: result %d is batch %d (%v); order %v", round, i, tag, c.errs[i], c.tags)
			}
		}
		c.mu.Unlock()
		if st := v.ParkStats(); st.Parked != st.ReleasedVerified || st.Len != 0 {
			t.Fatalf("round %d: stats %+v", round, st)
		}
	}
}

// TestParkOrderAgainstTreeCarrier: after a tree-carrying batch makes the
// tree known and releases its queue, a later batch arriving during that
// release still waits its turn.
func TestParkOrderAgainstTreeCarrier(t *testing.T) {
	const n = 24
	f := newFx(t, 82, "order publisher", n+1)
	first, v2 := f.batches(t, n)
	v := newV(t, f, PathDirect, func(o *Options) { o.Known = knowAll })
	c := &orderedCollector{slow: 200 * time.Microsecond}
	ctx := context.Background()
	for i := range 4 {
		v.VerifyTopicAsync(ctx, v2[i], testTopic, c.done(i+1))
	}
	go v.VerifyTopicAsync(ctx, first, testTopic, c.done(0))
	for i := 4; i < n; i++ {
		v.VerifyTopicAsync(ctx, v2[i], testTopic, c.done(i+1))
	}
	c.wait(t, n+1)
	drain(t, v)
	c.mu.Lock()
	defer c.mu.Unlock()
	// The tree carrier may verify anywhere among the later arrivals; the
	// txid-only batches keep their arrival order around it.
	last := 0
	for i, tag := range c.tags {
		if c.errs[i] != nil {
			t.Fatalf("batch %d: %v", tag, c.errs[i])
		}
		if tag == 0 {
			continue
		}
		if tag < last {
			t.Fatalf("batch %d after %d: order %v", tag, last, c.tags)
		}
		last = tag
	}
}

// floodV2 is a txid-only record under a fresh claim (a valid key no router
// knows) naming a random tree: what a forger floods with.
func (f *fx) floodV2(t *testing.T, i int) []byte {
	t.Helper()
	pub := lab.Key(fmt.Sprintf("flood claim %d", i)).PubKey().Compressed()
	k := f.carrier(t, 1, f.record(t, uint64(i), func(r *record.Record) { copy(r.Publisher[:], pub) }))
	h := chainhash.Hash{0xf1, byte(i), byte(i >> 8), byte(i >> 16)}
	k.Inputs[0].SourceTXID = &h
	k.Inputs[0].SourceTransaction = nil
	return v2BEEF(t, k)
}

// TestParkUnknownFloodKeepsKnown is the review's eviction probe: records
// under random claims and random trees flood a small park, and the known
// publisher's parked batches survive it and verify when their tree comes.
func TestParkUnknownFloodKeepsKnown(t *testing.T) {
	f := newFx(t, 83, "flood victim", 8)
	pub := [33]byte(f.id.PubKey().Compressed())
	src := &treeSrc{}
	v := newV(t, f, PathDirect, func(o *Options) {
		o.Park = ParkOptions{MaxAge: time.Hour, MaxEntries: 64}
		o.Known = func(p [33]byte) bool { return p == pub }
		o.Source = src
	})
	ctx := context.Background()
	first, v2 := f.batches(t, 3)
	c := newCollector(512)
	for i, o := range v2 {
		v.VerifyTopicAsync(ctx, o, testTopic, c.done(i+1))
	}
	const flood = 300
	for i := range flood {
		v.VerifyTopicAsync(ctx, f.floodV2(t, i), testTopic, c.done(1000+i))
	}
	evicted := 0
	for {
		select {
		case r := <-c.ch:
			if r.tag < 1000 {
				t.Fatalf("victim batch %d: %v", r.tag, r.err)
			}
			if reasonOf(r.err) != ReasonParkFull {
				t.Fatalf("flood record: %v", r.err)
			}
			evicted++
			continue
		default:
		}
		break
	}
	st := v.ParkStats()
	if st.Unknown != 16 || st.Len != 19 || evicted != flood-16 {
		t.Fatalf("stats %+v, flood evicted %d", st, evicted)
	}
	v.VerifyTopicAsync(ctx, first, testTopic, c.done(0))
	got := map[int]bool{}
	for len(got) < 4 {
		r := c.next(t)
		if r.tag >= 1000 {
			continue
		}
		if r.err != nil {
			t.Fatalf("victim batch %d: %v", r.tag, r.err)
		}
		got[r.tag] = true
	}
	if err := v.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// flakySrc fails its first calls with an error, then serves the tree.
type flakySrc struct {
	treeSrc
	fails atomic.Int32
}

func (s *flakySrc) FetchTree(ctx context.Context, txid chainhash.Hash, pub [33]byte) (*transaction.Transaction, error) {
	if s.fails.Add(-1) >= 0 {
		s.calls.Add(1)
		return nil, errors.New("rate spent")
	}
	return s.treeSrc.FetchTree(ctx, txid, pub)
}

// TestParkFetchRetried: a fetch that fails (a spent rate, an error) is
// tried again after the backoff while its batches wait, and they verify.
func TestParkFetchRetried(t *testing.T) {
	f := newFx(t, 84, "retry publisher", 8)
	src := &flakySrc{treeSrc: treeSrc{tree: f.tree}}
	src.fails.Store(2)
	v := newV(t, f, PathDirect, func(o *Options) { o.Source = src; o.Park.MaxAge = 800 * time.Millisecond })
	_, v2 := f.batches(t, 2)
	c := newCollector(2)
	for i, o := range v2 {
		v.VerifyTopicAsync(context.Background(), o, testTopic, c.done(i+1))
	}
	for want := 1; want <= 2; want++ {
		if r := c.next(t); r.tag != want || r.err != nil {
			t.Fatalf("released %d: %v", r.tag, r.err)
		}
	}
	drain(t, v)
	vc := v.Counters()
	if vc.TreeFetchRetries.Load() != 2 || vc.TreesFetched.Load() != 1 || vc.TreeFetchFailures.Load() != 2 {
		t.Fatalf("retries %d, fetched %d, failures %d", vc.TreeFetchRetries.Load(), vc.TreesFetched.Load(), vc.TreeFetchFailures.Load())
	}
}

// TestParkFetchSlotsSkipped: with every fetch slot busy a new tree's fetch
// is skipped and counted, and a batch that parks for it after the backoff
// starts it.
func TestParkFetchSlotsSkipped(t *testing.T) {
	f := newFx(t, 85, "slot publisher", 8)
	g := newFxOn(t, f.chain, "slot other", 8)
	gate := make(chan struct{})
	src := &multiSrc{trees: []*transaction.Transaction{f.tree, g.tree}, gate: map[chainhash.Hash]chan struct{}{*f.tree.TxID(): gate}}
	v := newV(t, f, PathDirect, func(o *Options) { o.Source = src; o.MaxFetches = 1 })
	ctx := context.Background()
	_, fv := f.batches(t, 1)
	_, gv := g.batches(t, 2)
	c := newCollector(4)
	v.VerifyTopicAsync(ctx, fv[0], testTopic, c.done(1))
	v.VerifyTopicAsync(ctx, gv[0], testTopic, c.done(2))
	if v.Counters().TreeFetchSkipped.Load() != 1 {
		t.Fatalf("skipped %d", v.Counters().TreeFetchSkipped.Load())
	}
	close(gate)
	if r := c.next(t); r.tag != 1 || r.err != nil {
		t.Fatalf("f released: %v", r.err)
	}
	time.Sleep(v.fetchBackoff + 10*time.Millisecond)
	v.VerifyTopicAsync(ctx, gv[1], testTopic, c.done(3))
	for want := 2; want <= 3; want++ {
		if r := c.next(t); r.tag != want || r.err != nil {
			t.Fatalf("g released %d: %v", r.tag, r.err)
		}
	}
	drain(t, v)
}

// multiSrc serves several trees, each optionally gated.
type multiSrc struct {
	trees []*transaction.Transaction
	gate  map[chainhash.Hash]chan struct{}
}

func (s *multiSrc) FetchTree(ctx context.Context, txid chainhash.Hash, _ [33]byte) (*transaction.Transaction, error) {
	if g := s.gate[txid]; g != nil {
		select {
		case <-g:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	for _, tr := range s.trees {
		if *tr.TxID() == txid {
			b, err := tr.AtomicBEEF(false)
			if err != nil {
				return nil, err
			}
			return DecodeTreeBEEF(b, txid, 1<<20)
		}
	}
	return nil, ErrTreeNotFound
}

// TestParkFetchedStaleTree: a fetched tree below the retired watermark
// refuses its batches as tree_retired at once, not tree_unknown at expiry.
func TestParkFetchedStaleTree(t *testing.T) {
	f := newFx(t, 86, "stale publisher", 8)
	cache := NewTreeCache(1, 1)
	for i, h := range []uint32{1 << 20, 1<<20 + 1, 1<<20 + 2} {
		cache.Insert(&Tree{Txid: [32]byte{0xee, byte(i)}, Publisher: [33]byte{2, 0xee}, Height: h, M: 1})
	}
	if w, ok := cache.Watermark(); !ok || w != 1<<20 {
		t.Fatalf("watermark %d %v", w, ok)
	}
	v := newV(t, f, PathDirect, func(o *Options) { o.Cache = cache; o.Source = &treeSrc{tree: f.tree} })
	_, v2 := f.batches(t, 1)
	c := newCollector(1)
	start := time.Now()
	v.VerifyTopicAsync(context.Background(), v2[0], testTopic, c.done(1))
	if r := c.next(t); reasonOf(r.err) != ReasonTreeRetired || time.Since(start) > time.Second {
		t.Fatalf("want tree_retired at once, got %v after %v", r.err, time.Since(start))
	}
	drain(t, v)
	if st := v.ParkStats(); st.ReleasedRefused != 1 || st.Expired != 0 {
		t.Fatalf("stats %+v", st)
	}
}

// TestParkFetchNothingWaiting: a fetch whose batches were all evicted before
// it answered is not counted as a failure.
func TestParkFetchNothingWaiting(t *testing.T) {
	f := newFx(t, 87, "moot publisher", 8)
	g := newFxOn(t, f.chain, "moot other", 8)
	gate := make(chan struct{})
	src := &multiSrc{trees: []*transaction.Transaction{f.tree}, gate: map[chainhash.Hash]chan struct{}{*f.tree.TxID(): gate, *g.tree.TxID(): gate}}
	v := newV(t, f, PathDirect, func(o *Options) { o.Source = src; o.Park.MaxEntries = 1 })
	ctx := context.Background()
	_, fv := f.batches(t, 1)
	_, gv := g.batches(t, 1)
	c := newCollector(2)
	v.VerifyTopicAsync(ctx, fv[0], testTopic, c.done(1))
	v.VerifyTopicAsync(ctx, gv[0], testTopic, c.done(2))
	if r := c.next(t); r.tag != 1 || reasonOf(r.err) != ReasonParkFull {
		t.Fatalf("evicted: %d %v", r.tag, r.err)
	}
	close(gate)
	if r := c.next(t); r.tag != 2 || reasonOf(r.err) != ReasonTreeUnknown {
		// g's tree is not served: it expires (the default age is 2 s).
		t.Fatalf("g: %d %v", r.tag, r.err)
	}
	drain(t, v)
	// g's fetch is a failure; f's found a tree nobody waited for.
	if vc := v.Counters(); vc.TreeFetchFailures.Load() != 1 || vc.TreesFetched.Load() != 0 {
		t.Fatalf("failures %d, fetched %d", vc.TreeFetchFailures.Load(), vc.TreesFetched.Load())
	}
}

// TestVerifierClose: Close cancels a fetch in flight, refuses what is
// parked now, waits for it all, and a later arrival is not parked.
func TestVerifierClose(t *testing.T) {
	f := newFx(t, 88, "close publisher", 8)
	src := &treeSrc{tree: f.tree, gate: make(chan struct{})}
	v := newV(t, f, PathDirect, func(o *Options) { o.Source = src; o.Park.MaxAge = time.Minute })
	_, v2 := f.batches(t, 2)
	c := newCollector(2)
	v.VerifyTopicAsync(context.Background(), v2[0], testTopic, c.done(1))
	for src.calls.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	if err := v.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("Close took %v: the fetch was not cancelled", time.Since(start))
	}
	if r := c.next(t); reasonOf(r.err) != ReasonTreeUnknown {
		t.Fatalf("parked batch: %v", r.err)
	}
	v.VerifyTopicAsync(context.Background(), v2[1], testTopic, c.done(2))
	if r := c.next(t); reasonOf(r.err) != ReasonTreeUnknown {
		t.Fatalf("after close: %v", r.err)
	}
	if st := v.ParkStats(); st.Parked != 1 || st.Len != 0 {
		t.Fatalf("stats %+v", st)
	}
	if v.Counters().TreesFetched.Load() != 0 {
		t.Fatal("a cancelled fetch released")
	}
}
