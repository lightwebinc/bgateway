package verify

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
)

// asyncResult is one done call, tagged with the caller's label.
type asyncResult struct {
	tag int
	b   *Batch
	err error
}

type collector struct {
	ch    chan asyncResult
	calls atomic.Int64
}

func newCollector(n int) *collector { return &collector{ch: make(chan asyncResult, n)} }

func (c *collector) done(tag int) func(*Batch, error) {
	return func(b *Batch, err error) {
		c.calls.Add(1)
		c.ch <- asyncResult{tag, b, err}
	}
}

// next returns the next result, failing after a generous wait.
func (c *collector) next(t *testing.T) asyncResult {
	t.Helper()
	select {
	case r := <-c.ch:
		return r
	case <-time.After(10 * time.Second):
		t.Fatal("no result")
	}
	return asyncResult{}
}

// none checks that no result is waiting.
func (c *collector) none(t *testing.T) {
	t.Helper()
	select {
	case r := <-c.ch:
		t.Fatalf("unexpected result %d: %v", r.tag, r.err)
	default:
	}
}

// batches returns an Atomic object for output 0 and V2 objects for outputs 1
// to n.
func (f *fx) batches(t *testing.T, n int) (atomicObj []byte, v2 [][]byte) {
	t.Helper()
	atomicObj = atomicBEEF(t, f.carrier(t, 0, f.record(t, 1, nil)))
	for i := 1; i <= n; i++ {
		v2 = append(v2, v2BEEF(t, f.carrier(t, uint32(i), f.record(t, uint64(i+1), nil))))
	}
	return atomicObj, v2
}

// forgedV2 is a txid-only carrier on output vout whose signature is the
// publisher's real signature over another carrier: well formed, and wrong.
func (f *fx) forgedV2(t *testing.T, vout uint32, seq uint64) []byte {
	t.Helper()
	k := f.carrier(t, vout, f.record(t, seq, nil))
	other := f.carrier(t, vout, f.record(t, seq+1000, nil))
	return withUnlock(t, k, other.Inputs[0].UnlockingScript)
}

func knowAll([33]byte) bool { return true }

func drain(t *testing.T, v *Verifier) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := v.Drain(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestParkReleaseOnAtomic: txid-only batches that arrive before their tree
// park, and the tree-carrying batch releases them in arrival order, each
// verified through the whole pipeline.
func TestParkReleaseOnAtomic(t *testing.T) {
	f := newFx(t, 61, "park publisher", 8)
	v := newV(t, f, PathDirect)
	ctx := context.Background()
	first, v2 := f.batches(t, 3)
	c := newCollector(8)
	for i, o := range v2 {
		v.VerifyTopicAsync(ctx, o, testTopic, c.done(i+1))
	}
	c.none(t)
	if st := v.ParkStats(); st.Parked != 3 || st.Len != 3 {
		t.Fatalf("stats %+v", st)
	}
	v.VerifyTopicAsync(ctx, first, testTopic, c.done(0))
	for want := range 4 {
		r := c.next(t)
		if r.tag != want || r.err != nil || r.b.Output != uint32(want) {
			t.Fatalf("result %d: tag %d, %v", want, r.tag, r.err)
		}
	}
	st := v.ParkStats()
	if st.ReleasedVerified != 3 || st.ReleasedRefused != 0 || st.Len != 0 || st.Expired != 0 {
		t.Fatalf("stats %+v", st)
	}
	vc := v.Counters()
	if vc.Accepted.Load() != 4 || vc.Refused(ReasonTreeMiss) != 0 || vc.Signatures.Load() != 4 || vc.TreeChecks.Load() != 1 {
		t.Fatalf("accepted %d, tree_miss %d, signatures %d, tree checks %d",
			vc.Accepted.Load(), vc.Refused(ReasonTreeMiss), vc.Signatures.Load(), vc.TreeChecks.Load())
	}
	if v.Cache().SpentCount(*f.tree.TxID()) != 4 {
		t.Fatal("spent set")
	}
}

// TestParkSyncUnchanged: the synchronous API still refuses a txid-only batch
// whose tree is unknown at once and parks nothing, and a synchronous
// tree-carrying batch releases what the asynchronous API parked.
func TestParkSyncUnchanged(t *testing.T) {
	f := newFx(t, 62, "park publisher", 8)
	v := newV(t, f, PathDirect)
	ctx := context.Background()
	first, v2 := f.batches(t, 2)
	if _, err := v.VerifyTopic(ctx, v2[0], testTopic); reasonOf(err) != ReasonTreeMiss {
		t.Fatalf("sync miss: %v", err)
	}
	if v.ParkStats().Parked != 0 {
		t.Fatal("sync API parked")
	}
	c := newCollector(2)
	v.VerifyTopicAsync(ctx, v2[1], testTopic, c.done(2))
	if _, err := v.VerifyTopic(ctx, first, testTopic); err != nil {
		t.Fatal(err)
	}
	if r := c.next(t); r.err != nil || r.tag != 2 {
		t.Fatalf("released: %v", r.err)
	}
}

// TestParkReleaseOnAddTree: a tree added out of band releases its batches.
func TestParkReleaseOnAddTree(t *testing.T) {
	f := newFx(t, 63, "park publisher", 8)
	v := newV(t, f, PathDirect)
	ctx := context.Background()
	_, v2 := f.batches(t, 2)
	c := newCollector(2)
	for i, o := range v2 {
		v.VerifyTopicAsync(ctx, o, testTopic, c.done(i+1))
	}
	if _, err := v.AddTree(ctx, f.tree, f.id.PubKey()); err != nil {
		t.Fatal(err)
	}
	for want := 1; want <= 2; want++ {
		if r := c.next(t); r.err != nil || r.tag != want {
			t.Fatalf("released %d: %v", r.tag, r.err)
		}
	}
	if st := v.ParkStats(); st.ReleasedVerified != 2 {
		t.Fatalf("stats %+v", st)
	}
}

// TestParkDelivery: VerifyDeliveryAsync parks a delivery record and releases
// it with the record's topic checks intact.
func TestParkDelivery(t *testing.T) {
	f := newFx(t, 64, "park publisher", 8)
	v := newV(t, f, PathDirect)
	ctx := context.Background()
	first, v2 := f.batches(t, 1)
	wrap := func(obj []byte) []byte {
		sub, err := carrier.Submission(testTopic, obj, carrier.MaxObjectOpen)
		if err != nil {
			t.Fatal(err)
		}
		return objfmt.EncodeBEEFDelivery(objfmt.TopicID(testTopic), sub)
	}
	c := newCollector(2)
	v.VerifyDeliveryAsync(ctx, wrap(v2[0]), c.done(1))
	v.VerifyDeliveryAsync(ctx, wrap(first), c.done(0))
	if r := c.next(t); r.tag != 0 || r.err != nil {
		t.Fatalf("atomic: %v", r.err)
	}
	if r := c.next(t); r.tag != 1 || r.err != nil || r.b.Topic != testTopic {
		t.Fatalf("released: %v", r.err)
	}
	// A malformed record is refused at once, never parked.
	v.VerifyDeliveryAsync(ctx, []byte("short"), c.done(9))
	if r := c.next(t); reasonOf(r.err) != ReasonDelivery {
		t.Fatalf("malformed: %v", r.err)
	}
}

// TestParkExpiryRefusesTreeMiss: a batch whose tree never arrives is
// refused exactly as without the park, after the park's age.
func TestParkExpiryRefusesTreeMiss(t *testing.T) {
	f := newFx(t, 65, "park publisher", 8)
	v := newV(t, f, PathDirect, func(o *Options) { o.Park.MaxAge = 40 * time.Millisecond })
	_, v2 := f.batches(t, 1)
	c := newCollector(1)
	start := time.Now()
	v.VerifyTopicAsync(context.Background(), v2[0], testTopic, c.done(1))
	r := c.next(t)
	if reasonOf(r.err) != ReasonTreeMiss || time.Since(start) < 40*time.Millisecond {
		t.Fatalf("expiry: %v after %v", r.err, time.Since(start))
	}
	if st := v.ParkStats(); st.Expired != 1 || st.Len != 0 {
		t.Fatalf("stats %+v", st)
	}
	// Its one signature check was made before it parked.
	if v.Counters().Refused(ReasonTreeMiss) != 1 || v.Counters().Signatures.Load() != 1 {
		t.Fatal("expiry counters")
	}
}

// TestParkBoundsRefuseParkFull: a verifier's park bounds evict with
// ReasonParkFull, and a batch larger than the byte bound is refused at once.
func TestParkBoundsRefuseParkFull(t *testing.T) {
	f := newFx(t, 66, "park publisher", 8)
	ctx := context.Background()
	first, v2 := f.batches(t, 4)
	for _, tc := range []struct {
		name string
		o    ParkOptions
	}{
		{"entries", ParkOptions{MaxAge: time.Hour, MaxEntries: 3}},
		{"per tree", ParkOptions{MaxAge: time.Hour, MaxPerTree: 3}},
		{"per publisher", ParkOptions{MaxAge: time.Hour, MaxPerPublisher: 3}},
		{"bytes", ParkOptions{MaxAge: time.Hour, MaxBytes: 3 * int64(len(v2[0])+parkOverhead)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The publisher is known (as a router's allow list would say),
			// so the whole park's bounds apply, not the unknown share's.
			v := newV(t, f, PathDirect, func(o *Options) { o.Park, o.Known = tc.o, knowAll })
			c := newCollector(8)
			for i, o := range v2 {
				v.VerifyTopicAsync(ctx, o, testTopic, c.done(i+1))
			}
			if r := c.next(t); r.tag != 1 || reasonOf(r.err) != ReasonParkFull {
				t.Fatalf("evicted %d: %v", r.tag, r.err)
			}
			v.VerifyTopicAsync(ctx, first, testTopic, c.done(0))
			for _, want := range []int{0, 2, 3, 4} {
				if r := c.next(t); r.tag != want || r.err != nil {
					t.Fatalf("want %d: %d %v", want, r.tag, r.err)
				}
			}
			st := v.ParkStats()
			if st.Full != 1 || st.ReleasedVerified != 3 || v.Counters().Refused(ReasonParkFull) != 1 {
				t.Fatalf("stats %+v", st)
			}
		})
	}
	t.Run("oversize", func(t *testing.T) {
		v := newV(t, f, PathDirect, func(o *Options) { o.Park = ParkOptions{MaxAge: time.Hour, MaxBytes: 64} })
		c := newCollector(1)
		v.VerifyTopicAsync(ctx, v2[0], testTopic, c.done(1))
		if r := c.next(t); reasonOf(r.err) != ReasonParkFull {
			t.Fatalf("oversize: %v", r.err)
		}
		if st := v.ParkStats(); st.Refused != 1 || st.Full != 0 || st.Parked != 0 {
			t.Fatalf("stats %+v", st)
		}
	})
}

// TestParkForgedRefusedBeforePark: a forged txid-only carrier arriving
// beside real ones is refused at once for its signature, costing one
// signature check, is never parked, and does not stop the real ones, which
// release on their tree's arrival with the signature they passed before
// parking.
func TestParkForgedRefusedBeforePark(t *testing.T) {
	f := newFx(t, 67, "park publisher", 8)
	v := newV(t, f, PathDirect)
	ctx := context.Background()
	first, v2 := f.batches(t, 2)
	forged := f.forgedV2(t, 3, 9)
	c := newCollector(4)
	v.VerifyTopicAsync(ctx, v2[0], testTopic, c.done(1))
	v.VerifyTopicAsync(ctx, forged, testTopic, c.done(3))
	v.VerifyTopicAsync(ctx, v2[1], testTopic, c.done(2))
	v.VerifyTopicAsync(ctx, first, testTopic, c.done(0))
	want := []struct {
		tag    int
		reason Reason
	}{{3, ReasonSignature}, {0, ReasonNone}, {1, ReasonNone}, {2, ReasonNone}}
	for _, w := range want {
		r := c.next(t)
		if r.tag != w.tag || reasonOf(r.err) != w.reason {
			t.Fatalf("want %d %v, got %d %v", w.tag, w.reason, r.tag, r.err)
		}
	}
	st := v.ParkStats()
	vc := v.Counters()
	if st.Parked != 2 || st.ReleasedVerified != 2 || st.ReleasedRefused != 0 || vc.Signatures.Load() != 4 || vc.SignaturesCarried.Load() != 2 {
		t.Fatalf("stats %+v, signatures %d, carried %d", st, vc.Signatures.Load(), vc.SignaturesCarried.Load())
	}
	// Output 3 was never spent by the forgery.
	if v.Cache().Spent(*f.tree.TxID(), 3) {
		t.Fatal("forged carrier spent its output")
	}
}

// TestParkBlockedNotParked: a claim the admission hook refuses is refused at
// once, not parked, and never fetched.
func TestParkBlockedNotParked(t *testing.T) {
	f := newFx(t, 68, "park publisher", 8)
	src := &treeSrc{tree: f.tree}
	v := newV(t, f, PathDirect, func(o *Options) {
		o.Admit = func([33]byte) bool { return false }
		o.Source = src
	})
	_, v2 := f.batches(t, 1)
	c := newCollector(1)
	v.VerifyTopicAsync(context.Background(), v2[0], testTopic, c.done(1))
	if r := c.next(t); reasonOf(r.err) != ReasonBlocked {
		t.Fatalf("blocked: %v", r.err)
	}
	if v.ParkStats().Parked != 0 || src.calls.Load() != 0 {
		t.Fatal("a blocked claim parked or fetched")
	}
}

// treeSrc is a TreeSource over one tree.
type treeSrc struct {
	tree  *transaction.Transaction
	calls atomic.Int32
	delay time.Duration
	err   error
	gate  chan struct{} // when set, each fetch waits for it
}

func (s *treeSrc) FetchTree(ctx context.Context, txid chainhash.Hash, _ [33]byte) (*transaction.Transaction, error) {
	s.calls.Add(1)
	if s.gate != nil {
		select {
		case <-s.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if s.err != nil {
		return nil, s.err
	}
	if s.tree == nil || *s.tree.TxID() != txid {
		return nil, ErrTreeNotFound
	}
	// A fresh copy through the wire form, as a remote source would give.
	b, err := s.tree.AtomicBEEF(false)
	if err != nil {
		return nil, err
	}
	return DecodeTreeBEEF(b, txid, carrier.MaxObjectOpen)
}

// TestParkReleaseOnFetch: a miss fetches the tree off the packet path; the
// fetched tree passes the tree check, waits pending, and releases the
// parked batches, one fetch per tree.
func TestParkReleaseOnFetch(t *testing.T) {
	f := newFx(t, 69, "park publisher", 8)
	src := &treeSrc{tree: f.tree, gate: make(chan struct{})}
	v := newV(t, f, PathDirect, func(o *Options) { o.Source = src })
	ctx := context.Background()
	_, v2 := f.batches(t, 3)
	c := newCollector(4)
	for i, o := range v2 {
		v.VerifyTopicAsync(ctx, o, testTopic, c.done(i+1))
	}
	close(src.gate)
	for want := 1; want <= 3; want++ {
		if r := c.next(t); r.tag != want || r.err != nil {
			t.Fatalf("released %d: %v", r.tag, r.err)
		}
	}
	drain(t, v)
	vc := v.Counters()
	if src.calls.Load() != 1 || vc.TreeFetches.Load() != 1 || vc.TreesFetched.Load() != 1 || vc.TreeFetchFailures.Load() != 0 {
		t.Fatalf("calls %d, fetches %d, fetched %d, failures %d", src.calls.Load(), vc.TreeFetches.Load(), vc.TreesFetched.Load(), vc.TreeFetchFailures.Load())
	}
	if _, st := v.Cache().Get(*f.tree.TxID()); st != Present || v.Pending().Len() != 0 {
		t.Fatal("a signed carrier did not promote the fetched tree")
	}
}

// TestParkFetchFailure: a source that fails leaves the batches to expire as
// ReasonTreeMiss, and a wrong tree is refused without use.
func TestParkFetchFailure(t *testing.T) {
	f := newFx(t, 70, "park publisher", 8)
	other := newFxOn(t, f.chain, "park stranger", 4)
	for name, src := range map[string]*treeSrc{
		"error":      {err: errors.New("down")},
		"not found":  {},
		"wrong tree": {tree: other.tree},
	} {
		t.Run(name, func(t *testing.T) {
			v := newV(t, f, PathDirect, func(o *Options) {
				o.Source = src
				o.Park.MaxAge = 50 * time.Millisecond
			})
			_, v2 := f.batches(t, 1)
			c := newCollector(1)
			v.VerifyTopicAsync(context.Background(), v2[0], testTopic, c.done(1))
			if r := c.next(t); reasonOf(r.err) != ReasonTreeMiss {
				t.Fatalf("want tree_miss, got %v", r.err)
			}
			drain(t, v)
			vc := v.Counters()
			// An error is retried while the batch waits; a definite miss
			// and a wrong tree are not.
			retried := name == "error"
			if vc.TreeFetchFailures.Load() < 1 || vc.TreeChecks.Load() != 0 || (vc.TreeFetchRetries.Load() > 0) != retried {
				t.Fatalf("failures %d, tree checks %d, retries %d", vc.TreeFetchFailures.Load(), vc.TreeChecks.Load(), vc.TreeFetchRetries.Load())
			}
			if !retried && vc.TreeFetches.Load() != 1 {
				t.Fatalf("fetches %d", vc.TreeFetches.Load())
			}
		})
	}
}

// TestParkFetchNeverEvictsHeldTree: forged txid-only carriers on a real tree
// the router does not hold are refused before they park and start no fetch;
// and a batch that passes its check before parking but fails on release (it
// assumed a spent value the tree does not hold) leaves its fetched tree
// pending. Either way the one held tree stays held.
func TestParkFetchNeverEvictsHeldTree(t *testing.T) {
	f := newFx(t, 71, "park publisher", 8)
	victim := newFxOn(t, f.chain, "park victim", 4)
	src := &treeSrc{tree: f.tree}
	v := newV(t, f, PathDirect, func(o *Options) {
		o.Cache = NewTreeCache(1, 0)
		o.Source = src
	})
	ctx := context.Background()
	if _, err := v.VerifyTopic(ctx, atomicBEEF(t, victim.carrier(t, 0, victim.record(t, 1, nil))), testTopic); err != nil {
		t.Fatal(err)
	}
	c := newCollector(4)
	for i := 1; i <= 3; i++ {
		forged := f.forgedV2(t, uint32(i), uint64(i))
		v.VerifyTopicAsync(ctx, forged, testTopic, c.done(i))
	}
	for range 3 {
		if r := c.next(t); reasonOf(r.err) != ReasonSignature {
			t.Fatalf("forgery: %v", r.err)
		}
	}
	if src.calls.Load() != 0 || v.ParkStats().Parked != 0 {
		t.Fatal("a forgery parked or started a fetch")
	}
	// Signed by the publisher over a spent value of 2; the tree's output
	// holds 1.
	v.VerifyTopicAsync(ctx, f.wrongValueV2(t, 4, 2, 9), testTopic, c.done(4))
	if r := c.next(t); r.tag != 4 || reasonOf(r.err) != ReasonFee {
		t.Fatalf("wrong value: %d %v", r.tag, r.err)
	}
	drain(t, v)
	if _, st := v.Cache().Get(*victim.tree.TxID()); st != Present || v.Cache().Evicted() != 0 {
		t.Fatal("the held tree was evicted")
	}
	if v.Pending().Get(*f.tree.TxID()) == nil {
		t.Fatal("the fetched tree is not pending")
	}
	if v.Counters().Signatures.Load() != 5 || v.Counters().TreeChecks.Load() != 2 {
		t.Fatalf("signatures %d, tree checks %d", v.Counters().Signatures.Load(), v.Counters().TreeChecks.Load())
	}
}

// TestParkConcurrent runs parking, releases and the tree-carrying batch
// from many goroutines (run it with -race): every batch gets exactly one
// result and every one verifies.
func TestParkConcurrent(t *testing.T) {
	const n = 48
	f := newFx(t, 72, "park publisher", n+1)
	v := newV(t, f, PathDirect)
	ctx := context.Background()
	first, v2 := f.batches(t, n)
	c := newCollector(n + 1)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i, o := range v2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			v.VerifyTopicAsync(ctx, o, testTopic, c.done(i+1))
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		time.Sleep(time.Millisecond)
		v.VerifyTopicAsync(ctx, first, testTopic, c.done(0))
	}()
	close(start)
	wg.Wait()
	seen := map[int]bool{}
	for range n + 1 {
		r := c.next(t)
		if r.err != nil || seen[r.tag] {
			t.Fatalf("result %d: %v (seen %v)", r.tag, r.err, seen[r.tag])
		}
		seen[r.tag] = true
	}
	drain(t, v)
	c.none(t)
	if c.calls.Load() != n+1 || v.Counters().Accepted.Load() != n+1 || v.Counters().Refused(ReasonTreeMiss) != 0 {
		t.Fatalf("calls %d, accepted %d", c.calls.Load(), v.Counters().Accepted.Load())
	}
	st := v.ParkStats()
	if st.Parked != st.ReleasedVerified || st.Len != 0 {
		t.Fatalf("stats %+v", st)
	}
}

// TestParkCallbackPanic: a panicking callback is recovered and counted, and
// the other released batches are still delivered.
func TestParkCallbackPanic(t *testing.T) {
	f := newFx(t, 73, "park publisher", 8)
	v := newV(t, f, PathDirect)
	ctx := context.Background()
	first, v2 := f.batches(t, 2)
	c := newCollector(2)
	v.VerifyTopicAsync(ctx, v2[0], testTopic, func(*Batch, error) { panic("caller bug") })
	v.VerifyTopicAsync(ctx, v2[1], testTopic, c.done(2))
	v.VerifyTopicAsync(ctx, first, testTopic, c.done(0))
	c.next(t)
	if r := c.next(t); r.tag != 2 || r.err != nil {
		t.Fatalf("after a panic: %v", r.err)
	}
	if v.Counters().CallbackPanics.Load() != 1 {
		t.Fatal("panic not counted")
	}
}

// TestDecodeTreeBEEF: a served tree must be Atomic BEEF of exactly the asked
// txid with its BUMP, within the bound.
func TestDecodeTreeBEEF(t *testing.T) {
	f := newFx(t, 74, "park publisher", 8)
	id := *f.tree.TxID()
	good, err := f.tree.AtomicBEEF(false)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := DecodeTreeBEEF(good, id, carrier.MaxObjectOpen)
	if err != nil || *tx.TxID() != id || tx.MerklePath == nil {
		t.Fatalf("good tree: %v", err)
	}
	carrierObj := atomicBEEF(t, f.carrier(t, 0, f.record(t, 1, nil)))
	for name, c := range map[string]struct {
		obj   []byte
		want  chainhash.Hash
		limit int
	}{
		"wrong txid":    {good, chainhash.Hash{1}, carrier.MaxObjectOpen},
		"oversize":      {good, id, len(good) - 1},
		"truncated":     {good[:len(good)-3], id, carrier.MaxObjectOpen},
		"carrier":       {carrierObj, id, carrier.MaxObjectOpen},
		"v2":            {v2BEEF(t, f.carrier(t, 1, f.record(t, 2, nil))), id, carrier.MaxObjectOpen},
		"not beef":      {[]byte("tree"), id, carrier.MaxObjectOpen},
		"trailing byte": {append(append([]byte{}, good...), 0), id, carrier.MaxObjectOpen},
	} {
		if _, err := DecodeTreeBEEF(c.obj, c.want, c.limit); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
}
