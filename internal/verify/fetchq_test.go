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
)

// recSrc serves a set of trees, failing each txid's first fails calls with
// a retryable error at once, then waiting for the txid's gate if it has
// one, and records every call and its deadline.
type recSrc struct {
	trees map[chainhash.Hash]*transaction.Transaction
	gate  map[chainhash.Hash]chan struct{}
	fails int
	down  bool // every call fails with a retryable error

	mu        sync.Mutex
	calls     []chainhash.Hash
	per       map[chainhash.Hash]int
	deadlines []time.Time
}

func newRecSrc(trees ...*transaction.Transaction) *recSrc {
	s := &recSrc{trees: map[chainhash.Hash]*transaction.Transaction{}, gate: map[chainhash.Hash]chan struct{}{}, per: map[chainhash.Hash]int{}}
	for _, t := range trees {
		s.trees[*t.TxID()] = t
	}
	return s
}

func (s *recSrc) FetchTree(ctx context.Context, txid chainhash.Hash, _ [33]byte) (*transaction.Transaction, error) {
	s.mu.Lock()
	s.calls = append(s.calls, txid)
	dl, _ := ctx.Deadline()
	s.deadlines = append(s.deadlines, dl)
	s.per[txid]++
	n := s.per[txid]
	g := s.gate[txid]
	s.mu.Unlock()
	if s.down || n <= s.fails {
		return nil, errors.New("source down")
	}
	if g != nil {
		select {
		case <-g:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	tr, ok := s.trees[txid]
	if !ok {
		return nil, ErrTreeNotFound
	}
	b, err := tr.AtomicBEEF(false)
	if err != nil {
		return nil, err
	}
	return DecodeTreeBEEF(b, txid, 1<<20)
}

func (s *recSrc) callsFor(txid chainhash.Hash) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.per[txid]
}

func (s *recSrc) order() []chainhash.Hash {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]chainhash.Hash(nil), s.calls...)
}

// waitFor polls cond for up to 10 s.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("never: %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// fetchFxs is n publishers' trees on one chain.
func fetchFxs(t *testing.T, seed uint64, n int) []*fx {
	t.Helper()
	first := newFx(t, seed, "fetch publisher 0", 8)
	out := []*fx{first}
	for i := 1; i < n; i++ {
		out = append(out, newFxOn(t, first.chain, fmt.Sprintf("fetch publisher %d", i), 8))
	}
	return out
}

// TestRulingG3QueueFIFOAndBound: with one slot busy, trees queue in arrival
// order up to the bound; a tree past it is dropped, and a later batch
// parking for it asks again. Every queued tree is fetched once, in order.
func TestRulingG3QueueFIFOAndBound(t *testing.T) {
	fs := fetchFxs(t, 101, 4)
	var trees []*transaction.Transaction
	for _, f := range fs {
		trees = append(trees, f.tree)
	}
	src := newRecSrc(trees...)
	gate := make(chan struct{})
	src.gate[*fs[0].tree.TxID()] = gate
	v := newV(t, fs[0], PathDirect, func(o *Options) {
		o.Source, o.MaxFetches, o.FetchQueue = src, 1, 2
		o.Park.MaxAge = time.Minute
	})
	ctx := context.Background()
	c := newCollector(8)
	batches := make([][][]byte, len(fs))
	for i, f := range fs {
		_, batches[i] = f.batches(t, 2)
	}
	for i := range fs {
		v.VerifyTopicAsync(ctx, batches[i][0], testTopic, c.done(10*i+1))
	}
	vc := v.Counters()
	if vc.TreeFetchEnqueued.Load() != 2 || vc.TreeFetchDroppedFull.Load() != 1 || v.FetchQueueLen() != 2 {
		t.Fatalf("enqueued %d, dropped %d, queue %d", vc.TreeFetchEnqueued.Load(), vc.TreeFetchDroppedFull.Load(), v.FetchQueueLen())
	}
	// A second batch of a queued tree adds no entry.
	v.VerifyTopicAsync(ctx, batches[1][1], testTopic, c.done(12))
	if vc.TreeFetchEnqueued.Load() != 2 || v.FetchQueueLen() != 2 {
		t.Fatal("a queued tree was queued twice")
	}
	close(gate)
	for range 4 {
		if r := c.next(t); r.err != nil || r.tag == 31 {
			t.Fatalf("released: %d %v", r.tag, r.err)
		}
	}
	waitFor(t, "the queue drains", func() bool { return v.FetchQueueLen() == 0 && vc.TreeFetches.Load() == 3 })
	order := src.order()
	for i, want := range []int{0, 1, 2} {
		if order[i] != *fs[want].tree.TxID() {
			t.Fatalf("fetch %d is not tree %d", i, want)
		}
	}
	if src.callsFor(*fs[3].tree.TxID()) != 0 {
		t.Fatal("the dropped tree was fetched")
	}
	// The dropped tree's next batch asks again, and a slot is free.
	v.VerifyTopicAsync(ctx, batches[3][1], testTopic, c.done(32))
	for range 2 {
		if r := c.next(t); r.err != nil || (r.tag != 31 && r.tag != 32) {
			t.Fatalf("dropped tree released: %d %v", r.tag, r.err)
		}
	}
	drain(t, v)
	if vc.TreeFetches.Load() != 4 || vc.TreesFetched.Load() != 4 {
		t.Fatalf("fetches %d, fetched %d", vc.TreeFetches.Load(), vc.TreesFetched.Load())
	}
}

// TestRulingG3RetriesBounded: a source that keeps failing is asked exactly
// FetchAttempts times for one tree, each retry after a longer backoff, and
// then given up; the batches expire as tree_miss.
func TestRulingG3RetriesBounded(t *testing.T) {
	f := newFx(t, 102, "retry publisher", 8)
	src := newRecSrc(f.tree)
	src.down = true
	v := newV(t, f, PathDirect, func(o *Options) {
		o.Source, o.FetchAttempts = src, 3
		o.Park.MaxAge = time.Second
	})
	_, v2 := f.batches(t, 3)
	c := newCollector(4)
	for i, o := range v2 {
		v.VerifyTopicAsync(context.Background(), o, testTopic, c.done(i+1))
	}
	for range 3 {
		if r := c.next(t); reasonOf(r.err) != ReasonTreeMiss {
			t.Fatalf("want tree_miss, got %v", r.err)
		}
	}
	drain(t, v)
	vc := v.Counters()
	waitFor(t, "the retries settle", func() bool {
		return v.FetchRetrying() == 0 && vc.TreeFetchAbandonedAttempts.Load()+vc.TreeFetchAbandonedIdle.Load() == 1
	})
	if n := src.callsFor(*f.tree.TxID()); n != 3 || vc.TreeFetches.Load() != 3 || vc.TreeFetchRetries.Load() != 2 ||
		vc.TreeFetchFailures.Load() != 3 || vc.TreeFetchAbandonedAttempts.Load() != 1 {
		t.Fatalf("calls %d, fetches %d, retries %d, failures %d, abandoned %d/%d", n, vc.TreeFetches.Load(), vc.TreeFetchRetries.Load(),
			vc.TreeFetchFailures.Load(), vc.TreeFetchAbandonedAttempts.Load(), vc.TreeFetchAbandonedIdle.Load())
	}
	// The attempts went with the batches: a tree parked for afresh is
	// fetched afresh.
	src.down = false
	_, again := f.batches(t, 4)
	v.VerifyTopicAsync(context.Background(), again[3], testTopic, c.done(4))
	if r := c.next(t); r.tag != 4 || r.err != nil {
		t.Fatalf("afresh: %d %v", r.tag, r.err)
	}
}

// TestRulingG3AbandonedWhenBatchesGone: a queued fetch, and a fetch waiting
// out its retry backoff, whose batches were all released another way are
// dropped, not started.
func TestRulingG3AbandonedWhenBatchesGone(t *testing.T) {
	t.Run("queued", func(t *testing.T) {
		fs := fetchFxs(t, 103, 2)
		src := newRecSrc(fs[0].tree, fs[1].tree)
		gate := make(chan struct{})
		src.gate[*fs[0].tree.TxID()] = gate
		v := newV(t, fs[0], PathDirect, func(o *Options) { o.Source, o.MaxFetches = src, 1 })
		ctx := context.Background()
		_, a := fs[0].batches(t, 1)
		bFirst, b := fs[1].batches(t, 1)
		c := newCollector(4)
		v.VerifyTopicAsync(ctx, a[0], testTopic, c.done(1))
		v.VerifyTopicAsync(ctx, b[0], testTopic, c.done(2))
		if v.FetchQueueLen() != 1 {
			t.Fatal("not queued")
		}
		// Tree b's own first batch arrives and releases its parked batch.
		v.VerifyTopicAsync(ctx, bFirst, testTopic, c.done(3))
		for range 2 {
			if r := c.next(t); r.err != nil {
				t.Fatalf("b: %d %v", r.tag, r.err)
			}
		}
		close(gate)
		if r := c.next(t); r.tag != 1 || r.err != nil {
			t.Fatalf("a: %d %v", r.tag, r.err)
		}
		drain(t, v)
		vc := v.Counters()
		if src.callsFor(*fs[1].tree.TxID()) != 0 || vc.TreeFetchAbandonedIdle.Load() != 1 || v.FetchQueueLen() != 0 {
			t.Fatalf("b fetched %d times, abandoned %d, queue %d", src.callsFor(*fs[1].tree.TxID()), vc.TreeFetchAbandonedIdle.Load(), v.FetchQueueLen())
		}
	})
	t.Run("retrying", func(t *testing.T) {
		f := newFx(t, 104, "retry publisher", 8)
		src := newRecSrc(f.tree)
		src.fails = 1
		v := newV(t, f, PathDirect, func(o *Options) {
			o.Source = src
			o.Park.MaxAge = 4 * time.Second // a 500 ms first retry
		})
		ctx := context.Background()
		first, v2 := f.batches(t, 1)
		c := newCollector(4)
		v.VerifyTopicAsync(ctx, v2[0], testTopic, c.done(1))
		vc := v.Counters()
		waitFor(t, "the first attempt fails", func() bool { return vc.TreeFetchFailures.Load() == 1 && v.FetchRetrying() == 1 })
		v.VerifyTopicAsync(ctx, first, testTopic, c.done(0))
		for range 2 {
			if r := c.next(t); r.err != nil {
				t.Fatalf("%d %v", r.tag, r.err)
			}
		}
		waitFor(t, "the retry is dropped", func() bool { return v.FetchRetrying() == 0 && vc.TreeFetchAbandonedIdle.Load() == 1 })
		if src.callsFor(*f.tree.TxID()) != 1 || vc.TreeFetchRetries.Load() != 0 {
			t.Fatalf("calls %d, retries %d", src.callsFor(*f.tree.TxID()), vc.TreeFetchRetries.Load())
		}
	})
}

// TestRulingG3Concurrent runs many trees' batches from many goroutines
// through one slot, a queue of two and a source that fails each tree's
// first call (run it with -race): every batch gets exactly one result, no
// tree is asked more than FetchAttempts times, and the queue and the retry
// timers are empty afterwards.
func TestRulingG3Concurrent(t *testing.T) {
	const trees, per = 10, 3
	fs := fetchFxs(t, 105, trees)
	var txs []*transaction.Transaction
	for _, f := range fs {
		txs = append(txs, f.tree)
	}
	src := newRecSrc(txs...)
	src.fails = 1
	v := newV(t, fs[0], PathDirect, func(o *Options) {
		o.Source, o.MaxFetches, o.FetchQueue, o.FetchAttempts = src, 1, 2, 3
		o.Park.MaxAge = 2 * time.Second
		o.Known = knowAll
	})
	ctx := context.Background()
	c := newCollector(trees * per)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i, f := range fs {
		_, v2 := f.batches(t, per)
		for j, o := range v2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				v.VerifyTopicAsync(ctx, o, testTopic, c.done(100*i+j))
			}()
		}
	}
	close(start)
	wg.Wait()
	seen := map[int]bool{}
	var ok atomic.Int64
	for range trees * per {
		r := c.next(t)
		if seen[r.tag] {
			t.Fatalf("batch %d twice", r.tag)
		}
		seen[r.tag] = true
		if r.err == nil {
			ok.Add(1)
		} else if rs := reasonOf(r.err); rs != ReasonTreeMiss {
			t.Fatalf("batch %d: %v", r.tag, r.err)
		}
	}
	drain(t, v)
	waitFor(t, "the queue and retries empty", func() bool { return v.FetchQueueLen() == 0 && v.FetchRetrying() == 0 })
	for _, f := range fs {
		if n := src.callsFor(*f.tree.TxID()); n > 3 {
			t.Fatalf("tree asked %d times", n)
		}
	}
	vc := v.Counters()
	if got := uint64(len(src.order())); vc.TreeFetches.Load() != got {
		t.Fatalf("fetches %d, source calls %d", vc.TreeFetches.Load(), got)
	}
	if ok.Load() == 0 {
		t.Fatal("nothing verified")
	}
	t.Logf("verified %d of %d; fetches %d, enqueued %d, dropped %d, retries %d, abandoned %d/%d", ok.Load(), trees*per,
		vc.TreeFetches.Load(), vc.TreeFetchEnqueued.Load(), vc.TreeFetchDroppedFull.Load(), vc.TreeFetchRetries.Load(),
		vc.TreeFetchAbandonedIdle.Load(), vc.TreeFetchAbandonedAttempts.Load())
}

// TestFetchLimitsDefaults: zero options take the defaults.
func TestFetchLimitsDefaults(t *testing.T) {
	f := newFx(t, 106, "limits publisher", 2)
	slots, queue, attempts := newV(t, f, PathDirect).FetchLimits()
	if slots != DefaultMaxFetches || queue != 64 || attempts != 3 || DefaultFetchQueue != 64 || DefaultFetchAttempts != 3 {
		t.Fatalf("limits %d %d %d", slots, queue, attempts)
	}
}

// TestRulingG3FetchEndsAtDeadline: a fetch, a retry included, ends when the
// last batch waiting for its tree would expire, not a park's age after it
// started.
func TestRulingG3FetchEndsAtDeadline(t *testing.T) {
	f := newFx(t, 107, "deadline publisher", 8)
	src := newRecSrc(f.tree)
	src.fails = 1
	src.gate[*f.tree.TxID()] = make(chan struct{}) // never opens: every call waits for its context
	const age = 1600 * time.Millisecond            // a 200 ms first retry
	v := newV(t, f, PathDirect, func(o *Options) { o.Source, o.Park.MaxAge = src, age })
	_, v2 := f.batches(t, 1)
	c := newCollector(1)
	v.VerifyTopicAsync(context.Background(), v2[0], testTopic, c.done(1))
	parked := time.Now()
	if r := c.next(t); reasonOf(r.err) != ReasonTreeMiss {
		t.Fatalf("want tree_miss, got %v", r.err)
	}
	drain(t, v)
	src.mu.Lock()
	dls := append([]time.Time(nil), src.deadlines...)
	src.mu.Unlock()
	if len(dls) < 2 {
		t.Fatalf("%d calls, want a retry", len(dls))
	}
	for i, dl := range dls {
		if dl.IsZero() || dl.After(parked.Add(age)) {
			t.Fatalf("call %d ends %v after the batch's deadline", i, dl.Sub(parked.Add(age)))
		}
	}
}
