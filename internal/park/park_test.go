package park

import (
	"context"
	"encoding/binary"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
)

type dropRec struct {
	mu  sync.Mutex
	got map[int]Reason
	ord []int
}

func (d *dropRec) drop(v int, why Reason) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.got == nil {
		d.got = map[int]Reason{}
	}
	d.got[v] = why
	d.ord = append(d.ord, v)
}

func (d *dropRec) reason(v int) (Reason, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	r, ok := d.got[v]
	return r, ok
}

func hashN(n byte) chainhash.Hash { return chainhash.Hash{n} }
func pubN(n byte) [33]byte        { return [33]byte{2, n} }

var ids atomic.Uint64

// nextID is an entry id no other entry has.
func nextID() (h chainhash.Hash) {
	binary.BigEndian.PutUint64(h[:], ids.Add(1))
	return h
}

// TestParkOnceAnID: an id is parked once at a time, whatever it waits for
// and whoever claims it, and showing it again evicts nothing. Once its entry
// is gone, released, expired or evicted, it parks again.
func TestParkOnceAnID(t *testing.T) {
	var d dropRec
	p := New(Options{MaxAge: time.Hour, MaxEntries: 2, MaxPerPublisher: 2}, d.drop)
	a, b := hashN(1), hashN(2)
	p.Put(a, hashN(9), pubN(1), true, 1, 0)
	p.Put(b, hashN(9), pubN(1), true, 1, 1)
	for i := range 10 {
		if v := p.Put(a, hashN(9), pubN(1), true, 1, 10+i); v != Waits {
			t.Fatalf("shown again: %v", v)
		}
	}
	if v := p.Put(b, hashN(8), pubN(2), true, 1, 30); v != Waits {
		t.Fatalf("under another claim: %v", v)
	}
	if st := p.Stats(); st.Len != 2 || st.Parked != 2 || st.Full != 0 || st.Refused != 0 {
		t.Fatalf("%+v", st)
	}
	if got := p.Values(hashN(9)); !slices.Equal(got, []int{0, 1}) || p.Values(hashN(8)) != nil {
		t.Fatalf("waiting: %v", got)
	}
	p.Put(nextID(), hashN(9), pubN(1), true, 1, 2) // evicts a
	if v := p.Put(a, hashN(7), pubN(1), true, 1, 3); v != Parked {
		t.Fatalf("after its eviction: %v", v)
	}
	p.Release(hashN(7), func(int) {})
	if v := p.Put(a, hashN(7), pubN(1), true, 1, 4); v != Parked {
		t.Fatalf("after its release: %v", v)
	}
	p.ExpireAll()
	if v := p.Put(a, hashN(7), pubN(1), true, 1, 5); v != Parked || len(p.ids) != 1 {
		t.Fatalf("after it expired: %v, %d ids", v, len(p.ids))
	}
	p.ExpireAll()
}

// TestParkReleaseOrder: Release hands a tree's entries over oldest first and
// leaves other trees' entries parked.
func TestParkReleaseOrder(t *testing.T) {
	var d dropRec
	p := New(Options{MaxAge: time.Hour}, d.drop)
	for i, tr := range []byte{1, 2, 1, 1, 2} {
		if p.Put(nextID(), hashN(tr), pubN(1), true, 10, i) != Parked {
			t.Fatal("not parked")
		}
	}
	var got []int
	if n := p.Release(hashN(1), func(v int) { got = append(got, v) }); n != 3 || !slices.Equal(got, []int{0, 2, 3}) {
		t.Fatalf("released %d: %v", n, got)
	}
	if p.Waiting(hashN(1)) || !p.Waiting(hashN(2)) {
		t.Fatal("waiting state")
	}
	st := p.Stats()
	if st.Parked != 5 || st.Len != 2 || st.Bytes != 20 {
		t.Fatalf("stats %+v", st)
	}
	if n := p.Release(hashN(9), func(int) { t.Fatal("released a stranger") }); n != 0 {
		t.Fatal("released an unknown tree")
	}
}

// TestParkBounds: each bound evicts the oldest entry in its own scope, with
// Full, and an entry larger than the byte bound is refused.
func TestParkBounds(t *testing.T) {
	t.Run("entries", func(t *testing.T) {
		var d dropRec
		p := New(Options{MaxAge: time.Hour, MaxEntries: 2}, d.drop)
		p.Put(nextID(), hashN(1), pubN(1), true, 1, 0)
		p.Put(nextID(), hashN(2), pubN(2), true, 1, 1)
		p.Put(nextID(), hashN(3), pubN(3), true, 1, 2)
		if r, ok := d.reason(0); !ok || r != Full {
			t.Fatalf("oldest not evicted: %v %v", r, ok)
		}
		if st := p.Stats(); st.Len != 2 || st.Full != 1 {
			t.Fatalf("stats %+v", st)
		}
	})
	t.Run("bytes", func(t *testing.T) {
		var d dropRec
		p := New(Options{MaxAge: time.Hour, MaxBytes: 100}, d.drop)
		p.Put(nextID(), hashN(1), pubN(1), true, 40, 0)
		p.Put(nextID(), hashN(1), pubN(1), true, 40, 1)
		p.Put(nextID(), hashN(2), pubN(2), true, 40, 2)
		if r, _ := d.reason(0); r != Full {
			t.Fatal("byte bound did not evict the oldest")
		}
		if p.Put(nextID(), hashN(3), pubN(3), true, 101, 3) != NoRoom {
			t.Fatal("entry above the byte bound parked")
		}
		if _, dropped := d.reason(3); dropped {
			t.Fatal("a refused entry is the caller's to refuse, not dropped")
		}
		if st := p.Stats(); st.Bytes != 80 || st.Full != 1 || st.Refused != 1 || st.Parked != 3 {
			t.Fatalf("stats %+v", st)
		}
	})
	t.Run("per publisher", func(t *testing.T) {
		var d dropRec
		p := New(Options{MaxAge: time.Hour, MaxPerPublisher: 2}, d.drop)
		p.Put(nextID(), hashN(1), pubN(9), true, 1, 0) // another publisher, older
		p.Put(nextID(), hashN(1), pubN(1), true, 1, 1)
		p.Put(nextID(), hashN(2), pubN(1), true, 1, 2)
		p.Put(nextID(), hashN(3), pubN(1), true, 1, 3)
		if r, _ := d.reason(1); r != Full {
			t.Fatal("publisher's oldest not evicted")
		}
		if _, dropped := d.reason(0); dropped {
			t.Fatal("another publisher's entry evicted")
		}
	})
	t.Run("per tree", func(t *testing.T) {
		var d dropRec
		p := New(Options{MaxAge: time.Hour, MaxPerTree: 2}, d.drop)
		p.Put(nextID(), hashN(2), pubN(1), true, 1, 0) // another tree, older
		p.Put(nextID(), hashN(1), pubN(1), true, 1, 1)
		p.Put(nextID(), hashN(1), pubN(2), true, 1, 2)
		p.Put(nextID(), hashN(1), pubN(3), true, 1, 3)
		if r, _ := d.reason(1); r != Full {
			t.Fatal("tree's oldest not evicted")
		}
		if _, dropped := d.reason(0); dropped {
			t.Fatal("another tree's entry evicted")
		}
		if got, _ := p.Claims(hashN(1)); !slices.Equal(got, [][33]byte{pubN(2), pubN(3)}) {
			t.Fatalf("claims %x", got)
		}
	})
	t.Run("per tree, by who holds the most", func(t *testing.T) {
		for _, known := range []bool{true, false} {
			var d dropRec
			p := New(Options{MaxAge: time.Hour, MaxPerTree: 8, MaxUnknownEntries: 100}, d.drop)
			p.Put(nextID(), hashN(1), pubN(1), known, 1, 0)
			p.Put(nextID(), hashN(1), pubN(1), known, 1, 1)
			for i := range 50 { // another floods the same sheet
				p.Put(nextID(), hashN(1), pubN(2), known, 1, 100+i)
			}
			for i := range 2 {
				if _, dropped := d.reason(i); dropped {
					t.Fatalf("known %v: another's flood evicted entry %d", known, i)
				}
			}
			// The one that was there first gets more room up to an even share.
			p.Put(nextID(), hashN(1), pubN(1), known, 1, 2)
			if r, _ := d.reason(144); r != Full || p.Stats().Len != 8 {
				t.Fatalf("known %v: %v", known, d.ord)
			}
		}
	})
	t.Run("per tree, the newcomer counted", func(t *testing.T) {
		var d dropRec
		p := New(Options{MaxAge: time.Hour, MaxPerTree: 4}, d.drop)
		for i, pub := range []byte{2, 2, 1, 1} {
			p.Put(nextID(), hashN(1), pubN(pub), true, 1, i)
		}
		p.Put(nextID(), hashN(1), pubN(1), true, 1, 4)
		if !slices.Equal(d.ord, []int{2}) {
			t.Fatalf("evicted %v, want the newcomer's own oldest", d.ord)
		}
	})
	t.Run("per tree, unknown claims first", func(t *testing.T) {
		var d dropRec
		p := New(Options{MaxAge: time.Hour, MaxPerTree: 4, MaxUnknownEntries: 100}, d.drop)
		for i := range 3 {
			p.Put(nextID(), hashN(1), pubN(1), true, 1, i)
		}
		p.Put(nextID(), hashN(1), pubN(2), false, 1, 3)
		p.Put(nextID(), hashN(1), pubN(1), true, 1, 4)
		if !slices.Equal(d.ord, []int{3}) {
			t.Fatalf("evicted %v, want the unknown claim's", d.ord)
		}
	})
	t.Run("defaults and caps", func(t *testing.T) {
		o := New(Options{MaxEntries: 3}, func(int, Reason) {}).Options()
		if o.MaxAge != DefaultMaxAge || o.MaxBytes != DefaultMaxBytes || o.MaxPerPublisher != 3 || o.MaxPerTree != 3 ||
			o.MaxUnknownEntries != 1 || o.MaxUnknownBytes != DefaultMaxBytes/DefaultUnknownShareDiv {
			t.Fatalf("options %+v", o)
		}
	})
}

// TestParkExpiry: an entry reaching MaxAge is dropped as Expired,
// in arrival order, and Wait returns once every drop has been handled.
func TestParkExpiry(t *testing.T) {
	var d dropRec
	p := New(Options{MaxAge: 30 * time.Millisecond}, d.drop)
	start := time.Now()
	for i := range 3 {
		p.Put(nextID(), hashN(byte(i)), pubN(1), true, 1, i)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if el := time.Since(start); el < 30*time.Millisecond {
		t.Fatalf("expired after %v", el)
	}
	for i := range 3 {
		if r, ok := d.reason(i); !ok || r != Expired {
			t.Fatalf("entry %d: %v %v", i, r, ok)
		}
	}
	if !slices.Equal(d.ord, []int{0, 1, 2}) {
		t.Fatalf("expiry order %v", d.ord)
	}
	if st := p.Stats(); st.Expired != 3 || st.Len != 0 {
		t.Fatalf("stats %+v", st)
	}
	// The park is reusable after it empties: the timer re-arms.
	p.Put(nextID(), hashN(7), pubN(1), true, 1, 7)
	if err := p.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if r, _ := d.reason(7); r != Expired {
		t.Fatal("second expiry")
	}
}

// TestParkWaitCoversRelease: Wait does not return while a release is still
// handling what it took.
func TestParkWaitCoversRelease(t *testing.T) {
	p := New(Options{MaxAge: time.Hour}, func(int, Reason) {})
	p.Put(nextID(), hashN(1), pubN(1), true, 1, 1)
	inside, leave := make(chan struct{}), make(chan struct{})
	go p.Release(hashN(1), func(int) {
		close(inside)
		<-leave
	})
	<-inside
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := p.Wait(ctx); err == nil {
		t.Fatal("Wait returned during a release")
	}
	close(leave)
	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	if err := p.Wait(ctx2); err != nil {
		t.Fatal(err)
	}
}

// TestParkExpireAll drops everything at once.
func TestParkExpireAll(t *testing.T) {
	var d dropRec
	p := New(Options{MaxAge: time.Hour}, d.drop)
	p.Put(nextID(), hashN(1), pubN(1), true, 1, 1)
	p.Put(nextID(), hashN(2), pubN(1), true, 1, 2)
	p.ExpireAll()
	if st := p.Stats(); st.Len != 0 || st.Expired != 2 {
		t.Fatalf("stats %+v", st)
	}
}

// TestParkUnknownShare: unknown claims' entries evict only each other, a
// known claim's entry evicts an unknown one first and otherwise the claim
// holding the most, and an unknown entry that would have to evict a known
// one is refused.
func TestParkUnknownShare(t *testing.T) {
	t.Run("flood of random claims", func(t *testing.T) {
		var d dropRec
		p := New(Options{MaxAge: time.Hour, MaxEntries: 16, MaxUnknownEntries: 4}, d.drop)
		for i := range 3 {
			p.Put(nextID(), hashN(1), pubN(1), true, 1, i)
		}
		for i := 100; i < 400; i++ {
			if p.Put(nextID(), hashN(byte(i)), pubN(byte(i)), false, 1, i) != Parked {
				t.Fatalf("unknown %d refused while its share can churn", i)
			}
		}
		for i := range 3 {
			if _, dropped := d.reason(i); dropped {
				t.Fatalf("known entry %d evicted by the flood", i)
			}
		}
		if st := p.Stats(); st.Len != 7 || st.Unknown != 4 || st.Full != 296 {
			t.Fatalf("stats %+v", st)
		}
	})
	t.Run("unknown bytes", func(t *testing.T) {
		var d dropRec
		p := New(Options{MaxAge: time.Hour, MaxBytes: 100, MaxUnknownBytes: 30}, d.drop)
		p.Put(nextID(), hashN(1), pubN(1), true, 60, 0)
		p.Put(nextID(), hashN(2), pubN(2), false, 20, 1)
		p.Put(nextID(), hashN(3), pubN(3), false, 20, 2)
		if r, _ := d.reason(1); r != Full {
			t.Fatal("unknown byte share did not evict the oldest unknown")
		}
		if p.Put(nextID(), hashN(4), pubN(4), false, 31, 3) != NoRoom {
			t.Fatal("an unknown entry above its share parked")
		}
		if _, dropped := d.reason(0); dropped {
			t.Fatal("known entry evicted")
		}
	})
	t.Run("known fills the park", func(t *testing.T) {
		var d dropRec
		p := New(Options{MaxAge: time.Hour, MaxEntries: 4, MaxPerPublisher: 4}, d.drop)
		for i := range 3 {
			p.Put(nextID(), hashN(1), pubN(1), true, 1, i)
		}
		p.Put(nextID(), hashN(2), pubN(2), true, 1, 3)
		if p.Put(nextID(), hashN(3), pubN(3), false, 1, 4) != NoRoom {
			t.Fatal("an unknown entry evicted a known one")
		}
		// A known newcomer evicts the oldest of the largest claim (1), not
		// the oldest entry overall's claim when that is smaller.
		p.Put(nextID(), hashN(4), pubN(4), true, 1, 5)
		if r, _ := d.reason(0); r != Full {
			t.Fatal("largest claim's oldest not evicted")
		}
		if _, dropped := d.reason(3); dropped {
			t.Fatal("a smaller claim evicted")
		}
		if st := p.Stats(); st.Refused != 1 || st.Full != 1 || st.Parked != 5 {
			t.Fatalf("stats %+v", st)
		}
	})
	t.Run("known evicts unknown first", func(t *testing.T) {
		var d dropRec
		p := New(Options{MaxAge: time.Hour, MaxEntries: 2}, d.drop)
		p.Put(nextID(), hashN(1), pubN(1), true, 1, 0)
		p.Put(nextID(), hashN(2), pubN(2), false, 1, 1)
		p.Put(nextID(), hashN(3), pubN(3), true, 1, 2)
		if r, _ := d.reason(1); r != Full {
			t.Fatal("unknown not evicted first")
		}
		if _, dropped := d.reason(0); dropped {
			t.Fatal("older known evicted before an unknown")
		}
	})
	t.Run("per tree", func(t *testing.T) {
		var d dropRec
		p := New(Options{MaxAge: time.Hour, MaxPerTree: 2}, d.drop)
		p.Put(nextID(), hashN(1), pubN(1), true, 1, 0)
		p.Put(nextID(), hashN(1), pubN(1), true, 1, 1)
		if p.Put(nextID(), hashN(1), pubN(9), false, 1, 2) != NoRoom {
			t.Fatal("an unknown claim evicted a known entry of the tree")
		}
		p.Put(nextID(), hashN(2), pubN(1), true, 1, 3)
		p.Put(nextID(), hashN(2), pubN(8), false, 1, 4)
		p.Put(nextID(), hashN(2), pubN(9), false, 1, 5)
		if r, _ := d.reason(4); r != Full {
			t.Fatal("tree's oldest unknown not evicted")
		}
		if _, dropped := d.reason(3); dropped {
			t.Fatal("tree's known entry evicted by an unknown claim")
		}
		if _, known := p.Claims(hashN(2)); !slices.Equal(known, []bool{true, false}) {
			t.Fatalf("claims known %v", known)
		}
	})
	t.Run("accounting", func(t *testing.T) {
		p := New(Options{MaxAge: time.Hour, MaxEntries: 8, MaxUnknownEntries: 2}, func(int, Reason) {})
		for i := range 20 {
			p.Put(nextID(), hashN(byte(i%5)), pubN(byte(i%7)), i%3 == 0, int64(i), i)
		}
		p.Release(hashN(1), func(int) { p.Released(true) })
		st := p.Stats()
		if st.Parked != st.ReleasedVerified+st.ReleasedRefused+st.Expired+st.Full+uint64(st.Len) {
			t.Fatalf("stats do not add up: %+v", st)
		}
	})
}

// TestParkReleaseTakesLaterArrivals: entries parked for a tree while its
// Release runs are handed to that Release, in order, and a second Release
// of the tree returns at once instead of running alongside.
func TestParkReleaseTakesLaterArrivals(t *testing.T) {
	p := New(Options{MaxAge: time.Hour}, func(int, Reason) {})
	p.Put(nextID(), hashN(1), pubN(1), true, 1, 0)
	if p.Queued(hashN(2)) || !p.Queued(hashN(1)) {
		t.Fatal("queued state before release")
	}
	var got []int
	n := p.Release(hashN(1), func(v int) {
		got = append(got, v)
		if v < 3 {
			if !p.Queued(hashN(1)) {
				t.Error("tree not queued during its release")
			}
			p.Put(nextID(), hashN(1), pubN(1), true, 1, v+1)
			if p.Release(hashN(1), func(int) { t.Error("second release ran") }) != 0 {
				t.Error("second release took entries")
			}
		}
	})
	if n != 4 || !slices.Equal(got, []int{0, 1, 2, 3}) {
		t.Fatalf("released %d: %v", n, got)
	}
	if p.Queued(hashN(1)) || p.nrel.Load() != 0 {
		t.Fatal("still queued after the release")
	}
	// A panic in fn clears the mark, so the tree is not stuck.
	p.Put(nextID(), hashN(1), pubN(1), true, 1, 9)
	func() {
		defer func() { _ = recover() }()
		p.Release(hashN(1), func(int) { panic("fn") })
	}()
	if p.Queued(hashN(1)) {
		t.Fatal("a panic left the tree queued")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := p.Wait(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestParkFetchAttempt: a fetch attempt is granted only while entries wait
// for the tree, at most once per backoff and maxAttempts times in all, and
// the record goes with the tree's last entry.
func TestParkFetchAttempt(t *testing.T) {
	p := New(Options{MaxAge: time.Hour}, func(int, Reason) {})
	now := time.Unix(1000, 0)
	if v := p.FetchAttempt(hashN(1), now, time.Second, 2); v != FetchIdle {
		t.Fatalf("nothing waiting: %v", v)
	}
	p.Put(nextID(), hashN(1), pubN(1), true, 1, 0)
	if v := p.FetchAttempt(hashN(1), now, time.Second, 2); v != FetchStart {
		t.Fatalf("first attempt: %v", v)
	}
	if v := p.FetchAttempt(hashN(1), now.Add(999*time.Millisecond), time.Second, 2); v != FetchNotDue {
		t.Fatalf("within the backoff: %v", v)
	}
	if v := p.FetchAttempt(hashN(1), now.Add(time.Second), time.Second, 2); v != FetchStart {
		t.Fatalf("after the backoff: %v", v)
	}
	if v := p.FetchAttempt(hashN(1), now.Add(time.Hour), time.Second, 2); v != FetchSpent {
		t.Fatalf("past the attempts: %v", v)
	}
	if waiting, n := p.FetchAttempts(hashN(1)); !waiting || n != 2 {
		t.Fatalf("attempts %v %d", waiting, n)
	}
	p.Release(hashN(1), func(int) {})
	if waiting, n := p.FetchAttempts(hashN(1)); waiting || n != 0 {
		t.Fatalf("after release: %v %d", waiting, n)
	}
	p.Put(nextID(), hashN(1), pubN(1), true, 1, 1)
	if v := p.FetchAttempt(hashN(1), now.Add(time.Second), time.Second, 2); v != FetchStart {
		t.Fatalf("a fresh wait inherited the old record: %v", v)
	}
}

// TestParkDeadline: a tree's deadline is its youngest entry's expiry, and
// there is none once nothing waits.
func TestParkDeadline(t *testing.T) {
	p := New(Options{MaxAge: time.Hour}, func(int, Reason) {})
	if _, ok := p.Deadline(hashN(1)); ok {
		t.Fatal("a deadline with nothing waiting")
	}
	p.Put(nextID(), hashN(1), pubN(1), true, 1, 0)
	d1, _ := p.Deadline(hashN(1))
	time.Sleep(2 * time.Millisecond)
	p.Put(nextID(), hashN(1), pubN(1), true, 1, 1)
	d2, ok := p.Deadline(hashN(1))
	if !ok || !d2.After(d1) || time.Until(d2) > time.Hour {
		t.Fatalf("deadlines %v %v", d1, d2)
	}
	p.Release(hashN(1), func(int) {})
	if _, ok := p.Deadline(hashN(1)); ok {
		t.Fatal("a deadline after release")
	}
}
