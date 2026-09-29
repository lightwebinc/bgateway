package verify

import (
	"context"
	"slices"
	"sync"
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

// TestParkReleaseOrder: Release hands a tree's entries over oldest first and
// leaves other trees' entries parked.
func TestParkReleaseOrder(t *testing.T) {
	var d dropRec
	p := NewPark(ParkOptions{MaxAge: time.Hour}, d.drop)
	for i, tr := range []byte{1, 2, 1, 1, 2} {
		ok, first := p.Put(hashN(tr), pubN(1), 10, i)
		if !ok {
			t.Fatal("not parked")
		}
		if want := i < 2; first != want {
			t.Fatalf("entry %d: first %v", i, first)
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
// ReasonParkFull, and an entry larger than the byte bound is refused.
func TestParkBounds(t *testing.T) {
	t.Run("entries", func(t *testing.T) {
		var d dropRec
		p := NewPark(ParkOptions{MaxAge: time.Hour, MaxEntries: 2}, d.drop)
		p.Put(hashN(1), pubN(1), 1, 0)
		p.Put(hashN(2), pubN(2), 1, 1)
		p.Put(hashN(3), pubN(3), 1, 2)
		if r, ok := d.reason(0); !ok || r != ReasonParkFull {
			t.Fatalf("oldest not evicted: %v %v", r, ok)
		}
		if st := p.Stats(); st.Len != 2 || st.Full != 1 {
			t.Fatalf("stats %+v", st)
		}
	})
	t.Run("bytes", func(t *testing.T) {
		var d dropRec
		p := NewPark(ParkOptions{MaxAge: time.Hour, MaxBytes: 100}, d.drop)
		p.Put(hashN(1), pubN(1), 40, 0)
		p.Put(hashN(1), pubN(1), 40, 1)
		p.Put(hashN(2), pubN(2), 40, 2)
		if r, _ := d.reason(0); r != ReasonParkFull {
			t.Fatal("byte bound did not evict the oldest")
		}
		if ok, _ := p.Put(hashN(3), pubN(3), 101, 3); ok {
			t.Fatal("entry above the byte bound parked")
		}
		if _, dropped := d.reason(3); dropped {
			t.Fatal("a refused entry is the caller's to refuse, not dropped")
		}
		if st := p.Stats(); st.Bytes != 80 || st.Full != 2 || st.Parked != 3 {
			t.Fatalf("stats %+v", st)
		}
	})
	t.Run("per publisher", func(t *testing.T) {
		var d dropRec
		p := NewPark(ParkOptions{MaxAge: time.Hour, MaxPerPublisher: 2}, d.drop)
		p.Put(hashN(1), pubN(9), 1, 0) // another publisher, older
		p.Put(hashN(1), pubN(1), 1, 1)
		p.Put(hashN(2), pubN(1), 1, 2)
		p.Put(hashN(3), pubN(1), 1, 3)
		if r, _ := d.reason(1); r != ReasonParkFull {
			t.Fatal("publisher's oldest not evicted")
		}
		if _, dropped := d.reason(0); dropped {
			t.Fatal("another publisher's entry evicted")
		}
	})
	t.Run("per tree", func(t *testing.T) {
		var d dropRec
		p := NewPark(ParkOptions{MaxAge: time.Hour, MaxPerTree: 2}, d.drop)
		p.Put(hashN(2), pubN(1), 1, 0) // another tree, older
		p.Put(hashN(1), pubN(1), 1, 1)
		p.Put(hashN(1), pubN(2), 1, 2)
		p.Put(hashN(1), pubN(3), 1, 3)
		if r, _ := d.reason(1); r != ReasonParkFull {
			t.Fatal("tree's oldest not evicted")
		}
		if _, dropped := d.reason(0); dropped {
			t.Fatal("another tree's entry evicted")
		}
		if got := p.Claims(hashN(1)); !slices.Equal(got, [][33]byte{pubN(2), pubN(3)}) {
			t.Fatalf("claims %x", got)
		}
	})
	t.Run("defaults and caps", func(t *testing.T) {
		o := NewPark(ParkOptions{MaxEntries: 3}, func(int, Reason) {}).Options()
		if o.MaxAge != DefaultParkMaxAge || o.MaxBytes != DefaultMaxParkedBytes || o.MaxPerPublisher != 3 || o.MaxPerTree != 3 {
			t.Fatalf("options %+v", o)
		}
	})
}

// TestParkExpiry: an entry reaching MaxAge is dropped as ReasonTreeUnknown,
// in arrival order, and Wait returns once every drop has been handled.
func TestParkExpiry(t *testing.T) {
	var d dropRec
	p := NewPark(ParkOptions{MaxAge: 30 * time.Millisecond}, d.drop)
	start := time.Now()
	for i := range 3 {
		p.Put(hashN(byte(i)), pubN(1), 1, i)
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
		if r, ok := d.reason(i); !ok || r != ReasonTreeUnknown {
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
	p.Put(hashN(7), pubN(1), 1, 7)
	if err := p.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if r, _ := d.reason(7); r != ReasonTreeUnknown {
		t.Fatal("second expiry")
	}
}

// TestParkWaitCoversRelease: Wait does not return while a release is still
// handling what it took.
func TestParkWaitCoversRelease(t *testing.T) {
	p := NewPark(ParkOptions{MaxAge: time.Hour}, func(int, Reason) {})
	p.Put(hashN(1), pubN(1), 1, 1)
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
	p := NewPark(ParkOptions{MaxAge: time.Hour}, d.drop)
	p.Put(hashN(1), pubN(1), 1, 1)
	p.Put(hashN(2), pubN(1), 1, 2)
	p.ExpireAll()
	if st := p.Stats(); st.Len != 0 || st.Expired != 2 {
		t.Fatalf("stats %+v", st)
	}
}
