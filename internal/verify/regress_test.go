package verify

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bgateway/internal/lab"
)

// forged re-encodes k (Atomic BEEF, tree attached) with the unlocking script
// of another carrier: a carrier nobody signed.
func forged(t testing.TB, k, donor *transaction.Transaction) []byte {
	t.Helper()
	c := k.ShallowClone()
	c.Inputs[0].UnlockingScript = donor.Inputs[0].UnlockingScript
	c.Inputs[0].SourceTransaction = k.Inputs[0].SourceTransaction
	return atomicBEEF(t, c)
}

// Regression: a tree was inserted on a miss before the carrier's signature
// was checked, so unsigned carriers could evict a live tree.
func TestForgedCarrierDoesNotEvict(t *testing.T) {
	ctx := context.Background()
	c := lab.NewChain(71, 12)
	c.GrindBits = 1
	a := newFxOn(t, c, "forge a", 4)
	b := newFxOn(t, c, "forge b", 4)
	for _, path := range []Path{PathDirect, PathInterpreter} {
		v := newV(t, a, path, func(o *Options) { o.Cache = NewTreeCache(1, 1) })
		if _, err := v.Verify(ctx, atomicBEEF(t, a.carrier(t, 0, a.record(t, 1, nil)))); err != nil {
			t.Fatal(err)
		}
		donor := a.carrier(t, 1, a.record(t, 2, nil))
		bk := b.carrier(t, 0, b.record(t, 1, nil))
		if _, err := v.Verify(ctx, forged(t, bk, donor)); reasonOf(err) != ReasonSignature {
			t.Fatalf("%v: forged carrier: %v", path, err)
		}
		if _, st := v.Cache().Get(*b.tree.TxID()); st != Absent || v.Cache().Evicted() != 0 || v.Cache().Len() != 1 {
			t.Fatalf("%v: forged carrier's tree was held (state %d, evicted %d)", path, st, v.Cache().Evicted())
		}
		if _, err := v.Verify(ctx, atomicBEEF(t, a.carrier(t, 1, a.record(t, 2, nil)))); err != nil {
			t.Fatalf("%v: live tree refused after a forged carrier: %v", path, err)
		}
		cs := v.Counters()
		if cs.TreesVerified.Load() != 1 || cs.TreeChecks.Load() != 2 {
			t.Fatalf("%v: trees verified %d, checks %d", path, cs.TreesVerified.Load(), cs.TreeChecks.Load())
		}
	}
}

// Regression: once an evicted txid fell out of the retired ring, its tree was
// admitted again with an empty spent set and an old object was accepted twice.
func TestForgottenTreeNotReplayable(t *testing.T) {
	ctx := context.Background()
	c := lab.NewChain(73, 12)
	c.GrindBits = 1
	a := newFxOn(t, c, "ring a", 4)
	b := newFxOn(t, c, "ring b", 4)
	d := newFxOn(t, c, "ring c", 4)
	for _, path := range []Path{PathDirect, PathInterpreter} {
		v := newV(t, a, path, func(o *Options) { o.Cache = NewTreeCache(1, 1) })
		first := atomicBEEF(t, a.carrier(t, 0, a.record(t, 1, nil)))
		for _, obj := range [][]byte{
			first,
			atomicBEEF(t, b.carrier(t, 0, b.record(t, 1, nil))), // evicts a, ring [a]
			atomicBEEF(t, d.carrier(t, 0, d.record(t, 1, nil))), // evicts b, a leaves the ring
		} {
			if _, err := v.Verify(ctx, obj); err != nil {
				t.Fatal(err)
			}
		}
		if _, st := v.Cache().Get(*a.tree.TxID()); st != Absent {
			t.Fatalf("%v: a still in the ring (%d)", path, st)
		}
		if _, err := v.Verify(ctx, first); reasonOf(err) != ReasonTreeRetired {
			t.Fatalf("%v: replay of a forgotten tree's batch: %v", path, err)
		}
		if _, err := v.AddTree(ctx, a.tree, a.id.PubKey()); reasonOf(err) != ReasonTreeRetired {
			t.Fatalf("%v: AddTree of a forgotten tree: %v", path, err)
		}
		// The newest tree is unaffected.
		if _, err := v.Verify(ctx, atomicBEEF(t, d.carrier(t, 1, d.record(t, 2, nil)))); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCachePublisherQuotaAndWatermark(t *testing.T) {
	c := NewTreeCache(8, 2)
	c.SetMaxPerPublisher(2)
	pa, pb := [33]byte{2, 'a'}, [33]byte{2, 'b'}
	mk := func(b byte, pub [33]byte, h uint32) *Tree {
		return &Tree{Txid: [32]byte{b}, Publisher: pub, Height: h, M: 4}
	}
	if _, _, added := c.Insert(mk(10, pb, 100)); !added {
		t.Fatal("b not added")
	}
	for i := byte(1); i <= 5; i++ {
		c.Insert(mk(i, pa, 100+uint32(i)))
	}
	// a holds only its quota, and never evicted b.
	if _, st := c.Get([32]byte{10}); st != Present || c.Len() != 3 {
		t.Fatalf("b evicted by a's trees: %d held", c.Len())
	}
	// a's trees 1, 2 and 3 were evicted into a two-slot ring, so 1 (mined
	// at 101) left it and set the watermark.
	if w, ok := c.Watermark(); !ok || w != 101 {
		t.Fatalf("watermark %d %v", w, ok)
	}
	if _, st, _ := c.Insert(mk(20, pb, 101)); st != Retired {
		t.Fatal("tree at the watermark admitted")
	}
	if _, st, added := c.Insert(mk(21, pb, 102)); st != Present || !added {
		t.Fatal("tree above the watermark refused")
	}
	if _, st, added := c.Insert(mk(10, pb, 100)); st != Present || added {
		t.Fatal("held tree re-added")
	}
}

func TestFlightsCoalesce(t *testing.T) {
	var g flights
	var calls atomic.Int32
	release := make(chan struct{})
	k := flightKey{txid: [32]byte{1}}
	want := &Tree{M: 1}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, r := g.do(k, func() (*Tree, *Refusal) {
				calls.Add(1)
				<-release
				return want, nil
			})
			if got != want || r != nil {
				t.Error("shared result wrong")
			}
		}()
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("%d verifications for one tree", calls.Load())
	}
	// A failed leader is not shared: the follower runs its own.
	var n atomic.Int32
	block := make(chan struct{})
	var fwg sync.WaitGroup
	fwg.Add(1)
	go func() {
		defer fwg.Done()
		g.do(k, func() (*Tree, *Refusal) { <-block; n.Add(1); return nil, refuse(ReasonBadProof, nil) })
	}()
	time.Sleep(20 * time.Millisecond)
	fwg.Add(1)
	go func() {
		defer fwg.Done()
		if got, _ := g.do(k, func() (*Tree, *Refusal) { n.Add(1); return want, nil }); got != want {
			t.Error("follower refused by its leader's failure")
		}
	}()
	time.Sleep(20 * time.Millisecond)
	close(block)
	fwg.Wait()
	if n.Load() != 2 {
		t.Fatalf("%d runs", n.Load())
	}
}

// Regression: concurrent misses on one tree each verified it and each
// counted it.
func TestConcurrentSameTreeCountedOnce(t *testing.T) {
	ctx := context.Background()
	f := newFx(t, 79, "concurrent", 8)
	v := newV(t, f, PathDirect)
	objs := make([][]byte, 8)
	for i := range objs {
		objs[i] = atomicBEEF(t, f.carrier(t, uint32(i), f.record(t, uint64(i+1), nil)))
	}
	var accepted atomic.Int32
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, o := range objs {
				if _, err := v.Verify(ctx, o); err == nil {
					accepted.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	cs := v.Counters()
	if accepted.Load() != 8 || cs.TreesVerified.Load() != 1 {
		t.Fatalf("accepted %d of 128 (want 8), trees verified %d (want 1), checks %d", accepted.Load(), cs.TreesVerified.Load(), cs.TreeChecks.Load())
	}
}
