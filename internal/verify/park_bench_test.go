package verify

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/lightwebinc/bgateway/internal/lab"
)

// BenchmarkParkedBatch is what a batch costs when it parks for its tree,
// against the same batch arriving after its tree. Each iteration hands a
// fresh Verifier one tree's first batch (Atomic BEEF) and parkN txid-only
// batches of the same tree: "after" sends the tree-carrying batch first, so
// none parks; "parked" sends it last, so all parkN park and it releases
// them; "parked_held" is "parked" with another tree of the same publisher
// already held. The timer runs over the Verifier's work only, and ns/batch
// divides it by the parkN+1 batches. The difference between "parked" and
// "after", over parkN, is the extra cost of one parked batch.
func BenchmarkParkedBatch(b *testing.B) {
	const parkN = 64
	ctx := context.Background()
	c := lab.NewChain(97, lab.DefaultDepth)
	c.GrindBits = 1
	f := newFxOn(b, c, "parked bench publisher", parkN+1)
	g := newFxOn(b, c, "parked bench publisher", 4) // the same identity, another tree
	first := atomicBEEF(b, f.carrier(b, 0, f.record(b, 1, nil)))
	var rest [][]byte
	for i := 1; i <= parkN; i++ {
		rest = append(rest, v2BEEF(b, f.carrier(b, uint32(i), f.record(b, uint64(i+1), nil))))
	}
	v0, err := New(Options{Tracker: c.Store})
	if err != nil {
		b.Fatal(err)
	}
	held, err := v0.AddTree(ctx, g.tree, g.id.PubKey())
	if err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct {
		name             string
		parked, withHeld bool
	}{
		{"after", false, false},
		{"parked", true, false},
		{"parked_held", true, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var ok atomic.Int64
			done := func(_ *Batch, err error) {
				if err == nil {
					ok.Add(1)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for n := 0; n < b.N; n++ {
				b.StopTimer()
				v, err := New(Options{Tracker: c.Store})
				if err != nil {
					b.Fatal(err)
				}
				if tc.withHeld {
					v.Cache().Insert(held)
				}
				ok.Store(0)
				b.StartTimer()
				if !tc.parked {
					v.VerifyTopicAsync(ctx, first, testTopic, done)
				}
				for _, o := range rest {
					v.VerifyTopicAsync(ctx, o, testTopic, done)
				}
				if tc.parked {
					v.VerifyTopicAsync(ctx, first, testTopic, done)
				}
				b.StopTimer()
				if got := ok.Load(); got != parkN+1 {
					b.Fatalf("%d of %d batches verified", got, parkN+1)
				}
				b.StartTimer()
			}
			b.StopTimer()
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(parkN+1), "ns/batch")
		})
	}
}

// BenchmarkPreParkRefusal is what a forged txid-only batch costs now that it
// is checked before it parks: one txid-only batch on a tree the verifier
// does not hold, naming the tree's real publisher, signed by a stranger over
// the right preimage, refused for its signature under the publisher's flow
// key. The key comes from another tree of the publisher that is held
// ("held"), from the memo of derived keys ("memo"), or from the derivation
// ("derive": the memo holds one key and two publishers' forgeries
// alternate, so every one derives).
func BenchmarkPreParkRefusal(b *testing.B) {
	ctx := context.Background()
	c := lab.NewChain(98, lab.DefaultDepth)
	c.GrindBits = 1
	f := newFxOn(b, c, "refusal bench publisher", 4)
	g := newFxOn(b, c, "refusal bench other", 4)
	held := newFxOn(b, c, "refusal bench publisher", 4) // f's publisher, another tree
	objs := [][]byte{f.strangerForged(b, 1, 1), g.strangerForged(b, 1, 1)}
	for _, tc := range []string{"held", "memo", "derive"} {
		b.Run(tc, func(b *testing.B) {
			o := Options{Tracker: c.Store, Known: knowAll}
			if tc == "derive" {
				o.ClaimKeys = 1
			}
			v, err := New(o)
			if err != nil {
				b.Fatal(err)
			}
			if tc == "held" {
				if _, err := v.AddTree(ctx, held.tree, held.id.PubKey()); err != nil {
					b.Fatal(err)
				}
			}
			var bad atomic.Int64
			done := func(_ *Batch, err error) {
				var r *Refusal
				if !errors.As(err, &r) || r.Reason != ReasonSignature {
					bad.Add(1)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for n := 0; n < b.N; n++ {
				obj := objs[0]
				if tc == "derive" {
					obj = objs[n%2]
				}
				v.VerifyTopicAsync(ctx, obj, testTopic, done)
			}
			b.StopTimer()
			if bad.Load() != 0 || v.ParkStats().Parked != 0 {
				b.Fatalf("%d not refused for their signature, %d parked", bad.Load(), v.ParkStats().Parked)
			}
		})
	}
}
