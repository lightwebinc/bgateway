package verify

import (
	"context"
	"fmt"
	"testing"

	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bgateway/internal/backends"
	"github.com/lightwebinc/bgateway/internal/lab"
)

// coldBackends are the backends the cold benchmarks run under: decred and,
// when compiled in (-tags bdk), bdk.
func coldBackends() []backends.Name {
	var out []backends.Name
	for _, n := range backends.Available() {
		if n == backends.Decred || n == backends.BDK {
			out = append(out, n)
		}
	}
	return out
}

var coldTreeSizes = []int{16, 256, 1024, 16384}

type coldTree struct {
	f    *fx
	tree *transaction.Transaction
}

var coldTrees = map[int]*coldTree{}

func getColdTree(b *testing.B, m int) *coldTree {
	b.Helper()
	if c := coldTrees[m]; c != nil {
		return c
	}
	ch := lab.NewChain(uint64(m)+301, lab.DefaultDepth)
	ch.GrindBits = 1
	f := newFxOn(b, ch, fmt.Sprintf("cold tree owner %d", m), m)
	c := &coldTree{f: f, tree: f.tree}
	coldTrees[m] = c
	return c
}

// BenchmarkColdTree is one tree check, the work a router does once per tree
// on its first batch (or on AddTree after a lookup): the BUMP against the
// headers, the tree's shape (output 0's funding lock decoded and every other
// funding output compared to it byte for byte, the registration output, the
// optional change), the claimed publisher's derivation and registration.
// Each iteration uses a fresh Verifier (made with the timer stopped), so the
// tree is never already held. The derivation and the lock decode do not use
// the ECDSA backend; it is set anyway so the rows line up with the others.
func BenchmarkColdTree(b *testing.B) {
	ctx := context.Background()
	for _, m := range coldTreeSizes {
		for _, be := range coldBackends() {
			b.Run(fmt.Sprintf("M%d/%s", m, be), func(b *testing.B) {
				c := getColdTree(b, m)
				backends.Install(be)
				defer backends.InstallDefault()
				pub := c.f.id.PubKey()
				b.ReportAllocs()
				b.ResetTimer()
				for n := 0; n < b.N; n++ {
					b.StopTimer()
					v, err := New(Options{Tracker: c.f.chain.Store})
					if err != nil {
						b.Fatal(err)
					}
					b.StartTimer()
					if _, err := v.AddTree(ctx, c.tree, pub); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(m), "ns/output")
			})
		}
	}
}
