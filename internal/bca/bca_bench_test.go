package bca

import (
	"context"
	"testing"
)

// BCA verification at the lab publisher's default tree size (256 funding
// outputs), for the measurement report. The M16, M1024, M65536 and 8 MiB
// cases are the Benchmark*Cold* and Benchmark*Miss* functions in
// bca_test.go.

const benchTreeOutputs = 256

// BenchmarkBCAVerifyColdM256 is a full Verify: registering transaction parse,
// Hash1, the transaction's Merkle proof against the chain's header, the work
// rule and the modifier proof.
func BenchmarkBCAVerifyColdM256(b *testing.B) {
	benchVerify(b, benchTreeOutputs)
}

// BenchmarkBCACheckerCold is the router's first check of a new source
// address through a fresh CertChecker (limiter off): a full verification plus
// the caches' inserts. The checker is made with the timer stopped.
func BenchmarkBCACheckerCold(b *testing.B) {
	f := newFixture(b, benchTreeOutputs, MaxModifiers)
	c, a := f.current(b)
	var pub [PublicKeySize]byte
	copy(pub[:], f.identity.PubKey().Compressed())
	p := Lab(labBits)
	p.Chain = f.chain.Store
	ctx := context.Background()
	b.SetBytes(int64(len(c.Tx)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		k := NewCertCheckerConfig(CheckerConfig{Params: p, ColdBurst: -1})
		b.StartTimer()
		if v := k.Check(ctx, pub, a, c); !v.Certified || v.Cached {
			b.Fatal(v)
		}
	}
}

// BenchmarkBCACheckerCertHit is an address-cache miss for a cert the checker
// has verified before: one Hash1 pass over the registering transaction, no
// parse or proofs. The address cache holds one entry and two certified
// addresses alternate, so every check misses it and hits the cert cache.
func BenchmarkBCACheckerCertHit(b *testing.B) {
	f := newFixture(b, benchTreeOutputs, MaxModifiers)
	c1, a1 := f.current(b)
	c2, a2, err := f.pub.NextAddress()
	if err != nil {
		b.Fatal(err)
	}
	var pub [PublicKeySize]byte
	copy(pub[:], f.identity.PubKey().Compressed())
	p := Lab(labBits)
	p.Chain = f.chain.Store
	k := NewCertCheckerConfig(CheckerConfig{Params: p, Capacity: 1, ColdBurst: -1})
	ctx := context.Background()
	if v := k.Check(ctx, pub, a1, c1); !v.Certified {
		b.Fatal(v)
	}
	if v := k.Check(ctx, pub, a2, c2); !v.Certified {
		b.Fatal(v)
	}
	before := k.Stats()
	b.SetBytes(int64(len(c1.Tx)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c, a := c1, a1
		if i&1 == 1 {
			c, a = c2, a2
		}
		if v := k.Check(ctx, pub, a, c); !v.Certified || v.Cached {
			b.Fatal(v)
		}
	}
	b.StopTimer()
	if s := k.Stats(); s.CertHits-before.CertHits != uint64(b.N) {
		b.Fatalf("cert hits %d of %d", s.CertHits-before.CertHits, b.N)
	}
}

// BenchmarkBCACheckerCached is the per-packet cost once an address is
// certified: one map lookup (the same case as BenchmarkCheckCached, at the
// default tree size, with the chain bound).
func BenchmarkBCACheckerCached(b *testing.B) {
	f := newFixture(b, benchTreeOutputs, MaxModifiers)
	c, a := f.current(b)
	var pub [PublicKeySize]byte
	copy(pub[:], f.identity.PubKey().Compressed())
	p := Lab(labBits)
	p.Chain = f.chain.Store
	k := NewCertChecker(p, 0)
	ctx := context.Background()
	if v := k.Check(ctx, pub, a, c); !v.Certified {
		b.Fatal(v.Reason)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if v := k.Check(ctx, pub, a, c); !v.Cached {
			b.Fatal("not cached")
		}
	}
}
