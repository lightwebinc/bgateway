package carrier

import (
	"testing"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/decred/dcrd/dcrec/secp256k1/v4"
)

// The carrier's parse steps the router pays, isolated. A strict PushDrop
// decode parses its 33-byte compressed key twice (decred's strict parse,
// then go-sdk's), and each parse decompresses the point (a field square
// root).

func BenchmarkKeyParseDecred(b *testing.B) {
	k := lab33(b)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := secp256k1.ParsePubKey(k); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkKeyParseGoSDK(b *testing.B) {
	k := lab33(b)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := ec.PublicKeyFromBytes(k); err != nil {
			b.Fatal(err)
		}
	}
}

func lab33(b *testing.B) []byte {
	b.Helper()
	f := newFixture(b, flowSigner, 1)
	k, ok := DecodeFunding(f.tree.Outputs[0].LockingScript)
	if !ok {
		b.Fatal("no funding key")
	}
	return k.Compressed()
}

// BenchmarkDecodeFunding is one funding lock decode (strict PushDrop, two key
// parses).
func BenchmarkDecodeFunding(b *testing.B) {
	f := newFixture(b, flowSigner, 1)
	s := f.tree.Outputs[0].LockingScript
	b.ReportAllocs()
	for b.Loop() {
		if _, ok := DecodeFunding(s); !ok {
			b.Fatal("refused")
		}
	}
}

// BenchmarkParseCarrier is ParseCarrier on a carrier with its source output
// attached, as the router's verifier calls it per batch: the record lock and
// the funding lock are each decoded.
func BenchmarkParseCarrier(b *testing.B) {
	for _, n := range []int{1, 64} {
		b.Run(map[int]string{1: "1x1280", 64: "64x1280"}[n], func(b *testing.B) {
			f := newFixture(b, flowSigner, 1)
			k, err := BuildCarrier(b.Context(), f.signer, f.tree, 0, f.record(b, 1, n))
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := ParseCarrier(k); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkTreeOutputs is the tree scan a cold tree check makes: every one
// of M funding locks decoded.
func BenchmarkTreeOutputs(b *testing.B) {
	for _, m := range []int{16, 256, 1024} {
		b.Run(map[int]string{16: "M16", 256: "M256", 1024: "M1024"}[m], func(b *testing.B) {
			f := newFixture(b, flowSigner, m)
			b.ReportAllocs()
			for b.Loop() {
				if got, _, err := TreeOutputs(f.tree); err != nil || got != m {
					b.Fatal(got, err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(m), "ns/output")
		})
	}
}

// BenchmarkExpectedFlowKey is the reader-side BRC-42 derivation a cold tree
// check makes once per tree.
func BenchmarkExpectedFlowKey(b *testing.B) {
	pub := newFixture(b, flowSigner, 1).identity.PubKey()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := ExpectedFlowKey(pub); err != nil {
			b.Fatal(err)
		}
	}
}
