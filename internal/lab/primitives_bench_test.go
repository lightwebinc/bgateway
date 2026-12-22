package lab

import (
	"context"
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
)

// Hash primitives the router pays per batch and per tree. crypto/sha256 is
// what go-sdk's chainhash calls; on a CPU without the SHA extensions Go uses
// its AVX2 block function.

var sinkHash [32]byte

// BenchmarkSHA256dNode is one Merkle node: SHA-256d over 64 bytes (two
// 32-byte children), the unit of a BUMP path step.
func BenchmarkSHA256dNode(b *testing.B) {
	var in [64]byte
	for i := range in {
		in[i] = byte(i)
	}
	b.SetBytes(64)
	b.ReportAllocs()
	for b.Loop() {
		first := sha256.Sum256(in[:])
		sinkHash = sha256.Sum256(first[:])
	}
}

// BenchmarkSHA256d32 is SHA-256d over 32 bytes.
func BenchmarkSHA256d32(b *testing.B) {
	var in [32]byte
	b.SetBytes(32)
	b.ReportAllocs()
	for b.Loop() {
		first := sha256.Sum256(in[:])
		sinkHash = sha256.Sum256(first[:])
	}
}

// BenchmarkMerkleTreeParent is go-sdk's own node function (the one
// MerklePath.ComputeRoot calls), for comparison with the raw node above.
func BenchmarkMerkleTreeParent(b *testing.B) {
	l := chainhash.DoubleHashH([]byte("left"))
	r := chainhash.DoubleHashH([]byte("right"))
	b.ReportAllocs()
	for b.Loop() {
		sinkHash = *transaction.MerkleTreeParent(&l, &r)
	}
}

// BenchmarkSHA256Stream is single SHA-256 throughput over one buffer.
func BenchmarkSHA256Stream(b *testing.B) {
	for _, n := range []int{1 << 10, 64 << 10} {
		b.Run(fmt.Sprintf("%dKiB", n>>10), func(b *testing.B) {
			buf := make([]byte, n)
			for i := range buf {
				buf[i] = byte(i * 7)
			}
			b.SetBytes(int64(n))
			b.ReportAllocs()
			for b.Loop() {
				sinkHash = sha256.Sum256(buf)
			}
		})
	}
}

// BenchmarkSHA256dStream is SHA-256d over one buffer (a txid or sighash
// preimage of that size).
func BenchmarkSHA256dStream(b *testing.B) {
	for _, n := range []int{1 << 10, 64 << 10} {
		b.Run(fmt.Sprintf("%dKiB", n>>10), func(b *testing.B) {
			buf := make([]byte, n)
			b.SetBytes(int64(n))
			b.ReportAllocs()
			for b.Loop() {
				first := sha256.Sum256(buf)
				sinkHash = sha256.Sum256(first[:])
			}
		})
	}
}

// BenchmarkBUMPRoot computes a block root from a txid and its BUMP path
// (go-sdk MerklePath.ComputeRoot), and BenchmarkBUMPVerify adds the header
// store lookup (MerklePath.Verify), at the depths a tree's proof has.
func BenchmarkBUMPRoot(b *testing.B) {
	for _, depth := range []int{20, 24} {
		b.Run(fmt.Sprintf("depth%d", depth), func(b *testing.B) {
			txid := chainhash.DoubleHashH([]byte("bump bench"))
			mp, root, err := MerkleProof(txid, depth, 1000, Rand(uint64(depth)))
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				got, err := mp.ComputeRoot(&txid)
				if err != nil || *got != root {
					b.Fatal("root mismatch", err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(depth), "ns/node")
		})
	}
}

func BenchmarkBUMPVerify(b *testing.B) {
	ctx := context.Background()
	for _, depth := range []int{20, 24} {
		b.Run(fmt.Sprintf("depth%d", depth), func(b *testing.B) {
			s := NewHeaderStore()
			txid := chainhash.DoubleHashH([]byte("bump bench"))
			mp, err := Place(s, txid, depth, 1000, Rand(uint64(depth)))
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				ok, err := mp.Verify(ctx, &txid, s)
				if err != nil || !ok {
					b.Fatal("refused", err)
				}
			}
		})
	}
}
