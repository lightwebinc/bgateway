package backends

import (
	"syscall"
	"testing"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
)

// cpuNanos is the process's user plus system CPU time. A benchmark reports
// it per op next to wall time: on a shared host the two differ when the
// benchmark thread waits for a CPU.
func cpuNanos() int64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	return ru.Utime.Nano() + ru.Stime.Nano()
}

// BenchmarkECDSAVerify is one input signature's ECDSA verification through
// go-sdk's entry point (ec.Signature.Verify with a parsed signature and key),
// the call the router's direct path makes, under each backend. With an
// injected backend go-sdk re-serializes the signature to DER and the key to
// 33 bytes on every call before handing them over; that cost is included.
func BenchmarkECDSAVerify(b *testing.B) {
	v := newVector(b)
	sig, err := ec.FromDER(v.der)
	if err != nil {
		b.Fatal(err)
	}
	for _, n := range Available() {
		b.Run(string(n), func(b *testing.B) {
			Install(n)
			defer InstallDefault()
			b.ReportAllocs()
			c0 := cpuNanos()
			for b.Loop() {
				if !sig.Verify(v.digest, v.pub) {
					b.Fatal("refused")
				}
			}
			b.ReportMetric(float64(cpuNanos()-c0)/float64(b.N), "cpu-ns/op")
		})
	}
}

// BenchmarkDecredVerifyRaw is the decred hook alone on bytes already
// serialized: key parse (with decompression), DER parse, verify.
func BenchmarkDecredVerifyRaw(b *testing.B) {
	v := newVector(b)
	pub := v.pub.Compressed()
	b.ReportAllocs()
	for b.Loop() {
		if !DecredVerify(v.digest, v.der, pub) {
			b.Fatal("refused")
		}
	}
}
