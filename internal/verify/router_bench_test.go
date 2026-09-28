package verify

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/backends"
	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/policy/packet"
	"github.com/lightwebinc/bgateway/internal/record"
)

// Router verification benchmarks: one BRC-149 delivery record through
// Verifier.VerifyDelivery, the call bgw-router makes per record.
//
//   - steady: the tree is already held; the object is BEEF V2 with the tree
//     as a txid-only parent (what a publisher sends after a tree's first
//     batch). Each carrier spends a distinct output, as the spent set
//     requires: a pool of poolSize carriers over one poolSize-output tree is
//     walked, and when it is used up a fresh Verifier takes the tree. The
//     tree is checked once per pool (AddTree, which scans all poolSize
//     funding locks, about 74 ms); a fresh Verifier gets that checked Tree
//     inserted into its own empty cache (its own empty spent set), so no
//     steady benchmark pays the tree scan in its timed loop.
//   - cold: the first batch of a tree: Atomic BEEF carrying a
//     coldTreeOutputs-output tree and its BUMP, into an empty Verifier (made
//     with the timer stopped). The tree's BUMP, shape, derivation and
//     registration are checked, then the signature.
//
// Chains are lab chains with a lab.DefaultDepth (20 level) BUMP path.

const (
	poolSize        = 1024
	coldTreeOutputs = 256 // the lab publisher's default tree size
)

type shape struct {
	name  string
	count int
	size  int
}

var shapes = []shape{
	{"1x1280", 1, 1280},
	{"8x1280", 8, 1280},
	{"16x1280", 16, 1280},
	{"64x1280", 64, 1280},
	{"64x64", 64, 64},
}

// benchPacket is a whole IPv6 UDP packet of size bytes from 2001:db8:1::/48
// to 2001:db8:2::/48 port 5000 (the lab policy's allowed flow).
func benchPacket(i, size int) []byte {
	src := netip.AddrPortFrom(netip.MustParseAddr("2001:db8:1::10"), uint16(40000+i%1000))
	dst := netip.AddrPortFrom(netip.MustParseAddr("2001:db8:2::20"), 5000)
	payload := make([]byte, size-48)
	for j := range payload {
		payload[j] = byte(i + j)
	}
	return packet.BuildUDP(src, dst, 64, payload)
}

type pool struct {
	store *lab.HeaderStore
	tree  *transaction.Transaction
	pub   *ec.PublicKey
	recs  [][]byte // V2 delivery records, one per tree output
	cold  []byte   // Atomic BEEF delivery record, first batch of its tree
	coldM int
	// objBytes and coldBytes are the BEEF object sizes.
	objBytes, coldBytes int
	carrier             *transaction.Transaction // pool carrier 0, source output attached
	flow                *ec.PublicKey
	// planeBytes is what one steady batch puts on the plane: the frame
	// header (planeFrameHeader) plus the delivery record (36-byte header,
	// submission envelope, BEEF object), for comparison with design 1.7.
	planeBytes int
	// checked is the pool tree as AddTree verified it, once per pool.
	checked *Tree
}

// planeFrameHeader is the plane's frame header per batch (design 1.7).
const planeFrameHeader = 92

var (
	poolsMu sync.Mutex
	pools   = map[string]*pool{}
)

func delivery(tb testing.TB, obj []byte) []byte {
	tb.Helper()
	sub, err := carrier.Submission(testTopic, obj, carrier.MaxObjectOpen)
	if err != nil {
		tb.Fatal(err)
	}
	return objfmt.EncodeBEEFDelivery(objfmt.TopicID(testTopic), sub)
}

func benchRecord(tb testing.TB, id *ec.PrivateKey, sh shape, seq uint64) []byte {
	tb.Helper()
	r := &record.Record{Topic: testTopic, Seq: seq, Mode: record.ModeStripEmit, Created: 1_800_000_000_000_000 + seq}
	copy(r.Publisher[:], id.PubKey().Compressed())
	r.Salt = [8]byte{byte(seq), byte(seq >> 8), byte(seq >> 16), 0xb1}
	r.Packets = make([][]byte, sh.count)
	for i := range r.Packets {
		r.Packets[i] = benchPacket(int(seq)+i, sh.size)
	}
	b, err := r.Encode()
	if err != nil {
		tb.Fatal(err)
	}
	return b
}

// getPool builds (once per process) the carriers for a shape.
func getPool(tb testing.TB, sh shape) *pool {
	tb.Helper()
	poolsMu.Lock()
	defer poolsMu.Unlock()
	if p := pools[sh.name]; p != nil {
		return p
	}
	backends.InstallDefault()
	c := lab.NewChain(uint64(len(pools))+101, lab.DefaultDepth)
	c.GrindBits = 1
	f := newFxOn(tb, c, "bench publisher "+sh.name, poolSize)
	p := &pool{store: c.Store, tree: f.tree, pub: f.id.PubKey(), flow: f.flow}
	for vout := range poolSize {
		k := f.carrier(tb, uint32(vout), benchRecord(tb, f.id, sh, uint64(vout)))
		obj, err := carrier.BEEFTxidOnly(k)
		if err != nil {
			tb.Fatal(err)
		}
		d := delivery(tb, obj)
		if vout == 0 {
			p.objBytes = len(obj)
			p.planeBytes = planeFrameHeader + len(d)
			p.carrier = k
		}
		p.recs = append(p.recs, d)
	}
	// Check the tree once, as a router's first batch of it would.
	v, err := New(Options{Tracker: p.store})
	if err != nil {
		tb.Fatal(err)
	}
	if p.checked, err = v.AddTree(context.Background(), p.tree, p.pub); err != nil {
		tb.Fatal(err)
	}
	// The cold record: its own tree, on the same chain (same header store).
	cf := newFxOn(tb, c, "bench cold publisher "+sh.name, coldTreeOutputs)
	k := cf.carrier(tb, 0, benchRecord(tb, cf.id, sh, 1))
	obj, err := carrier.AtomicBEEF(k)
	if err != nil {
		tb.Fatal(err)
	}
	p.cold, p.coldBytes, p.coldM = delivery(tb, obj), len(obj), coldTreeOutputs
	pools[sh.name] = p
	return p
}

func cpuNanos() int64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	return ru.Utime.Nano() + ru.Stime.Nano()
}

func paths() []Path { return []Path{PathDirect, PathInterpreter} }

// verifier is a fresh Verifier (empty spent set) already holding the pool's
// checked tree. It inserts the Tree AddTree produced once for the pool
// rather than scanning the tree again, so it costs microseconds, not the
// 74 ms of a 1,024-output tree check.
func (p *pool) verifier(tb testing.TB, path Path) *Verifier {
	tb.Helper()
	v, err := New(Options{Tracker: p.store, Path: path})
	if err != nil {
		tb.Fatal(err)
	}
	if _, st, added := v.cache.Insert(p.checked); st != Present || !added {
		tb.Fatal("pool tree not inserted")
	}
	return v
}

func reportPerPacket(b *testing.B, sh shape, cpu0 int64) {
	ns := float64(b.Elapsed().Nanoseconds()) / float64(b.N)
	b.ReportMetric(ns/float64(sh.count), "ns/pkt")
	if cpu0 > 0 {
		b.ReportMetric(float64(cpuNanos()-cpu0)/float64(b.N), "cpu-ns/op")
	}
}

// BenchmarkBatch is one delivery record verified end to end, per signature
// path, backend, batch shape and tree state.
func BenchmarkBatch(b *testing.B) {
	ctx := context.Background()
	for _, path := range paths() {
		for _, be := range backends.Available() {
			for _, sh := range shapes {
				b.Run(fmt.Sprintf("%s/%s/%s/steady", path, be, sh.name), func(b *testing.B) {
					p := getPool(b, sh)
					backends.Install(be)
					defer backends.InstallDefault()
					v := p.verifier(b, path)
					b.SetBytes(int64(sh.count * sh.size))
					b.ReportAllocs()
					i := 0
					b.ResetTimer()
					for n := 0; n < b.N; n++ {
						if i == len(p.recs) {
							b.StopTimer()
							v, i = p.verifier(b, path), 0
							b.StartTimer()
						}
						if _, err := v.VerifyDelivery(ctx, p.recs[i]); err != nil {
							b.Fatal(err)
						}
						i++
					}
					b.StopTimer()
					reportPerPacket(b, sh, 0)
					b.ReportMetric(float64(p.objBytes), "obj-B")
					b.ReportMetric(float64(p.planeBytes), "plane-B")
				})
				b.Run(fmt.Sprintf("%s/%s/%s/cold", path, be, sh.name), func(b *testing.B) {
					p := getPool(b, sh)
					backends.Install(be)
					defer backends.InstallDefault()
					b.SetBytes(int64(sh.count * sh.size))
					b.ReportAllocs()
					b.ResetTimer()
					for n := 0; n < b.N; n++ {
						b.StopTimer()
						v, err := New(Options{Tracker: p.store, Path: path})
						if err != nil {
							b.Fatal(err)
						}
						b.StartTimer()
						if _, err := v.VerifyDelivery(ctx, p.cold); err != nil {
							b.Fatal(err)
						}
					}
					b.StopTimer()
					reportPerPacket(b, sh, 0)
					b.ReportMetric(float64(p.coldBytes), "obj-B")
				})
			}
		}
	}
}

// BenchmarkBatchCPU is the steady-state direct-path batch with process CPU
// time reported next to wall time. The timer is never stopped; replacing a
// used-up Verifier (pool.verifier: no tree scan) every poolSize batches is
// included and negligible. On a shared host wall above CPU means the thread
// waited for a CPU.
func BenchmarkBatchCPU(b *testing.B) {
	ctx := context.Background()
	for _, be := range backends.Available() {
		for _, sh := range shapes {
			b.Run(fmt.Sprintf("direct/%s/%s", be, sh.name), func(b *testing.B) {
				p := getPool(b, sh)
				backends.Install(be)
				defer backends.InstallDefault()
				v := p.verifier(b, PathDirect)
				b.ReportAllocs()
				i := 0
				b.ResetTimer()
				c0 := cpuNanos()
				for n := 0; n < b.N; n++ {
					if i == len(p.recs) {
						v, i = p.verifier(b, PathDirect), 0
					}
					if _, err := v.VerifyDelivery(ctx, p.recs[i]); err != nil {
						b.Fatal(err)
					}
					i++
				}
				b.StopTimer()
				reportPerPacket(b, sh, c0)
			})
		}
	}
}

// BenchmarkBatchParallel is the steady-state direct-path batch with
// b.RunParallel; run it with -cpu 1,2,4,... Each worker has its own
// Verifier (its own tree cache and spent set, sharing the header store),
// walking the shared pool of carriers from its own offset. Every Verifier a
// worker will need (one per poolSize batches, plus one per worker for its
// starting offset) is built before the timer starts and handed out through a
// channel, so the timed loop is verify only: no tree scan, no Verifier
// construction. It measures how the per-batch work scales across cores, not
// contention on one shared cache (BenchmarkCacheShared measures that).
func BenchmarkBatchParallel(b *testing.B) {
	ctx := context.Background()
	for _, be := range backends.Available() {
		for _, sh := range []shape{shapes[0], shapes[2], shapes[3]} {
			b.Run(fmt.Sprintf("direct/%s/%s", be, sh.name), func(b *testing.B) {
				p := getPool(b, sh)
				backends.Install(be)
				defer backends.InstallDefault()
				// RunParallel starts GOMAXPROCS workers (parallelism 1). A
				// worker's first Verifier covers the rest of the pool from its
				// offset, each later one poolSize batches, so the workers
				// together need at most workers*2 + b.N/poolSize.
				workers := runtime.GOMAXPROCS(0)
				ready := make(chan *Verifier, 2*workers+b.N/len(p.recs)+1)
				for range cap(ready) {
					ready <- p.verifier(b, PathDirect)
				}
				var worker atomic.Int64
				var short atomic.Int64
				next := func() *Verifier {
					select {
					case v := <-ready:
						return v
					default:
						short.Add(1)
						return p.verifier(b, PathDirect)
					}
				}
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					v := next()
					i := int(worker.Add(1)*131) % len(p.recs)
					for pb.Next() {
						if i == len(p.recs) {
							v, i = next(), 0
						}
						if _, err := v.VerifyDelivery(ctx, p.recs[i]); err != nil {
							b.Error(err)
							return
						}
						i++
					}
				})
				b.StopTimer()
				if n := short.Load(); n > 0 {
					b.Fatalf("%d Verifiers built inside the timed loop", n)
				}
				sec := b.Elapsed().Seconds()
				b.ReportMetric(float64(b.N)/sec, "batches/s")
				b.ReportMetric(float64(b.N*sh.count)/sec, "pkts/s")
				reportPerPacket(b, sh, 0)
			})
		}
	}
}

// BenchmarkCacheShared is the tree-cache work one batch does on a cache
// shared by every worker (Get, Spent, MarkSpent: three acquisitions of the
// cache's one mutex), run with -cpu to see the lock's cost under contention.
// Each worker spends outputs of trees of its own, inserted as needed
// (carrier.MaxTreeOutputs outputs each, so an insert is amortised).
func BenchmarkCacheShared(b *testing.B) {
	c := NewTreeCache(1<<16, 0)
	c.SetMaxPerPublisher(1 << 16)
	var next atomic.Uint64
	newTree := func() *Tree {
		n := next.Add(1)
		t := &Tree{M: carrier.MaxTreeOutputs, Height: 1000}
		t.Txid = chainhash.DoubleHashH(fmt.Appendf(nil, "tree %d", n))
		t.Publisher[0] = 2
		t.Publisher[1] = byte(n)
		t.Publisher[2] = byte(n >> 8)
		if _, st, _ := c.Insert(t); st != Present {
			b.Fatal("insert refused")
		}
		return t
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		t := newTree()
		vout := uint32(0)
		for pb.Next() {
			if int(vout) == t.M {
				t, vout = newTree(), 0
			}
			if _, st := c.Get(t.Txid); st != Present {
				b.Error("tree lost")
				return
			}
			if c.Spent(t.Txid, vout) {
				b.Error("spent")
				return
			}
			if _, fresh := c.MarkSpent(t.Txid, vout); !fresh {
				b.Error("not fresh")
				return
			}
			vout++
		}
	})
}

// BenchmarkInputSignature is the signature step alone on a decoded carrier
// with its source output attached: the direct path (FORKID sighash over the
// carrier, whose one output holds the batch record, then one ECDSA verify)
// or the interpreter path, per backend and shape.
func BenchmarkInputSignature(b *testing.B) {
	for _, be := range backends.Available() {
		for _, sh := range []shape{shapes[0], shapes[3]} {
			p := getPool(b, sh)
			k := p.carrier
			lock := p.tree.Outputs[0].LockingScript
			sats := p.tree.Outputs[0].Satoshis
			b.Run(fmt.Sprintf("direct/%s/%s", be, sh.name), func(b *testing.B) {
				backends.Install(be)
				defer backends.InstallDefault()
				b.ReportAllocs()
				for b.Loop() {
					if err := verifyDirect(k, p.flow); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run(fmt.Sprintf("interpreter/%s/%s", be, sh.name), func(b *testing.B) {
				backends.Install(be)
				defer backends.InstallDefault()
				b.ReportAllocs()
				for b.Loop() {
					if err := verifyInterpreter(k, lock, sats); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// BenchmarkSighash is the FORKID sighash of input 0 alone (preimage plus
// SHA-256d, with hashOutputs over the record-carrying output).
func BenchmarkSighash(b *testing.B) {
	for _, sh := range shapes {
		b.Run(sh.name, func(b *testing.B) {
			k := getPool(b, sh).carrier
			b.ReportAllocs()
			for b.Loop() {
				if _, err := k.CalcInputSignatureHash(0, carrier.SigHash); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkDecode is the object's parse steps before the signature: the
// structural guard, go-sdk's BEEF parse (which hashes each transaction for its
// txid) and the batch record decode.
func BenchmarkDecode(b *testing.B) {
	for _, sh := range []shape{shapes[0], shapes[3], shapes[4]} {
		p := getPool(b, sh)
		_, payload, _, err := objfmt.DecodeBEEFDelivery(p.recs[0])
		if err != nil {
			b.Fatal(err)
		}
		obj, _, err := objfmt.SplitBEEFPayload(payload)
		if err != nil {
			b.Fatal(err)
		}
		b.Run("guard/"+sh.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := guardBEEF(obj); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("beef/"+sh.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, _, err := carrier.DecodeBEEF(obj, carrier.MaxObjectOpen); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("record/"+sh.name, func(b *testing.B) {
			tx, _, err := carrier.DecodeBEEF(obj, carrier.MaxObjectOpen)
			if err != nil {
				b.Fatal(err)
			}
			_, rb, ok := carrier.DecodeRecordLock(tx.Outputs[0].LockingScript)
			if !ok {
				b.Fatal("no record")
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := record.Decode(rb); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("txid/"+sh.name, func(b *testing.B) {
			k := p.carrier
			b.ReportAllocs()
			for b.Loop() {
				_ = k.TxID()
			}
		})
	}
}

// BenchmarkColdForged is what a carrier with a wrong signature costs a router
// when it spends an output of a real, mined tree the router does not hold,
// sent as Atomic BEEF. The first copy runs the tree check (BUMP, output 0's
// lock decoded and the rest compared to it, the derivation) before its
// signature fails; the tree is then pending (verified, never held), so every
// later copy skips the tree check and costs the BEEF parse and one
// signature. Before the pending cache every copy ran the whole tree check.
// The signature is a valid-form signature from another carrier of the same
// tree (right key, wrong message). Anyone can build this from a tree seen on
// chain. One Verifier receives the same object each iteration, and the
// benchmark fails unless exactly one tree check ran. M is bounded by the
// object bound (about 21,000 outputs fit 1 MiB).
//
// This is direct delivery to a router. Through the plane a byte-identical
// copy would be dropped by ContentID dedup, so an attacker must make every
// copy differ; that is free (any record byte, and the signature is invalid
// anyway). It runs under the decred and (with -tags bdk) bdk backends.
func BenchmarkColdForged(b *testing.B) {
	ctx := context.Background()
	for _, m := range []int{16, 256, 1024, 16384} {
		c := lab.NewChain(uint64(m)+7, lab.DefaultDepth)
		c.GrindBits = 1
		f := newFxOn(b, c, fmt.Sprintf("forged tree owner %d", m), m)
		good := f.carrier(b, 0, f.record(b, 1, nil))
		other := f.carrier(b, 1, f.record(b, 2, nil))
		bad := good.ShallowClone()
		bad.Inputs[0].UnlockingScript = other.Inputs[0].UnlockingScript
		bad.Inputs[0].SourceTransaction = f.tree
		obj, err := carrier.AtomicBEEF(bad)
		if err != nil {
			b.Fatal(err)
		}
		rec := delivery(b, obj)
		for _, be := range coldBackends() {
			b.Run(fmt.Sprintf("M%d/%s", m, be), func(b *testing.B) {
				backends.Install(be)
				defer backends.InstallDefault()
				// One router: the same object, sent again and again.
				v, err := New(Options{Tracker: c.Store})
				if err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for n := 0; n < b.N; n++ {
					_, err := v.VerifyDelivery(ctx, rec)
					var r *Refusal
					if !errors.As(err, &r) || r.Reason != ReasonSignature {
						b.Fatalf("want a signature refusal, got %v", err)
					}
				}
				b.StopTimer()
				// The first copy checks the tree and leaves it pending; every
				// later copy finds it there and fails at its signature.
				if got := v.Counters().TreeChecks.Load(); got != 1 {
					b.Fatalf("tree checks %d for %d objects, want 1", got, b.N)
				}
				b.ReportMetric(float64(len(obj)), "obj-B")
			})
		}
	}
}
