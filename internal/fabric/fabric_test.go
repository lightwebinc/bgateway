package fabric

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"

	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	bcarrier "github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bgateway/internal/carrier"

	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/stamp"
)

const orig = "bgateway"

// memSeen is a record of stamps used, in memory.
type memSeen struct{ m map[postage.Outpoint][32]byte }

func (s *memSeen) Lookup(o postage.Outpoint) ([32]byte, bool) { c, ok := s.m[o]; return c, ok }
func (s *memSeen) Add(o postage.Outpoint, c [32]byte, _ uint32) error {
	s.m[o] = c
	return nil
}
func (s *memSeen) Sync() error   { return nil }
func (s *memSeen) Floor() uint32 { return 0 }

// pub is a publisher with hand-built sheets on a tracker both sides share.
type pub struct {
	w      wallet.Interface
	id     [33]byte
	tr     *goldentest.Tracker
	seed   byte
	sheets int
	seq    uint64
}

func newPub(tb testing.TB, tr *goldentest.Tracker, seed byte) *pub {
	tb.Helper()
	k, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{seed}, 32))
	w, err := wallet.NewCompletedProtoWallet(k)
	if err != nil {
		tb.Fatal(err)
	}
	p := &pub{w: w, tr: tr, seed: seed}
	copy(p.id[:], k.PubKey().Compressed())
	return p
}

// sheet "mines" a sheet of n stamps and returns its first stamp.
func (p *pub) sheet(tb testing.TB, n int) Stamp {
	tb.Helper()
	p.sheets++
	key := [16]byte{p.seed, byte(p.sheets), byte(p.sheets >> 8)}
	lock, err := bcarrier.FundingLock(context.Background(), p.w, orig, stamp.Params(key))
	if err != nil {
		tb.Fatal(err)
	}
	nowhere := chainhash.Hash(sha256.Sum256(key[:]))
	tx := transaction.NewTransaction()
	tx.AddInput(&transaction.TransactionInput{SourceTXID: &nowhere, UnlockingScript: &script.Script{},
		SequenceNumber: transaction.MaxTxInSequenceNum})
	for range n {
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: lock})
	}
	height := uint32(900 + len(p.tr.Roots))
	goldentest.Proven(tx, height)
	p.tr.Roots[height] = tx.TxID().String()
	return Stamp{Sheet: tx, Key: key}
}

func (p *pub) mint(tb testing.TB, st Stamp, network [32]byte, pkts [][]byte, withSheet bool) []byte {
	tb.Helper()
	p.seq++
	obj, id, err := Mint(context.Background(), p.w, orig, p.id, st, network, p.seq, 1_800_000_000_000_000, pkts, withSheet)
	if err != nil {
		tb.Fatal(err)
	}
	// The txid Mint returns is the carrier's: the object's subject.
	if _, got, _, err := carrier.DecodeBEEFWithID(obj, 1<<20); err != nil || got == nil || *got != id {
		tb.Fatalf("Mint returned txid %s, the object's subject is %v (%v)", id, got, err)
	}
	return obj
}

func newChecker(tb testing.TB, tr *goldentest.Tracker, tune func(*Config)) *Checker {
	tb.Helper()
	cfg := Config{Verifier: &postage.Verifier{Headers: tr, MaxBytes: stamp.MaxProof,
		Policy: postage.Policy{MinValue: 1, MinConf: 1, Seen: &memSeen{m: map[postage.Outpoint][32]byte{}}}}}
	if tune != nil {
		tune(&cfg)
	}
	c, err := New(cfg)
	if err != nil {
		tb.Fatal(err)
	}
	return c
}

func packets(n, size int) [][]byte {
	out := make([][]byte, n)
	for i := range out {
		out[i] = bytes.Repeat([]byte{0x60}, size)
	}
	return out
}

var net1 = sha256.Sum256([]byte("tm_lab_fabric"))

// TestCheck: a sheet comes with the first object and is held; later objects
// name it by txid; a router that never saw it answers Miss, judges nothing,
// and takes the same object once the sheet is shown.
func TestCheck(t *testing.T) {
	ctx := context.Background()
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p := newPub(t, tr, 0x61)
	st := p.sheet(t, 8)
	c := newChecker(t, tr, nil)
	pk := packets(3, 200)

	first := p.mint(t, st, net1, pk, true)
	b, r := c.Check(ctx, first, net1)
	if r != nil {
		t.Fatal(r)
	}
	if b.Publisher != p.id || b.Network != net1 || b.Seq != 1 || b.Vout != 0 || len(b.Packets) != 3 || !bytes.Equal(b.Packets[2], pk[2]) {
		t.Fatalf("the batch: %+v", b)
	}
	if !c.Holds(*st.Sheet.TxID()) || c.Counters.Sheets.Load() != 1 {
		t.Fatal("the sheet that came with the object is not held")
	}
	st.Vout = 1
	second := p.mint(t, st, net1, pk, false)
	if len(second) >= len(first) {
		t.Fatalf("an object without its sheet is %d bytes, with it %d", len(second), len(first))
	}
	if _, r := c.Check(ctx, second, net1); r != nil {
		t.Fatal(r)
	}

	// Another router, which holds nothing.
	c2 := newChecker(t, tr, nil)
	_, r = c2.Check(ctx, second, net1)
	if r == nil || r.Reason != Miss || r.Sheet != *st.Sheet.TxID() || r.Publisher != p.id || !r.Claimed {
		t.Fatalf("an object whose sheet is not held: %v", r)
	}
	proof, err := st.Sheet.AtomicBEEF(false)
	if err != nil {
		t.Fatal(err)
	}
	if id, r := c2.AddSheet(ctx, proof); r != nil || id != *st.Sheet.TxID() {
		t.Fatalf("AddSheet: %v", r)
	}
	if _, r := c2.Check(ctx, second, net1); r != nil {
		t.Fatalf("after the sheet was shown: %v", r)
	}
	if c2.Counters.Refused[Miss].Load() != 1 || c2.Counters.Accepted.Load() != 1 || c2.Counters.Packets.Load() != 3 {
		t.Fatal("the counters")
	}
}

// sealed is an object whose record says it is sealed.
func sealed(t *testing.T, p *pub, st Stamp) []byte {
	t.Helper()
	ref := make([]byte, record.KeyRefSuite1)
	copy(ref, p.id[:]) // any key stands for the one-time key
	rec := &record.Batch{Publisher: p.id, Network: net1, Seq: 99, SheetKey: st.Key, Type: record.TypeIPPackets,
		Suite: record.SuiteOneTime, KeyRef: ref, Body: make([]byte, 64), Created: 1}
	payload, err := rec.Encode()
	if err != nil {
		t.Fatal(err)
	}
	car, err := bcarrier.Mint(context.Background(), p.w, orig, stamp.Params(st.Key), payload, st.Sheet, st.Vout)
	if err != nil {
		t.Fatal(err)
	}
	car.Inputs[0].SourceTransaction = st.Sheet
	obj, err := car.AtomicBEEF(false)
	if err != nil {
		t.Fatal(err)
	}
	return obj
}

// TestRefusals: each refusal has its own reason.
func TestRefusals(t *testing.T) {
	ctx := context.Background()
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p, q := newPub(t, tr, 0x61), newPub(t, tr, 0x62)
	st := p.sheet(t, 8)
	at := func(v uint32) Stamp { s := st; s.Vout = v; return s }
	c := newChecker(t, tr, func(cfg *Config) {
		cfg.Admit = func(pub [33]byte, _ [32]byte) bool { return pub == p.id }
	})
	pk := packets(2, 100)
	want := func(what string, obj []byte, network [32]byte, reason Reason) {
		t.Helper()
		before := c.Counters.Refused[reason].Load()
		b, r := c.Check(ctx, obj, network)
		if b != nil || r == nil || r.Reason != reason || c.Counters.Refused[reason].Load() != before+1 {
			t.Fatalf("%s: %v, want %s", what, r, reason)
		}
	}
	good := p.mint(t, at(0), net1, pk, true)
	if _, r := c.Check(ctx, good, net1); r != nil {
		t.Fatal(r)
	}
	want("the same object again", good, net1, Duplicate)
	want("another carrier on the stamp", p.mint(t, at(0), net1, packets(1, 50), false), net1, DoubleUse)
	other := sha256.Sum256([]byte("tm_other"))
	// A copy shown under another topic is refused and leaves the stamp
	// unused: the real delivery after it is taken.
	crossed := p.mint(t, at(1), net1, pk, false)
	want("a record for another network", crossed, other, WrongNet)
	if _, r := c.Check(ctx, crossed, net1); r != nil {
		t.Fatalf("the real delivery after a copy under another topic: %v", r)
	}
	want("a payload type that is not packets", typed(t, p, at(3), record.TypeOffer), net1, Type)
	want("a sealed batch", sealed(t, p, at(2)), net1, Sealed)
	want("a publisher not admitted", q.mint(t, q.sheet(t, 2), net1, pk, true), net1, NotAllowed)
	want("not a BEEF object", []byte("hello"), net1, Malformed)
	want("too large", make([]byte, stamp.MaxProof+1), net1, Oversize)
	// A sheet the headers do not hold.
	tr2 := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	lone := newPub(t, tr2, 0x61)
	want("a sheet under no header held", lone.mint(t, lone.sheet(t, 2), net1, pk, true), net1, BadSheet)
	if c.Counters.Accepted.Load() != 2 {
		t.Fatalf("%d accepted", c.Counters.Accepted.Load())
	}
	if len(Reasons()) != int(nReasons)-1 || Reason(200).String() != "unknown" {
		t.Fatal("the reasons list")
	}
}

// TestSheetsBounded: the oldest sheet goes when there is no room, and the
// record of stamps used still refuses its stamps a second time.
func TestSheetsBounded(t *testing.T) {
	ctx := context.Background()
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p := newPub(t, tr, 0x61)
	c := newChecker(t, tr, func(cfg *Config) { cfg.MaxSheets = 1 })
	a, b := p.sheet(t, 2), p.sheet(t, 2)
	objA := p.mint(t, a, net1, packets(1, 60), true)
	if _, r := c.Check(ctx, objA, net1); r != nil {
		t.Fatal(r)
	}
	if _, r := c.Check(ctx, p.mint(t, b, net1, packets(1, 60), true), net1); r != nil {
		t.Fatal(r)
	}
	if c.Holds(*a.Sheet.TxID()) || !c.Holds(*b.Sheet.TxID()) || c.Counters.Evicted.Load() != 1 {
		t.Fatal("the older sheet was not the one dropped")
	}
	// The first object again brings its sheet back, and is still a duplicate.
	if _, r := c.Check(ctx, objA, net1); r == nil || r.Reason != Duplicate {
		t.Fatalf("a used stamp of a dropped sheet: %v", r)
	}
}

// TestOnce: one object checked from many goroutines is delivered once.
func TestOnce(t *testing.T) {
	ctx := context.Background()
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p := newPub(t, tr, 0x61)
	c := newChecker(t, tr, nil)
	obj := p.mint(t, p.sheet(t, 2), net1, packets(4, 300), true)
	var ok, dup atomic.Int32
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, r := c.Check(ctx, obj, net1)
			switch {
			case r == nil:
				ok.Add(1)
			case r.Reason == Duplicate:
				dup.Add(1)
			}
		}()
	}
	wg.Wait()
	if ok.Load() != 1 || dup.Load() != 15 {
		t.Fatalf("%d delivered, %d duplicates", ok.Load(), dup.Load())
	}
}

func TestConfig(t *testing.T) {
	tr := &goldentest.Tracker{Roots: map[uint32]string{}}
	for name, cfg := range map[string]Config{
		"no verifier": {},
		"no headers":  {Verifier: &postage.Verifier{}},
		"no record":   {Verifier: &postage.Verifier{Headers: tr}},
		"a door":      {Verifier: &postage.Verifier{Headers: tr, Policy: postage.Policy{Seen: &memSeen{}, To: postage.WalletBinder(nil, orig)}}},
	} {
		if _, err := New(cfg); !errors.Is(err, ErrConfig) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// BenchmarkCheck is a router's cost for one batch on a sheet it holds.
func BenchmarkCheck(b *testing.B) {
	for _, shape := range []struct {
		name    string
		n, size int
	}{{"1x1280", 1, 1280}, {"8x1280", 8, 1280}, {"64x1280", 64, 1280}, {"64x64", 64, 64}} {
		b.Run(shape.name, func(b *testing.B) {
			ctx := context.Background()
			tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
			p := newPub(b, tr, 0x61)
			c := newChecker(b, tr, nil)
			pk := packets(shape.n, shape.size)
			objs := make([][]byte, b.N)
			var st Stamp
			for i := range objs {
				if i%1000 == 0 {
					st = p.sheet(b, 1000)
					proof, err := st.Sheet.AtomicBEEF(false)
					if err != nil {
						b.Fatal(err)
					}
					if _, r := c.AddSheet(ctx, proof); r != nil {
						b.Fatal(r)
					}
				}
				st.Vout = uint32(i % 1000) //nolint:gosec // below 1000
				objs[i] = p.mint(b, st, net1, pk, false)
			}
			b.SetBytes(int64(shape.n * shape.size))
			b.ReportAllocs()
			b.ResetTimer()
			for i := range objs {
				if _, r := c.Check(ctx, objs[i], net1); r != nil {
					b.Fatal(r)
				}
			}
			b.ReportMetric(float64(shape.n)*float64(b.N)/b.Elapsed().Seconds(), "pkts/s")
		})
	}
}

// typed is an object whose record carries another payload type.
func typed(t *testing.T, p *pub, st Stamp, typ uint8) []byte {
	t.Helper()
	body := record.Offer{OneTime: p.id, Receiver: p.id, NotAfter: 1_900_000_000}.Bytes()
	rec := &record.Batch{Publisher: p.id, Network: net1, Seq: 98, SheetKey: st.Key, Type: typ, Suite: record.SuiteNone, Body: body, Created: 1}
	payload, err := rec.Encode()
	if err != nil {
		t.Fatal(err)
	}
	car, err := bcarrier.Mint(context.Background(), p.w, orig, stamp.Params(st.Key), payload, st.Sheet, st.Vout)
	if err != nil {
		t.Fatal(err)
	}
	car.Inputs[0].SourceTransaction = st.Sheet
	obj, err := car.AtomicBEEF(false)
	if err != nil {
		t.Fatal(err)
	}
	return obj
}

// counting counts the questions put to the header source.
type counting struct {
	*goldentest.Tracker
	n atomic.Int32
}

func (c *counting) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	c.n.Add(1)
	return c.Tracker.IsValidRootForHeight(ctx, root, height)
}

// TestBadSheetRemembered: a sheet the headers do not confirm is asked about
// once, not for every object that brings it; after a moment it is asked
// about again, and taken once the header is there.
func TestBadSheetRemembered(t *testing.T) {
	ctx := context.Background()
	theirs := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p := newPub(t, theirs, 0x61)
	st := p.sheet(t, 4)
	ours := &counting{Tracker: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}}
	now := time.Unix(1_800_000_000, 0)
	c, err := New(Config{Now: func() time.Time { return now }, Verifier: &postage.Verifier{Headers: ours, MaxBytes: stamp.MaxProof,
		Policy: postage.Policy{MinValue: 1, MinConf: 1, Seen: &memSeen{m: map[postage.Outpoint][32]byte{}}}}})
	if err != nil {
		t.Fatal(err)
	}
	obj := p.mint(t, st, net1, packets(1, 60), true)
	for range 5 {
		_, r := c.Check(ctx, obj, net1)
		if r == nil || r.Reason != BadSheet || r.Sheet != *st.Sheet.TxID() {
			t.Fatalf("a sheet under no header held: %v", r)
		}
	}
	if n := ours.n.Load(); n != 1 {
		t.Fatalf("the header source was asked %d times for one bad sheet", n)
	}
	// The header arrives; the refusal is not kept past its moment.
	for h, root := range theirs.Roots {
		ours.Roots[h] = root
	}
	now = now.Add(badLag + time.Second)
	if _, r := c.Check(ctx, obj, net1); r != nil {
		t.Fatalf("once the header is held: %v", r)
	}
}

// failing is a record of stamps used that cannot be written.
type failing struct{ memSeen }

func (f *failing) Add(postage.Outpoint, [32]byte, uint32) error { return errors.New("disk full") }

// TestUnavailable: no verdict is not a refusal. The stamp was not recorded,
// so the same object is taken once the record can be written.
func TestUnavailable(t *testing.T) {
	ctx := context.Background()
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p := newPub(t, tr, 0x61)
	f := &failing{memSeen{m: map[postage.Outpoint][32]byte{}}}
	c := newChecker(t, tr, func(cfg *Config) { cfg.Verifier.Policy.Seen = f })
	obj := p.mint(t, p.sheet(t, 2), net1, packets(1, 60), true)
	if _, r := c.Check(ctx, obj, net1); r == nil || r.Reason != Unavailable {
		t.Fatalf("a record that cannot be written: %v", r)
	}
	c2 := newChecker(t, tr, nil)
	if _, r := c2.Check(ctx, obj, net1); r != nil {
		t.Fatal(r)
	}
}

// TestMintNeedsPath: an object cannot carry a sheet that has no Merkle path.
func TestMintNeedsPath(t *testing.T) {
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p := newPub(t, tr, 0x61)
	st := p.sheet(t, 2)
	st.Sheet.MerklePath = nil
	if _, _, err := Mint(context.Background(), p.w, orig, p.id, st, net1, 1, 1, packets(1, 60), true); err == nil {
		t.Fatal("minted with a sheet that has no path")
	}
}
