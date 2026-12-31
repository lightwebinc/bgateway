package link

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/bcommon/postage"

	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/seal"
	"github.com/lightwebinc/bgateway/internal/stamp"
)

const orig = "bgateway.test"

type memSeen struct {
	mu sync.Mutex
	m  map[postage.Outpoint][32]byte
}

func (s *memSeen) Lookup(o postage.Outpoint) ([32]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.m[o]
	return c, ok
}
func (s *memSeen) Add(o postage.Outpoint, c [32]byte, _ uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.m[o]; !ok {
		s.m[o] = c
	}
	return nil
}
func (s *memSeen) Sync() error   { return nil }
func (s *memSeen) Floor() uint32 { return 0 }

// chain is the header source both ends share, and where test sheets are
// "mined".
type chain struct {
	mu     sync.Mutex
	tr     *goldentest.Tracker
	height uint32
}

func newChain() *chain {
	return &chain{tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 900}
}

// stamps is a gateway's postage: one hand-built sheet of n stamps.
type stamps struct {
	mu    sync.Mutex
	sheet *transaction.Transaction
	key   [16]byte
	next  uint32
	n     uint32
	again bool // hand the last stamp out a second time
}

func (s *stamps) Next(context.Context) (Stamp, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.again {
		s.again = false
		return Stamp{Sheet: s.sheet, Key: s.key, Vout: s.next - 1}, nil
	}
	if s.next >= s.n {
		return Stamp{}, fmt.Errorf("%w: out of stamps", ErrStamps)
	}
	s.next++
	return Stamp{Sheet: s.sheet, Key: s.key, Vout: s.next - 1}, nil
}

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) Add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

type end struct {
	g     *Gateway
	id    [33]byte
	w     wallet.Interface
	st    *stamps
	mu    sync.Mutex
	got   [][][]byte
	seen  *memSeen
	chain *chain
	// tune, when set, changes the configuration start builds.
	tune func(*Config)
}

func (e *end) delivered() int { e.mu.Lock(); defer e.mu.Unlock(); return len(e.got) }

func newEnd(t *testing.T, c *chain, seed byte, n int) *end {
	t.Helper()
	k, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{seed}, 32))
	w, err := wallet.NewCompletedProtoWallet(k)
	if err != nil {
		t.Fatal(err)
	}
	e := &end{w: w, chain: c, seen: &memSeen{m: map[postage.Outpoint][32]byte{}}}
	copy(e.id[:], k.PubKey().Compressed())
	var key [16]byte
	key[0] = seed
	lock, err := carrier.FundingLock(context.Background(), w, orig, stamp.Params(key))
	if err != nil {
		t.Fatal(err)
	}
	nowhere := chainhash.Hash(bytes.Repeat([]byte{seed}, 32))
	tx := transaction.NewTransaction()
	tx.AddInput(&transaction.TransactionInput{SourceTXID: &nowhere, UnlockingScript: &script.Script{},
		SequenceNumber: transaction.MaxTxInSequenceNum})
	for range n {
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: 5, LockingScript: lock})
	}
	c.mu.Lock()
	c.height++
	goldentest.Proven(tx, c.height)
	c.tr.Roots[c.height] = tx.TxID().String()
	c.mu.Unlock()
	e.st = &stamps{sheet: tx, key: key, n: uint32(n)} //nolint:gosec // a test count
	return e
}

func (e *end) start(t *testing.T, peer [33]byte, network [32]byte, ck *clock, clear bool) {
	t.Helper()
	cfg := Config{
		Wallet: e.w, Originator: orig, Identity: e.id, Peer: peer, Network: network,
		Verifier: &postage.Verifier{Headers: e.chain.tr, MaxBytes: stamp.MaxProof,
			Policy: postage.Policy{MinValue: 1, MaxAge: 144, MinConf: 1, Seen: e.seen}},
		Stamps: e.st, AllowClear: clear, Period: time.Hour, Now: ck.Now,
		Deliver: func(p [][]byte) { e.mu.Lock(); e.got = append(e.got, p); e.mu.Unlock() },
	}
	if e.tune != nil {
		e.tune(&cfg)
	}
	g, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	e.g = g
}

// connect runs both ends over a loopback TCP stream.
func connect(t *testing.T, ctx context.Context, a, b *Gateway) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	accepted := make(chan net.Conn, 1)
	go func() { c, _ := ln.Accept(); accepted <- c }()
	ca, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	cb := <-accepted
	t.Cleanup(func() { _ = ca.Close(); _ = cb.Close() })
	go func() { _ = a.Run(ctx, ca) }()
	go func() { _ = b.Run(ctx, cb) }()
}

// firstRead closes read at the first Read on the connection.
type firstRead struct {
	net.Conn
	once sync.Once
	read chan struct{}
}

func (c *firstRead) Read(p []byte) (int, error) {
	c.once.Do(func() { close(c.read) })
	return c.Conn.Read(p)
}

func wait(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for i := 0; i < 500; i++ {
		if ok() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func pair(t *testing.T, clear bool, tune ...func(*Config)) (a, b *end, ck *clock, network [32]byte, ctx context.Context) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := newChain()
	a, b = newEnd(t, c, 0x61, 12), newEnd(t, c, 0x62, 12)
	for _, f := range tune {
		a.tune, b.tune = f, f
	}
	network = sha256.Sum256([]byte("tm_lab_net"))
	ck = &clock{t: time.Unix(1_800_000_000, 0)}
	a.start(t, b.id, network, ck, clear)
	b.start(t, a.id, network, ck, clear)
	connect(t, ctx, a.g, b.g)
	wait(t, "both offers", func() bool { return a.g.Counters.Offers.Load() == 1 && b.g.Counters.Offers.Load() == 1 })
	return a, b, ck, network, ctx
}

// TestLink: packets cross both ways sealed, and only what was sent arrives.
func TestLink(t *testing.T) {
	a, b, _, _, ctx := pair(t, false)
	pk := [][]byte{bytes.Repeat([]byte{0x60}, 60), bytes.Repeat([]byte{0x45}, 1400)}
	if err := a.g.Send(ctx, pk, 100); err != nil {
		t.Fatal(err)
	}
	if err := b.g.Send(ctx, pk[:1], 0); err != nil {
		t.Fatal(err)
	}
	wait(t, "delivery both ways", func() bool { return a.delivered() == 1 && b.delivered() == 1 })
	if !bytes.Equal(b.got[0][1], pk[1]) || len(a.got[0]) != 1 {
		t.Fatal("what arrived is not what was sent")
	}
	if n := b.g.Counters.Packets.Load(); n != 2 {
		t.Fatalf("%d packets counted, want 2", n)
	}
}

// TestSeenTwice: the same carrier again is a duplicate, another carrier on
// the stamp a double use; neither is delivered, and each has its own count.
func TestSeenTwice(t *testing.T) {
	a, b, _, _, ctx := pair(t, false)
	rec := &tap{}
	a.g.wmu.Lock()
	rec.w = a.g.w
	a.g.w = rec
	a.g.wmu.Unlock()
	if err := a.g.Send(ctx, [][]byte{{0x45, 1}}, 0); err != nil {
		t.Fatal(err)
	}
	wait(t, "the first delivery", func() bool { return b.delivered() == 1 })
	a.g.wmu.Lock()
	_, err := rec.w.Write(rec.last)
	a.g.wmu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	wait(t, "the duplicate", func() bool { return b.g.Counters.Duplicates.Load() == 1 })
	a.st.mu.Lock()
	a.st.again = true
	a.st.mu.Unlock()
	if err := a.g.Send(ctx, [][]byte{{0x45, 2}}, 0); err != nil {
		t.Fatal(err)
	}
	wait(t, "the double use", func() bool { return b.g.Counters.DoubleUse.Load() == 1 })
	if b.delivered() != 1 || b.g.Counters.Duplicates.Load() != 1 {
		t.Fatalf("delivered %d, duplicates %d", b.delivered(), b.g.Counters.Duplicates.Load())
	}
}

// tap keeps the last frame written.
type tap struct {
	w    interface{ Write([]byte) (int, error) }
	last []byte
}

func (t *tap) Write(b []byte) (int, error) {
	t.last = bytes.Clone(b)
	return t.w.Write(b)
}

// TestRefusals: a clear batch where sealing is required, a publisher that is
// not the peer, and a record for another network are each dropped under
// their own count.
func TestRefusals(t *testing.T) {
	a, b, _, network, ctx := pair(t, false)
	body, _ := record.EncodePackets([][]byte{{0x45}}, 0)
	a.g.mu.Lock()
	seq := a.g.next()
	a.g.mu.Unlock()
	if err := a.g.mint(ctx, &record.Batch{Seq: seq, Type: record.TypeIPPackets, Body: body}, a.g.gen); err != nil {
		t.Fatal(err)
	}
	wait(t, "the clear batch", func() bool { return b.g.Counters.Clear.Load() == 1 })

	// A third gateway, with good postage, writing onto a's stream.
	c := newEnd(t, a.chain, 0x63, 2)
	c.start(t, b.id, network, &clock{t: time.Unix(1_800_000_000, 0)}, false)
	a.g.wmu.Lock()
	c.g.w = a.g.w
	a.g.wmu.Unlock()
	if err := c.g.Offer(ctx); err != nil {
		t.Fatal(err)
	}
	wait(t, "the stranger", func() bool { return b.g.Counters.NotAllowed.Load() == 1 })

	other := sha256.Sum256([]byte("tm_other"))
	a.g.cfg.Network = other
	a.g.mu.Lock()
	seq = a.g.next()
	a.g.mu.Unlock()
	if err := a.g.mint(ctx, &record.Batch{Seq: seq, Type: record.TypeIPPackets, Body: body}, a.g.gen); err != nil {
		t.Fatal(err)
	}
	wait(t, "the other network", func() bool { return b.g.Counters.WrongNet.Load() == 1 })
	if b.delivered() != 0 || b.g.Counters.Offers.Load() != 1 {
		t.Fatalf("delivered %d, offers taken %d", b.delivered(), b.g.Counters.Offers.Load())
	}
}

// TestClearAllowed: where the network allows clear traffic, a batch that is
// not sealed is delivered.
func TestClearAllowed(t *testing.T) {
	a, b, _, _, ctx := pair(t, true)
	body, _ := record.EncodePackets([][]byte{{0x45, 9}}, 0)
	a.g.mu.Lock()
	seq := a.g.next()
	a.g.mu.Unlock()
	if err := a.g.mint(ctx, &record.Batch{Seq: seq, Type: record.TypeIPPackets, Body: body}, a.g.gen); err != nil {
		t.Fatal(err)
	}
	wait(t, "the clear batch", func() bool { return b.delivered() == 1 })
}

// TestParkedThenAsked drives the receiver's side alone: a carrier with no
// sheet is parked and its sheet asked for; the sheet then releases it.
func TestParkedThenAsked(t *testing.T) {
	ctx := context.Background()
	c := newChain()
	a, b := newEnd(t, c, 0x66, 4), newEnd(t, c, 0x67, 4)
	network := sha256.Sum256([]byte("tm_lab_net"))
	ck := &clock{t: time.Unix(1_800_000_000, 0)}
	a.start(t, b.id, network, ck, false)
	b.start(t, a.id, network, ck, false)
	var toB bytes.Buffer
	fromB, fromA := make(chan reply, 4), make(chan reply, 4)
	a.g.w, b.g.w = &toB, &bytes.Buffer{}
	a.g.replies, b.g.replies = fromA, fromB
	if err := a.g.Offer(ctx); err != nil {
		t.Fatal(err)
	}
	k1, sheetProof, _ := ReadFrame(&toB)
	k2, offer, _ := ReadFrame(&toB)
	if k1 != KindSheet || k2 != KindCarrier {
		t.Fatalf("frames %d %d", k1, k2)
	}
	b.g.carrier(ctx, offer)
	if b.g.Counters.Parked.Load() != 1 || b.g.Counters.Offers.Load() != 0 {
		t.Fatal("a carrier without its sheet was not parked")
	}
	ask := <-fromB
	if ask.kind != KindNeedSheet || !bytes.Equal(ask.object, a.st.sheet.TxID()[:]) {
		t.Fatalf("no request for the sheet: kind %d", ask.kind)
	}
	// A second carrier at once parks and does not ask again; one a second
	// later does.
	b.g.carrier(ctx, offer)
	if len(fromB) != 0 {
		t.Fatal("the sheet was asked for twice within a second")
	}
	ck.Add(AskEvery)
	b.g.carrier(ctx, offer)
	if again := <-fromB; again.kind != KindNeedSheet {
		t.Fatal("the sheet was not asked for again")
	}
	// The sender answers the request.
	a.g.resend(ask.object)
	if r := <-fromA; r.kind != KindSheet || !bytes.Equal(r.object, sheetProof) {
		t.Fatal("the sender did not send the sheet again")
	}
	// The receiver's headers are a block behind: the sheet is refused, the
	// carriers stay, and the sheet is taken once the headers catch up.
	root := c.tr.Roots[a.st.sheet.MerklePath.BlockHeight]
	delete(c.tr.Roots, a.st.sheet.MerklePath.BlockHeight)
	b.g.sheet(ctx, sheetProof)
	if b.g.Counters.Offers.Load() != 0 || b.g.nPark != 3 {
		t.Fatalf("a refused sheet: offers %d, parked %d", b.g.Counters.Offers.Load(), b.g.nPark)
	}
	c.tr.Roots[a.st.sheet.MerklePath.BlockHeight] = root
	b.g.sheet(ctx, sheetProof)
	if b.g.Counters.Offers.Load() != 1 || b.g.Counters.Duplicates.Load() != 2 || b.g.nPark != 0 {
		t.Fatalf("the sheet did not release the parked carriers: offers %d, duplicates %d, parked %d",
			b.g.Counters.Offers.Load(), b.g.Counters.Duplicates.Load(), b.g.nPark)
	}
	// A carrier that waited too long is dropped.
	b.g.mu.Lock()
	b.g.held = map[chainhash.Hash]*postage.Sheet{}
	b.g.mu.Unlock()
	b.g.carrier(ctx, offer)
	ck.Add(ParkAge + time.Second)
	b.g.offered = ck.Now() // no offer is due
	_ = b.g.keep(ctx)
	if b.g.nPark != 0 || len(b.g.parked) != 0 {
		t.Fatal("a carrier outlived its wait")
	}
	// The park is bounded.
	for range MaxParked + 3 {
		b.g.mu.Lock()
		b.g.held = map[chainhash.Hash]*postage.Sheet{}
		b.g.mu.Unlock()
		b.g.carrier(ctx, offer)
	}
	if b.g.Counters.ParkFull.Load() != 3 {
		t.Fatalf("%d dropped at a full park, want 3", b.g.Counters.ParkFull.Load())
	}
}

// TestKeyLife: a newer offer replaces the older one and its key; what was
// sealed to the older offer still opens until that offer ends; after two
// periods with no new offer nothing is left to seal to or open with.
//
// The test moves the clock by hand and counts the offers it made: the
// housekeeping, which would make an offer of its own once a period has
// passed on the moved clock, runs only once an hour of real time.
func TestKeyLife(t *testing.T) {
	a, b, ck, _, ctx := pair(t, false, func(c *Config) { c.keepEvery = time.Hour })
	rec := &tap{}
	a.g.wmu.Lock()
	rec.w = a.g.w
	a.g.w = rec
	a.g.wmu.Unlock()

	a.g.mu.Lock()
	first := a.g.peer.e
	a.g.mu.Unlock()
	ck.Add(30 * time.Minute)
	if err := b.g.Offer(ctx); err != nil {
		t.Fatal(err)
	}
	wait(t, "the newer offer", func() bool { return a.g.Counters.Offers.Load() == 2 })
	if first.D.Sign() != 0 {
		t.Fatal("the one-time key for the replaced offer was not destroyed")
	}
	if err := a.g.Send(ctx, [][]byte{{0x45, 1}}, 0); err != nil {
		t.Fatal(err)
	}
	wait(t, "delivery under the newer offer", func() bool { return b.delivered() == 1 })
	b.g.mu.Lock()
	n := len(b.g.offers)
	b.g.mu.Unlock()
	if n != 2 {
		t.Fatalf("the receiver holds %d offers, want the two that have not ended", n)
	}

	// An hour and a half on: the first offer has ended, the second has not.
	ck.Add(91 * time.Minute)
	if err := a.g.Send(ctx, [][]byte{{0x45, 2}}, 0); err != nil {
		t.Fatal(err)
	}
	wait(t, "delivery near the end", func() bool { return b.delivered() == 2 })
	b.g.mu.Lock()
	n = len(b.g.offers)
	b.g.mu.Unlock()
	if n != 1 {
		t.Fatalf("the receiver holds %d offers after the first ended, want 1", n)
	}

	// Within a minute of the end the sender stops; past it the receiver has
	// nothing to open with.
	ck.Add(28*time.Minute + 30*time.Second)
	if err := a.g.Send(ctx, [][]byte{{0x45, 3}}, 0); !errors.Is(err, ErrNoOffer) {
		t.Fatalf("a send within a minute of the offer's end: %v", err)
	}
	ck.Add(2 * time.Minute)
	b.g.mu.Lock()
	b.g.expire(ck.Now())
	n = len(b.g.offers)
	b.g.mu.Unlock()
	if n != 0 {
		t.Fatalf("the receiver holds %d offers after all ended", n)
	}
	a.g.Close()
	if a.g.peer != nil {
		t.Fatal("close left a key")
	}
}

// TestOfferBounds: an offer that ends more than two periods ahead, or that
// has ended, is not taken.
func TestOfferBounds(t *testing.T) {
	a, b, ck, network, _ := pair(t, false)
	_, pub, _ := seal.OneTime()
	for name, end := range map[string]time.Time{
		"too far": ck.Now().Add(2*time.Hour + 2*time.Minute),
		"ended":   ck.Now().Add(-time.Second),
	} {
		before := b.g.Counters.BadOffer.Load()
		b.g.takeOffer(0, &record.Batch{Publisher: a.id, Network: network,
			Body: record.Offer{OneTime: pub, Receiver: b.id, NotAfter: uint32(end.Unix())}.Bytes()}) //nolint:gosec // a test time
		if b.g.Counters.BadOffer.Load() != before+1 {
			t.Errorf("%s: taken", name)
		}
	}
}

func TestFrames(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteFrame(&buf, 9, []byte("abc")); err != nil {
		t.Fatal(err)
	}
	if k, o, err := ReadFrame(&buf); err != nil || k != 9 || string(o) != "abc" {
		t.Fatalf("frame: %d %q %v", k, o, err)
	}
	if err := WriteFrame(&buf, 1, make([]byte, MaxFrame)); !errors.Is(err, ErrFrame) {
		t.Fatalf("an oversize frame: %v", err)
	}
	for _, h := range [][]byte{{0, 0, 0, 0}, {0xff, 0xff, 0xff, 0xff}, {0, 0, 0, 5, 1, 2}} {
		if _, _, err := ReadFrame(bytes.NewReader(h)); !errors.Is(err, ErrFrame) {
			t.Fatalf("header %x: %v", h, err)
		}
	}
}

// TestNoStream: with no stream nothing is spent, and a closed gateway does
// nothing; a verifier with no record of stamps used is refused.
func TestNoStream(t *testing.T) {
	ctx := context.Background()
	c := newChain()
	a, b := newEnd(t, c, 0x68, 4), newEnd(t, c, 0x69, 4)
	network := sha256.Sum256([]byte("tm_lab_net"))
	ck := &clock{t: time.Unix(1_800_000_000, 0)}
	a.start(t, b.id, network, ck, false)
	if err := a.g.Offer(ctx); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("an offer with no stream: %v", err)
	}
	if err := a.g.Send(ctx, [][]byte{{0x45}}, 0); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("a send with no stream: %v", err)
	}
	if a.st.next != 0 || len(a.g.offers) != 0 {
		t.Fatalf("with no stream: %d stamps spent, %d keys held", a.st.next, len(a.g.offers))
	}
	a.g.Close()
	if err := a.g.Run(ctx, &bytes.Buffer{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("a closed gateway ran: %v", err)
	}
	_, err := New(Config{Wallet: a.w, Identity: a.id, Peer: b.id, Stamps: a.st, Deliver: func([][]byte) {},
		Verifier: &postage.Verifier{Headers: c.tr}})
	if !errors.Is(err, ErrConfig) {
		t.Fatalf("a verifier with no record of stamps used: %v", err)
	}
}

// TestReconnect: a second stream starts clean. What was held of the peer's is
// dropped, both offer again, and packets cross; the seq goes on.
func TestReconnect(t *testing.T) {
	c := newChain()
	a, b := newEnd(t, c, 0x6a, 12), newEnd(t, c, 0x6b, 12)
	network := sha256.Sum256([]byte("tm_lab_net"))
	ck := &clock{t: time.Unix(1_800_000_000, 0)}
	a.start(t, b.id, network, ck, false)
	b.start(t, a.id, network, ck, false)
	var seqs []uint64
	for round := 1; round <= 2; round++ {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{}, 2)
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		accepted := make(chan net.Conn, 1)
		go func() { cn, _ := ln.Accept(); accepted <- cn }()
		ca, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		cb := <-accepted
		go func() { _ = a.g.Run(ctx, ca); done <- struct{}{} }()
		go func() { _ = b.g.Run(ctx, cb); done <- struct{}{} }()
		want := uint64(round)
		wait(t, "both offers", func() bool { return a.g.Counters.Offers.Load() == want && b.g.Counters.Offers.Load() == want })
		if err := a.g.Send(ctx, [][]byte{{0x45, byte(round)}}, 0); err != nil {
			t.Fatal(err)
		}
		wait(t, "delivery", func() bool { return b.delivered() == round })
		a.g.mu.Lock()
		seqs = append(seqs, a.g.seq)
		a.g.mu.Unlock()
		// Ending the context ends Run, which closes the stream.
		cancel()
		<-done
		<-done
		_ = ln.Close()
		a.g.mu.Lock()
		running := a.g.running
		a.g.mu.Unlock()
		if running || a.g.Send(context.Background(), [][]byte{{0x45}}, 0) != ErrNotRunning {
			t.Fatal("the link outlived its stream")
		}
	}
	if seqs[0] != 2 || seqs[1] != 4 {
		t.Fatalf("seqs %v: a new stream must not start the seq again", seqs)
	}
	if a.st.next != 4 {
		t.Fatalf("%d stamps spent, want 4 (two offers, two batches)", a.st.next)
	}
}

// TestManySenders: sends from many goroutines while offers are replaced give
// every batch delivered once, and no seq twice.
func TestManySenders(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := newChain()
	a, b := newEnd(t, c, 0x6c, 200), newEnd(t, c, 0x6d, 20)
	network := sha256.Sum256([]byte("tm_lab_net"))
	ck := &clock{t: time.Unix(1_800_000_000, 0)}
	a.start(t, b.id, network, ck, false)
	b.start(t, a.id, network, ck, false)
	connect(t, ctx, a.g, b.g)
	wait(t, "both offers", func() bool { return a.g.Counters.Offers.Load() == 1 && b.g.Counters.Offers.Load() == 1 })
	const senders, each = 8, 12
	var wg sync.WaitGroup
	for s := range senders {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range each {
				if err := a.g.Send(ctx, [][]byte{{0x45, byte(s), byte(i)}}, 0); err != nil {
					t.Error(err)
				}
				if i%4 == 0 && s == 0 {
					ck.Add(time.Minute)
					_ = b.g.Offer(ctx)
				}
			}
		}()
	}
	wg.Wait()
	wait(t, "every delivery", func() bool { return b.delivered() == senders*each })
	seen := map[[2]byte]bool{}
	b.mu.Lock()
	for _, batch := range b.got {
		k := [2]byte{batch[0][1], batch[0][2]}
		if seen[k] {
			t.Fatalf("batch %v delivered twice", k)
		}
		seen[k] = true
	}
	b.mu.Unlock()
	if n := b.g.Counters.Unopened.Load() + b.g.Counters.Duplicates.Load() + b.g.Counters.DoubleUse.Load(); n != 0 {
		t.Fatalf("%d batches unopened, duplicate or double use", n)
	}
}

// TestIdleKeys: with no traffic at all, housekeeping destroys keys when
// their offers end.
func TestIdleKeys(t *testing.T) {
	a, b, ck, _, ctx := pair(t, false)
	a.g.mu.Lock()
	e := a.g.peer.e
	a.g.mu.Unlock()
	var privs []*ec.PrivateKey
	b.g.mu.Lock()
	for _, o := range b.g.offers {
		privs = append(privs, o.priv)
	}
	b.g.mu.Unlock()
	ck.Add(2*time.Hour + time.Second)
	// Housekeeping destroys what has ended. Whether it then offers again
	// is the running link's business, checked below.
	_ = a.g.keep(ctx)
	_ = b.g.keep(ctx)
	a.g.mu.Lock()
	gone := a.g.peer == nil || a.g.peer.e != e
	a.g.mu.Unlock()
	b.g.mu.Lock()
	left := 0
	for _, o := range b.g.offers {
		if o.priv == privs[0] {
			left++
		}
	}
	b.g.mu.Unlock()
	if !gone || left != 0 || e.D.Sign() != 0 || privs[0].D.Sign() != 0 {
		t.Fatalf("keys outlived their end: peer gone %v, own offers %d", gone, left)
	}
	// The running link then offers again by itself, within its housekeeping.
	wait(t, "a new offer after the old ones ended", func() bool { return a.g.Counters.Offers.Load() == 2 })
}

// stuck is a stream whose writes never return and whose reads come from a
// queue: a peer that sends and never reads.
type stuck struct {
	in     chan []byte
	rest   []byte
	closed chan struct{}
	once   sync.Once
}

func (s *stuck) Read(p []byte) (int, error) {
	if len(s.rest) == 0 {
		select {
		case b := <-s.in:
			s.rest = b
		case <-s.closed:
			return 0, errors.New("closed")
		}
	}
	n := copy(p, s.rest)
	s.rest = s.rest[n:]
	return n, nil
}
func (s *stuck) Write([]byte) (int, error) { <-s.closed; return 0, errors.New("closed") }
func (s *stuck) Close() error              { s.once.Do(func() { close(s.closed) }); return nil }

// TestPeerStopsReading: a write blocked on a peer that never reads does not
// outlive the context: Run closes the stream and returns.
func TestPeerStopsReading(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	c := newChain()
	a, b := newEnd(t, c, 0x6e, 4), newEnd(t, c, 0x6f, 4)
	network := sha256.Sum256([]byte("tm_lab_net"))
	ck := &clock{t: time.Unix(1_800_000_000, 0)}
	a.start(t, b.id, network, ck, false)
	st := &stuck{in: make(chan []byte, 64), closed: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- a.g.Run(ctx, st) }() // its opening offer blocks in the write
	// Run is stuck in its first write. Ending the context closes the stream,
	// which is what frees it.
	wait(t, "the stamp of the opening offer", func() bool { a.st.mu.Lock(); defer a.st.mu.Unlock(); return a.st.next == 1 })
	cancel()
	select {
	case err := <-done:
		t.Logf("Run returned: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return when its context ended")
	}
}

// TestRepliesDoNotBlockReading: with the write lock held (a send blocked on
// a peer that stopped reading), what arrives is still handled: a request for
// a sheet is answered into the queue, and a carrier with no sheet is parked
// and its sheet asked for.
func TestRepliesDoNotBlockReading(t *testing.T) {
	ctx := context.Background()
	c := newChain()
	a, b := newEnd(t, c, 0x70, 4), newEnd(t, c, 0x71, 4)
	network := sha256.Sum256([]byte("tm_lab_net"))
	ck := &clock{t: time.Unix(1_800_000_000, 0)}
	a.start(t, b.id, network, ck, false)
	b.start(t, a.id, network, ck, false)
	var toB bytes.Buffer
	a.g.w, b.g.w = &toB, &bytes.Buffer{}
	a.g.replies, b.g.replies = make(chan reply, maxReplies), make(chan reply, maxReplies)
	if err := a.g.Offer(ctx); err != nil {
		t.Fatal(err)
	}
	_, _, _ = ReadFrame(&toB)
	_, offer, _ := ReadFrame(&toB)

	a.g.wmu.Lock() // a send of a's, blocked in its write
	b.g.wmu.Lock() // and one of b's
	finished := make(chan struct{})
	go func() {
		a.g.resend(a.st.sheet.TxID()[:])
		b.g.carrier(ctx, offer)
		for range maxReplies + 5 {
			a.g.resend(a.st.sheet.TxID()[:])
		}
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("handling what arrived waited for the write lock")
	}
	a.g.wmu.Unlock()
	b.g.wmu.Unlock()
	if len(a.g.replies) != maxReplies || a.g.Counters.AskDropped.Load() != 6 {
		t.Fatalf("%d replies waiting, %d dropped", len(a.g.replies), a.g.Counters.AskDropped.Load())
	}
	if r := <-b.g.replies; r.kind != KindNeedSheet {
		t.Fatal("the parked carrier's sheet was not asked for")
	}
}

// TestSheetsBounded: the sheets held stay within MaxSheets, the oldest
// dropped first.
func TestSheetsBounded(t *testing.T) {
	ctx := context.Background()
	c := newChain()
	b := newEnd(t, c, 0x72, 1)
	var peer [33]byte
	copy(peer[:], b.id[:])
	peer[32] ^= 1
	b.start(t, peer, sha256.Sum256([]byte("tm_lab_net")), &clock{t: time.Unix(1_800_000_000, 0)}, false)
	var first chainhash.Hash
	for i := range MaxSheets + 5 {
		s := newEnd(t, c, byte(0x80+i), 1).st.sheet
		if i == 0 {
			first = *s.TxID()
		}
		proof, _ := s.AtomicBEEF(false)
		b.g.sheet(ctx, proof)
	}
	if len(b.g.held) != MaxSheets || len(b.g.heldOrder) != MaxSheets || b.g.held[first] != nil {
		t.Fatalf("%d sheets held, order %d, the first still held: %v", len(b.g.held), len(b.g.heldOrder), b.g.held[first] != nil)
	}
}

// TestAnswer: the end that accepts connections spends nothing on a stream
// until the peer's offer has verified, ends a stream that brings none, and
// answers a real peer's offer with its own at once.
func TestAnswer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := newChain()
	a, b := newEnd(t, c, 0x61, 12), newEnd(t, c, 0x62, 12)
	network := sha256.Sum256([]byte("tm_lab_net"))
	ck := &clock{t: time.Unix(1_800_000_000, 0)}
	a.start(t, b.id, network, ck, false)
	b.start(t, a.id, network, ck, false)
	b.g.cfg.Answer, b.g.cfg.FirstFrame = true, 200*time.Millisecond

	// A stranger connects and says nothing.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	for range 3 {
		stranger, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		conn, err := ln.Accept()
		if err != nil {
			t.Fatal(err)
		}
		began := time.Now()
		if err := b.g.Run(ctx, conn); err == nil {
			t.Fatal("a silent stream did not end")
		}
		if d := time.Since(began); d > 3*time.Second {
			t.Fatalf("a silent stream held the link for %s", d)
		}
		_ = stranger.Close()
		_ = conn.Close()
	}
	b.st.mu.Lock()
	spent := b.st.next
	b.st.mu.Unlock()
	if spent != 0 {
		t.Fatalf("strangers cost %d stamps", spent)
	}

	// The peer: its offer first, then ours, and packets both ways; the
	// stream outlives the wait for the first offer. b starts once a's
	// offer is written (a reads only after its offer), so b's 200 ms wait
	// for a first frame measures nothing of a's signing under load.
	ln2, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln2.Close() }()
	ca, err := net.Dial("tcp", ln2.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	cb, err := ln2.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = ca.Close(), cb.Close() })
	offered := &firstRead{Conn: ca, read: make(chan struct{})}
	go func() { _ = a.g.Run(ctx, offered) }()
	select {
	case <-offered.read:
	case <-time.After(time.Minute):
		t.Fatal("a never read: its offer was not written")
	}
	go func() { _ = b.g.Run(ctx, cb) }()
	wait(t, "both offers", func() bool { return a.g.Counters.Offers.Load() == 1 && b.g.Counters.Offers.Load() == 1 })
	time.Sleep(300 * time.Millisecond)
	pk := [][]byte{bytes.Repeat([]byte{0x60}, 60)}
	if err := a.g.Send(ctx, pk, 0); err != nil {
		t.Fatal(err)
	}
	if err := b.g.Send(ctx, pk, 0); err != nil {
		t.Fatal(err)
	}
	wait(t, "delivery both ways", func() bool { return a.delivered() == 1 && b.delivered() == 1 })
}

// TestAnswerOldOffer: an offer of the peer's made earlier, which this end
// never saw, shown on a new stream by a stranger: the answering end spends
// nothing on it and ends the stream.
func TestAnswerOldOffer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := newChain()
	a, b := newEnd(t, c, 0x61, 12), newEnd(t, c, 0x62, 12)
	network := sha256.Sum256([]byte("tm_lab_net"))
	ck := &clock{t: time.Unix(1_800_000_000, 0)}
	a.start(t, b.id, network, ck, false)
	b.start(t, a.id, network, ck, false)
	b.g.cfg.Answer, b.g.cfg.FirstFrame = true, 200*time.Millisecond

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	// The peer's opening frames (its sheet and its offer), to a stream that
	// is not this end.
	actx, acancel := context.WithCancel(ctx)
	ca, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	tap, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { _ = a.g.Run(actx, ca); close(done) }()
	var captured bytes.Buffer
	for range 2 {
		kind, obj, err := ReadFrame(tap)
		if err != nil {
			t.Fatal(err)
		}
		if err := WriteFrame(&captured, kind, obj); err != nil {
			t.Fatal(err)
		}
	}
	acancel()
	<-done
	_ = tap.Close()

	ck.Add(FirstFrameSkew(b.g) + time.Second)
	stranger, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer stranger.Close()
	conn, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := stranger.Write(captured.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := b.g.Run(ctx, conn); err == nil {
		t.Fatal("the stream did not end")
	}
	b.st.mu.Lock()
	spent := b.st.next
	b.st.mu.Unlock()
	if spent != 0 || b.g.Counters.Offers.Load() != 0 || b.g.Counters.BadOffer.Load() != 1 {
		t.Fatalf("an old offer: %d stamps spent, %d offers taken, %d refused", spent, b.g.Counters.Offers.Load(), b.g.Counters.BadOffer.Load())
	}
}

// FirstFrameSkew is how old an offer an answering end still answers.
func FirstFrameSkew(g *Gateway) time.Duration { return g.cfg.FirstFrame + Skew }

// TestAnswerOutOfStamps: an answering end with no stamp for its offer ends
// the stream with ErrStamps, where it would otherwise let the peer pay for
// stream after stream.
func TestAnswerOutOfStamps(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := newChain()
	a, b := newEnd(t, c, 0x61, 12), newEnd(t, c, 0x62, 0)
	network := sha256.Sum256([]byte("tm_lab_net"))
	ck := &clock{t: time.Unix(1_800_000_000, 0)}
	a.start(t, b.id, network, ck, false)
	b.start(t, a.id, network, ck, false)
	b.g.cfg.Answer = true
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	ca, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	cb, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = a.g.Run(ctx, ca) }()
	if err := b.g.Run(ctx, cb); !errors.Is(err, ErrStamps) {
		t.Fatalf("Run: %v, want ErrStamps", err)
	}
}

// TestOfferToAnother: an offer names its receiver. One the peer made out to
// another gateway of the network, read off that stream and shown here, is
// refused and costs nothing.
func TestOfferToAnother(t *testing.T) {
	a, b, ck, network, _ := pair(t, false)
	_, pub, _ := seal.OneTime()
	other := newEnd(t, a.chain, 0x63, 1)
	end := ck.Now().Add(time.Hour)
	taken := b.g.Counters.Offers.Load()
	b.g.takeOffer(0, &record.Batch{Publisher: a.id, Network: network, Created: uint64(ck.Now().UnixMicro()), //nolint:gosec // a test time
		Body: record.Offer{OneTime: pub, Receiver: other.id, NotAfter: uint32(end.Unix())}.Bytes()}) //nolint:gosec // a test time
	if b.g.Counters.OtherOffer.Load() != 1 || b.g.Counters.Offers.Load() != taken {
		t.Fatalf("an offer made out to another gateway: %d refused, %d taken", b.g.Counters.OtherOffer.Load(), b.g.Counters.Offers.Load()-taken)
	}
	rec := &record.Batch{Publisher: a.id, Network: network, Seq: 9, Type: record.TypeOffer, Created: uint64(ck.Now().UnixMicro()), //nolint:gosec // a test time
		Body: record.Offer{OneTime: pub, Receiver: other.id, NotAfter: uint32(end.Unix())}.Bytes()} //nolint:gosec // a test time
	payload, err := rec.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if b.g.FirstOffer(payload) {
		t.Fatal("FirstOffer took an offer made out to another gateway")
	}
	rec.Body = record.Offer{OneTime: pub, Receiver: b.id, NotAfter: uint32(end.Unix())}.Bytes() //nolint:gosec // a test time
	if payload, err = rec.Encode(); err != nil || !b.g.FirstOffer(payload) {
		t.Fatalf("FirstOffer refused a good offer: %v", err)
	}
	rec.Created -= uint64((FirstFrameSkew(b.g) + time.Second).Microseconds()) //nolint:gosec // a test time
	if payload, err = rec.Encode(); err != nil || b.g.FirstOffer(payload) {
		t.Fatalf("FirstOffer took an old offer: %v", err)
	}
}

// TestProven: a link is proven at an end only once the peer has answered an
// offer made on the stream that runs; taking the peer's offer proves nothing,
// since anyone who read one can show it.
func TestProven(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := newChain()
	a, b := newEnd(t, c, 0x61, 12), newEnd(t, c, 0x62, 12)
	network := sha256.Sum256([]byte("tm_lab_net"))
	ck := &clock{t: time.Unix(1_800_000_000, 0)}
	a.tune = func(c *Config) { c.Confirm = true }
	b.tune = func(c *Config) { c.Answer = true }
	a.start(t, b.id, network, ck, false)
	b.start(t, a.id, network, ck, false)
	if a.g.Proven() || b.g.Proven() {
		t.Fatal("proven with no stream")
	}
	connect(t, ctx, a.g, b.g)
	wait(t, "both ends proven", func() bool { return a.g.Proven() && b.g.Proven() })
	// The end that opened paid for two offers, the other for one.
	wait(t, "the second offer", func() bool { a.st.mu.Lock(); defer a.st.mu.Unlock(); return a.st.next == 2 })
	b.st.mu.Lock()
	if b.st.next != 1 {
		t.Fatalf("the answering end spent %d stamps", b.st.next)
	}
	b.st.mu.Unlock()

	// Without the second offer the answering end has taken an offer and
	// holds no proof.
	c2 := newChain()
	x, y := newEnd(t, c2, 0x61, 12), newEnd(t, c2, 0x62, 12)
	y.tune = func(c *Config) { c.Answer = true }
	x.start(t, y.id, network, ck, false)
	y.start(t, x.id, network, ck, false)
	connect(t, ctx, x.g, y.g)
	wait(t, "both offers", func() bool { return x.g.Counters.Offers.Load() == 1 && y.g.Counters.Offers.Load() == 1 })
	wait(t, "the opener's proof", x.g.Proven)
	time.Sleep(100 * time.Millisecond)
	if y.g.Proven() {
		t.Fatal("an end that only took an offer calls the link proven")
	}
	// A sealed batch under its offer of this stream is proof too.
	if err := x.g.Send(ctx, [][]byte{bytes.Repeat([]byte{0x60}, 60)}, 0); err != nil {
		t.Fatal(err)
	}
	wait(t, "proof by a sealed batch", y.g.Proven)
}

// slowConn is a connection whose writes never finish.
type slowConn struct {
	net.Conn
	mu       sync.Mutex
	deadline time.Time
	closed   chan struct{}
	once     sync.Once
}

func (s *slowConn) SetWriteDeadline(t time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deadline = t
	return nil
}

func (s *slowConn) Write([]byte) (int, error) {
	s.mu.Lock()
	d := time.Until(s.deadline)
	s.mu.Unlock()
	select {
	case <-s.closed:
		return 0, net.ErrClosed
	case <-time.After(d):
		return 0, os.ErrDeadlineExceeded
	}
}

func (s *slowConn) Close() error {
	s.once.Do(func() { close(s.closed) })
	return s.Conn.Close()
}

// TestWriteTimeout: with Config.WriteTimeout a peer that stops reading ends
// the stream, where without it the write would wait for ever.
func TestWriteTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := newChain()
	a, b := newEnd(t, c, 0x61, 12), newEnd(t, c, 0x62, 12)
	network := sha256.Sum256([]byte("tm_lab_net"))
	ck := &clock{t: time.Unix(1_800_000_000, 0)}
	a.tune = func(c *Config) { c.WriteTimeout = 100 * time.Millisecond }
	a.start(t, b.id, network, ck, false)
	p1, p2 := net.Pipe()
	defer p2.Close()
	done := make(chan error, 1)
	go func() { done <- a.g.Run(ctx, &slowConn{Conn: p1, closed: make(chan struct{})}) }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("the stream ended without an error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a write that never finishes held the stream")
	}
}

// TestProofIsOfThisStream: an offer that answers, or a sealed batch that
// opens under, an offer this end made on an EARLIER stream proves nothing on
// a later one. Someone on the path withholds the opener's confirming offer
// and a sealed batch from one stream and shows them on the next: the
// answering end takes the offer, delivers the batch, and holds no proof.
func TestProofIsOfThisStream(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := newChain()
	a, b := newEnd(t, c, 0x61, 12), newEnd(t, c, 0x62, 12)
	network := sha256.Sum256([]byte("tm_lab_net"))
	ck := &clock{t: time.Unix(1_800_000_000, 0)}
	a.tune = func(c *Config) { c.Confirm = true }
	b.tune = func(c *Config) { c.Answer = true }
	a.start(t, b.id, network, ck, false)
	b.start(t, a.id, network, ck, false)

	a1, a2 := net.Pipe()
	b1, b2 := net.Pipe()
	ctx1, end1 := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _ = a.g.Run(ctx1, a1) }()
	go func() { defer wg.Done(); _ = b.g.Run(ctx1, b1) }()
	var mu sync.Mutex
	var sheet []byte
	var withheld [][]byte
	go func() { // a to b: the first carrier passes, every later one is kept back
		carriers := 0
		for {
			kind, obj, err := ReadFrame(a2)
			if err != nil {
				return
			}
			if kind == KindSheet {
				mu.Lock()
				sheet = obj
				mu.Unlock()
			}
			if kind == KindCarrier {
				if carriers++; carriers > 1 {
					mu.Lock()
					withheld = append(withheld, obj)
					mu.Unlock()
					continue
				}
			}
			if WriteFrame(b2, kind, obj) != nil {
				return
			}
		}
	}()
	go func() { _, _ = io.Copy(a2, b2) }() // b to a: everything
	held := func() int { mu.Lock(); defer mu.Unlock(); return len(withheld) }
	wait(t, "the confirming offer to be withheld", func() bool { return held() == 1 && a.g.Proven() })
	if err := a.g.Send(ctx, [][]byte{bytes.Repeat([]byte{0x60}, 60)}, 0); err != nil {
		t.Fatal(err)
	}
	wait(t, "the sealed batch to be withheld", func() bool { return held() == 2 })
	if b.g.Proven() {
		t.Fatal("proven without the confirming offer")
	}
	end1()
	wg.Wait()

	s1, s2 := net.Pipe()
	defer s2.Close()
	go func() { _ = b.g.Run(ctx, s1) }()
	go func() { _, _ = io.Copy(io.Discard, s2) }()
	taken := b.g.Counters.Offers.Load()
	mu.Lock()
	frames := [][2][]byte{{{KindSheet}, sheet}, {{KindCarrier}, withheld[0]}}
	batch := withheld[1]
	mu.Unlock()
	for _, f := range frames {
		if err := WriteFrame(s2, f[0][0], f[1]); err != nil {
			t.Fatal(err)
		}
	}
	wait(t, "the withheld offer to be taken", func() bool { return b.g.Counters.Offers.Load() == taken+1 })
	if b.g.Proven() {
		t.Fatal("an offer that answers an offer of an earlier stream proved this one")
	}
	if err := WriteFrame(s2, KindCarrier, batch); err != nil {
		t.Fatal(err)
	}
	wait(t, "the withheld batch to be delivered", func() bool { return b.delivered() == 1 })
	if b.g.Proven() {
		t.Fatal("a batch sealed to an offer of an earlier stream proved this one")
	}
}

// TestProvenEnds: proof is a stream's. It ends with the stream, and the next
// stream starts without it.
func TestProvenEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := newChain()
	a, b := newEnd(t, c, 0x61, 12), newEnd(t, c, 0x62, 12)
	network := sha256.Sum256([]byte("tm_lab_net"))
	ck := &clock{t: time.Unix(1_800_000_000, 0)}
	a.tune = func(c *Config) { c.Confirm = true }
	b.tune = func(c *Config) { c.Answer = true }
	a.start(t, b.id, network, ck, false)
	b.start(t, a.id, network, ck, false)
	a1, b1 := net.Pipe()
	ctx1, end1 := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _ = a.g.Run(ctx1, a1) }()
	go func() { defer wg.Done(); _ = b.g.Run(ctx1, b1) }()
	wait(t, "proof", func() bool { return a.g.Proven() && b.g.Proven() })
	end1()
	wg.Wait()
	if a.g.Proven() || b.g.Proven() {
		t.Fatal("proven after the stream ended")
	}
	// A stream nobody answers.
	a2, silent := net.Pipe()
	defer silent.Close()
	go func() { _ = a.g.Run(ctx, a2) }()
	for range 2 { // its sheet and its offer have been written: it runs
		if _, _, err := ReadFrame(silent); err != nil {
			t.Fatal(err)
		}
	}
	if a.g.Proven() {
		t.Fatal("a new stream began with the last one's proof")
	}
}

// TestOpening: the first offer of a stream can be made before the stream
// is, and then leaves in one piece.
func TestOpening(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := newChain()
	a, b := newEnd(t, c, 0x61, 12), newEnd(t, c, 0x62, 12)
	network := sha256.Sum256([]byte("tm_lab_net"))
	ck := &clock{t: time.Unix(1_800_000_000, 0)}
	a.tune = func(c *Config) { c.Confirm = true }
	b.tune = func(c *Config) { c.Answer = true }
	a.start(t, b.id, network, ck, false)
	b.start(t, a.id, network, ck, false)
	spent := func() uint32 { a.st.mu.Lock(); defer a.st.mu.Unlock(); return a.st.next }
	if _, err := b.g.Prepare(ctx); err == nil {
		t.Fatal("the end that answers prepared an opening")
	}
	gone, err := a.g.Prepare(ctx)
	if err != nil || spent() != 1 {
		t.Fatalf("prepare: %v, %d stamps", err, spent())
	}
	a.g.Discard(gone)
	a.g.mu.Lock()
	left := len(a.g.offers)
	a.g.mu.Unlock()
	if left != 0 {
		t.Fatal("a discarded opening left its key")
	}
	a1, a2 := net.Pipe()
	if err := a.g.RunOpening(ctx, a1, gone); !errors.Is(err, ErrNoOffer) {
		t.Fatalf("a stream on a discarded opening: %v", err)
	}
	_ = a1.Close()
	_ = a2.Close()

	op, err := a.g.Prepare(ctx)
	if err != nil {
		t.Fatal(err)
	}
	x, y := net.Pipe()
	first := make(chan int, 1)
	go func() { // the opening is one write: both frames come with the first read
		buf := make([]byte, 1<<20)
		n, _ := y.Read(buf)
		first <- n
		p1, p2 := net.Pipe()
		go func() { _ = b.g.Run(ctx, p1) }()
		go func() { _, _ = p2.Write(buf[:n]); _, _ = io.Copy(p2, y) }()
		_, _ = io.Copy(y, p2)
	}()
	go func() { _ = a.g.RunOpening(ctx, x, op) }()
	if n := <-first; n != len(op.frames) {
		t.Fatalf("the opening came as %d bytes of %d", n, len(op.frames))
	}
	wait(t, "proof at both ends", func() bool { return a.g.Proven() && b.g.Proven() })
	if spent() != 3 { // the discarded one, this one, and the offer that confirms
		t.Fatalf("%d stamps spent", spent())
	}
	// An opening a stream has taken is the stream's: discarding it does
	// nothing.
	a.g.Discard(op)
	a.g.mu.Lock()
	kept := a.g.offers[op.ref] != nil
	a.g.mu.Unlock()
	if !kept {
		t.Fatal("a discard took the key of an offer a stream runs on")
	}
}

// TestHandover: a handover crosses the link sealed, once a stream; the
// receiver's verdict is counted under its own cause; one that is not under
// suite 1, or that nobody takes, is skipped; one that does not parse is bad.
func TestHandover(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := newChain()
	a, b := newEnd(t, c, 0x61, 24), newEnd(t, c, 0x62, 24)
	network := sha256.Sum256([]byte("tm_lab_net"))
	ck := &clock{t: time.Unix(1_800_000_000, 0)}
	var mu sync.Mutex
	var got []record.Handover
	verdict := HandoverTaken
	used := func(e *end) uint32 { e.st.mu.Lock(); defer e.st.mu.Unlock(); return e.st.next }
	b.tune = func(cfg *Config) {
		cfg.Answer = true
		cfg.Handover = func(h *record.Handover) Verdict {
			mu.Lock()
			defer mu.Unlock()
			got = append(got, *h)
			return verdict
		}
	}
	a.tune = func(cfg *Config) { cfg.Confirm = true }
	a.start(t, b.id, network, ck, false)
	b.start(t, a.id, network, ck, false)
	h := &record.Handover{Period: 1, NotAfter: 1_800_003_600}
	h.Hand[0], h.Run[0] = 7, 9
	// No stream: nothing is sent and no stamp spent.
	if sent, err := a.g.Hand(ctx, h); sent || err != nil || used(a) != 0 {
		t.Fatalf("a handover with no stream: %v %v", sent, err)
	}
	connect(t, ctx, a.g, b.g)
	wait(t, "the link proven", func() bool { return a.g.Proven() && b.g.Proven() })
	spent := used(a)
	rec := &tap{}
	a.g.wmu.Lock()
	rec.w = a.g.w
	a.g.w = rec
	a.g.wmu.Unlock()
	if sent, err := a.g.Hand(ctx, h); !sent || err != nil {
		t.Fatalf("hand: %v %v", sent, err)
	}
	wait(t, "the handover", func() bool { return b.g.Counters.Handovers.Load() == 1 })
	// The handover's carrier shown again is a duplicate: the taker is not
	// asked twice.
	a.g.wmu.Lock()
	_, err := rec.w.Write(rec.last)
	a.g.w = rec.w
	a.g.wmu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	wait(t, "the replayed handover", func() bool { return b.g.Counters.Duplicates.Load() == 1 })
	mu.Lock()
	if len(got) != 1 || got[0] != *h || b.g.Counters.Handovers.Load() != 1 {
		t.Fatalf("what arrived is not what was handed, once: %+v", got)
	}
	mu.Unlock()
	// The same period again on this stream: not sent, no stamp.
	if sent, err := a.g.Hand(ctx, h); sent || err != nil || used(a) != spent+1 {
		t.Fatalf("the same period handed twice on a stream: %v %v", sent, err)
	}
	// A stream that is not proven is handed nothing: the proof is read
	// under the lock that seals for the stream, and no stamp is spent.
	late := *h
	late.Period = 50
	a.g.mu.Lock()
	a.g.proven = false
	a.g.mu.Unlock()
	if sent, err := a.g.Hand(ctx, &late); sent || err != nil || used(a) != spent+1 {
		t.Fatalf("a handover on a stream that is not proven: %v %v", sent, err)
	}
	a.g.mu.Lock()
	a.g.proven = true
	a.g.mu.Unlock()
	// A handover that could not be written, its stamp spent, is not tried
	// again at once: an interval later it is.
	a.g.wmu.Lock()
	good := a.g.w
	a.g.w = failing{}
	a.g.wmu.Unlock()
	if sent, err := a.g.Hand(ctx, &late); sent || err == nil || used(a) != spent+2 {
		t.Fatalf("a handover that cannot be written: %v %v", sent, err)
	}
	a.g.wmu.Lock()
	a.g.w = good
	a.g.wmu.Unlock()
	if sent, err := a.g.Hand(ctx, &late); sent || err != nil || used(a) != spent+2 {
		t.Fatalf("a failed handover tried again at once: %v %v", sent, err)
	}
	ck.Add(DefaultProbe - time.Second)
	if sent, _ := a.g.Hand(ctx, &late); sent {
		t.Fatal("a failed handover tried again inside the interval")
	}
	ck.Add(time.Second)
	if sent, err := a.g.Hand(ctx, &late); !sent || err != nil {
		t.Fatalf("a failed handover an interval later: %v %v", sent, err)
	}
	wait(t, "the late handover", func() bool { return b.g.Counters.Handovers.Load() == 2 })
	// Each verdict has its counter.
	cn := &b.g.Counters
	for i, v := range []Verdict{HandoverKept, HandoverLate, HandoverConflict, HandoverBad} {
		mu.Lock()
		verdict = v
		mu.Unlock()
		n := *h
		n.Period = uint32(i + 2) //nolint:gosec // a test count
		if sent, err := a.g.Hand(ctx, &n); !sent || err != nil {
			t.Fatalf("hand %d: %v %v", i, sent, err)
		}
		wait(t, "the verdict's counter", func() bool {
			return []*atomic.Uint64{&cn.HandoverKept, &cn.HandoverLate, &cn.HandoverConflict, &cn.BadHandover}[i].Load() == 1
		})
	}
	// A body that is no handover, sealed like one.
	r, gen, err := a.g.seal(record.TypeHandover, make([]byte, 56))
	if err != nil {
		t.Fatal(err)
	}
	if err := a.g.mint(ctx, r, gen); err != nil {
		t.Fatal(err)
	}
	wait(t, "a bad handover", func() bool { return cn.BadHandover.Load() == 2 })
	// A handover under a suite the link does not know is skipped.
	skipped := cn.Skipped.Load()
	a.g.mu.Lock()
	seq, gen := a.g.next(), a.g.gen
	a.g.mu.Unlock()
	ref := make([]byte, record.KeyRefSuite2)
	ref[19] = 1
	if err := a.g.mint(ctx, &record.Batch{Seq: seq, Type: record.TypeHandover, Suite: record.SuiteTopic, KeyRef: ref, Body: make([]byte, 73)}, gen); err != nil {
		t.Fatal(err)
	}
	wait(t, "a skipped handover", func() bool { return cn.Skipped.Load() == skipped+1 })
	// An end that takes no handover skips them: a hands, b hands back.
	if sent, err := b.g.Hand(ctx, h); !sent || err != nil {
		t.Fatalf("hand back: %v %v", sent, err)
	}
	wait(t, "a handover nobody takes", func() bool { return a.g.Counters.Skipped.Load() == 1 })
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 6 {
		t.Fatalf("%d handovers reached the taker, want 6", len(got))
	}
}

// TestHop: a hop carrier's body crosses sealed and is handed, whole, to the
// end that runs a hop link; an end that runs none skips it, and neither
// delivers it as packets.
func TestHop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := newChain()
	a, b := newEnd(t, c, 0x61, 12), newEnd(t, c, 0x62, 12)
	network := sha256.Sum256([]byte("tm_lab_transit"))
	ck := &clock{t: time.Unix(1_800_000_000, 0)}
	var mu sync.Mutex
	var got [][]byte
	b.tune = func(cfg *Config) {
		cfg.Hop = func(body []byte) { mu.Lock(); got = append(got, bytes.Clone(body)); mu.Unlock() }
	}
	a.start(t, b.id, network, ck, false)
	b.start(t, a.id, network, ck, false)
	connect(t, ctx, a.g, b.g)
	wait(t, "both offers", func() bool { return a.g.Counters.Offers.Load() == 1 && b.g.Counters.Offers.Load() == 1 })
	body := bytes.Repeat([]byte{0x5a}, 300)
	if err := a.g.SendHop(ctx, body); err != nil {
		t.Fatal(err)
	}
	if err := b.g.SendHop(ctx, body); err != nil {
		t.Fatal(err)
	}
	wait(t, "the hop carrier", func() bool { mu.Lock(); defer mu.Unlock(); return len(got) == 1 })
	wait(t, "the skipped one", func() bool { return a.g.Counters.Skipped.Load() == 1 })
	// A hop carrier under a suite other than the link's is skipped, not
	// opened.
	skipped, unopened := b.g.Counters.Skipped.Load(), b.g.Counters.Unopened.Load()
	a.g.mu.Lock()
	seq, gen := a.g.next(), a.g.gen
	a.g.mu.Unlock()
	ref := make([]byte, record.KeyRefSuite2)
	ref[19] = 1
	if err := a.g.mint(ctx, &record.Batch{Seq: seq, Type: record.TypeHop, Suite: record.SuiteTopic, KeyRef: ref, Body: make([]byte, 160)}, gen); err != nil {
		t.Fatal(err)
	}
	wait(t, "the skipped hop carrier", func() bool { return b.g.Counters.Skipped.Load() == skipped+1 })
	if b.g.Counters.Unopened.Load() != unopened {
		t.Fatal("a hop carrier under the topic's suite was opened")
	}
	mu.Lock()
	defer mu.Unlock()
	if !bytes.Equal(got[0], body) || b.g.Counters.Hops.Load() != 1 || a.g.Counters.Hops.Load() != 0 || a.delivered()+b.delivered() != 0 {
		t.Fatalf("hops %d and %d, delivered %d", b.g.Counters.Hops.Load(), a.g.Counters.Hops.Load(), a.delivered()+b.delivered())
	}
}
