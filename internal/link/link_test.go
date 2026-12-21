package link

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"net"
	"sync"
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
		return Stamp{}, errors.New("out of stamps")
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
	g, err := New(Config{
		Wallet: e.w, Originator: orig, Identity: e.id, Peer: peer, Network: network,
		Verifier: &postage.Verifier{Headers: e.chain.tr, MaxBytes: stamp.MaxProof,
			Policy: postage.Policy{MinValue: 1, MaxAge: 144, MinConf: 1, Seen: e.seen}},
		Stamps: e.st, AllowClear: clear, Period: time.Hour, Now: ck.Now,
		Deliver: func(p [][]byte) { e.mu.Lock(); e.got = append(e.got, p); e.mu.Unlock() },
	})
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
	t.Cleanup(func() { ln.Close() })
	accepted := make(chan net.Conn, 1)
	go func() { c, _ := ln.Accept(); accepted <- c }()
	ca, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	cb := <-accepted
	t.Cleanup(func() { ca.Close(); cb.Close() })
	go func() { _ = a.Run(ctx, ca) }()
	go func() { _ = b.Run(ctx, cb) }()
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

func pair(t *testing.T, clear bool) (a, b *end, ck *clock, network [32]byte, ctx context.Context) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := newChain()
	a, b = newEnd(t, c, 0x61, 12), newEnd(t, c, 0x62, 12)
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
	if err := a.g.mint(ctx, &record.Batch{Seq: seq, Type: record.TypeIPPackets, Body: body}); err != nil {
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
	if err := a.g.mint(ctx, &record.Batch{Seq: seq, Type: record.TypeIPPackets, Body: body}); err != nil {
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
	if err := a.g.mint(ctx, &record.Batch{Seq: seq, Type: record.TypeIPPackets, Body: body}); err != nil {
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
	var toB, fromB bytes.Buffer
	a.g.w, b.g.w = &toB, &fromB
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
	k, want, err := ReadFrame(&fromB)
	if err != nil || k != KindNeedSheet || !bytes.Equal(want, a.st.sheet.TxID()[:]) {
		t.Fatalf("no request for the sheet: kind %d, %v", k, err)
	}
	// The sender answers the request.
	a.g.resend(want)
	if k, again, _ := ReadFrame(&toB); k != KindSheet || !bytes.Equal(again, sheetProof) {
		t.Fatal("the sender did not send the sheet again")
	}
	b.g.sheet(ctx, sheetProof)
	if b.g.Counters.Offers.Load() != 1 {
		t.Fatal("the sheet did not release the parked carrier")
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
func TestKeyLife(t *testing.T) {
	a, b, ck, _, ctx := pair(t, false)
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
		b.g.takeOffer(&record.Batch{Publisher: a.id, Network: network,
			Body: record.Offer{OneTime: pub, NotAfter: uint32(end.Unix())}.Bytes()}) //nolint:gosec // a test time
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
