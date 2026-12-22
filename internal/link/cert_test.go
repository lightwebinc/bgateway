package link

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/block"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/bca"
	"github.com/lightwebinc/bcommon/headerwork"
	"github.com/lightwebinc/bcommon/postage"

	"github.com/lightwebinc/bgateway/internal/stamp"
)

// seq is a reader of counted bytes: modifiers that differ and repeat.
type seq struct{ n byte }

func (s *seq) Read(p []byte) (int, error) {
	for i := range p {
		s.n++
		p[i] = s.n
	}
	return len(p), nil
}

// certs registers n modifiers for w under pfx in a block of store's at
// height, and returns the certificate and address of each.
func certs(t *testing.T, w wallet.Interface, store *headerwork.Store, height uint32, pfx netip.Prefix, n int) ([][]byte, []netip.Addr) {
	t.Helper()
	ctx := context.Background()
	id, err := w.GetPublicKey(ctx, wallet.GetPublicKeyArgs{IdentityKey: true}, orig)
	if err != nil {
		t.Fatal(err)
	}
	tree, err := bca.GenerateModifiers(&seq{n: byte(height)}, n)
	if err != nil {
		t.Fatal(err)
	}
	a := pfx.Addr().As16()
	prefix := [bca.PrefixSize]byte(a[:bca.PrefixSize])
	lock, err := bca.NewRegistration(id.PublicKey, tree.Root(), prefix).Lock(ctx, w, orig)
	if err != nil {
		t.Fatal(err)
	}
	tx := transaction.NewTransaction()
	src := chainhash.Hash(bytes.Repeat([]byte{0x11}, 32))
	tx.AddInput(&transaction.TransactionInput{SourceTXID: &src, UnlockingScript: &script.Script{}, SequenceNumber: 0xffffffff})
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: lock})
	raw := tx.Bytes()
	txid := chainhash.DoubleHashH(raw)
	sibling := chainhash.Hash(bytes.Repeat([]byte{0x33}, 32))
	isTxid := true
	mp := transaction.NewMerklePath(height, [][]*transaction.PathElement{{
		{Offset: 0, Hash: &txid, Txid: &isTxid},
		{Offset: 1, Hash: &sibling},
	}})
	root, err := mp.ComputeRoot(&txid)
	if err != nil {
		t.Fatal(err)
	}
	h := &block.Header{Version: 1, MerkleRoot: *root, Timestamp: 1_700_000_000, Bits: 0x207fffff}
	if _, err := headerwork.Grind(h, 1); err != nil {
		t.Fatal(err)
	}
	store.RegisterHeader(height, h)
	acc, err := bca.SignOutpoint(ctx, w, orig, txid, 0)
	if err != nil {
		t.Fatal(err)
	}
	var out [][]byte
	var addrs []netip.Addr
	for i := range n {
		proof, err := tree.Proof(i)
		if err != nil {
			t.Fatal(err)
		}
		c := &bca.Cert{Modifier: tree.Modifier(i), Prefix: prefix, Header: [bca.HeaderSize]byte(h.Bytes()),
			Tx: raw, TxProof: mp, ModifierProof: proof, Acceptance: acc}
		copy(c.PublicKey[:], id.PublicKey.Compressed())
		b, err := c.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		addr, err := bca.Generate(c)
		if err != nil {
			t.Fatal(err)
		}
		out, addrs = append(out, b), append(addrs, addr)
	}
	return out, addrs
}

// packet6 is an IPv6 packet from src with a small payload.
func packet6(src netip.Addr) []byte {
	p := make([]byte, 48)
	p[0] = 0x60
	p[4], p[5], p[6], p[7] = 0, 8, 59, 64
	s := src.As16()
	copy(p[8:24], s[:])
	return p
}

// certified starts a link whose end b checks sources: the network's prefix,
// and, when strict, the peer's certificates. Each end shows what show gives
// it.
func certified(t *testing.T, strict bool, show func(a, b *end, store *headerwork.Store, net netip.Prefix) (ca, cb [][]byte)) (a, b *end, ctx context.Context) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := newChain()
	a, b = newEnd(t, c, 0x61, 12), newEnd(t, c, 0x62, 12)
	network := sha256.Sum256([]byte("tm_lab_net"))
	pfx, err := bca.PrefixV1.Network(network)
	if err != nil {
		t.Fatal(err)
	}
	store := headerwork.NewStore()
	ca, cb := show(a, b, store, pfx)
	a.tune = func(cfg *Config) { cfg.Certs = ca }
	b.tune = func(cfg *Config) {
		cfg.Certs, cfg.Prefix, cfg.Certified = cb, pfx, strict
		cfg.CertParams = bca.Lab(bca.FromStore(store), 1)
	}
	ck := &clock{t: time.Unix(1_800_000_000, 0)}
	a.start(t, b.id, network, ck, false)
	b.start(t, a.id, network, ck, false)
	connect(t, ctx, a.g, b.g)
	wait(t, "both offers", func() bool { return a.g.Counters.Offers.Load() == 1 && b.g.Counters.Offers.Load() == 1 })
	return a, b, ctx
}

// subnet is the /64 numbered n of a network's prefix.
func subnet(net netip.Prefix, n byte) netip.Prefix {
	a := net.Addr().As16()
	a[7] = n
	return netip.PrefixFrom(netip.AddrFrom16(a), 64)
}

// TestCertifiedSources: where sources are certified, a packet is delivered
// only from an address the peer showed a certificate for; every other
// packet is dropped for its own cause, and the rest of the batch arrives.
func TestCertifiedSources(t *testing.T) {
	var mine, theirs, outside []netip.Addr
	a, b, ctx := certified(t, true, func(a, b *end, store *headerwork.Store, net netip.Prefix) ([][]byte, [][]byte) {
		var ca, cb, out [][]byte
		ca, mine = certs(t, a.w, store, 700, subnet(net, 1), 2)
		// b's own certificates: a shows them as if they were its own.
		cb, theirs = certs(t, b.w, store, 701, subnet(net, 2), 1)
		// A registration of a's outside the network's prefix.
		out, outside = certs(t, a.w, store, 702, netip.MustParsePrefix("2001:db8:0:1::/64"), 1)
		return append(append(ca, cb...), out...), nil
	})
	wait(t, "a's certificates checked", func() bool {
		return b.g.Counters.Certs.Load() == 2 && b.g.Counters.CertRefused.Load() == 2
	})
	inside := subnet(b.g.cfg.Prefix, 1).Addr().Next()
	pk := [][]byte{
		packet6(mine[0]),
		packet6(inside),     // in the prefix, certified to no one
		packet6(theirs[0]),  // certified, to another key
		packet6(outside[0]), // a's own, outside the network
		bytes.Repeat([]byte{0x45}, 60),
		packet6(mine[1]),
	}
	if err := a.g.Send(ctx, pk, 0); err != nil {
		t.Fatal(err)
	}
	wait(t, "delivery", func() bool { return b.delivered() == 1 })
	got := b.got[0]
	if len(got) != 2 || !bytes.Equal(got[0], packet6(mine[0])) || !bytes.Equal(got[1], packet6(mine[1])) {
		t.Fatalf("%d packets delivered, want the two from certified addresses", len(got))
	}
	k := &b.g.Counters
	if f, o, n, p := k.ForgedSource.Load(), k.OutsidePrefix.Load(), k.NotIPv6.Load(), k.Packets.Load(); f != 2 || o != 1 || n != 1 || p != 2 {
		t.Fatalf("forged %d, outside %d, not IPv6 %d, delivered %d; want 2, 1, 1, 2", f, o, n, p)
	}
	// A batch with nothing left is not a forwarded batch.
	if err := a.g.Send(ctx, [][]byte{packet6(inside)}, 0); err != nil {
		t.Fatal(err)
	}
	wait(t, "the forged batch counted", func() bool { return k.ForgedSource.Load() == 3 })
	if k.Forwarded.Load() != 1 || b.delivered() != 1 {
		t.Fatal("a batch of forged sources was forwarded")
	}
	// a asked for nothing, so b's packets reach it whatever their source.
	if err := b.g.Send(ctx, [][]byte{bytes.Repeat([]byte{0x45}, 60)}, 0); err != nil {
		t.Fatal(err)
	}
	wait(t, "delivery to a", func() bool { return a.delivered() == 1 })
	if a.g.Counters.Skipped.Load() != 0 {
		t.Fatal("a skipped a frame")
	}
}

// TestPrefixOnly: with the prefix and no certificates asked for, any source
// inside the network is delivered and a certificate is not looked at.
func TestPrefixOnly(t *testing.T) {
	var mine []netip.Addr
	a, b, ctx := certified(t, false, func(a, _ *end, store *headerwork.Store, net netip.Prefix) ([][]byte, [][]byte) {
		var ca [][]byte
		ca, mine = certs(t, a.w, store, 700, subnet(net, 1), 1)
		return ca, nil
	})
	wait(t, "the certificate skipped", func() bool { return b.g.Counters.Skipped.Load() == 1 })
	inside := subnet(b.g.cfg.Prefix, 9).Addr().Next()
	pk := [][]byte{packet6(mine[0]), packet6(inside), packet6(netip.MustParseAddr("2001:db8::1"))}
	if err := a.g.Send(ctx, pk, 0); err != nil {
		t.Fatal(err)
	}
	wait(t, "delivery", func() bool { return b.delivered() == 1 })
	k := &b.g.Counters
	if len(b.got[0]) != 2 || k.OutsidePrefix.Load() != 1 || k.Certs.Load() != 0 || k.ForgedSource.Load() != 0 {
		t.Fatalf("%d delivered, %d outside, %d certificates", len(b.got[0]), k.OutsidePrefix.Load(), k.Certs.Load())
	}
}

// TestCertBounds: a stream has MaxCerts certificates checked and no more; a
// new stream starts from none, so what was certified on the last one is not
// certified on this one until it is shown again.
func TestCertBounds(t *testing.T) {
	var mine []netip.Addr
	a, b, ctx := certified(t, true, func(a, _ *end, store *headerwork.Store, net netip.Prefix) ([][]byte, [][]byte) {
		var ca [][]byte
		ca, mine = certs(t, a.w, store, 700, subnet(net, 1), MaxCerts)
		return ca, nil
	})
	k := &b.g.Counters
	wait(t, "every certificate taken", func() bool { return k.Certs.Load() == MaxCerts })
	// One more, straight onto the stream: over the bound.
	a.g.wmu.Lock()
	err := WriteFrame(a.g.w, KindCert, a.g.cfg.Certs[0])
	a.g.wmu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	wait(t, "the extra one refused", func() bool { return k.CertRefused.Load() == 1 })
	if err := a.g.Send(ctx, [][]byte{packet6(mine[MaxCerts-1])}, 0); err != nil {
		t.Fatal(err)
	}
	wait(t, "delivery", func() bool { return b.delivered() == 1 })
}

// TestCertEarly: a certificate that arrives before the peer's first offer on
// a stream is not looked at.
func TestCertEarly(t *testing.T) {
	c := newChain()
	a, b := newEnd(t, c, 0x61, 12), newEnd(t, c, 0x62, 12)
	network := sha256.Sum256([]byte("tm_lab_net"))
	pfx, _ := bca.PrefixV1.Network(network)
	store := headerwork.NewStore()
	ca, _ := certs(t, a.w, store, 700, subnet(pfx, 1), 1)
	b.tune = func(cfg *Config) {
		cfg.Prefix, cfg.Certified, cfg.CertParams = pfx, true, bca.Lab(bca.FromStore(store), 1)
	}
	b.start(t, a.id, network, &clock{t: time.Unix(1_800_000_000, 0)}, false)
	var frame bytes.Buffer
	if err := WriteFrame(&frame, KindCert, ca[0]); err != nil {
		t.Fatal(err)
	}
	err := b.g.Run(context.Background(), &oneRead{r: &frame})
	if err == nil || b.g.Counters.CertEarly.Load() != 1 || b.g.Counters.Certs.Load() != 0 {
		t.Fatalf("early %d, taken %d, err %v", b.g.Counters.CertEarly.Load(), b.g.Counters.Certs.Load(), err)
	}
}

// oneRead reads what it holds and drops what is written to it.
type oneRead struct{ r *bytes.Buffer }

func (o *oneRead) Read(p []byte) (int, error)  { return o.r.Read(p) }
func (o *oneRead) Write(p []byte) (int, error) { return len(p), nil }

// TestCertConfig: a configuration that cannot check what it asks for is
// refused.
func TestCertConfig(t *testing.T) {
	c := newChain()
	a, b := newEnd(t, c, 0x61, 2), newEnd(t, c, 0x62, 2)
	for name, tune := range map[string]func(*Config){
		"no header source":  func(cfg *Config) { cfg.Certified = true },
		"prefix not masked": func(cfg *Config) { cfg.Prefix = netip.MustParsePrefix("fd00::1/48") },
		"IPv4 prefix":       func(cfg *Config) { cfg.Prefix = netip.MustParsePrefix("10.0.0.0/8") },
		"too many":          func(cfg *Config) { cfg.Certs = make([][]byte, MaxCerts+1) },
		"empty certificate": func(cfg *Config) { cfg.Certs = [][]byte{nil} },
		"large certificate": func(cfg *Config) { cfg.Certs = [][]byte{make([]byte, MaxCert+1)} },
	} {
		cfg := Config{Wallet: a.w, Identity: a.id, Peer: b.id, Stamps: a.st, Deliver: func([][]byte) {},
			Verifier: a.verifier()}
		tune(&cfg)
		if _, err := New(cfg); !errors.Is(err, ErrConfig) {
			t.Errorf("%s: %v, want ErrConfig", name, err)
		}
	}
}

func (e *end) verifier() *postage.Verifier {
	return &postage.Verifier{Headers: e.chain.tr, MaxBytes: stamp.MaxProof,
		Policy: postage.Policy{MinValue: 1, MaxAge: 144, MinConf: 1, Seen: e.seen}}
}

// TestCertsPerStream: what the peer certified on one stream is not certified
// on the next until it is shown again.
func TestCertsPerStream(t *testing.T) {
	_, b, _ := certified(t, true, func(a, _ *end, store *headerwork.Store, net netip.Prefix) ([][]byte, [][]byte) {
		ca, _ := certs(t, a.w, store, 700, subnet(net, 1), 2)
		return ca, nil
	})
	wait(t, "the certificates taken", func() bool { return b.g.Counters.Certs.Load() == 2 })
	held := func() int { b.g.mu.Lock(); defer b.g.mu.Unlock(); return len(b.g.certs) }
	if held() != 2 {
		t.Fatalf("%d addresses held", held())
	}
	// A second stream cannot start while the first runs; end the first by
	// closing the gateway's side, then start one that brings nothing.
	b.g.wmu.Lock()
	c, _ := b.g.w.(interface{ Close() error })
	b.g.wmu.Unlock()
	if c == nil {
		t.Fatal("no stream to close")
	}
	_ = c.Close()
	wait(t, "the first stream over", func() bool { b.g.mu.Lock(); defer b.g.mu.Unlock(); return !b.g.running })
	_ = b.g.Run(context.Background(), &oneRead{r: &bytes.Buffer{}})
	if held() != 0 {
		t.Fatalf("%d addresses kept from the last stream", held())
	}
	b.g.mu.Lock()
	tries := b.g.certTries
	b.g.mu.Unlock()
	if tries != 0 {
		t.Fatalf("%d certificates counted against a stream that showed none", tries)
	}
}

// TestCertsAskedAgain: when the peer's offer waits for its sheet, the
// certificates behind it are passed over; once the offer is taken the
// receiver asks, the sender shows them again, and they are taken.
func TestCertsAskedAgain(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := newChain()
	a, b := newEnd(t, c, 0x61, 12), newEnd(t, c, 0x62, 12)
	network := sha256.Sum256([]byte("tm_lab_net"))
	pfx, _ := bca.PrefixV1.Network(network)
	store := headerwork.NewStore()
	ca, addrs := certs(t, a.w, store, 700, subnet(pfx, 1), 2)
	a.tune = func(cfg *Config) { cfg.Certs = ca }
	b.tune = func(cfg *Config) {
		cfg.Prefix, cfg.Certified, cfg.CertParams = pfx, true, bca.Lab(bca.FromStore(store), 1)
	}
	ck := &clock{t: time.Unix(1_800_000_000, 0)}
	a.start(t, b.id, network, ck, false)
	b.start(t, a.id, network, ck, false)
	// The stream from a to b holds back a's first sheet until b asks for it.
	connectVia(t, ctx, a.g, b.g, func(w io.Writer) io.Writer { return &holdSheet{w: w} })
	k := &b.g.Counters
	wait(t, "the certificates taken after all", func() bool { return k.Certs.Load() == 2 })
	if k.CertEarly.Load() != 2 || k.Parked.Load() == 0 {
		t.Fatalf("early %d, parked %d: the offer did not wait for its sheet", k.CertEarly.Load(), k.Parked.Load())
	}
	if err := a.g.Send(ctx, [][]byte{packet6(addrs[1])}, 0); err != nil {
		t.Fatal(err)
	}
	wait(t, "delivery", func() bool { return b.delivered() == 1 })
	// Asked a second time, a does not answer: once a stream.
	b.g.enqueue(KindNeedCerts, nil)
	time.Sleep(200 * time.Millisecond)
	if n := k.Certs.Load() + k.CertRefused.Load(); n != 2 {
		t.Fatalf("%d certificates seen: the sender answered twice", n)
	}
}

// holdSheet drops the first sheet frame written through it, so the carrier
// behind it arrives first and its sheet only when it is asked for.
type holdSheet struct {
	w    io.Writer
	done bool
}

func (h *holdSheet) Write(p []byte) (int, error) {
	if !h.done && len(p) > 4 && p[4] == KindSheet {
		h.done = true
		return len(p), nil
	}
	return h.w.Write(p)
}

// via is a stream whose writes pass through w.
type via struct {
	net.Conn
	w io.Writer
}

func (v *via) Write(p []byte) (int, error) { return v.w.Write(p) }

// connectVia is connect with a's writes passed through wrap.
func connectVia(t *testing.T, ctx context.Context, a, b *Gateway, wrap func(io.Writer) io.Writer) {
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
	go func() { _ = a.Run(ctx, &via{Conn: ca, w: wrap(ca)}) }()
	go func() { _ = b.Run(ctx, cb) }()
}
