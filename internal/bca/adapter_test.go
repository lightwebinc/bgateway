package bca

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net/netip"
	"sync"
	"testing"

	"github.com/bsv-blockchain/go-sdk/block"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/flowdesc"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/policy"
)

var _ policy.CertChecker = (*Adapter)(nil)

// adBits is the adapter tests' header grind and Lab minimum.
const adBits = 6

var adPrefix = [PrefixSize]byte{0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 7}

func adSeeded(label string) io.Reader {
	var b []byte
	for i := byte(0); i < 16; i++ {
		h := sha256.Sum256(append([]byte(label), i))
		b = append(b, h[:]...)
	}
	return bytes.NewReader(b)
}

// adPub is one publisher on a shared lab chain: its tree (with a BCA
// registration) and its BCA state.
type adPub struct {
	id   *ec.PrivateKey
	key  [PublicKeySize]byte
	tree *transaction.Transaction
	hdr  *block.Header
	reg  carrier.Registration
	bca  *Publisher
}

func newAdPub(t testing.TB, c *lab.Chain, label string) *adPub {
	t.Helper()
	id := lab.Key(label)
	signer, err := carrier.NewFlowSigner(id)
	if err != nil {
		t.Fatal(err)
	}
	mods, err := GenerateModifiers(adSeeded(label), 8)
	if err != nil {
		t.Fatal(err)
	}
	src, unlock, err := c.Fund(lab.Key(label+" funder"), 100_000)
	if err != nil {
		t.Fatal(err)
	}
	reg := mods.Registration(id.PubKey(), adPrefix)
	tree, err := carrier.BuildTree(context.Background(), signer, carrier.TreeParams{Outputs: 4, Satoshis: 1, Registration: reg},
		carrier.Funding{Source: src, Vout: 0, Unlocker: unlock})
	if err != nil {
		t.Fatal(err)
	}
	h, _, err := c.Mine(tree)
	if err != nil {
		t.Fatal(err)
	}
	p, err := NewPublisher(id.PubKey(), mods, tree, h, adPrefix)
	if err != nil {
		t.Fatal(err)
	}
	return &adPub{id: id, key: [PublicKeySize]byte(id.PubKey().Compressed()), tree: tree, hdr: h, reg: reg, bca: p}
}

func (p *adPub) txid() chainhash.Hash { return *p.tree.TxID() }

// descriptor describes the publisher's first n addresses (modifiers 0 to
// n-1).
func (p *adPub) descriptor(t testing.TB, n int) (*flowdesc.Descriptor, []netip.Addr) {
	t.Helper()
	d := &flowdesc.Descriptor{Publisher: p.key, Topic: "tm_bgw_lab", Trees: []chainhash.Hash{p.txid()}}
	var addrs []netip.Addr
	for i := 0; i < n; i++ {
		if i > 0 {
			if _, _, err := p.bca.NextAddress(); err != nil {
				t.Fatal(err)
			}
		}
		c, a, err := p.bca.Current()
		if err != nil {
			t.Fatal(err)
		}
		reg, ad, err := Describe(c, a)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			d.Registrations = append(d.Registrations, reg)
		}
		d.Addresses = append(d.Addresses, ad)
		addrs = append(addrs, a)
	}
	return d, addrs
}

func chainParams(c *lab.Chain) Params {
	p := Lab(adBits)
	p.Chain = c.Store
	return p
}

func newAdapter(t testing.TB, p Params, burst int, ds ...*flowdesc.Descriptor) *Adapter {
	t.Helper()
	s, err := flowdesc.NewStore(ds...)
	if err != nil {
		t.Fatal(err)
	}
	a, err := NewAdapter(s, NewCertCheckerConfig(CheckerConfig{Params: p, ColdBurst: burst}))
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestBoundsMatchFlowdesc(t *testing.T) {
	if flowdesc.MaxTxBytes != MaxTxBytes || flowdesc.MaxBUMPHeight != MaxTxProofHeight || flowdesc.MaxBUMPElements != maxTxProofElements ||
		flowdesc.HeaderSize != HeaderSize || flowdesc.ModifierSize != ModifierSize || flowdesc.MaxModifiers != MaxModifiers ||
		flowdesc.MaxModifierProofHeight != MaxModifierProofHeight || flowdesc.MaxCollisionCount != MaxCollisionCount ||
		flowdesc.PrefixBits != PrefixSize*8 {
		t.Fatal("flowdesc bounds drifted from bca's")
	}
}

func TestAdapterCertifies(t *testing.T) {
	c := lab.NewChain(41, 12)
	c.GrindBits = adBits
	a := newAdPub(t, c, "adapter publisher A")
	d, addrs := a.descriptor(t, 2)
	ad := newAdapter(t, chainParams(c), 0, d)
	if ad.Len() != 2 {
		t.Fatalf("indexed %d", ad.Len())
	}
	for _, addr := range addrs {
		if !ad.Certified(a.key, a.txid(), a.reg, addr) {
			t.Fatalf("%s refused", addr)
		}
	}
	// Again, and with the u and g bits set: the checker's cache answers.
	ug := addrs[0].As16()
	ug[8] |= uBit | gBit
	for _, addr := range []netip.Addr{addrs[0], netip.AddrFrom16(ug)} {
		if !ad.Certified(a.key, a.txid(), a.reg, addr) {
			t.Fatalf("%s refused", addr)
		}
	}
	if n, cached := ad.CertifiedCount(); n != 4 || cached != 2 {
		t.Fatalf("certified %d cached %d", n, cached)
	}
	if st := ad.Checker().Stats(); st.FullVerifies != 2 {
		t.Fatalf("full verifies %d", st.FullVerifies)
	}
}

func TestAdapterRefuses(t *testing.T) {
	c := lab.NewChain(43, 12)
	c.GrindBits = adBits
	a := newAdPub(t, c, "adapter publisher A")
	b := newAdPub(t, c, "adapter publisher B")
	da, addrsA := a.descriptor(t, 1)
	db, addrsB := b.descriptor(t, 1)

	// B's descriptor also claims A's address: it lists A's tree and carries
	// A's registration material and modifier under B's own key.
	regA, adA, err := Describe(func() *Cert { c, _, _ := a.bca.Current(); return c }(), addrsA[0])
	if err != nil {
		t.Fatal(err)
	}
	db.Trees = append(db.Trees, regA.Txid)
	db.Registrations = append(db.Registrations, regA)
	db.Addresses = append(db.Addresses, adA)

	ad := newAdapter(t, chainParams(c), 0, da, db)
	full := func() uint64 { return ad.Checker().Stats().FullVerifies }

	sameNet := addrsA[0].As16()
	sameNet[15] ^= 0x40 // another IID in A's /64

	cases := []struct {
		name string
		pub  [PublicKeySize]byte
		tree chainhash.Hash
		reg  carrier.Registration
		src  netip.Addr
		want AdapterReason
		hash bool // reaches the CertChecker's hashing
	}{
		{"spoofed IID in the same /64", a.key, a.txid(), a.reg, netip.AddrFrom16(sameNet), RefusedUnregistered, false},
		{"IPv4 source", a.key, a.txid(), a.reg, netip.MustParseAddr("192.0.2.1"), RefusedNotIPv6, false},
		{"IPv4-mapped source", a.key, a.txid(), a.reg, netip.MustParseAddr("::ffff:192.0.2.1"), RefusedNotIPv6, false},
		{"A's address under another tree", a.key, b.txid(), a.reg, addrsA[0], RefusedUnregistered, false},
		{"B's batch claiming A's address", b.key, b.txid(), b.reg, addrsA[0], RefusedUnregistered, false},
		{"A's batch claiming B's address", a.key, a.txid(), a.reg, addrsB[0], RefusedUnregistered, false},
		{"registration names another prefix", a.key, a.txid(), carrier.Registration{SubnetPrefix: [8]byte{0x20, 0x01}}, addrsA[0], RefusedRegistration, false},
		// Were B's batch to arrive under A's tree (the verifier refuses that:
		// the tree's lock is A's), the descriptor's claim still fails the key
		// check: the registration hashes A's key, not B's.
		{"B's claim under A's tree", b.key, a.txid(), a.reg, addrsA[0], RefusedKey, true},
	}
	for _, tc := range cases {
		before := full()
		if ad.Certified(tc.pub, tc.tree, tc.reg, tc.src) {
			t.Fatalf("%s: certified", tc.name)
		}
		if ad.Refused(tc.want) == 0 {
			t.Fatalf("%s: no %s refusal", tc.name, tc.want)
		}
		if hashed := full() != before; hashed != tc.hash {
			t.Fatalf("%s: hashed %v, want %v", tc.name, hashed, tc.hash)
		}
	}
	// The genuine owners still pass.
	if !ad.Certified(a.key, a.txid(), a.reg, addrsA[0]) || !ad.Certified(b.key, b.txid(), b.reg, addrsB[0]) {
		t.Fatal("genuine addresses refused")
	}
	if n, _ := ad.CertifiedCount(); n != 2 {
		t.Fatalf("certified %d", n)
	}
}

// TestAdapterChainBinding: a descriptor whose header is re-ground over the
// real Merkle root generates a new address; only the chain check refuses it.
func TestAdapterChainBinding(t *testing.T) {
	c := lab.NewChain(47, 12)
	c.GrindBits = adBits
	a := newAdPub(t, c, "adapter publisher A")
	d, _ := a.descriptor(t, 1)

	h := *a.hdr
	h.Timestamp++
	if _, err := lab.Grind(&h, adBits); err != nil {
		t.Fatal(err)
	}
	d.Registrations[0].Header = h.Bytes()
	cert := certFrom(d, &d.Registrations[0], &d.Addresses[0])
	forged, err := Generate(cert)
	if err != nil {
		t.Fatal(err)
	}
	d.Addresses[0].Addr = forged

	bound := newAdapter(t, chainParams(c), 0, d)
	if bound.Certified(a.key, a.txid(), a.reg, forged) || bound.Refused(RefusedChain) != 1 {
		t.Fatal("re-ground header passed the chain check")
	}
	unbound := newAdapter(t, Lab(adBits), 0, d)
	if !unbound.Certified(a.key, a.txid(), a.reg, forged) {
		t.Fatal("without the chain check the re-ground header should pass (the gap the check closes)")
	}
}

func TestAdapterRateLimit(t *testing.T) {
	c := lab.NewChain(53, 12)
	c.GrindBits = adBits
	a := newAdPub(t, c, "adapter publisher A")
	d, addrs := a.descriptor(t, 3)
	ad := newAdapter(t, chainParams(c), 1, d)
	if !ad.Certified(a.key, a.txid(), a.reg, addrs[0]) {
		t.Fatal("first cold check refused")
	}
	if ad.Certified(a.key, a.txid(), a.reg, addrs[1]) || ad.Refused(RefusedRateLimited) != 1 {
		t.Fatal("second cold check not rate limited")
	}
	// The certified address keeps passing from the cache.
	if !ad.Certified(a.key, a.txid(), a.reg, addrs[0]) {
		t.Fatal("cached address refused while limited")
	}
}

func TestNewAdapterRefuses(t *testing.T) {
	c := lab.NewChain(59, 12)
	c.GrindBits = adBits
	a := newAdPub(t, c, "adapter publisher A")
	d, addrs := a.descriptor(t, 2)

	// An address its parameters do not generate.
	bad := *d
	bad.Addresses = append([]flowdesc.Address(nil), d.Addresses...)
	bad.Addresses[0].Addr = addrs[1]
	s, err := flowdesc.NewStore(&bad)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewAdapter(s, NewCertChecker(Lab(adBits), 0)); !errors.Is(err, ErrMismatch) {
		t.Fatalf("mismatched address: %v", err)
	}

	// One address in two of the publisher's descriptors (two topics) is
	// indexed once.
	other := *d
	other.Topic = "tm_bgw_other"
	other.Addresses = d.Addresses[:1]
	s, err = flowdesc.NewStore(d, &other)
	if err != nil {
		t.Fatal(err)
	}
	ad, err := NewAdapter(s, NewCertChecker(Lab(adBits), 0))
	if err != nil || ad.Len() != 2 {
		t.Fatalf("same address in two topics: %v", err)
	}
	// The same address in another topic's descriptor with a different
	// modifier proof or BUMP (neither is in Hash1, so neither is in the
	// index key) is refused at load: whichever copy loaded first would
	// otherwise decide the address on every packet.
	conflict := func(name string, edit func(o *flowdesc.Descriptor)) {
		t.Helper()
		o := *d
		o.Topic = "tm_bgw_other"
		o.Addresses = []flowdesc.Address{d.Addresses[0]}
		o.Registrations = append([]flowdesc.Registration(nil), d.Registrations...)
		edit(&o)
		s, err := flowdesc.NewStore(d, &o)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := NewAdapter(s, NewCertChecker(Lab(adBits), 0)); !errors.Is(err, ErrMismatch) {
			t.Fatalf("%s: %v", name, err)
		}
	}
	conflict("modifier proof", func(o *flowdesc.Descriptor) {
		p := o.Addresses[0].ModifierProof
		if len(p.Path) == 0 {
			t.Fatal("fixture: modifier proof has no path")
		}
		p.Path = append([][32]byte(nil), p.Path...)
		p.Path[0][0] ^= 1
		o.Addresses[0].ModifierProof = p
	})
	conflict("bump", func(o *flowdesc.Descriptor) {
		bump := o.Registrations[0].BUMP.Clone()
		txid := o.Registrations[0].Txid
		flipped := false
		for _, level := range bump.Path {
			for _, e := range level {
				if e.Hash != nil && *e.Hash != txid {
					h := *e.Hash
					h[0] ^= 1
					e.Hash = &h
					flipped = true
					break
				}
			}
			if flipped {
				break
			}
		}
		if !flipped {
			t.Fatal("fixture: BUMP has no sibling hash")
		}
		o.Registrations[0].BUMP = bump
	})
	conflict("header", func(o *flowdesc.Descriptor) {
		h := append([]byte(nil), o.Registrations[0].Header...)
		h[0] ^= 1
		o.Registrations[0].Header = h
	})
	// The held entry is the genuine one either way round: the conflict is
	// refused whichever descriptor loads first.
	{
		o := *d
		o.Topic = "tm_bgw_other"
		o.Addresses = []flowdesc.Address{d.Addresses[0]}
		p := o.Addresses[0].ModifierProof
		p.Path = append([][32]byte(nil), p.Path...)
		p.Path[0][0] ^= 1
		o.Addresses[0].ModifierProof = p
		s, err := flowdesc.NewStore(&o, d)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := NewAdapter(s, NewCertChecker(Lab(adBits), 0)); !errors.Is(err, ErrMismatch) {
			t.Fatalf("wrong copy first: %v", err)
		}
	}
	if _, err := NewAdapter(nil, NewCertChecker(Lab(adBits), 0)); err == nil {
		t.Fatal("nil store")
	}
	if _, _, err := Describe(nil, addrs[0]); err == nil {
		t.Fatal("nil cert")
	}
}

func TestAdapterConcurrent(t *testing.T) {
	c := lab.NewChain(61, 12)
	c.GrindBits = adBits
	a := newAdPub(t, c, "adapter publisher A")
	d, addrs := a.descriptor(t, 4)
	ad := newAdapter(t, chainParams(c), -1, d)
	spoof := addrs[0].As16()
	spoof[12] ^= 1
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if !ad.Certified(a.key, a.txid(), a.reg, addrs[i%len(addrs)]) {
					t.Error("genuine address refused")
					return
				}
				if ad.Certified(a.key, a.txid(), a.reg, netip.AddrFrom16(spoof)) {
					t.Error("spoofed address certified")
					return
				}
			}
		}()
	}
	wg.Wait()
	if n, _ := ad.CertifiedCount(); n != 400 || ad.Refused(RefusedUnregistered) != 400 {
		t.Fatalf("counts %d %d", n, ad.Refused(RefusedUnregistered))
	}
}

func TestAdapterReasonNames(t *testing.T) {
	seen := map[string]bool{}
	for _, r := range AdapterReasons() {
		s := r.String()
		if s == "" || seen[s] {
			t.Fatalf("reason %d name %q", r, s)
		}
		seen[s] = true
	}
	if AdapterReason(200).String() != "reason_200" {
		t.Fatal("out of range name")
	}
	for _, e := range errReasons {
		if reasonOf(e.err) != e.r {
			t.Fatalf("%v maps to %v", e.err, reasonOf(e.err))
		}
	}
	if reasonOf(errors.New("x")) != RefusedOther {
		t.Fatal("unknown error")
	}
}
