package bca

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math/rand/v2"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/block"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/lab"
)

// labBits is the lab header grind and the Lab rule's minimum.
const labBits = 10

var testPrefix = [PrefixSize]byte{0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1}

// rngReader adapts a deterministic PCG to io.Reader.
type rngReader struct{ r *rand.Rand }

func (r rngReader) Read(b []byte) (int, error) {
	for i := 0; i < len(b); i += 8 {
		var w [8]byte
		binary.LittleEndian.PutUint64(w[:], r.r.Uint64())
		copy(b[i:], w[:])
	}
	return len(b), nil
}

type fixture struct {
	chain    *lab.Chain
	identity *ec.PrivateKey
	tree     *ModifierTree
	tx       *transaction.Transaction
	header   *block.Header
	pub      *Publisher
}

func newFixture(t testing.TB, outputs, mods int) *fixture {
	t.Helper()
	ctx := context.Background()
	c := lab.NewChain(29, lab.DefaultDepth)
	c.GrindBits = labBits
	id := lab.Key("bca test publisher")
	signer, err := carrier.NewSigner(id)
	if err != nil {
		t.Fatal(err)
	}
	tree, err := GenerateModifiers(rngReader{lab.Rand(7)}, mods)
	if err != nil {
		t.Fatal(err)
	}
	src, unlock, err := c.Fund(lab.Key("bca test funder"), 10_000_000)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := carrier.BuildTree(ctx, signer, carrier.TreeParams{
		Outputs:      outputs,
		Satoshis:     1,
		Registration: tree.Registration(id.PubKey(), testPrefix),
		Change:       src.Outputs[0].LockingScript,
	}, carrier.Funding{Source: src, Vout: 0, Unlocker: unlock})
	if err != nil {
		t.Fatal(err)
	}
	h, _, err := c.Mine(tx)
	if err != nil {
		t.Fatal(err)
	}
	pub, err := NewPublisher(id.PubKey(), tree, tx, h, testPrefix)
	if err != nil {
		t.Fatal(err)
	}
	return &fixture{chain: c, identity: id, tree: tree, tx: tx, header: h, pub: pub}
}

func (f *fixture) current(t testing.TB) (*Cert, netip.Addr) {
	t.Helper()
	c, a, err := f.pub.Current()
	if err != nil {
		t.Fatal(err)
	}
	return c, a
}

// clone deep-copies a cert so a test may tamper with it.
func clone(c *Cert) *Cert {
	n := *c
	n.PublicKey = append([]byte(nil), c.PublicKey...)
	n.Tx = append([]byte(nil), c.Tx...)
	n.Header = append([]byte(nil), c.Header...)
	n.TxProof = c.TxProof.Clone()
	n.ModifierProof.Path = append([][32]byte(nil), c.ModifierProof.Path...)
	return &n
}

func flip(a netip.Addr, byteIdx int, mask byte) netip.Addr {
	b := a.As16()
	b[byteIdx] ^= mask
	return netip.AddrFrom16(b)
}

func TestRoundTripLab(t *testing.T) {
	f := newFixture(t, 16, MaxModifiers)
	if got := LeadingZeroBits(HeaderHash(f.header.Bytes())); got < labBits {
		t.Fatalf("lab header has %d zero bits", got)
	}
	c, a := f.current(t)
	if AddressSec(a) != 0 {
		t.Fatalf("lab header bits give sec %d, want 0", AddressSec(a))
	}
	b := a.As16()
	if b[8]&(uBit|gBit) != 0 {
		t.Fatalf("u/g bits set in %v", a)
	}
	if [8]byte(b[:8]) != testPrefix {
		t.Fatalf("prefix not kept: %v", a)
	}
	if err := Verify(context.Background(), a, c, Lab(labBits)); err != nil {
		t.Fatal(err)
	}
	// With the chain tracker the header is also on the lab chain.
	p := Lab(labBits)
	p.Chain = f.chain.Store
	if err := Verify(context.Background(), a, c, p); err != nil {
		t.Fatal(err)
	}
	// A Cert with Generate agrees with the Publisher.
	if g, err := Generate(c); err != nil || g != a {
		t.Fatalf("Generate %v %v, want %v", g, err, a)
	}
}

func TestRefusals(t *testing.T) {
	f := newFixture(t, 4, 8)
	ctx := context.Background()
	lp := Lab(labBits)
	base, addr := f.current(t)
	other := lab.Key("someone else").PubKey().Compressed()

	var noReg []byte
	{
		src, _, err := f.chain.Fund(lab.Key("plain"), 1000)
		if err != nil {
			t.Fatal(err)
		}
		noReg = src.Bytes()
	}

	cases := []struct {
		name string
		mut  func(c *Cert) (netip.Addr, Params)
		want error
	}{
		{"wrong key", func(c *Cert) (netip.Addr, Params) { c.PublicKey = other; return addr, lp }, ErrKey},
		{"uncompressed key", func(c *Cert) (netip.Addr, Params) { c.PublicKey = c.PublicKey[:32]; return addr, lp }, ErrKey},
		{"wrong address prefix", func(c *Cert) (netip.Addr, Params) { return flip(addr, 7, 1), lp }, ErrPrefix},
		{"cert prefix unregistered", func(c *Cert) (netip.Addr, Params) {
			c.Prefix[7] ^= 1
			return flip(addr, 7, 1), lp
		}, ErrPrefix},
		{"ipv4", func(c *Cert) (netip.Addr, Params) { return netip.MustParseAddr("192.0.2.1"), lp }, ErrPrefix},
		{"collision count 3", func(c *Cert) (netip.Addr, Params) { c.CollisionCount = 3; return addr, lp }, ErrCollisionCount},
		{"tampered modifier proof", func(c *Cert) (netip.Addr, Params) { c.ModifierProof.Path[0][5] ^= 1; return addr, lp }, ErrModifierProof},
		{"modifier proof wrong index", func(c *Cert) (netip.Addr, Params) { c.ModifierProof.Index ^= 1; return addr, lp }, ErrModifierProof},
		{"modifier proof too long", func(c *Cert) (netip.Addr, Params) {
			c.ModifierProof.Path = append(c.ModifierProof.Path, make([][32]byte, MaxModifierProofHeight)...)
			return addr, lp
		}, ErrModifierProof},
		{"tampered modifier", func(c *Cert) (netip.Addr, Params) { c.Modifier[0] ^= 1; return addr, lp }, ErrModifierProof},
		{"other committed modifier", func(c *Cert) (netip.Addr, Params) { c.Modifier = f.tree.Modifier(1); return addr, lp }, ErrModifierProof},
		{"tampered tx proof", func(c *Cert) (netip.Addr, Params) {
			c.TxProof.Path[3][0].Hash[0] ^= 1
			return addr, lp
		}, ErrTxProof},
		{"no tx proof", func(c *Cert) (netip.Addr, Params) { c.TxProof = nil; return addr, lp }, ErrTxProof},
		{"tx proof too high", func(c *Cert) (netip.Addr, Params) {
			mp, _, err := lab.MerkleProof(chainhash.DoubleHashH(c.Tx), MaxTxProofHeight+1, 5, lab.Rand(3))
			if err != nil {
				t.Fatal(err)
			}
			c.TxProof = mp
			return addr, lp
		}, ErrTxProof},
		{"tx proof offset out of range", func(c *Cert) (netip.Addr, Params) {
			c.TxProof.Path[0][0].Offset |= 1 << 40
			return addr, lp
		}, ErrTxProof},
		{"tx proof nil hash", func(c *Cert) (netip.Addr, Params) { c.TxProof.Path[2][0].Hash = nil; return addr, lp }, ErrTxProof},
		{"tampered tx locktime", func(c *Cert) (netip.Addr, Params) { c.Tx[len(c.Tx)-1] ^= 1; return addr, lp }, ErrTxProof},
		{"truncated tx", func(c *Cert) (netip.Addr, Params) { c.Tx = c.Tx[:len(c.Tx)-1]; return addr, lp }, ErrMalformed},
		{"no registration", func(c *Cert) (netip.Addr, Params) { c.Tx = noReg; return addr, lp }, ErrRegistration},
		{"short header", func(c *Cert) (netip.Addr, Params) { c.Header = c.Header[:79]; return addr, lp }, ErrHeader},
		{"header of another block", func(c *Cert) (netip.Addr, Params) {
			h, _ := f.chain.Store.Header(1001)
			c.Header = h.Bytes()
			return addr, lp
		}, ErrTxProof},
		{"mainnet rule on a lab header", func(c *Cert) (netip.Addr, Params) { return addr, Mainnet }, ErrWork},
		{"lab rule above the grind", func(c *Cert) (netip.Addr, Params) { return addr, Lab(200) }, ErrWork},
		{"lab rule zero", func(c *Cert) (netip.Addr, Params) { return addr, Lab(0) }, ErrParams},
		{"header off chain", func(c *Cert) (netip.Addr, Params) {
			p := lp
			p.Chain = lab.NewHeaderStore()
			return addr, p
		}, ErrChain},
		{"iid bit mismatch", func(c *Cert) (netip.Addr, Params) { return flip(addr, 12, 0x10), lp }, ErrMismatch},
		{"iid hash bit in first byte", func(c *Cert) (netip.Addr, Params) { return flip(addr, 8, 0x08), lp }, ErrMismatch},
		{"collision count changed", func(c *Cert) (netip.Addr, Params) { c.CollisionCount = 1; return addr, lp }, ErrMismatch},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := clone(base)
			a, p := tc.mut(c)
			err := Verify(ctx, a, c, p)
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
	// The untouched cert still verifies (no case mutated shared state).
	if err := Verify(ctx, addr, base, lp); err != nil {
		t.Fatal(err)
	}
}

func TestIgnoredBits(t *testing.T) {
	f := newFixture(t, 2, 4)
	c, a := f.current(t)
	// u and g are ignored in the comparison (RFC 3972 section 5, verification step 7).
	for _, m := range []byte{uBit, gBit, uBit | gBit} {
		if err := Verify(context.Background(), flip(a, 8, m), c, Lab(labBits)); err != nil {
			t.Fatalf("u/g %#x: %v", m, err)
		}
	}
	// sec is ignored in the comparison but not in the work rule: under
	// Mainnet a lab address claiming sec 1 needs 48 zero bits.
	if err := Verify(context.Background(), flip(a, 8, 1<<secShift), c, Mainnet); !errors.Is(err, ErrWork) {
		t.Fatalf("sec 1 under Mainnet: %v", err)
	}
	// Under Lab the configured minimum replaces 16*(sec+2) whatever sec says.
	if err := Verify(context.Background(), flip(a, 8, 1<<secShift), c, Lab(labBits)); err != nil {
		t.Fatalf("sec 1 under Lab: %v", err)
	}
}

// Bitcoin's genesis block header.
const genesisHex = "0100000000000000000000000000000000000000000000000000000000000000000000003ba3edfd7a7b12b27ac72c3e67768f617fc81bc3888a51323a9fb8aa4b1e5e4a29ab5f49ffff001d1dac2b7c"

func TestMainnetWorkRule(t *testing.T) {
	g, err := hex.DecodeString(genesisHex)
	if err != nil {
		t.Fatal(err)
	}
	h := chainhash.Hash(HeaderHash(g))
	if h.String() != "000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f" {
		t.Fatalf("genesis hash %s", h)
	}
	if n := LeadingZeroBits(HeaderHash(g)); n != 43 {
		t.Fatalf("genesis zero bits %d, want 43", n)
	}
	sec, err := Sec(binary.LittleEndian.Uint32(g[72:76]))
	if err != nil || sec != 0 {
		t.Fatalf("genesis sec %d %v", sec, err)
	}
	if err := CheckWork(g, 0, Mainnet); err != nil {
		t.Fatalf("genesis at sec 0: %v", err)
	}
	if err := CheckWork(g, 1, Mainnet); !errors.Is(err, ErrWork) {
		t.Fatalf("genesis at sec 1 (48 bits): %v", err)
	}
	// A synthetic difficulty-1 header that was never mined fails.
	bad := append([]byte(nil), g...)
	bad[76] ^= 0xff
	if n := LeadingZeroBits(HeaderHash(bad)); n >= 32 {
		t.Fatalf("synthetic header unexpectedly has %d zero bits", n)
	}
	if err := CheckWork(bad, 0, Mainnet); !errors.Is(err, ErrWork) {
		t.Fatalf("synthetic header: %v", err)
	}
	if err := CheckWork(g[:79], 0, Mainnet); !errors.Is(err, ErrHeader) {
		t.Fatalf("short header: %v", err)
	}
}

func TestSec(t *testing.T) {
	cases := []struct {
		bits uint32
		sec  uint8
		err  bool
	}{
		{0x1d00ffff, 0, false}, // difficulty 1
		{0x207fffff, 0, false}, // regtest, difficulty below 1
		{0x1c00ffff, 0, false}, // 2^8
		{0x1b00ffff, 1, false}, // exactly 2^16
		{0x1b010000, 0, false}, // just under 2^16
		{0x1900ffff, 2, false}, // 2^32
		{0x180f0000, 2, false}, // about 2^36, a BSV mainnet order
		{0x1700ffff, 3, false}, // 2^48
		{0x03000001, 7, false}, // target 1, clamped
		{0x1d000000, 0, true},  // zero
		{0x1d800001, 0, true},  // negative
		{0x2200ffff, 0, true},  // over 256 bits
	}
	for _, c := range cases {
		s, err := Sec(c.bits)
		if (err != nil) != c.err || (!c.err && s != c.sec) {
			t.Errorf("Sec(%#08x) = %d, %v; want %d, err %v", c.bits, s, err, c.sec, c.err)
		}
	}
	for sec := uint8(0); sec <= MaxSec; sec++ {
		if n, _ := Mainnet.RequiredZeroBits(sec); n != 16*(int(sec)+2) {
			t.Errorf("sec %d needs %d", sec, n)
		}
	}
}

func TestModifierTree(t *testing.T) {
	for n := 1; n <= MaxModifiers; n++ {
		tree, err := GenerateModifiers(rngReader{lab.Rand(uint64(n))}, n)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < n; i++ {
			p, err := tree.Proof(i)
			if err != nil {
				t.Fatal(err)
			}
			if len(p.Path) > MaxModifierProofHeight {
				t.Fatalf("n %d i %d path %d", n, i, len(p.Path))
			}
			if !VerifyModifierProof(tree.Modifier(i), p, tree.Root()) {
				t.Fatalf("n %d i %d does not verify", n, i)
			}
			// Another leaf's modifier, a wrong size or a wrong index fails.
			if n > 1 && VerifyModifierProof(tree.Modifier((i+1)%n), p, tree.Root()) {
				t.Fatalf("n %d i %d verifies a sibling", n, i)
			}
			if n > 1 {
				q := p
				q.Index = uint8((i + 1) % n)
				if VerifyModifierProof(tree.Modifier(i), q, tree.Root()) {
					t.Fatalf("n %d i %d verifies at index %d", n, i, q.Index)
				}
			}
		}
	}
	// RFC 6962 known shape: a single leaf's root is its leaf hash.
	one, _ := NewModifierTree([]Modifier{{1}})
	if one.Root() != leafHash(Modifier{1}) {
		t.Fatal("single-leaf root")
	}
	// Leaf and node domains differ: a two-leaf root is not a leaf hash.
	two, _ := NewModifierTree([]Modifier{{1}, {2}})
	if two.Root() != nodeHash(leafHash(Modifier{1}), leafHash(Modifier{2})) {
		t.Fatal("two-leaf root")
	}
	if _, err := NewModifierTree([]Modifier{{1}, {1}}); !errors.Is(err, ErrParams) {
		t.Fatalf("duplicate: %v", err)
	}
	if _, err := NewModifierTree(make([]Modifier, MaxModifiers+1)); !errors.Is(err, ErrParams) {
		t.Fatalf("too many: %v", err)
	}
	if _, err := NewModifierTree(nil); !errors.Is(err, ErrParams) {
		t.Fatalf("none: %v", err)
	}
}

func TestRotation(t *testing.T) {
	f := newFixture(t, 2, MaxModifiers)
	ctx := context.Background()
	seen := map[netip.Addr]bool{}
	c, a := f.current(t)
	for i := 0; ; i++ {
		if seen[a] {
			t.Fatalf("address %v repeats", a)
		}
		seen[a] = true
		if err := Verify(ctx, a, c, Lab(labBits)); err != nil {
			t.Fatalf("modifier %d: %v", i, err)
		}
		var err error
		c, a, err = f.pub.NextAddress()
		if err != nil {
			if !errors.Is(err, ErrExhausted) || i != MaxModifiers-1 {
				t.Fatalf("after %d: %v", i, err)
			}
			break
		}
	}
	if len(seen) != MaxModifiers || f.pub.Index() != MaxModifiers-1 {
		t.Fatalf("%d addresses, index %d", len(seen), f.pub.Index())
	}
}

func TestCollision(t *testing.T) {
	f := newFixture(t, 2, 2)
	ctx := context.Background()
	c0, a0 := f.current(t)
	seen := map[netip.Addr]bool{a0: true}
	for cc := 1; cc <= MaxCollisionCount; cc++ {
		c, a, err := f.pub.Collision()
		if err != nil {
			t.Fatal(err)
		}
		if int(c.CollisionCount) != cc || seen[a] {
			t.Fatalf("cc %d address %v", c.CollisionCount, a)
		}
		seen[a] = true
		if err := Verify(ctx, a, c, Lab(labBits)); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := f.pub.Collision(); !errors.Is(err, ErrCollisionCount) {
		t.Fatalf("third collision: %v", err)
	}
	// NextCollision on a Cert agrees with the Publisher.
	n, err := NextCollision(c0)
	if err != nil || n.CollisionCount != 1 || c0.CollisionCount != 0 {
		t.Fatalf("NextCollision %v %v", n, err)
	}
	n2, _ := NextCollision(n)
	if _, err := NextCollision(n2); !errors.Is(err, ErrCollisionCount) {
		t.Fatalf("NextCollision past 2: %v", err)
	}
	// Rotation resets the count.
	c, _, err := f.pub.NextAddress()
	if err != nil || c.CollisionCount != 0 {
		t.Fatalf("rotate: %v cc %d", err, c.CollisionCount)
	}
}

func TestNewPublisherRefusals(t *testing.T) {
	f := newFixture(t, 2, 4)
	other, _ := GenerateModifiers(rngReader{lab.Rand(99)}, 4)
	if _, err := NewPublisher(f.identity.PubKey(), other, f.tx, f.header, testPrefix); !errors.Is(err, ErrModifierProof) {
		t.Fatalf("other tree: %v", err)
	}
	if _, err := NewPublisher(lab.Key("x").PubKey(), f.tree, f.tx, f.header, testPrefix); !errors.Is(err, ErrKey) {
		t.Fatalf("other key: %v", err)
	}
	if _, err := NewPublisher(f.identity.PubKey(), f.tree, f.tx, f.header, [8]byte{}); !errors.Is(err, ErrPrefix) {
		t.Fatalf("other prefix: %v", err)
	}
}

func TestCertChecker(t *testing.T) {
	f := newFixture(t, 2, 4)
	ctx := context.Background()
	c, a := f.current(t)
	var pub [PublicKeySize]byte
	copy(pub[:], f.identity.PubKey().Compressed())
	k := NewCertChecker(Lab(labBits), 2)

	v := k.Check(ctx, pub, a, c)
	if !v.Certified || v.Cached || v.Reason != nil {
		t.Fatalf("first %+v", v)
	}
	v = k.Check(ctx, pub, a, c)
	if !v.Certified || !v.Cached {
		t.Fatalf("second %+v", v)
	}
	// Another source under the same key is verified in full and refused.
	v = k.Check(ctx, pub, flip(a, 15, 1), c)
	if v.Certified || !errors.Is(v.Reason, ErrMismatch) {
		t.Fatalf("spoofed %+v", v)
	}
	// A cert that names another key than the publisher is refused first.
	var otherPub [PublicKeySize]byte
	copy(otherPub[:], lab.Key("other").PubKey().Compressed())
	if v := k.Check(ctx, otherPub, a, c); v.Certified || !errors.Is(v.Reason, ErrKey) {
		t.Fatalf("other publisher %+v", v)
	}
	if v := k.Check(ctx, pub, a, nil); v.Certified || !errors.Is(v.Reason, ErrParams) {
		t.Fatalf("nil %+v", v)
	}
	// Refusals are not cached; eviction keeps the bound.
	if k.Len() != 1 {
		t.Fatalf("len %d", k.Len())
	}
	for i := 0; i < 3; i++ {
		c2, a2, err := f.pub.NextAddress()
		if err != nil {
			t.Fatal(err)
		}
		if v := k.Check(ctx, pub, a2, c2); !v.Certified {
			t.Fatalf("rotated %d %+v", i, v)
		}
	}
	if k.Len() != 2 {
		t.Fatalf("len after eviction %d", k.Len())
	}
	if v := k.Check(ctx, pub, a, c); !v.Certified || v.Cached {
		t.Fatalf("evicted entry %+v", v)
	}
	k.Reset()
	if k.Len() != 0 {
		t.Fatal("reset")
	}

	// Concurrent checks agree (run with -race).
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				if v := k.Check(ctx, pub, a, c); !v.Certified {
					t.Error(v.Reason)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestOutputScriptsGuard(t *testing.T) {
	f := newFixture(t, 3, 2)
	raw := f.tx.Bytes()
	outs, err := outputScripts(raw)
	if err != nil || len(outs) != len(f.tx.Outputs) {
		t.Fatalf("%d outputs, %v", len(outs), err)
	}
	bad := [][]byte{
		nil,
		{1, 0, 0, 0},
		{1, 0, 0, 0, 0}, // no inputs (and the extended marker)
		{1, 0, 0, 0, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, // huge input count
		append(append([]byte(nil), raw...), 0),                             // trailing byte
	}
	for i, b := range bad {
		if _, err := outputScripts(b); !errors.Is(err, ErrMalformed) {
			t.Errorf("case %d: %v", i, err)
		}
	}
}

// TestOutputScriptsRefuseWideCounts holds every count and length of the
// transaction to its shortest form, as bcommon's guard and a node do: 0xfd
// 0x01 0x00 is not another way to write 1. A count that needs the wide form
// is in its shortest form there.
func TestOutputScriptsRefuseWideCounts(t *testing.T) {
	f := newFixture(t, 3, 2)
	raw := f.tx.Bytes()
	// widen rewrites the one-byte count at off as three, five or nine bytes.
	widen := func(off int, form []byte) []byte {
		n := uint64(raw[off])
		if n >= 0xfd {
			t.Fatalf("offset %d holds %#x, not a one-byte count", off, n)
		}
		w := append(append([]byte{}, raw[:off]...), form...)
		switch form[0] {
		case 0xfd:
			w = binary.LittleEndian.AppendUint16(w, uint16(n))
		case 0xfe:
			w = binary.LittleEndian.AppendUint32(w, uint32(n))
		case 0xff:
			w = binary.LittleEndian.AppendUint64(w, n)
		}
		return append(w, raw[off+1:]...)
	}
	nIn := len(f.tx.Inputs)
	script := 4 + 1 + 36 // input 0's script length
	outs := 4 + 1
	for _, in := range f.tx.Inputs {
		outs += 36 + 1 + len(*in.UnlockingScript) + 4
	}
	if nIn >= 0xfd || int(raw[outs]) != len(f.tx.Outputs) || int(raw[script]) != len(*f.tx.Inputs[0].UnlockingScript) {
		t.Fatal("the fixture's counts are not where the test reads them")
	}
	for _, c := range []struct {
		name string
		off  int
	}{{"input count", 4}, {"input script length", script}, {"output count", outs}} {
		for _, form := range [][]byte{{0xfd}, {0xfe}, {0xff}} {
			if _, err := outputScripts(widen(c.off, form)); !errors.Is(err, ErrMalformed) || !strings.Contains(err.Error(), "shortest form") {
				t.Errorf("%s in the %#x form: %v", c.name, form[0], err)
			}
		}
	}

	// 300 outputs need the three-byte count, which is then the shortest form.
	big := newFixture(t, 300, 2)
	if o, err := outputScripts(big.tx.Bytes()); err != nil || len(o) != len(big.tx.Outputs) {
		t.Fatalf("a transaction of %d outputs: %d, %v", len(big.tx.Outputs), len(o), err)
	}
}

func FuzzOutputScripts(f *testing.F) {
	fx := newFixture(f, 2, 2)
	f.Add(fx.tx.Bytes())
	f.Add([]byte{1, 0, 0, 0, 1})
	f.Fuzz(func(t *testing.T, b []byte) {
		outs, err := outputScripts(b)
		if err == nil {
			for _, s := range outs {
				if len(s) > len(b) {
					t.Fatal("script longer than input")
				}
			}
		}
		_, _, _ = findRegistration(b)
	})
}

func benchVerify(b *testing.B, outputs int) {
	f := newFixture(b, outputs, MaxModifiers)
	c, a := f.current(b)
	ctx := context.Background()
	p := Lab(labBits)
	p.Chain = f.chain.Store
	b.SetBytes(int64(len(c.Tx)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := Verify(ctx, a, c, p); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkVerifyCold is a full verification (no cache) for trees of M
// funding outputs: the transaction walk and Hash1 over the whole tree
// dominate as M grows.
func BenchmarkVerifyColdM16(b *testing.B)   { benchVerify(b, 16) }
func BenchmarkVerifyColdM1024(b *testing.B) { benchVerify(b, 1024) }
func BenchmarkVerifyColdM65536(b *testing.B) {
	benchVerify(b, carrier.MaxTreeOutputs)
}

// BenchmarkCheckCached is the router's per-packet cost once a publisher's
// address has been verified.
func BenchmarkCheckCached(b *testing.B) {
	f := newFixture(b, 16, MaxModifiers)
	c, a := f.current(b)
	var pub [PublicKeySize]byte
	copy(pub[:], f.identity.PubKey().Compressed())
	k := NewCertChecker(Lab(labBits), 0)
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

// TestHeaderBoundByChain is the regression for the chain check binding only
// the Merkle root: a header re-ground over the real root (another timestamp
// and nonce) gives another address for the same modifier and collision
// count. Without Params.Chain that address verifies (the header is free,
// costing only the work rule); with it, the header must be the chain's.
func TestHeaderBoundByChain(t *testing.T) {
	f := newFixture(t, 16, 4)
	ctx := context.Background()
	c, a := f.current(t)
	lp := Lab(labBits)
	lp.Chain = f.chain.Store

	forged := *f.header
	forged.Timestamp++
	forged.Nonce = 0
	if _, err := lab.Grind(&forged, labBits); err != nil {
		t.Fatal(err)
	}
	fc := clone(c)
	fc.Header = forged.Bytes()
	fa, err := Generate(fc)
	if err != nil {
		t.Fatal(err)
	}
	if fa == a {
		t.Fatal("forged header gave the same address")
	}
	// The free header, as the paper's rule alone leaves it.
	if err := Verify(ctx, fa, fc, Lab(labBits)); err != nil {
		t.Fatalf("root-only verification refused the forged header: %v", err)
	}
	// Bound by the chain.
	if err := Verify(ctx, fa, fc, lp); !errors.Is(err, ErrChain) {
		t.Fatalf("forged header with the chain: %v, want ErrChain", err)
	}
	k := NewCertChecker(lp, 0)
	var pub [PublicKeySize]byte
	copy(pub[:], f.identity.PubKey().Compressed())
	if v := k.Check(ctx, pub, fa, fc); v.Certified || !errors.Is(v.Reason, ErrChain) {
		t.Fatalf("checker, forged header: %+v", v)
	}
	// The real header at another height is refused too.
	wc := clone(c)
	wc.TxProof.BlockHeight--
	if err := Verify(ctx, a, wc, lp); !errors.Is(err, ErrChain) {
		t.Fatalf("real header at another height: %v, want ErrChain", err)
	}
	// A chain context already done is refused rather than consulted.
	dctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := Verify(dctx, a, c, lp); !errors.Is(err, ErrChain) {
		t.Fatalf("canceled context: %v", err)
	}
	if err := Verify(ctx, a, c, lp); err != nil {
		t.Fatal(err)
	}
}

// TestCheckerIgnoredBitsCached is the regression for the cache holding one
// exact address: every u, g and (under Lab) sec variant Verify accepts is
// answered from the cache after one cold check, whatever order they come in.
func TestCheckerIgnoredBitsCached(t *testing.T) {
	f := newFixture(t, 64, 4)
	ctx := context.Background()
	c, a := f.current(t)
	var pub [PublicKeySize]byte
	copy(pub[:], f.identity.PubKey().Compressed())
	lp := Lab(labBits)
	lp.Chain = f.chain.Store
	k := NewCertCheckerConfig(CheckerConfig{Params: lp, ColdBurst: 1})
	var variants []netip.Addr
	for s := byte(0); s <= MaxSec; s++ {
		for _, ug := range []byte{0, uBit, gBit, uBit | gBit} {
			b := a.As16()
			b[8] = s<<secShift | b[8]&hashBits | ug
			variants = append(variants, netip.AddrFrom16(b))
		}
	}
	for round := 0; round < 3; round++ {
		for i, v := range variants {
			// Verify accepts each variant, so the checker must too.
			if err := Verify(ctx, v, c, lp); err != nil {
				t.Fatalf("variant %d: Verify %v", i, err)
			}
			got := k.Check(ctx, pub, v, c)
			if !got.Certified {
				t.Fatalf("round %d variant %d: %+v", round, i, got)
			}
			if (round > 0 || i > 0) && !got.Cached {
				t.Fatalf("round %d variant %d not cached", round, i)
			}
		}
	}
	st := k.Stats()
	if st.FullVerifies != 1 || st.CertHits != 0 || st.Limited != 0 || k.Len() != 1 {
		t.Fatalf("stats %+v len %d", st, k.Len())
	}
}

func TestSecMask(t *testing.T) {
	cases := []struct {
		p    Params
		bits int
		want uint8
	}{
		{Mainnet, 31, 0},
		{Mainnet, 32, 0x01},
		{Mainnet, 43, 0x01}, // genesis
		{Mainnet, 48, 0x03},
		{Mainnet, 143, 0x7f},
		{Mainnet, 144, 0xff},
		{Lab(10), 9, 0},
		{Lab(10), 10, 0xff},
	}
	for _, tc := range cases {
		got, err := secMask(tc.bits, tc.p)
		if err != nil || got != tc.want {
			t.Errorf("rule %d bits %d: %#x %v, want %#x", tc.p.Rule, tc.bits, got, err, tc.want)
		}
		// The mask agrees with CheckWork's rule sec by sec.
		for s := uint8(0); s <= MaxSec; s++ {
			need, _ := tc.p.RequiredZeroBits(s)
			if (got&(1<<s) != 0) != (tc.bits >= need) {
				t.Errorf("rule %d bits %d sec %d disagrees", tc.p.Rule, tc.bits, s)
			}
		}
	}
	if _, err := secMask(40, Lab(0)); !errors.Is(err, ErrParams) {
		t.Fatalf("Lab(0): %v", err)
	}
}

// TestCheckerRefusalCost is the regression for refusals costing a full cold
// verification each: a known cert's refusals cost Hash1 only (no parse, no
// proofs), and past the publisher's burst they are refused before hashing,
// while the publisher's cached addresses keep passing.
func TestCheckerRefusalCost(t *testing.T) {
	f := newFixture(t, 16, 4)
	ctx := context.Background()
	c, a := f.current(t)
	var pub [PublicKeySize]byte
	copy(pub[:], f.identity.PubKey().Compressed())
	now := time.Unix(1_700_000_000, 0)
	var mu sync.Mutex
	clock := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	advance := func(d time.Duration) { mu.Lock(); now = now.Add(d); mu.Unlock() }
	lp := Lab(labBits)
	lp.Chain = f.chain.Store
	k := NewCertCheckerConfig(CheckerConfig{Params: lp, ColdBurst: 3, ColdPerSecond: 1, Now: clock})

	if v := k.Check(ctx, pub, a, c); !v.Certified || v.Cached {
		t.Fatalf("first %+v", v)
	}
	spoof := flip(a, 15, 1)
	for i := 0; i < 2; i++ {
		if v := k.Check(ctx, pub, spoof, c); v.Certified || !errors.Is(v.Reason, ErrMismatch) {
			t.Fatalf("spoof %d: %+v", i, v)
		}
	}
	for i := 0; i < 3; i++ {
		if v := k.Check(ctx, pub, spoof, c); v.Certified || !errors.Is(v.Reason, ErrRateLimited) {
			t.Fatalf("limited spoof %d: %+v", i, v)
		}
	}
	// The cached address costs no token.
	for i := 0; i < 10; i++ {
		if v := k.Check(ctx, pub, a, c); !v.Certified || !v.Cached {
			t.Fatalf("cached while limited %d: %+v", i, v)
		}
	}
	st := k.Stats()
	if st.FullVerifies != 1 || st.CertHits != 2 || st.Limited != 3 || st.Cached != 10 {
		t.Fatalf("stats %+v", st)
	}
	// A rotated address waits for a token, then passes.
	c2, a2, err := f.pub.NextAddress()
	if err != nil {
		t.Fatal(err)
	}
	if v := k.Check(ctx, pub, a2, c2); !errors.Is(v.Reason, ErrRateLimited) {
		t.Fatalf("rotated while limited: %+v", v)
	}
	advance(time.Second)
	if v := k.Check(ctx, pub, a2, c2); !v.Certified {
		t.Fatalf("rotated after refill: %+v", v)
	}
	// The bucket never holds more than the burst.
	advance(time.Hour)
	for i := 0; i < 3; i++ {
		if v := k.Check(ctx, pub, spoof, c); !errors.Is(v.Reason, ErrMismatch) {
			t.Fatalf("after refill %d: %+v", i, v)
		}
	}
	if v := k.Check(ctx, pub, spoof, c); !errors.Is(v.Reason, ErrRateLimited) {
		t.Fatalf("burst exceeded: %+v", v)
	}
	// Cheap refusals take no token.
	bad := clone(c)
	bad.CollisionCount = 3
	if v := k.Check(ctx, pub, spoof, bad); !errors.Is(v.Reason, ErrCollisionCount) {
		t.Fatalf("cc: %+v", v)
	}
	if v := k.Check(ctx, pub, netip.MustParseAddr("2001:db8:0:2::1"), c); !errors.Is(v.Reason, ErrPrefix) {
		t.Fatalf("prefix: %+v", v)
	}
	// An unlimited checker never refuses for rate.
	u := NewCertCheckerConfig(CheckerConfig{Params: lp, ColdBurst: -1})
	for i := 0; i < 20; i++ {
		if v := u.Check(ctx, pub, spoof, c); !errors.Is(v.Reason, ErrMismatch) {
			t.Fatalf("unlimited %d: %+v", i, v)
		}
	}
	if st := u.Stats(); st.FullVerifies != 1 || st.CertHits != 19 {
		t.Fatalf("unlimited stats %+v", st)
	}
}

// bigFixture is a publisher whose registering transaction is padded with one
// opaque output to exactly MaxTxBytes (BCA reads outputs, not signatures).
func bigFixture(tb testing.TB) (*fixture, *Cert, netip.Addr) {
	tb.Helper()
	f := newFixture(tb, carrier.MaxTreeOutputs, MaxModifiers)
	tx, err := transaction.NewTransactionFromBytes(f.tx.Bytes())
	if err != nil {
		tb.Fatal(err)
	}
	pad := MaxTxBytes - len(f.tx.Bytes()) - 8 - 5
	tx.AddOutput(&transaction.TransactionOutput{LockingScript: script.NewFromBytes(make([]byte, pad))})
	if n := len(tx.Bytes()); n != MaxTxBytes {
		tb.Fatalf("padded tx %d bytes", n)
	}
	h, _, err := f.chain.Mine(tx)
	if err != nil {
		tb.Fatal(err)
	}
	pub, err := NewPublisher(f.identity.PubKey(), f.tree, tx, h, testPrefix)
	if err != nil {
		tb.Fatal(err)
	}
	f.tx, f.header, f.pub = tx, h, pub
	c, a := f.current(tb)
	return f, c, a
}

// benchMiss measures a refusal of a spoofed source under a cert the checker
// has verified before, with the limiter off: the per-packet cost a spoofing
// publisher could impose without it (one Hash1 pass over the transaction).
func benchMiss(b *testing.B, f *fixture, c *Cert, a netip.Addr) {
	var pub [PublicKeySize]byte
	copy(pub[:], f.identity.PubKey().Compressed())
	p := Lab(labBits)
	p.Chain = f.chain.Store
	k := NewCertCheckerConfig(CheckerConfig{Params: p, ColdBurst: -1})
	ctx := context.Background()
	if v := k.Check(ctx, pub, a, c); !v.Certified {
		b.Fatal(v.Reason)
	}
	spoof := flip(a, 15, 1)
	b.SetBytes(int64(len(c.Tx)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if v := k.Check(ctx, pub, spoof, c); !errors.Is(v.Reason, ErrMismatch) {
			b.Fatal(v)
		}
	}
}

func BenchmarkCheckMissM65536(b *testing.B) {
	f := newFixture(b, carrier.MaxTreeOutputs, MaxModifiers)
	c, a := f.current(b)
	benchMiss(b, f, c, a)
}

func BenchmarkCheckMissMaxTx(b *testing.B) {
	f, c, a := bigFixture(b)
	benchMiss(b, f, c, a)
}

// BenchmarkVerifyColdMaxTx is a full verification at the 8 MiB bound.
func BenchmarkVerifyColdMaxTx(b *testing.B) {
	f, c, a := bigFixture(b)
	p := Lab(labBits)
	p.Chain = f.chain.Store
	ctx := context.Background()
	b.SetBytes(int64(len(c.Tx)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := Verify(ctx, a, c, p); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkCheckLimited is a spoofed source refused by the limiter at the
// 8 MiB bound: no hashing.
func BenchmarkCheckLimited(b *testing.B) {
	f, c, a := bigFixture(b)
	var pub [PublicKeySize]byte
	copy(pub[:], f.identity.PubKey().Compressed())
	p := Lab(labBits)
	p.Chain = f.chain.Store
	k := NewCertCheckerConfig(CheckerConfig{Params: p, ColdBurst: 1, ColdPerSecond: 1e-9})
	ctx := context.Background()
	if v := k.Check(ctx, pub, a, c); !v.Certified {
		b.Fatal(v.Reason)
	}
	spoof := flip(a, 15, 1)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if v := k.Check(ctx, pub, spoof, c); !errors.Is(v.Reason, ErrRateLimited) {
			b.Fatal(v)
		}
	}
}

// TestCheckerConcurrent runs checks, eviction, the limiter and Reset
// together (run with -race): every answer is certified or rate limited, and
// the caches keep their bounds.
func TestCheckerConcurrent(t *testing.T) {
	f := newFixture(t, 2, MaxModifiers)
	var pub [PublicKeySize]byte
	copy(pub[:], f.identity.PubKey().Compressed())
	var certs []*Cert
	for {
		c, _, err := f.pub.Current()
		if err != nil {
			t.Fatal(err)
		}
		certs = append(certs, c)
		if _, _, err := f.pub.NextAddress(); err != nil {
			break
		}
	}
	k := NewCertCheckerConfig(CheckerConfig{Params: Lab(labBits), Capacity: 3, CertCapacity: 2, ColdBurst: 64, ColdPerSecond: 1000})
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				c := certs[(g+j)%len(certs)]
				a, _ := Generate(c)
				v := k.Check(context.Background(), pub, a, c)
				if !v.Certified && !errors.Is(v.Reason, ErrRateLimited) {
					t.Error(v.Reason)
					return
				}
				if j%40 == 0 {
					k.Reset()
				}
				if n := k.Len(); n > 3 {
					t.Errorf("len %d over cap", n)
				}
			}
		}(g)
	}
	wg.Wait()
}
