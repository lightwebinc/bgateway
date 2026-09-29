package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"net/netip"
	"os"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bgateway/internal/bca"
	"github.com/lightwebinc/bgateway/internal/lab"
)

// fixturePath is one grind's recorded result (seed 1, difficulty 1), written
// by `go run ./cmd/bgw-bca-mainnet -fixture ...`.
const fixturePath = "testdata/difficulty1.json"

func loadFixture(t *testing.T) fixture {
	t.Helper()
	f, err := readFixture(fixturePath)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// The recorded header meets difficulty 1 and the paper's mainnet rule, from
// the recorded bytes alone (the tree, header and BUMP as a descriptor would
// carry them).
func TestRecordedHeaderPassesMainnet(t *testing.T) {
	ctx := context.Background()
	f := loadFixture(t)
	header := unhex(t, f.Header)
	h, err := f.header()
	if err != nil {
		t.Fatal(err)
	}
	if h.Bits != bca.DifficultyOneBits {
		t.Fatalf("recorded nBits %#08x, want difficulty 1", h.Bits)
	}
	target, _ := lab.TargetFromBits(h.Bits)
	if !lab.MeetsTarget(h.Hash(), target) || lab.LeadingZeroBits(h.Hash()) < 32 || lab.LeadingZeroBits(h.Hash()) != f.ZeroBits {
		t.Fatalf("recorded header %s does not meet difficulty 1", h.Hash())
	}
	if sec, err := bca.Sec(h.Bits); err != nil || sec != 0 {
		t.Fatalf("sec %d %v", sec, err)
	}
	bump, err := transaction.NewMerklePathFromBinary(unhex(t, f.BUMP))
	if err != nil {
		t.Fatal(err)
	}
	// The modifiers are the seed's; everything else is the recorded bytes.
	s, err := newScenario(f.Seed, f.Depth, f.Outputs)
	if err != nil {
		t.Fatal(err)
	}
	mp, err := s.mods.Proof(0)
	if err != nil {
		t.Fatal(err)
	}
	c := &bca.Cert{
		Modifier:      s.mods.Modifier(0),
		PublicKey:     s.id.PubKey().Compressed(),
		Tx:            unhex(t, f.Tree),
		Header:        header,
		Prefix:        prefix,
		TxProof:       bump,
		ModifierProof: mp,
	}
	addr, err := bca.Generate(c)
	if err != nil {
		t.Fatal(err)
	}
	if addr.String() != f.Address || bca.AddressSec(addr) != 0 {
		t.Fatalf("address %s, recorded %s", addr, f.Address)
	}
	if err := bca.Verify(ctx, addr, c, bca.Mainnet); err != nil {
		t.Fatalf("Mainnet refused the recorded difficulty-1 address: %v", err)
	}

	// The same address claiming sec 1 needs 48 zero bits, which the header
	// does not have (unless the grind was very lucky, which the recorded
	// count rules out).
	if f.ZeroBits < 48 {
		a := addr.As16()
		a[8] |= 1 << 5
		sec1 := netip.AddrFrom16(a)
		if err := bca.Verify(ctx, sec1, c, bca.Mainnet); !errors.Is(err, bca.ErrWork) {
			t.Fatalf("sec 1 variant: %v, want ErrWork", err)
		}
	}

	// A lab header over the same block (regtest bits, a few zero bits) is
	// refused for its work, for the same address and for its own.
	lh, err := labHeader(h, 8)
	if err != nil {
		t.Fatal(err)
	}
	if lh.MerkleRoot != h.MerkleRoot || lab.LeadingZeroBits(lh.Hash()) >= 32 {
		t.Fatalf("lab header %s", lh.Hash())
	}
	lc := *c
	lc.Header = lh.Bytes()
	if err := bca.Verify(ctx, addr, &lc, bca.Mainnet); !errors.Is(err, bca.ErrWork) {
		t.Fatalf("same address under a lab header: %v, want ErrWork", err)
	}
	laddr, err := bca.Generate(&lc)
	if err != nil {
		t.Fatal(err)
	}
	if err := bca.Verify(ctx, laddr, &lc, bca.Lab(8)); err != nil {
		t.Fatalf("lab address under Lab(8): %v", err)
	}
	if err := bca.Verify(ctx, laddr, &lc, bca.Mainnet); !errors.Is(err, bca.ErrWork) {
		t.Fatalf("lab address under Mainnet: %v, want ErrWork", err)
	}
}

// The seed rebuilds exactly the recorded tree, BUMP and block root, and the
// recorded header lands on that chain, so the chain check passes too.
func TestSeedRebuildsRecordedBlock(t *testing.T) {
	ctx := context.Background()
	f := loadFixture(t)
	s, err := newScenario(f.Seed, f.Depth, f.Outputs)
	if err != nil {
		t.Fatal(err)
	}
	if got := hex.EncodeToString(s.tree.Bytes()); got != f.Tree {
		t.Fatal("the seed builds another tree than the recorded one")
	}
	h, err := s.mine(finishFromFixture(f))
	if err != nil {
		t.Fatal(err)
	}
	if hex.EncodeToString(s.tree.MerklePath.Bytes()) != f.BUMP || h.MerkleRoot.String() != f.BlockRoot || s.tree.MerklePath.BlockHeight != f.Height {
		t.Fatal("the seed builds another BUMP, block root or height than the recorded ones")
	}
	c, err := s.cert(h.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	addr, err := bca.Generate(c)
	if err != nil {
		t.Fatal(err)
	}
	p := bca.Mainnet
	p.Chain = s.chain.Store
	if err := bca.Verify(ctx, addr, c, p); err != nil {
		t.Fatalf("Mainnet with the chain check: %v", err)
	}
	// Another header over the same root is not the chain's.
	o := *h
	o.Nonce++
	oc := *c
	oc.Header = o.Bytes()
	if err := bca.Verify(ctx, addr, &oc, p); !errors.Is(err, bca.ErrChain) {
		t.Fatalf("regrounded header: %v, want ErrChain", err)
	}
}

// The command end to end from the recorded header: no grind.
func TestRunFromFixture(t *testing.T) {
	var out, errb bytes.Buffer
	if code := run(context.Background(), []string{"-from", fixturePath}, &out, &errb); code != 0 {
		t.Fatalf("exit %d\n%s\n%s", code, out.String(), errb.String())
	}
	for _, want := range []string{"Mainnet        VERIFIED", "Mainnet+chain  VERIFIED", "same address, lab header, Mainnet  REFUSED", "sec            0", "ok=true"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("output lacks %q:\n%s", want, out.String())
		}
	}
	if code := run(context.Background(), []string{"-from", "testdata/missing.json"}, &out, &errb); code != 2 {
		t.Fatalf("missing fixture: exit %d", code)
	}
}

// With BGW_GRIND=1, grind difficulty 1 from the recorded seed on every core
// (about 2^32 hashes on average; this seed's match is earlier) and check the
// grind reproduces the recorded header exactly.
func TestGrindReproducesFixture(t *testing.T) {
	if os.Getenv("BGW_GRIND") != "1" {
		t.Skip("set BGW_GRIND=1 to grind a difficulty-1 header")
	}
	f := loadFixture(t)
	s, err := newScenario(f.Seed, f.Depth, f.Outputs)
	if err != nil {
		t.Fatal(err)
	}
	h, _, res, err := s.chain.MineTarget(context.Background(), s.tree, bca.DifficultyOneBits, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%d hashes by %d workers in %v (%.2f Mhash/s), index %d", res.Hashes, res.Workers, res.Elapsed, res.Rate()/1e6, res.Index)
	if hex.EncodeToString(h.Bytes()) != f.Header || res.Index != f.Index {
		t.Fatalf("grind found %x at index %d, recorded %s at %d", h.Bytes(), res.Index, f.Header, f.Index)
	}
	c, err := s.cert(h.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	addr, err := bca.Generate(c)
	if err != nil {
		t.Fatal(err)
	}
	if err := bca.Verify(context.Background(), addr, c, bca.Mainnet); err != nil {
		t.Fatal(err)
	}
}
