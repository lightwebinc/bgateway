package main

import (
	"context"
	"encoding/hex"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"testing"

	"github.com/bsv-blockchain/go-sdk/block"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/lightwebinc/bcommon/bca"
	"github.com/lightwebinc/bcommon/headerwork"
)

// The station registration a BRC-100 desktop wallet signed and paid on
// mainnet on 2026-12-22 (bgw-pub register), mined at height 980969. These
// are real-chain artifacts: they stay in this private repository and are
// never copied to public code or vectors.
const (
	mainnetHeight   = 980969
	mainnetBlock    = "0000000000000000096c19ca33427cdc092026ef4d3031ecd3be23b05c807de7"
	mainnetTxid     = "2d1f94d38f8a6a18126d2f0b418e00785e78d313363dd474dae909a48124692b"
	mainnetIdentity = "03a116f010c0918b1fa60b20092eb281356590055cd16e52117e6d0edc8be6e68c"
)

// TestMainnetRegistration checks two of that registration's certificates
// under the paper's rule against the real header: the work a mainnet block
// carries, sec read from the address, and every refusal that a changed
// address, key or chain must bring.
func TestMainnetRegistration(t *testing.T) {
	ctx := context.Background()
	kb, _ := hex.DecodeString(mainnetIdentity)
	key, err := ec.PublicKeyFromBytes(kb)
	if err != nil {
		t.Fatal(err)
	}
	for file, want := range map[string]string{
		"cert-0.bin": "2001:db8:0:1:50e1:2532:49ec:7f92",
		"cert-7.bin": "2001:db8:0:1:489a:85cf:d8e8:46a0",
	} {
		raw, err := os.ReadFile(filepath.Join("testdata", "mainnet-980969", file))
		if err != nil {
			t.Fatal(err)
		}
		c, err := bca.ParseCert(raw, 0)
		if err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		hdr, err := block.NewHeaderFromBytes(c.Header[:])
		if err != nil {
			t.Fatal(err)
		}
		if got := hdr.Hash().String(); got != mainnetBlock {
			t.Fatalf("%s: the header hashes to %s", file, got)
		}
		if c.TxProof.BlockHeight != mainnetHeight || chainhash.DoubleHashH(c.Tx).String() != mainnetTxid {
			t.Fatalf("%s: height %d, txid %s", file, c.TxProof.BlockHeight, chainhash.DoubleHashH(c.Tx))
		}
		store := headerwork.NewStore()
		store.RegisterHeader(mainnetHeight, hdr)
		params := bca.Mainnet(bca.FromStore(store))
		addr, err := bca.Generate(c)
		if err != nil || addr != netip.MustParseAddr(want) {
			t.Fatalf("%s: address %v, %v; want %s", file, addr, err, want)
		}
		if sec := bca.AddressSec(addr); sec != 2 {
			t.Fatalf("%s: sec %d, want 2", file, sec)
		}
		if err := bca.Verify(ctx, addr, key, c, params); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		// The same address claiming more work than the block carried.
		a := addr.As16()
		a[8] = a[8]&0x1f | 7<<5
		if err := bca.Verify(ctx, netip.AddrFrom16(a), key, c, params); !errors.Is(err, bca.ErrWork) {
			t.Fatalf("%s: sec 7 claimed: %v", file, err)
		}
		// Another interface identifier.
		a = addr.As16()
		a[15] ^= 1
		if err := bca.Verify(ctx, netip.AddrFrom16(a), key, c, params); !errors.Is(err, bca.ErrMismatch) {
			t.Fatalf("%s: another interface id: %v", file, err)
		}
		// A chain that holds another header at that height.
		other := *hdr
		other.Nonce++
		wrong := headerwork.NewStore()
		wrong.RegisterHeader(mainnetHeight, &other)
		if err := bca.Verify(ctx, addr, key, c, bca.Mainnet(bca.FromStore(wrong))); !errors.Is(err, bca.ErrChain) {
			t.Fatalf("%s: another chain: %v", file, err)
		}
		// Without its acceptance the certificate proves nothing.
		bare := *c
		bare.Acceptance = nil
		if err := bca.Verify(ctx, addr, key, &bare, params); !errors.Is(err, bca.ErrAcceptance) {
			t.Fatalf("%s: no acceptance: %v", file, err)
		}
	}
}
