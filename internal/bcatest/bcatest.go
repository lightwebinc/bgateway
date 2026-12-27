// Package bcatest makes certified-address certificates (document C) for
// tests: a registration mined in a header of a test store.
package bcatest

import (
	"bytes"
	"context"
	"net/netip"
	"testing"

	"github.com/bsv-blockchain/go-sdk/block"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/bca"
	"github.com/lightwebinc/bcommon/headerwork"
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

// Certs registers n modifiers for w under pfx in a block of store's at
// height, and returns the certificate and address of each: test
// certificates under the lab work rule of a regtest header.
func Certs(t testing.TB, w wallet.Interface, orig string, store *headerwork.Store, height uint32, pfx netip.Prefix, n int) ([][]byte, []netip.Addr) {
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
