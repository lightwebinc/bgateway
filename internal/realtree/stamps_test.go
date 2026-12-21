package realtree

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bcommon/verify"

	"github.com/lightwebinc/bgateway/internal/link"
	"github.com/lightwebinc/bgateway/internal/stamp"
)

type seenMap struct {
	mu sync.Mutex
	m  map[postage.Outpoint][32]byte
}

func (s *seenMap) Lookup(o postage.Outpoint) ([32]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.m[o]
	return c, ok
}
func (s *seenMap) Add(o postage.Outpoint, c [32]byte, _ uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.m[o]; !ok {
		s.m[o] = c
	}
	return nil
}
func (*seenMap) Sync() error   { return nil }
func (*seenMap) Floor() uint32 { return 0 }

// TestSheetV2: a version 2 sheet minted on the node is a sheet bcommon's
// postage verifier takes under the batch profile; its stamps are handed out
// once across runs; the version 1 source leaves it alone; and two homes'
// gateways carry sealed packets over a link on those stamps.
func TestSheetV2(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h, f, n := fundedHome(t)
	f.AutoMine = true
	// A second home on the same chain.
	h2, err := Init(homeDir(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h2.Close)
	if _, err := h2.Fund(ctx, n, 1, 0); err != nil {
		t.Fatal(err)
	}
	f.Mine(100)

	tr := &goldentest.Tracker{Roots: map[uint32]string{}}
	mintV2 := func(h *Home, b byte, outputs int) *TreeRecord {
		t.Helper()
		p := mintParams(outputs)
		p.SheetKey = &[16]byte{b, 1, 2, 3}
		rec, err := h.Mint(ctx, n, p)
		if err != nil {
			t.Fatal(err)
		}
		tx, err := rec.Transaction()
		if err != nil {
			t.Fatal(err)
		}
		root, err := tx.MerklePath.ComputeRoot(tx.TxID())
		if err != nil {
			t.Fatal(err)
		}
		tr.Roots[rec.Height] = root.String()
		tr.Tip = max(tr.Tip, rec.Height+1)
		return rec
	}
	recA, recB := mintV2(h, 0xa1, 40), mintV2(h2, 0xb2, 8)
	if recA.SheetKey == "" || recA.Address == "" {
		t.Fatalf("the record of a version 2 sheet: %+v", recA)
	}

	// The shared verifier takes the sheet and counts its stamps.
	tx, _ := recA.Transaction()
	proof, err := tx.AtomicBEEF(false)
	if err != nil {
		t.Fatal(err)
	}
	v := &postage.Verifier{Headers: tr, MaxBytes: stamp.MaxProof, Policy: postage.Policy{MinValue: 1}}
	held, code, why := v.AddSheet(ctx, proof, stamp.Profile())
	if code != verify.Verified || len(held.Stamps()) != 40 {
		t.Fatalf("AddSheet: %s (%s)", code, why)
	}
	// The version 1 source does not spend it.
	if _, err := h.Source().NextTree(ctx); !errors.Is(err, ErrNoTree) {
		t.Fatalf("the version 1 source took a version 2 sheet: %v", err)
	}

	// Two gateways over a loopback stream.
	network := sha256.Sum256([]byte("tm_bgw_lab"))
	var mu sync.Mutex
	var got [][]byte
	gw := func(h, peer *Home, deliver func([][]byte)) *link.Gateway {
		t.Helper()
		var id, pid [33]byte
		copy(id[:], h.Signer().Identity.Compressed())
		copy(pid[:], peer.Signer().Identity.Compressed())
		g, err := link.New(link.Config{
			Wallet: h.Wallet(), Originator: "bgateway", Identity: id, Peer: pid, Network: network,
			Verifier: &postage.Verifier{Headers: tr, MaxBytes: stamp.MaxProof,
				Policy: postage.Policy{MinValue: 1, MaxAge: 144, Seen: &seenMap{m: map[postage.Outpoint][32]byte{}}}},
			Stamps: h.Stamps(), Deliver: deliver,
		})
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	ga := gw(h, h2, func([][]byte) {})
	gb := gw(h2, h, func(p [][]byte) { mu.Lock(); got = append(got, p...); mu.Unlock() })
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	acc := make(chan net.Conn, 1)
	go func() { c, _ := ln.Accept(); acc <- c }()
	ca, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = ga.Run(ctx, ca) }()
	go func() { _ = gb.Run(ctx, <-acc) }()
	wait := func(what string, ok func() bool) {
		t.Helper()
		for i := 0; i < 500; i++ {
			if ok() {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for %s (a: %d offers, b refused %d, stale %d)", what,
			ga.Counters.Offers.Load(), gb.Counters.Refused.Load(), gb.Counters.Stale.Load())
	}
	wait("both offers", func() bool { return ga.Counters.Offers.Load() == 1 && gb.Counters.Offers.Load() == 1 })
	pkt := bytes.Repeat([]byte{0x60}, 1280)
	for i := 0; i < 3; i++ {
		if err := ga.Send(ctx, [][]byte{pkt}, 0); err != nil {
			t.Fatal(err)
		}
	}
	wait("three packets", func() bool { mu.Lock(); defer mu.Unlock(); return len(got) == 3 })
	if !bytes.Equal(got[2], pkt) {
		t.Fatal("what arrived is not what was sent")
	}
	cancel()

	// Four stamps went (an offer and three batches); the reservation on disk
	// covers them, so a second run starts past it and never repeats one.
	if r := h.Trees()[0].Reserved; r != DefaultReserve {
		t.Fatalf("reserved %d, want %d", r, DefaultReserve)
	}
	dir := h.Dir()
	h.Close()
	again, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	st := again.Stamps()
	if left := st.Left(); left != 40-DefaultReserve {
		t.Fatalf("%d stamps left for the second run, want %d", left, 40-DefaultReserve)
	}
	first, err := st.Next(ctx)
	if err != nil || int(first.Vout) != DefaultReserve || first.Key != [16]byte{0xa1, 1, 2, 3} {
		t.Fatalf("the second run's first stamp: output %d, %v", first.Vout, err)
	}
	for i := DefaultReserve + 1; i < 40; i++ {
		if s, err := st.Next(ctx); err != nil || int(s.Vout) != i {
			t.Fatalf("stamp %d: output %d, %v", i, s.Vout, err)
		}
	}
	if _, err := st.Next(ctx); !errors.Is(err, ErrNoTree) {
		t.Fatalf("a spent sheet: %v", err)
	}
	_ = recB
}
