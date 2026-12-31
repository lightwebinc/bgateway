package realtree

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/bcommon/mint"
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

// TestSheet: a sheet minted on the node is a sheet bcommon's postage
// verifier takes under the batch profile; its stamps are handed out once
// across runs; and two homes' gateways carry sealed packets over a link on
// those stamps.
func TestSheet(t *testing.T) {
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
	// A sheet carries stamps and change only: the station registers once,
	// apart from its sheets.
	if recA.SheetKey == "" {
		t.Fatalf("the record of a sheet: %+v", recA)
	}
	if tx, _ := recA.Transaction(); len(tx.Outputs) != recA.Outputs+1 {
		t.Fatalf("a sheet of %d stamps has %d outputs, want the stamps and change", recA.Outputs, len(tx.Outputs))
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

	// Two gateways over a loopback stream.
	network := sha256.Sum256([]byte("tm_bgw_lab"))
	var mu sync.Mutex
	var got [][]byte
	var srcs []*Stamps
	gw := func(h, peer *Home, deliver func([][]byte)) *link.Gateway {
		t.Helper()
		var id, pid [33]byte
		copy(id[:], h.Signer().Identity.Compressed())
		copy(pid[:], peer.Signer().Identity.Compressed())
		src := stampsOf(t, h)
		srcs = append(srcs, src)
		g, err := link.New(link.Config{
			Wallet: h.Wallet(), Originator: "bgateway", Identity: id, Peer: pid, Network: network,
			Verifier: &postage.Verifier{Headers: tr, MaxBytes: stamp.MaxProof,
				Policy: postage.Policy{MinValue: 1, MaxAge: 144, Seen: &seenMap{m: map[postage.Outpoint][32]byte{}}}},
			Stamps: src, Deliver: deliver,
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
	// covers them and the one written ahead, so a second run starts past
	// both and never repeats one.
	for _, src := range srcs {
		src.Settle()
	}
	if r := h.Trees()[0].Reserved; r != 40 {
		t.Fatalf("reserved %d, want 40: %d and the next %d, of 40", r, DefaultReserve, DefaultReserve)
	}
	dir := h.Dir()
	h.Close()
	again, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	st := stampsOf(t, again)
	if left := st.Left(); left != 0 {
		t.Fatalf("%d stamps left for the second run, want 0", left)
	}
	if _, err := st.Next(ctx); !errors.Is(err, ErrNoTree) {
		t.Fatalf("a spent sheet: %v", err)
	}
	_ = recB
}

// stampsOf is h's stamps, settled before the test's directories are removed:
// a reservation written ahead runs on its own, and a removal that meets it
// half written fails.
func stampsOf(t *testing.T, h *Home) *Stamps {
	t.Helper()
	s := h.Stamps()
	t.Cleanup(s.Settle)
	return s
}

// sheetHome is a home holding version 2 sheets of the given sizes, oldest
// first.
func sheetHome(t *testing.T, sizes ...int) (*Home, string) {
	t.Helper()
	h, f, n := fundedHome(t)
	f.AutoMine = true
	for i, size := range sizes {
		p := mintParams(size)
		p.SheetKey = &[16]byte{byte(i + 1)}
		if _, err := h.Mint(context.Background(), n, p); err != nil {
			t.Fatal(err)
		}
	}
	return h, h.Dir()
}

// TestStampsHoldOneSheet: a source that spends sheet after sheet holds the
// parse of the one it is spending, not of every sheet it spent, and each
// stamp still carries its own sheet.
func TestStampsHoldOneSheet(t *testing.T) {
	h, _ := sheetHome(t, 20, 20, 20, 20, 20)
	defer h.Close()
	ctx := context.Background()
	s := stampsOf(t, h)
	used := map[postage.Outpoint]bool{}
	var sheet string
	for i := range 100 {
		st, err := s.Next(ctx)
		if err != nil {
			t.Fatalf("stamp %d: %v", i, err)
		}
		o := postage.NewOutpoint(*st.Sheet.TxID(), st.Vout)
		id := st.Sheet.TxID().String()
		if used[o] || int(st.Vout) != i%20 || (i%20 == 0) == (id == sheet) {
			t.Fatalf("stamp %d: sheet %s output %d, after sheet %s", i, id, st.Vout, sheet)
		}
		used[o], sheet = true, id
		s.mu.Lock()
		held := len(s.txs)
		s.mu.Unlock()
		want := 1
		if i%20 == 19 {
			want = 0 // its last stamp is out
		}
		if held != want {
			t.Fatalf("after stamp %d: %d sheets held, want %d", i, held, want)
		}
	}
	if _, err := s.Next(ctx); !errors.Is(err, ErrNoTree) {
		t.Fatalf("after every stamp: %v", err)
	}
}

// TestStampsAhead: callers at once get every stamp once, and each only
// after the reservation that holds it is on disk, while the next is
// written ahead of them.
func TestStampsAhead(t *testing.T) {
	h, dir := sheetHome(t, 600)
	defer h.Close()
	ctx := context.Background()
	s := stampsOf(t, h)
	onDisk := func() int {
		raw, err := os.ReadFile(filepath.Join(dir, stampFile))
		if err != nil {
			t.Error(err)
			return 0
		}
		var ss stampState
		if err := json.Unmarshal(raw, &ss); err != nil {
			t.Error(err)
		}
		return ss.Reserved[h.st.Trees[0].Txid]
	}
	var mu sync.Mutex
	seen := map[uint32]bool{}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 70 {
				st, err := s.Next(ctx)
				if err != nil {
					t.Error(err)
					return
				}
				if d := onDisk(); int(st.Vout) >= d {
					t.Errorf("output %d handed out with %d reserved on disk", st.Vout, d)
				}
				mu.Lock()
				if seen[st.Vout] {
					t.Errorf("output %d handed out twice", st.Vout)
				}
				seen[st.Vout] = true
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	s.Settle()
	if len(seen) != 560 || onDisk() > 560+2*DefaultReserve {
		t.Fatalf("%d handed out, %d reserved", len(seen), onDisk())
	}
}

// TestStampsCrashBound: a run that ends without Release (a crash, a
// SIGKILL) leaves its reservation on disk, so the next run starts past it.
// What is lost beyond the stamps handed out is at most 2*DefaultReserve: the
// reservation in use and the one written ahead. Each write ahead lands
// before the next stamp is taken, as at a real batch spacing, so the test
// meets the worst case. Nothing is handed out twice.
func TestStampsCrashBound(t *testing.T) {
	ctx := context.Background()
	for _, taken := range []int{1, DefaultReserve - 1, DefaultReserve, DefaultReserve + 1, 2 * DefaultReserve, 100} {
		h, dir := sheetHome(t, 600)
		s := stampsOf(t, h)
		top := -1
		for range taken {
			st, err := s.Next(ctx)
			if err != nil {
				t.Fatal(err)
			}
			top = int(st.Vout)
			s.mu.Lock() // a write ahead lands before the next stamp
			s.waitLocked()
			s.mu.Unlock()
		}
		s.Settle() // as before a kill
		h.Close()
		h2, err := Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		s2 := stampsOf(t, h2)
		lost := 600 - taken - s2.Left()
		st, err := s2.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		h2.Close()
		if lost < 0 || lost > 2*DefaultReserve || int(st.Vout) <= top {
			t.Fatalf("%d taken before the crash: %d more lost (want at most %d), next output %d after %d", taken, lost, 2*DefaultReserve, st.Vout, top)
		}
		t.Logf("%d taken before the crash: %d more lost", taken, lost)
	}
}

// TestStampsSaveFails: a reservation that cannot be written hands out
// nothing, then or later, and the next run repeats no stamp.
func TestStampsSaveFails(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root writes to a read-only directory")
	}
	h, dir := sheetHome(t, 200)
	ctx := context.Background()
	s := stampsOf(t, h)
	for i := range 16 {
		st, err := s.Next(ctx)
		if err != nil || st.Vout != uint32(i) {
			t.Fatalf("stamp %d: %+v %v", i, st.Vout, err)
		}
	}
	s.mu.Lock() // two reservations on disk: the first and the one ahead
	s.waitLocked()
	s.mu.Unlock()
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	// What is on disk is handed out; the reservation written ahead of it
	// fails, and then nothing more is.
	handed := 16
	for ; handed < 200; handed++ {
		st, err := s.Next(ctx)
		if err != nil {
			if !errors.Is(err, ErrReserve) {
				t.Fatalf("read-only home: %v", err)
			}
			break
		}
		if int(st.Vout) != handed {
			t.Fatalf("stamp %d: output %d", handed, st.Vout)
		}
	}
	if handed > 2*DefaultReserve {
		t.Fatalf("%d stamps handed out on %d reserved", handed, 2*DefaultReserve)
	}
	for range 3 {
		if _, err := s.Next(ctx); !errors.Is(err, ErrReserve) {
			t.Fatalf("read-only home: %v", err)
		}
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Next(ctx); !errors.Is(err, ErrReserve) {
		t.Fatalf("a source that failed went on: %v", err)
	}
	h.Close()
	h2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer h2.Close()
	s2 := stampsOf(t, h2)
	st, err := s2.Next(ctx)
	if err != nil || st.Vout != 2*DefaultReserve {
		t.Fatalf("next run: output %d, %v; want %d, never handed out", st.Vout, err, 2*DefaultReserve)
	}
}

// TestStampsReleaseSinceVersion: a clean end gives back what it reserved
// and did not use; sheets too old are passed over; a home with a sheet
// says so in its state version; a sheet too large for its proof is refused.
func TestStampsReleaseSinceVersion(t *testing.T) {
	h, dir := sheetHome(t, 20, 20)
	ctx := context.Background()
	if h.st.Version != stateVersionSheets {
		t.Fatalf("state version %d with a sheet", h.st.Version)
	}
	p := mintParams(MaxSheetOutputs + 1)
	p.SheetKey = &[16]byte{9}
	if err := p.check(); err == nil {
		t.Fatal("a sheet over the bound was accepted")
	}

	s := stampsOf(t, h)
	for range 3 {
		if _, err := s.Next(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if s.Left() != 37 {
		t.Fatalf("left %d", s.Left())
	}
	if err := s.Release(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Next(ctx); err == nil {
		t.Fatal("a released source handed out a stamp")
	}
	h.Close()
	h2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer h2.Close()
	s2 := stampsOf(t, h2)
	if s2.Left() != 37 {
		t.Fatalf("after release: %d left, want 37", s2.Left())
	}
	// The first sheet is below the horizon: its 17 stay unused.
	if n := s2.Since(h2.st.Trees[1].Height); n != 17 || s2.Left() != 20 {
		t.Fatalf("since: %d passed over, %d left", n, s2.Left())
	}
	st, err := s2.Next(ctx)
	if err != nil || st.Sheet.TxID().String() != h2.st.Trees[1].Txid || st.Vout != 0 {
		t.Fatalf("next after since: %v", err)
	}
}

// TestMintTakesACoinThatCovers: with small change first in the pool and a
// larger coin behind it, a mint takes the one that covers the tree.
func TestMintTakesACoinThatCovers(t *testing.T) {
	h, f, n := fundedHome(t)
	f.AutoMine = true
	ctx := context.Background()
	// Spend nearly all of the one coin: its change is a few thousand sat.
	p := mintParams(8)
	p.Satoshis = (h.wallet.Pool.Balance() - 5000) / 8
	if _, err := h.Mint(ctx, n, p); err != nil {
		t.Fatal(err)
	}
	small := h.wallet.Pool.Balance()
	if small == 0 || small > 5000 {
		t.Fatalf("change %d", small)
	}
	// A second, larger coin, younger than the change.
	if _, err := h.Fund(ctx, n, 1, 0); err != nil {
		t.Fatal(err)
	}
	f.Mine(100)
	p = mintParams(64)
	p.Satoshis = 100 // 6,400 sat and a fee: more than the change holds
	if _, err := h.Mint(ctx, n, p); err != nil {
		t.Fatalf("the mint did not take the coin that covers it: %v", err)
	}
}

// TestMintCoinJustLargeEnough: a sole coin that covers the tree and its
// real fee, though not a generous estimate of the fee, still mints; so do a
// flat fee, where the estimate adds nothing, and a fee ceiling between the
// real fee and the estimate.
func TestMintCoinJustLargeEnough(t *testing.T) {
	h, f, n := fundedHome(t)
	f.AutoMine = true
	ctx := context.Background()
	// Cut the one coin down to about 10,900 sat: a one-output tree's fee is
	// learned from a first mint, then the rest is put into a second.
	p := mintParams(1)
	rec, err := h.Mint(ctx, n, p)
	if err != nil {
		t.Fatal(err)
	}
	p.Satoshis = h.wallet.Pool.Balance() - 1 - rec.Fee - 10890
	if _, err := h.Mint(ctx, n, p); err != nil {
		t.Fatal(err)
	}
	if got := h.wallet.Pool.Balance(); got < 10880 || got > 10900 || h.wallet.Pool.Count() != 1 {
		t.Fatalf("pool: %d sat in %d coins", got, h.wallet.Pool.Count())
	}
	// 64 x 100 costs about 9,855 sat; the estimate would ask for 11,520.
	p = mintParams(64)
	p.Satoshis = 100
	if _, err := h.Mint(ctx, n, p); err != nil {
		t.Fatalf("a coin that covers the tree was refused: %v", err)
	}

	// A flat fee: small change ahead of a larger coin, and the estimate no
	// help. Then a ceiling the real fee is under and the estimate over.
	if _, err := h.Fund(ctx, n, 1, 0); err != nil {
		t.Fatal(err)
	}
	f.Mine(100)
	small := h.wallet.Pool.Outputs()[0].Satoshis
	p = mintParams(1)
	p.Satoshis = small - 100 // with its fee, more than the change holds
	p.Fees = mint.Fees{Rate: mint.Rate{Sats: 1, Bytes: 100000}, Floor: 250}
	if _, err := h.Mint(ctx, n, p); err != nil {
		t.Fatalf("flat fee: %v", err)
	}
	p = mintParams(64)
	p.Fees = mint.Fees{SatPerByte: 1, Floor: 250, Max: 4500}
	if _, err := h.Mint(ctx, n, p); err != nil {
		t.Fatalf("fee ceiling: %v", err)
	}
}

// TestMintCoinOfSeveral: of small change, a coin that covers the tree's
// least cost and not its real one, a coin that covers it well, and a far
// larger coin, the mint spends the third: the smallest that is sure to do.
func TestMintCoinOfSeveral(t *testing.T) {
	h, f, n := fundedHome(t)
	f.AutoMine = true
	ctx := context.Background()
	if _, err := h.Fund(ctx, n, 3, 0); err != nil {
		t.Fatal(err)
	}
	f.Mine(100)
	sizes := func() []uint64 {
		var out []uint64
		for _, o := range h.wallet.Pool.Outputs() {
			out = append(out, o.Satoshis)
		}
		slices.Sort(out)
		return out
	}
	whole := sizes()[3]
	rec, err := h.Mint(ctx, n, mintParams(1))
	if err != nil {
		t.Fatal(err)
	}
	// Cut three of the four coins down, one mint each.
	for _, left := range []uint64{4288, 7288, 20000} {
		p := mintParams(1)
		p.Satoshis = whole - 1 - rec.Fee - left
		if _, err := h.Mint(ctx, n, p); err != nil {
			t.Fatal(err)
		}
	}
	got := sizes()
	if len(got) != 4 || got[0] > 4300 || got[1] < 7200 || got[1] > 7300 || got[2] < 19900 || got[2] > 20100 || got[3] != whole {
		t.Fatalf("pool before: %v", got)
	}
	// 64 x 100 costs about 9,855 sat: its least cost is 6,651.
	p := mintParams(64)
	p.Satoshis = 100
	if _, err := h.Mint(ctx, n, p); err != nil {
		t.Fatal(err)
	}
	after := sizes()
	if len(after) != 4 || after[0] != got[0] || after[3] != whole || !slices.Contains(after, got[1]) || slices.Contains(after, got[2]) {
		t.Fatalf("pool after: %v, before %v", after, got)
	}
	// No coin large enough: the refusal says how much is wanted.
	p = mintParams(1)
	p.Satoshis = whole
	if _, err := h.Mint(ctx, n, p); !errors.Is(err, bwallet.ErrNoSpendable) || !strings.Contains(err.Error(), "at least") {
		t.Fatalf("no coin: %v", err)
	}
}

// TestStampFile: reservations go to the small stamp file and leave the
// state file alone after the first; the next run reads them from it; a
// home whose stamp file is gone, or holds less than the state file, is
// refused; a clean end writes both.
func TestStampFile(t *testing.T) {
	const r = DefaultReserve
	h, dir := sheetHome(t, 200)
	ctx := context.Background()
	state := filepath.Join(dir, stateFile)
	s := stampsOf(t, h)
	if _, err := s.Next(ctx); err != nil {
		t.Fatal(err)
	}
	if h.st.Version != stateVersionStampFile {
		t.Fatalf("state version %d with a stamp file", h.st.Version)
	}
	before, err := os.ReadFile(state)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i < r+8; i++ { // three reservations in all: the first, and two ahead
		if st, err := s.Next(ctx); err != nil || int(st.Vout) != i {
			t.Fatalf("stamp %d: output %d, %v", i, st.Vout, err)
		}
	}
	s.Settle()
	after, err := os.ReadFile(state)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("the state file was written for a reservation: %v", err)
	}
	onDisk := func() int {
		raw, err := os.ReadFile(state)
		if err != nil {
			t.Fatal(err)
		}
		var st struct {
			Trees []TreeRecord `json:"trees"`
		}
		if err := json.Unmarshal(raw, &st); err != nil || len(st.Trees) != 1 {
			t.Fatalf("state file: %v", err)
		}
		return st.Trees[0].Reserved
	}
	if got := onDisk(); got != r {
		t.Fatalf("the state file holds %d reserved, want the first reservation alone", got)
	}
	// The run ends without a release: the next starts past all it reserved.
	h.Close()
	h2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	s2 := stampsOf(t, h2)
	if st, err := s2.Next(ctx); err != nil || st.Vout != 3*r {
		t.Fatalf("next run: output %d, %v; want %d", st.Vout, err, 3*r)
	}
	// A clean end: the unused part of the reservation is given back, and
	// both files hold what was handed out.
	if err := s2.Release(); err != nil {
		t.Fatal(err)
	}
	h2.Close()
	if got := onDisk(); got != 3*r+1 {
		t.Fatalf("the state file holds %d reserved after a release, want %d", got, 3*r+1)
	}
	h3, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	s3 := stampsOf(t, h3)
	if st, err := s3.Next(ctx); err != nil || st.Vout != 3*r+1 {
		t.Fatalf("after a release: output %d, %v; want %d", st.Vout, err, 3*r+1)
	}
	s3.Settle()
	h3.Close()
	// A stamp file that holds less than the state file is not this home's.
	txid := h3.st.Trees[0].Txid
	for _, bad := range []string{
		`{"version":2,"reserved":{}}`, `{`, `{"version":1}`, `{"version":1,"reserved":{}}`,
		`{"version":1,"reserved":{"` + txid + `":` + strconv.Itoa(3*r) + `}}`, `{"version":1,"reserved":{"` + txid + `":-1}}`,
	} {
		if err := os.WriteFile(filepath.Join(dir, stampFile), []byte(bad), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dir); err == nil {
			t.Fatalf("a home with stamp file %q opened", bad)
		}
	}
	if err := os.Remove(filepath.Join(dir, stampFile)); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir); err == nil || !strings.Contains(err.Error(), stampFile) {
		t.Fatalf("a home without its stamp file: %v", err)
	}
}

// TestStampsSettleRefuses: after Settle no stamp is handed out, so no
// write can begin once the home is closed.
func TestStampsSettleRefuses(t *testing.T) {
	h, _ := sheetHome(t, 600)
	defer h.Close()
	ctx := context.Background()
	s := stampsOf(t, h)
	if _, err := s.Next(ctx); err != nil {
		t.Fatalf("Next before Settle: %v", err)
	}
	s.Settle()
	if _, err := s.Next(ctx); err == nil {
		t.Fatal("Next after Settle handed out a stamp")
	}
}
