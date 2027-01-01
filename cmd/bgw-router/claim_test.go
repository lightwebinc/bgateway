package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/fabric"
	"github.com/lightwebinc/bgateway/internal/stamp"
	"github.com/lightwebinc/bgateway/internal/treesource"
)

var plainPkt = udp6("[2001:db8:1::10]:4000", "[2001:db8:2::20]:5000", 64, "a batch")

// spoiled is a batch of p's on stamp vout, sheet left out, with one change
// made to its carrier after it was signed.
func (p *pub2) spoiled(t testing.TB, st fabric.Stamp, vout uint32, change func(us []byte, sheet *chainhash.Hash)) []byte {
	t.Helper()
	tx, _, _, err := carrier.DecodeBEEFWithID(p.object(t, st, vout, topic, false, plainPkt), carrier.MaxObjectOpen)
	if err != nil {
		t.Fatal(err)
	}
	us, sheet := append([]byte{}, *tx.Inputs[0].UnlockingScript...), *tx.Inputs[0].SourceTXID
	change(us, &sheet)
	tx.Inputs[0].UnlockingScript, tx.Inputs[0].SourceTXID = (*script.Script)(&us), &sheet
	tx.Inputs[0].SourceTransaction = nil
	obj, err := carrier.BEEFTxidOnly(tx)
	if err != nil {
		t.Fatal(err)
	}
	return deliver(t, obj)
}

// counted is a sheet source that counts what it is asked for.
func counted(t *testing.T, sheets ...fabric.Stamp) (string, *atomic.Int64) {
	t.Helper()
	proofs := map[string][]byte{}
	for _, st := range sheets {
		b, err := st.Sheet.AtomicBEEF(false)
		if err != nil {
			t.Fatal(err)
		}
		proofs["/tree/"+st.Sheet.TxID().String()] = b
	}
	var asked atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		asked.Add(1)
		b, ok := proofs[q.URL.Path]
		if !ok {
			http.NotFound(w, q)
			return
		}
		_, _ = w.Write(b)
	}))
	t.Cleanup(srv.Close)
	return srv.URL, &asked
}

// TestForgedBatchesTakeNoRoom: records forged under the listed key, each
// naming a sheet of its own, are refused as claims: none parks, nothing is
// fetched for them, and the publisher's own batch, waiting in a park they
// would have filled, goes out when its sheet comes.
func TestForgedBatchesTakeNoRoom(t *testing.T) {
	p := newPub2(t, 0x2b)
	st := p.sheet(t, 8)
	url, asked := counted(t)
	r, recv := router2(t, p, func(c *config) {
		c.treeFetchURL, c.treeFetchAttempts, c.parkMax = url, 1, 2
		c.parkMaxAge = time.Minute
	})
	ctx := context.Background()
	r.Handle(ctx, p.delivery(t, st, 0, false, plainPkt))
	wait2(t, r, "bgw_router_park_batches 1", "bgw_router_sheet_fetch_errors_total 1")
	const flood = 200
	for i := range flood {
		r.Handle(ctx, p.spoiled(t, st, 1, func(us []byte, sheet *chainhash.Hash) {
			if i%2 == 0 {
				us[10] ^= 1 // the signature
			} else {
				sheet[0], sheet[1] = byte(i), 0xaa // the sheet it names
			}
		}))
	}
	wait2(t, r, `bgw_router_refused_total{reason="claim"} 200`, `bgw_router_refused_total{reason="park_full"} 0`,
		"bgw_router_parked_total 1", "bgw_router_park_batches 1", "bgw_router_sheets_held 0", "bgw_router_sheet_fetches_total 1")
	if n := asked.Load(); n != 1 {
		t.Fatalf("the source was asked %d times, want once", n)
	}
	r.Handle(ctx, p.delivery(t, st, 2, true, plainPkt))
	recv(2)
	wait2(t, r, "bgw_router_accepted_total 2", "bgw_router_park_released_total 1")
}

// TestForgedSheetsAreNotHeld: a mined sheet of a stranger's own, shown under
// the listed publisher's name, is not held.
func TestForgedSheetsAreNotHeld(t *testing.T) {
	p := newPubWith(t, nil, 0x2c, 4)
	thief := newPubWith(t, p, 0x2d, 4)
	r, _ := router2(t, p.pub2, nil)
	thief.id = p.id // its key, p's name
	r.Handle(context.Background(), thief.delivery(t, 0, 1, true, plainPkt))
	r.Handle(context.Background(), p.forged(t, 0, 1, plainPkt))
	wait2(t, r, `bgw_router_refused_total{reason="claim"} 2`, "bgw_router_sheets_held 0", "bgw_router_accepted_total 0")
}

// TestReplayedCarrierParksOnce: a genuine batch shown again and again while
// its sheet is missing waits once, and goes out once.
func TestReplayedCarrierParksOnce(t *testing.T) {
	p := newPub2(t, 0x2e)
	st := p.sheet(t, 8)
	r, recv := router2(t, p, func(c *config) { c.parkMaxAge = time.Minute })
	ctx := context.Background()
	rec := p.delivery(t, st, 0, false, plainPkt)
	for range 20 {
		r.Handle(ctx, append([]byte{}, rec...))
	}
	wait2(t, r, "bgw_router_parked_total 1", "bgw_router_park_batches 1", `bgw_router_refused_total{reason="duplicate"} 19`)
	r.Handle(ctx, p.delivery(t, st, 1, true, plainPkt))
	recv(2)
	wait2(t, r, "bgw_router_accepted_total 2", "bgw_router_park_batches 0", `bgw_router_refused_total{reason="duplicate"} 19`)
}

// restarted is a config for p with a record of stamps used, and so a sheets
// file beside it.
func restarted(t *testing.T, p *pub2) config {
	t.Helper()
	sink := listenUDP(t)
	return with(func(c *config) {
		c.policy, c.headers, c.emit = p.policyFile(t, plainSrc), p.headersFile(t), "udp:"+sink.LocalAddr().String()
		c.stampsLog = filepath.Join(t.TempDir(), "stamps.log")
	})
}

// TestRestartKeepsSheets: after a restart a batch that leaves its sheet out
// is taken at once.
func TestRestartKeepsSheets(t *testing.T) {
	p := newPub2(t, 0x2f)
	st := p.sheet(t, 8)
	c := restarted(t, p)
	ctx := context.Background()
	r, err := build(c, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	r.Handle(ctx, p.delivery(t, st, 0, true, plainPkt))
	closeIntake(r, c)
	_ = r.out.Close()
	fi, err := os.Stat(c.stampsLog + sheetsFile)
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("the sheets file: %v, %v", fi, err)
	}
	if r, err = build(c, io.Discard); err != nil {
		t.Fatal(err)
	}
	defer func() { closeIntake(r, c); _ = r.out.Close() }()
	r.Handle(ctx, p.delivery(t, st, 1, false, plainPkt))
	wait2(t, r, "bgw_router_sheets_loaded_total 1", "bgw_router_accepted_total 1", "bgw_router_parked_total 0")
}

// TestBadSheetsFileNeverStopsAStart: whatever lies at the sheets file's
// path, the router starts, holds nothing it did not check, and takes a batch
// that brings its sheet.
func TestBadSheetsFileNeverStopsAStart(t *testing.T) {
	p := newPub2(t, 0x30)
	st := p.sheet(t, 8)
	c := restarted(t, p)
	ctx := context.Background()
	r, err := build(c, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	r.Handle(ctx, p.delivery(t, st, 0, true, plainPkt))
	closeIntake(r, c)
	_ = r.out.Close()
	path := c.stampsLog + sheetsFile
	good, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	flipped := bytes.Clone(good)
	flipped[len(flipped)-40] ^= 1
	for i, tc := range []struct {
		name string
		put  func() error
	}{
		{"empty", func() error { return os.WriteFile(path, nil, 0o600) }},
		{"cut short", func() error { return os.WriteFile(path, good[:len(good)/2], 0o600) }},
		{"changed", func() error { return os.WriteFile(path, flipped, 0o600) }},
		{"noise", func() error { return os.WriteFile(path, bytes.Repeat([]byte{0xff}, 1<<16), 0o600) }},
		{"a directory", func() error { return errors.Join(os.Remove(path), os.Mkdir(path, 0o700)) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.put(); err != nil {
				t.Fatal(err)
			}
			r, err := build(c, io.Discard)
			if err != nil {
				t.Fatalf("the router did not start: %v", err)
			}
			defer func() { closeIntake(r, c); _ = r.out.Close() }()
			if text := metrics2(r); !metric(t, text, "bgw_router_sheets_held 0") || !metric(t, text, "bgw_router_sheets_loaded_total 0") ||
				metric(t, text, "bgw_router_sheets_load_refused_total 0") {
				t.Fatalf("a bad sheets file:\n%s", text)
			}
			r.Handle(ctx, p.delivery(t, st, uint32(i+1), true, plainPkt)) //nolint:gosec // small
			wait2(t, r, "bgw_router_accepted_total 1")
		})
	}
}

// TestRestartOnNewHeadersDropsTheSheet: the headers file is read at start
// alone. A router started again with a file in which a reorg took a sheet's
// block does not hold the sheet, and its batches wait for it to be shown.
func TestRestartOnNewHeadersDropsTheSheet(t *testing.T) {
	p := newPub2(t, 0x31)
	st := p.sheet(t, 8)
	c := restarted(t, p)
	c.sheetsEvery = 5 * time.Millisecond
	r, err := build(c, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	r.Handle(ctx, p.delivery(t, st, 0, true, plainPkt))
	wait2(t, r, "bgw_router_accepted_total 1", "bgw_router_sheets_held 1")
	waitFor(t, "the sheets file", func() bool { fi, err := os.Stat(c.stampsLog + sheetsFile); return err == nil && fi.Size() > 0 })
	closeIntake(r, c)
	_ = r.out.Close()
	other := chainhash.Hash{0xee}
	writeFile(t, c.headers, []byte("900 "+other.String()+"\n"))
	if r, err = build(c, io.Discard); err != nil {
		t.Fatal(err)
	}
	defer func() { closeIntake(r, c); _ = r.out.Close() }()
	wait2(t, r, "bgw_router_sheets_held 0", "bgw_router_sheets_loaded_total 0", "bgw_router_sheets_load_refused_total 1")
	r.Handle(ctx, p.delivery(t, st, 1, false, plainPkt))
	wait2(t, r, "bgw_router_accepted_total 0", "bgw_router_parked_total 1")
}

// moving is a header source whose blocks and tip the test sets while the
// router asks.
type moving struct {
	mu    sync.Mutex
	roots map[uint32]string
	tip   uint32
}

func (m *moving) set(tip uint32, roots map[uint32]string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tip, m.roots = tip, roots
}

func (m *moving) IsValidRootForHeight(_ context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.roots[height] == root.String(), nil
}

func (m *moving) CurrentHeight(context.Context) (uint32, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.tip, nil
}

// TestUsedStampStaysUsedAcrossAReorg: a stamp used on a sheet that a reorg
// then put in a later block is refused for as long as the sheet is young
// enough where it now lies: at once, after the record of the stamp was
// dropped as old, and when the sheet was in no block for long.
func TestUsedStampStaysUsedAcrossAReorg(t *testing.T) {
	for _, later := range []uint32{903, 960, 1100, 1300} {
		p := newPub2(t, 0x32)
		st := p.sheet(t, 4) // height 900
		root := p.roots[900]
		c := restarted(t, p)
		c.stampsMaxAge, c.stampsPruneEvery = 144, time.Hour
		r, err := build(c, io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		closeIntake(r, c)
		hs := &moving{}
		hs.set(901, map[uint32]string{900: root})
		reopen := func() { // a restart prunes the record
			t.Helper()
			closeIntake(r, c)
			if err := openIntake(r, c, hs, nil, nil, carrier.MaxObjectOpen); err != nil {
				t.Fatal(err)
			}
		}
		if err := openIntake(r, c, hs, nil, nil, carrier.MaxObjectOpen); err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		used := p.object(t, st, 0, topic, true, plainPkt)
		r.Handle(ctx, deliver(t, used))
		wait2(t, r, "bgw_router_accepted_total 1", "bgw_router_stamps_recorded 1")

		tx, _, _, err := carrier.DecodeBEEFWithID(used, carrier.MaxObjectOpen)
		if err != nil {
			t.Fatal(err)
		}
		moved := *st.Sheet
		path := *st.Sheet.MerklePath
		path.BlockHeight = later
		moved.MerklePath = &path
		tx.Inputs[0].SourceTransaction = &moved
		again, err := tx.AtomicBEEF(false)
		if err != nil {
			t.Fatal(err)
		}
		hs.set(max(later, 1046), map[uint32]string{later: root})
		reopen()
		for tip := max(later, 1046); tip <= later+144; tip += 48 {
			hs.set(tip, map[uint32]string{later: root})
			reopen()
			r.Handle(ctx, deliver(t, again))
			if text := metrics2(r); !metric(t, text, "bgw_router_accepted_total 0") {
				t.Fatalf("mined again at %d, tip %d: the used stamp was taken again", later, tip)
			}
		}
		closeIntake(r, c)
		_ = r.out.Close()
	}
}

// anyPolicy admits every publisher and lists listed.
func anyPolicy(t *testing.T, listed *pub2) string {
	t.Helper()
	return writeFile(t, filepath.Join(t.TempDir(), "any.json"), []byte(fmt.Sprintf(`{
  "publisher": {"any_funded": true, "allow": [%q]},
  "topic": [%q],
  "inner_src": [{"prefix": "2001:db8:1::/48"}],
  "inner_dst": {"prefixes": ["2001:db8:2::/48"]}
}`, hex.EncodeToString(listed.id[:]), topic)))
}

// invented is a batch a stranger signs with a key of its own on a sheet no
// one mined.
func invented(t *testing.T, seed byte) []byte {
	t.Helper()
	q := newPub2(t, seed)
	return q.delivery(t, q.sheet(t, 1), 0, false, plainPkt)
}

// naming is a batch q signs in full, claim and carrier, on a stamp it says
// lies on sheet, which is not its own.
func (p *pub2) naming(t testing.TB, sheet *chainhash.Hash) []byte {
	t.Helper()
	st := p.sheet(t, 1)
	tx, _, _, err := carrier.DecodeBEEFWithID(p.object(t, st, 0, topic, false, plainPkt), carrier.MaxObjectOpen)
	if err != nil {
		t.Fatal(err)
	}
	in := tx.Inputs[0]
	in.SourceTXID, in.SourceTransaction, in.UnlockingScript = sheet, nil, nil
	in.SetSourceTxOutput(st.Sheet.Outputs[0])
	in.UnlockingScriptTemplate = stamp.Params(st.Key).FundingDerivation().Unlocker(context.Background(), p.w, "bgateway")
	if err := tx.Sign(); err != nil {
		t.Fatal(err)
	}
	obj, err := carrier.BEEFTxidOnly(tx)
	if err != nil {
		t.Fatal(err)
	}
	return deliver(t, obj)
}

// TestStrangersLeaveFetchesToTheListed: keys that cost nothing, each naming
// a sheet that does not exist, do not keep the listed publisher's sheet from
// being fetched, whether the source is slow or their rate is spent.
func TestStrangersLeaveFetchesToTheListed(t *testing.T) {
	for _, slow := range []bool{false, true} {
		p := newPub2(t, 0x33)
		st := p.sheet(t, 8)
		proof, err := st.Sheet.AtomicBEEF(false)
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
			if q.URL.Path == "/tree/"+st.Sheet.TxID().String() {
				_, _ = w.Write(proof)
				return
			}
			if slow {
				select {
				case <-q.Context().Done():
				case <-time.After(20 * time.Second):
				}
			}
			http.Error(w, "busy", http.StatusBadGateway)
		}))
		r, recv := router2(t, p, func(c *config) {
			c.policy, c.treeFetchURL = anyPolicy(t, p), srv.URL
			c.parkMaxAge, c.treeFetchTimeout = 20*time.Second, 20*time.Second
		})
		ctx := context.Background()
		for i := range 60 {
			r.Handle(ctx, invented(t, byte(0x40+i)))
		}
		r.Handle(ctx, p.delivery(t, st, 0, false, plainPkt))
		wait2(t, r, "bgw_router_accepted_total 1", "bgw_router_sheet_fetched_total 1")
		recv(1)
		_ = r.in.close(ctx)
		srv.CloseClientConnections()
		srv.Close()
	}
}

// TestListedPaysForASheetAStrangerNamed: a stranger that names the listed
// publisher's sheet first does not leave the sheet to the strangers' rate.
func TestListedPaysForASheetAStrangerNamed(t *testing.T) {
	synctest.Test(t, testListedPaysForASheetAStrangerNamed)
}

func testListedPaysForASheetAStrangerNamed(t *testing.T) {
	p := newPub2(t, 0x34)
	st := p.sheet(t, 8)
	src := &scripted{proof: proofOf(t, st), answer: func(_ context.Context, _ int64, by [33]byte) error {
		if by != p.id {
			return treesource.ErrRateLimited // the strangers' rate is spent
		}
		return nil
	}}
	r := sourced(t, p, src, nil, nil)
	ctx := context.Background()
	r.Handle(ctx, newPub2(t, 0x7a).naming(t, st.Sheet.TxID()))
	synctest.Wait() // its fetch is refused for the rate, and waits
	if n := src.n.Load(); n != 1 {
		t.Fatalf("the stranger's batch had the source asked %d times, want once", n)
	}
	r.Handle(ctx, p.delivery(t, st, 0, false, plainPkt))
	synctest.Wait() // with no time passed
	if n := r.in.fetch.fetched.Load(); n != 1 {
		t.Fatal("the listed publisher's sheet waits on the strangers' rate")
	}
	wait2(t, r, "bgw_router_accepted_total 1")
}

// TestFetchedSheetTakesAnyWaitingClaim: the batch that asked for the sheet
// first may be a stranger's on it; the sheet is held for the publisher that
// has a stamp on it, whichever batch asked.
func TestFetchedSheetTakesAnyWaitingClaim(t *testing.T) {
	p := newPub2(t, 0x35)
	st := p.sheet(t, 8)
	proof, err := st.Sheet.AtomicBEEF(false)
	if err != nil {
		t.Fatal(err)
	}
	asked, answer := make(chan struct{}), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(asked)
		<-answer
		_, _ = w.Write(proof)
	}))
	defer srv.Close()
	r, recv := router2(t, p, func(c *config) {
		c.policy, c.treeFetchURL, c.treeFetchAttempts = anyPolicy(t, p), srv.URL, 1
		c.parkMaxAge, c.treeFetchTimeout = 20*time.Second, 20*time.Second
	})
	ctx := context.Background()
	r.Handle(ctx, newPub2(t, 0x7b).naming(t, st.Sheet.TxID()))
	<-asked
	r.Handle(ctx, p.delivery(t, st, 0, false, plainPkt))
	close(answer)
	recv(1)
	wait2(t, r, "bgw_router_accepted_total 1", "bgw_router_sheet_fetched_total 1", "bgw_router_sheets_held 1", "bgw_router_sheet_fetch_refused_total 0")
}

// stuck is a sheet source with no rate of its own: it holds every request
// of a publisher other than listed until it ends.
type stuck struct {
	listed  [33]byte
	proof   []byte
	holding atomic.Int64
	most    atomic.Int64
}

func (s *stuck) FetchTree(ctx context.Context, txid chainhash.Hash, by [33]byte) (*transaction.Transaction, error) {
	if by == s.listed {
		return treesource.DecodeTreeBEEF(s.proof, txid, len(s.proof))
	}
	n := s.holding.Add(1)
	defer s.holding.Add(-1)
	for m := s.most.Load(); n > m && !s.most.CompareAndSwap(m, n); m = s.most.Load() {
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

// sourced is a router for p, which it lists with also, that fetches from src
// and asks hs about blocks (nil: its headers file).
func sourced(t *testing.T, p *pub2, src treesource.TreeSource, hs chaintracker.ChainTracker, set func(*config), also ...*pub2) *Router {
	t.Helper()
	c := restarted(t, p)
	c.policy, c.parkMaxAge = anyPolicy(t, p), 20*time.Second
	if set != nil {
		set(&c)
	}
	r, err := build(c, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	closeIntake(r, c)
	if hs == nil {
		if hs, err = loadHeaders(c.headers); err != nil {
			t.Fatal(err)
		}
	}
	if err := openIntake(r, c, hs, src, func(id [33]byte) bool {
		return id == p.id || slices.ContainsFunc(also, func(q *pub2) bool { return q.id == id })
	}, carrier.MaxObjectOpen); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeIntake(r, c); _ = r.out.Close() })
	return r
}

// TestStrangersHoldTwoSlots: whatever the source's own rates, publishers
// the policy does not list hold two fetches at once, and one that ends gives
// its slot to the next sheet in turn.
func TestStrangersHoldTwoSlots(t *testing.T) {
	p := newPub2(t, 0x36)
	st := p.sheet(t, 8)
	proof, err := st.Sheet.AtomicBEEF(false)
	if err != nil {
		t.Fatal(err)
	}
	src := &stuck{listed: p.id, proof: proof}
	r := sourced(t, p, src, nil, func(c *config) { c.treeFetchTimeout = 200 * time.Millisecond })
	ctx := context.Background()
	for i := range 20 {
		r.Handle(ctx, invented(t, byte(0x40+i)))
	}
	waitFor(t, "strangers' fetches", func() bool { return src.holding.Load() == strangerSlots })
	r.Handle(ctx, p.delivery(t, st, 0, false, plainPkt))
	wait2(t, r, "bgw_router_accepted_total 1", "bgw_router_sheet_fetched_total 1")
	waitFor(t, "the next sheets in turn", func() bool { return r.in.fetch.fetches.Load() > 7 })
	if n := src.most.Load(); n != strangerSlots {
		t.Fatalf("strangers held %d slots", n)
	}
}

// oneSheet is a sheet source that has one sheet and holds every other
// request until it ends.
type oneSheet struct {
	id            chainhash.Hash
	proof         []byte
	holding, most atomic.Int64
}

func (s *oneSheet) FetchTree(ctx context.Context, txid chainhash.Hash, _ [33]byte) (*transaction.Transaction, error) {
	if txid == s.id {
		return treesource.DecodeTreeBEEF(s.proof, txid, len(s.proof))
	}
	n := s.holding.Add(1)
	defer s.holding.Add(-1)
	for m := s.most.Load(); n > m && !s.most.CompareAndSwap(m, n); m = s.most.Load() {
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestOneListedLeavesSlots: one listed publisher with more sheets to fetch
// than there are slots, from a source that answers none of them, does not
// keep another listed publisher's sheet waiting, also when it named that
// sheet first and the sheet waits among its own. It holds listedSlots.
func TestOneListedLeavesSlots(t *testing.T) { synctest.Test(t, testOneListedLeavesSlots) }

func testOneListedLeavesSlots(t *testing.T) {
	if listedSlots != 6 {
		t.Fatalf("%d slots for one publisher: see docs/configuration.md", listedSlots)
	}
	for _, shared := range []bool{false, true} {
		p, q := newPub2(t, 0x3d), newPub2(t, 0x3e)
		q.roots = p.roots // one headers file
		st := q.sheet(t, 8)
		src := &oneSheet{id: *st.Sheet.TxID(), proof: proofOf(t, st)}
		var busy [][]byte
		for range 12 {
			busy = append(busy, p.delivery(t, p.sheet(t, 1), 0, false, plainPkt))
		}
		r := sourced(t, p, src, nil, func(c *config) { c.treeFetchTimeout = 20 * time.Second }, q)
		ctx := context.Background()
		for _, b := range busy {
			r.Handle(ctx, b)
		}
		synctest.Wait()
		if n := src.holding.Load(); n != listedSlots {
			t.Fatalf("shared %v: one publisher alone holds %d of %d slots, want %d", shared, n, fetchSlots, listedSlots)
		}
		if shared {
			r.Handle(ctx, p.naming(t, st.Sheet.TxID()))
		}
		r.Handle(ctx, q.delivery(t, st, 0, false, plainPkt))
		wait2(t, r, "bgw_router_accepted_total 1", "bgw_router_sheet_fetched_total 1")
		if n := src.most.Load(); n != listedSlots {
			t.Fatalf("shared %v: one publisher held %d slots, want %d", shared, n, listedSlots)
		}
	}
}

// TestSlotsOfThoseThatWait: a publisher whose batches expired holds no slot
// for the sheets another one still waits for, and has the spare one.
func TestSlotsOfThoseThatWait(t *testing.T) { synctest.Test(t, testSlotsOfThoseThatWait) }

func testSlotsOfThoseThatWait(t *testing.T) {
	p, q := newPub2(t, 0x3f), newPub2(t, 0x41)
	p.roots = q.roots
	st := q.sheet(t, 8)
	src := &oneSheet{id: *st.Sheet.TxID(), proof: proofOf(t, st)}
	var first, named [][]byte
	for range 12 {
		s := q.sheet(t, 1)
		first = append(first, q.delivery(t, s, 0, false, plainPkt))
		named = append(named, p.naming(t, s.Sheet.TxID()))
	}
	last := q.delivery(t, st, 0, false, plainPkt)
	r := sourced(t, p, src, nil, func(c *config) { c.parkMaxAge, c.treeFetchTimeout = 4*time.Second, 20*time.Second }, q)
	ctx := context.Background()
	for _, b := range first {
		r.Handle(ctx, b)
	}
	time.Sleep(2 * time.Second) // on the test's clock, as every wait here
	for _, b := range named {
		r.Handle(ctx, b)
	}
	time.Sleep(2500 * time.Millisecond)
	synctest.Wait()
	wait2(t, r, "bgw_router_park_expired_total 12", "bgw_router_park_batches 12")
	if n := src.holding.Load(); n >= fetchSlots {
		t.Fatalf("%d of %d slots are held, none for the publisher whose batches expired", n, fetchSlots)
	}
	r.Handle(ctx, last)
	wait2(t, r, "bgw_router_accepted_total 1", "bgw_router_park_batches 12")
	if n := src.most.Load(); n != fetchSlots-spareSlots {
		t.Fatalf("%d slots held by sheets that do not come, want %d", n, fetchSlots-spareSlots)
	}
}

// TestExpiredFetchKeepsItsSlot: a fetch whose batches have all expired is
// still its publisher's, which gets no slot more for it: one that sends a
// batch on a new sheet each time the last has expired, to a source that
// does not answer, leaves room for another publisher.
func TestExpiredFetchKeepsItsSlot(t *testing.T) { synctest.Test(t, testExpiredFetchKeepsItsSlot) }

func testExpiredFetchKeepsItsSlot(t *testing.T) {
	p, q := newPub2(t, 0x47), newPub2(t, 0x48)
	q.roots = p.roots
	st := q.sheet(t, 8)
	var recs [][]byte
	for range 9 {
		recs = append(recs, p.delivery(t, p.sheet(t, 1), 0, false, plainPkt))
	}
	src := &oneSheet{id: *st.Sheet.TxID(), proof: proofOf(t, st)}
	r := sourced(t, p, src, nil, func(c *config) { c.parkMaxAge, c.treeFetchTimeout = 2*time.Second, 20*time.Second }, q)
	ctx := context.Background()
	for _, b := range recs {
		r.Handle(ctx, b)
		time.Sleep(2100 * time.Millisecond)
	}
	if n := src.holding.Load(); n != listedSlots {
		t.Fatalf("one publisher holds %d of %d slots, want %d", n, fetchSlots, listedSlots)
	}
	r.Handle(ctx, q.delivery(t, st, 0, false, plainPkt))
	synctest.Wait()
	if n := r.in.fetch.fetched.Load(); n != 1 {
		t.Fatal("the other publisher's sheet was not fetched")
	}
	// Once those fetches have ended the slots are free again, all of them.
	time.Sleep(21 * time.Second)
	r.in.fetch.mu.Lock()
	taken, running := r.in.fetch.taken, len(r.in.fetch.running)
	r.in.fetch.mu.Unlock()
	if taken != [2]int{} || running != 0 {
		t.Fatalf("slots still held: %v, %d running", taken, running)
	}
}

// TestFetchIsOfWhoStillWaits: fetches of a publisher whose batches expired
// count against the one that still waits for the sheets, which gets no more
// beside them.
func TestFetchIsOfWhoStillWaits(t *testing.T) { synctest.Test(t, testFetchIsOfWhoStillWaits) }

func testFetchIsOfWhoStillWaits(t *testing.T) {
	p, q := newPub2(t, 0x49), newPub2(t, 0x4a)
	p.roots = q.roots
	var first, named, more [][]byte
	for range listedSlots {
		s := q.sheet(t, 1)
		first, named = append(first, q.delivery(t, s, 0, false, plainPkt)), append(named, p.naming(t, s.Sheet.TxID()))
	}
	for range 2 {
		more = append(more, p.delivery(t, p.sheet(t, 1), 0, false, plainPkt))
	}
	src := &oneSheet{}
	r := sourced(t, p, src, nil, func(c *config) { c.parkMaxAge, c.treeFetchTimeout = 4*time.Second, 20*time.Second }, q)
	ctx := context.Background()
	for _, b := range first {
		r.Handle(ctx, b)
	}
	time.Sleep(2 * time.Second)
	for _, b := range named {
		r.Handle(ctx, b)
	}
	time.Sleep(2500 * time.Millisecond) // q's have expired
	for _, b := range more {
		r.Handle(ctx, b)
	}
	synctest.Wait()
	if n := src.holding.Load(); n != listedSlots {
		t.Fatalf("%d fetches run, all for one publisher, want %d", n, listedSlots)
	}
}

// TestSheetOnlyStrangersWaitFor: a sheet queued for a listed publisher whose
// batch expired goes to the strangers' queue when one of them waits for it,
// and the strangers leave the spare slot free.
func TestSheetOnlyStrangersWaitFor(t *testing.T) { synctest.Test(t, testSheetOnlyStrangersWaitFor) }

func testSheetOnlyStrangersWaitFor(t *testing.T) {
	p := newPub2(t, 0x4b)
	var recs [][]byte
	var last fabric.Stamp
	for range listedSlots + 1 {
		last = p.sheet(t, 1)
		recs = append(recs, p.delivery(t, last, 0, false, plainPkt))
	}
	named := newPub2(t, 0x7b).naming(t, last.Sheet.TxID())
	next := p.delivery(t, p.sheet(t, 1), 0, false, plainPkt)
	src := &oneSheet{}
	r := sourced(t, p, src, nil, func(c *config) { c.parkMaxAge, c.treeFetchTimeout = 4*time.Second, 20*time.Second })
	ctx := context.Background()
	for _, b := range recs {
		r.Handle(ctx, b)
	}
	time.Sleep(2 * time.Second)
	r.Handle(ctx, named)
	time.Sleep(2500 * time.Millisecond) // p's have expired
	r.Handle(ctx, next)                 // has the queue looked at
	synctest.Wait()
	r.in.fetch.mu.Lock()
	taken := r.in.fetch.taken
	r.in.fetch.mu.Unlock()
	if taken != [2]int{listedSlots, 1} {
		t.Fatalf("slots held: %v, want %d and the stranger's 1", taken, listedSlots)
	}
	r.Handle(ctx, invented(t, 0x7c))
	synctest.Wait()
	if n := src.holding.Load(); n != fetchSlots-spareSlots {
		t.Fatalf("%d slots held, want %d: strangers took the spare one", n, fetchSlots-spareSlots)
	}
}

// slowSheets is a source that has its sheets and takes a while for each.
type slowSheets struct {
	proofs map[chainhash.Hash][]byte
	takes  time.Duration
}

func (s *slowSheets) FetchTree(_ context.Context, txid chainhash.Hash, _ [33]byte) (*transaction.Transaction, error) {
	time.Sleep(s.takes)
	return treesource.DecodeTreeBEEF(s.proofs[txid], txid, len(s.proofs[txid]))
}

// TestLoneListedPublisher: while no other listed publisher waits, 16 sheets
// from a source that takes 600 ms for each come within the 2 s a batch
// parks.
func TestLoneListedPublisher(t *testing.T) { synctest.Test(t, testLoneListedPublisher) }

func testLoneListedPublisher(t *testing.T) {
	p := newPub2(t, 0x46)
	src := &slowSheets{proofs: map[chainhash.Hash][]byte{}, takes: 600 * time.Millisecond}
	var recs [][]byte
	for range 16 {
		st := p.sheet(t, 1)
		src.proofs[*st.Sheet.TxID()] = proofOf(t, st)
		recs = append(recs, p.delivery(t, st, 0, false, plainPkt))
	}
	r := sourced(t, p, src, nil, func(c *config) { c.parkMaxAge = 2 * time.Second })
	for _, b := range recs {
		r.Handle(context.Background(), b)
	}
	time.Sleep(3 * time.Second)
	wait2(t, r, "bgw_router_accepted_total 16", "bgw_router_park_expired_total 0")
}

// gated is a sheet source that has no sheet: it notes who pays for each
// request, and answers a publisher's when told to.
type gated struct {
	mu    sync.Mutex
	order [][33]byte
	gate  map[[33]byte]chan struct{}
}

func (g *gated) FetchTree(ctx context.Context, _ chainhash.Hash, by [33]byte) (*transaction.Transaction, error) {
	g.mu.Lock()
	g.order = append(g.order, by)
	g.mu.Unlock()
	select {
	case <-g.gate[by]:
		return nil, treesource.ErrTreeNotFound
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (g *gated) began() [][33]byte { g.mu.Lock(); defer g.mu.Unlock(); return slices.Clone(g.order) }

// TestFewestSlotsFirst: a slot that comes free goes to the listed publisher
// that holds the fewest, though the other's sheets have waited longer.
func TestFewestSlotsFirst(t *testing.T) { synctest.Test(t, testFewestSlotsFirst) }

func testFewestSlotsFirst(t *testing.T) {
	p, q := newPub2(t, 0x42), newPub2(t, 0x43)
	q.roots = p.roots
	src := &gated{gate: map[[33]byte]chan struct{}{p.id: make(chan struct{}), q.id: make(chan struct{})}}
	r := sourced(t, p, src, nil, func(c *config) { c.treeFetchTimeout = 20 * time.Second }, q)
	ctx := context.Background()
	for range 12 {
		r.Handle(ctx, p.delivery(t, p.sheet(t, 1), 0, false, plainPkt))
	}
	waitFor(t, "p's fetches", func() bool { return len(src.began()) == listedSlots })
	for range 3 {
		r.Handle(ctx, q.delivery(t, q.sheet(t, 1), 0, false, plainPkt))
	}
	for n := listedSlots + 1; ; n++ {
		waitFor(t, "the next fetch", func() bool { return len(src.began()) == n })
		if by := src.began()[n-1]; by != q.id {
			t.Fatalf("fetch %d was p's, with q's waiting", n)
		}
		if n == listedSlots+3 {
			break
		}
		src.gate[p.id] <- struct{}{}
	}
}

// TestSlotsAreGivenBack: every sheet of a publisher with more of them than
// slots has all its attempts, though each fails.
func TestSlotsAreGivenBack(t *testing.T) { synctest.Test(t, testSlotsAreGivenBack) }

func testSlotsAreGivenBack(t *testing.T) {
	p := newPub2(t, 0x44)
	src := &scripted{answer: func(context.Context, int64, [33]byte) error { return errors.New("down") }}
	r := sourced(t, p, src, nil, func(c *config) { c.treeFetchAttempts, c.parkMaxAge = 2, 8*time.Second })
	for range 12 {
		r.Handle(context.Background(), p.delivery(t, p.sheet(t, 1), 0, false, plainPkt))
	}
	wait2(t, r, "bgw_router_sheet_fetches_total 24")
}

// TestDeadJobsBehindALiveOne: a sheet no batch waits for any more takes no
// place among those asked for, also when one that is waited for is ahead of
// it in the queue.
func TestDeadJobsBehindALiveOne(t *testing.T) { synctest.Test(t, testDeadJobsBehindALiveOne) }

func testDeadJobsBehindALiveOne(t *testing.T) {
	p := newPub2(t, 0x45)
	src := &oneSheet{}
	const most = listedSlots + 4
	r := sourced(t, p, src, nil, func(c *config) {
		c.parkMax, c.parkMaxAge, c.treeFetchTimeout = most, 3*time.Second, 20*time.Second
	})
	var sheets []fabric.Stamp
	for range most + 1 {
		sheets = append(sheets, p.sheet(t, 2))
	}
	ctx := context.Background()
	for _, st := range sheets[:most] {
		r.Handle(ctx, p.delivery(t, st, 0, false, plainPkt))
	}
	waitFor(t, "p's fetches", func() bool { return src.holding.Load() == listedSlots })
	time.Sleep(1500 * time.Millisecond)
	// A batch more, on the second in the queue: it takes the room of the
	// oldest, whose slot then goes to the first.
	r.Handle(ctx, p.delivery(t, sheets[listedSlots+1], 1, false, plainPkt))
	wait2(t, r, "bgw_router_park_batches 1")
	r.Handle(ctx, p.delivery(t, sheets[most], 0, false, plainPkt))
	wait2(t, r, "bgw_router_park_batches 2", "bgw_router_sheet_fetch_busy_total 0")
}

// scripted is a sheet source that answers its nth request, counted from 1,
// as the test says.
type scripted struct {
	n      atomic.Int64
	answer func(ctx context.Context, n int64, by [33]byte) error
	proof  []byte
}

func (s *scripted) FetchTree(ctx context.Context, txid chainhash.Hash, by [33]byte) (*transaction.Transaction, error) {
	if err := s.answer(ctx, s.n.Add(1), by); err != nil {
		return nil, err
	}
	return treesource.DecodeTreeBEEF(s.proof, txid, len(s.proof))
}

// proofOf is a sheet as a source serves it.
func proofOf(t *testing.T, st fabric.Stamp) []byte {
	t.Helper()
	b, err := st.Sheet.AtomicBEEF(false)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// asked is a header source that runs do at the first question about a root.
type asked struct {
	chaintracker.ChainTracker
	once sync.Once
	do   func()
}

func (a *asked) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	a.once.Do(a.do)
	return a.ChainTracker.IsValidRootForHeight(ctx, root, height)
}

// TestBatchThatParksAsItsFetchEnds: the sheet came and only a stranger, with
// no stamp on it, waited; the publisher's batch parks while the sheet is
// checked. It is not left without a fetch.
func TestBatchThatParksAsItsFetchEnds(t *testing.T) {
	p := newPub2(t, 0x37)
	st := p.sheet(t, 8)
	file, err := loadHeaders(p.headersFile(t))
	if err != nil {
		t.Fatal(err)
	}
	src := &scripted{proof: proofOf(t, st), answer: func(context.Context, int64, [33]byte) error { return nil }}
	ctx := context.Background()
	late := p.delivery(t, st, 0, false, plainPkt)
	var r *Router
	hs := &asked{ChainTracker: file, do: func() { r.Handle(ctx, late) }}
	r = sourced(t, p, src, hs, func(c *config) { c.parkMaxAge = 2 * time.Second })
	r.Handle(ctx, newPub2(t, 0x7c).naming(t, st.Sheet.TxID()))
	wait2(t, r, "bgw_router_accepted_total 1", "bgw_router_sheet_fetched_total 1", "bgw_router_sheet_fetch_refused_total 1")
	if n := src.n.Load(); n != 2 {
		t.Fatalf("asked %d times, want 2", n)
	}
}

// TestRefusedSheetIsAskedForOnce: a sheet that came and is refused, with no
// batch parked for it since, is not asked for again.
func TestRefusedSheetIsAskedForOnce(t *testing.T) {
	p := newPub2(t, 0x3c)
	st := p.sheet(t, 8)
	src := &scripted{proof: proofOf(t, st), answer: func(context.Context, int64, [33]byte) error { return nil }}
	r := sourced(t, p, src, nil, func(c *config) { c.treeFetchAttempts, c.parkMaxAge = 5, time.Second })
	r.Handle(context.Background(), newPub2(t, 0x7e).naming(t, st.Sheet.TxID()))
	wait2(t, r, "bgw_router_sheet_fetch_refused_total 1", "bgw_router_park_expired_total 1")
	if n := src.n.Load(); n != 1 {
		t.Fatalf("asked %d times, want 1", n)
	}
}

// TestRateIsNoAttempt: a fetch the rate holds back is tried again however
// few attempts there are.
func TestRateIsNoAttempt(t *testing.T) {
	p := newPub2(t, 0x38)
	st := p.sheet(t, 8)
	src := &scripted{proof: proofOf(t, st), answer: func(_ context.Context, n int64, _ [33]byte) error {
		return []error{treesource.ErrRateLimited, treesource.ErrGlobalLimit, treesource.ErrRateLimited, nil}[min(n, 4)-1]
	}}
	r := sourced(t, p, src, nil, func(c *config) { c.treeFetchAttempts, c.parkMaxAge = 1, 2*time.Second })
	r.Handle(context.Background(), p.delivery(t, st, 0, false, plainPkt))
	wait2(t, r, "bgw_router_accepted_total 1", "bgw_router_sheet_fetches_total 4")
}

// TestAttemptsEnd: a source that fails is asked -tree-fetch-attempts times.
func TestAttemptsEnd(t *testing.T) {
	p := newPub2(t, 0x39)
	st := p.sheet(t, 8)
	src := &scripted{answer: func(context.Context, int64, [33]byte) error { return errors.New("down") }}
	r := sourced(t, p, src, nil, func(c *config) { c.treeFetchAttempts, c.parkMaxAge = 2, time.Second })
	r.Handle(context.Background(), p.delivery(t, st, 0, false, plainPkt))
	wait2(t, r, "bgw_router_park_expired_total 1", "bgw_router_sheet_fetches_total 2")
}

// TestStrangersFailureIsNotTheListeds: a stranger's attempt that fails after
// the listed publisher's batch joined does not use up the attempts.
func TestStrangersFailureIsNotTheListeds(t *testing.T) {
	p := newPub2(t, 0x3a)
	st := p.sheet(t, 8)
	began, end := make(chan struct{}), make(chan struct{})
	src := &scripted{proof: proofOf(t, st), answer: func(_ context.Context, _ int64, by [33]byte) error {
		if by == p.id {
			return nil
		}
		close(began)
		<-end
		return errors.New("down")
	}}
	r := sourced(t, p, src, nil, func(c *config) { c.treeFetchAttempts, c.parkMaxAge = 1, 2*time.Second })
	ctx := context.Background()
	r.Handle(ctx, newPub2(t, 0x7d).naming(t, st.Sheet.TxID()))
	<-began
	r.Handle(ctx, p.delivery(t, st, 0, false, plainPkt))
	close(end)
	wait2(t, r, "bgw_router_accepted_total 1", "bgw_router_sheet_fetches_total 2")
}

// TestFetchesInTurnAreBounded: no more sheets are being asked for, or wait
// to be, than batches can park.
func TestFetchesInTurnAreBounded(t *testing.T) {
	p := newPub2(t, 0x3b)
	src := &scripted{answer: func(ctx context.Context, _ int64, _ [33]byte) error { <-ctx.Done(); return ctx.Err() }}
	r := sourced(t, p, src, nil, func(c *config) { c.parkMax, c.treeFetchTimeout = 4, 20*time.Second })
	for range 7 {
		r.Handle(context.Background(), p.delivery(t, p.sheet(t, 1), 0, false, plainPkt))
	}
	wait2(t, r, "bgw_router_sheet_fetch_busy_total 3", "bgw_router_sheet_fetches_total 4")
}
