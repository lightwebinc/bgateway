package fabric

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	bcarrier "github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/bcommon/postage"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/seal"
	"github.com/lightwebinc/bgateway/internal/stamp"
)

// subject is an object's carrier, alone.
func subject(tb testing.TB, obj []byte) *transaction.Transaction {
	tb.Helper()
	tx, _, _, err := carrier.DecodeBEEFWithID(obj, 1<<21)
	if err != nil {
		tb.Fatal(err)
	}
	return tx
}

// bare is a carrier as an object that names its sheet by txid.
func bare(tb testing.TB, tx *transaction.Transaction) []byte {
	tb.Helper()
	tx.Inputs[0].SourceTransaction = nil
	obj, err := carrier.BEEFTxidOnly(tx)
	if err != nil {
		tb.Fatal(err)
	}
	return obj
}

// with is a carrier as an object that brings sheet.
func with(tb testing.TB, tx, sheet *transaction.Transaction) []byte {
	tb.Helper()
	tx.Inputs[0].SourceTransaction = sheet
	obj, err := tx.AtomicBEEF(false)
	if err != nil {
		tb.Fatal(err)
	}
	return obj
}

// resigned is victim's record, genuine and signed by it, on a carrier that
// spends stamp st of thief's sheet and is signed by thief.
func resigned(tb testing.TB, victim, thief *pub, vst, st Stamp) *transaction.Transaction {
	tb.Helper()
	rec := subject(tb, victim.mint(tb, vst, net1, packets(1, 60), false)).Outputs[0]
	tx := transaction.NewTransaction()
	tx.LockTime = bcarrier.LockTime
	tx.AddInputFromTx(st.Sheet, st.Vout, stamp.Params(st.Key).FundingDerivation().Unlocker(context.Background(), thief.w, orig))
	tx.Inputs[0].SequenceNumber = bcarrier.Sequence
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: st.Sheet.Outputs[st.Vout].Satoshis, LockingScript: rec.LockingScript})
	if err := tx.Sign(); err != nil {
		tb.Fatal(err)
	}
	return tx
}

// TestForgedClaims: what a stranger can make under an admitted publisher's
// name, with the sheet or without. Each is refused as a claim, and nothing
// is held.
func TestForgedClaims(t *testing.T) {
	ctx := context.Background()
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p, thief := newPub(t, tr, 0x61), newPub(t, tr, 0x62)
	st, other, own := p.sheet(t, 4), p.sheet(t, 4), thief.sheet(t, 4)
	asP := *thief
	asP.id = p.id

	flipped := subject(t, p.mint(t, st, net1, packets(1, 60), false))
	us := append(script.Script{}, *flipped.Inputs[0].UnlockingScript...)
	us[10] ^= 1
	flipped.Inputs[0].UnlockingScript = &us

	moved := subject(t, p.mint(t, st, net1, packets(1, 60), false))
	moved.Inputs[0].SourceTXID = other.Sheet.TxID()

	nowhere := chainhash.Hash{9}
	invented := subject(t, p.mint(t, st, net1, packets(1, 60), false))
	invented.Inputs[0].SourceTXID = &nowhere

	output := subject(t, p.mint(t, st, net1, packets(1, 60), false))
	output.Inputs[0].SourceTxOutIndex = 1

	for name, tc := range map[string]struct {
		tx    *transaction.Transaction
		sheet *transaction.Transaction
	}{
		"another key's record under the name": {subject(t, asP.mint(t, own, net1, packets(1, 60), false)), own.Sheet},
		"a genuine record on another's stamp": {resigned(t, p, thief, st, own), own.Sheet},
		"one bit of the signature flipped":    {flipped, st.Sheet},
		"moved to another sheet":              {moved, other.Sheet},
		"moved to a sheet nobody mined":       {invented, nil},
		"moved to another stamp":              {output, st.Sheet},
	} {
		t.Run(name, func(t *testing.T) {
			c := newChecker(t, tr, func(cfg *Config) { cfg.Admit = func(k [33]byte, _ [32]byte) bool { return k == p.id } })
			objs := [][]byte{bare(t, tc.tx)}
			if tc.sheet != nil {
				objs = append(objs, with(t, tc.tx, tc.sheet))
			}
			for _, obj := range objs {
				_, r := c.Check(ctx, obj, net1)
				if r == nil || r.Reason != Unproven || r.Reason.String() != "claim" || r.Claim != nil {
					t.Fatalf("%v, want a refused claim", r)
				}
			}
			if n, _ := c.Held(); n != 0 || c.Counters.Refused[Unproven].Load() != uint64(len(objs)) {
				t.Fatalf("%d sheets held under a forged claim", n)
			}
		})
	}
}

// TestMissIsProven: a genuine batch whose sheet is not held answers Miss
// with its claim; one on a stamp used here is refused with no sheet at all.
func TestMissIsProven(t *testing.T) {
	ctx := context.Background()
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p := newPub(t, tr, 0x61)
	st := p.sheet(t, 4)
	used := &memSeen{m: map[postage.Outpoint][32]byte{}}
	first, second := p.mint(t, st, net1, packets(1, 60), false), p.mint(t, st, net1, packets(1, 61), false)
	c := newChecker(t, tr, func(cfg *Config) { cfg.Verifier.Policy.Seen = used })
	_, r := c.Check(ctx, first, net1)
	if r == nil || r.Reason != Miss || r.Claim == nil || r.Claim.Publisher != p.id || r.Claim.Carrier != *subject(t, first).TxID() {
		t.Fatalf("%v", r)
	}
	if len(used.m) != 0 {
		t.Fatal("a miss used the stamp")
	}
	used.m[postage.NewOutpoint(*st.Sheet.TxID(), 0)] = *subject(t, first).TxID()
	for obj, want := range map[*[]byte]Reason{&first: Duplicate, &second: DoubleUse} {
		if _, r := c.Check(ctx, *obj, net1); r == nil || r.Reason != want || r.Claim != nil {
			t.Fatalf("a stamp used here: %v, want %s", r, want)
		}
	}
	// A forgery on a used stamp is a forgery, not its publisher signing two.
	forged := subject(t, second)
	us := append(script.Script{}, *forged.Inputs[0].UnlockingScript...)
	us[10] ^= 1
	forged.Inputs[0].UnlockingScript = &us
	if _, r := c.Check(ctx, bare(t, forged), net1); r == nil || r.Reason != Unproven {
		t.Fatalf("%v", r)
	}
}

// TestAnothersSheet: a publisher that signs a carrier for a stamp it does
// not have, on another's sheet, does not get that sheet held in its name,
// where its own next sheets could push it out.
func TestAnothersSheet(t *testing.T) {
	ctx := context.Background()
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p, q := newPub(t, tr, 0x61), newPub(t, tr, 0x62)
	st, qs := p.sheet(t, 4), q.sheet(t, 4)
	// q's carrier names p's sheet, and is signed over a stamp of q's there.
	tx := subject(t, q.mint(t, qs, net1, packets(1, 60), false))
	tx.Inputs[0].SourceTXID = st.Sheet.TxID()
	tx.Inputs[0].SetSourceTxOutput(qs.Sheet.Outputs[0])
	tx.Inputs[0].UnlockingScriptTemplate = stamp.Params(qs.Key).FundingDerivation().Unlocker(ctx, q.w, orig)
	tx.Inputs[0].UnlockingScript = nil
	if err := tx.Sign(); err != nil {
		t.Fatal(err)
	}
	c := newChecker(t, tr, nil)
	_, r := c.Check(ctx, bare(t, tx), net1)
	if r == nil || r.Reason != Miss || r.Claim == nil || r.Claim.Publisher != q.id {
		t.Fatalf("q signed it: %v", r)
	}
	qc := r.Claim
	if _, r := c.Check(ctx, with(t, tx, st.Sheet), net1); r == nil || r.Reason != BadSheet {
		t.Fatalf("p's sheet on q's claim: %v", r)
	}
	proof, _ := st.Sheet.AtomicBEEF(false)
	if _, r := c.AddSheet(ctx, proof, qc); r == nil || r.Reason != BadSheet || c.Holds(*st.Sheet.TxID()) {
		t.Fatalf("p's sheet fetched on q's claim alone: %v", r)
	}
	_, r = c.Check(ctx, p.mint(t, st, net1, packets(1, 60), false), net1)
	if r == nil || r.Claim == nil {
		t.Fatal(r)
	}
	if _, r := c.AddSheet(ctx, proof, qc, r.Claim); r != nil {
		t.Fatal(r)
	}
	if e := c.sheets.held[*st.Sheet.TxID()]; e == nil || e.by.Publisher != p.id {
		t.Fatal("the sheet is not held in its publisher's name")
	}
}

// TestBadPathDoesNotPoisonTheSheet: a genuine carrier shown again with its
// genuine sheet under a false Merkle path is refused, and the sheet with
// its own path is still taken at once.
func TestBadPathDoesNotPoisonTheSheet(t *testing.T) {
	ctx := context.Background()
	for name, height := range map[string]uint32{"another height": 950, "too old": 2} {
		t.Run(name, func(t *testing.T) {
			tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
			p := newPub(t, tr, 0x61)
			c := newChecker(t, tr, func(cfg *Config) { cfg.Verifier.Policy.MaxAge = 200 })
			st := p.sheet(t, 2)
			good := p.mint(t, st, net1, packets(1, 60), true)
			tx := subject(t, good)
			mp := *st.Sheet.MerklePath
			mp.BlockHeight = height
			tr.Roots[2] = st.Sheet.TxID().String()
			lied := *st.Sheet
			lied.MerklePath = &mp
			bad := with(t, tx, &lied)
			for range 2 {
				if _, r := c.Check(ctx, bad, net1); r == nil || (r.Reason != BadSheet && r.Reason != Stale) {
					t.Fatalf("a false path: %v", r)
				}
			}
			if _, r := c.Check(ctx, good, net1); r != nil {
				t.Fatalf("the genuine sheet after it: %v", r)
			}
		})
	}
}

// TestObjectHoldsACarrierAndItsSheet: anything beside them is refused before
// a signature is looked at.
func TestObjectHoldsACarrierAndItsSheet(t *testing.T) {
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p := newPub(t, tr, 0x61)
	c := newChecker(t, tr, nil)
	st, other := p.sheet(t, 2), p.sheet(t, 2)
	b, _, _, err := transaction.ParseBeef(p.mint(t, st, net1, packets(1, 60), false))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.MergeTransaction(other.Sheet); err != nil {
		t.Fatal(err)
	}
	inner, err := b.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	id := subject(t, p.mint(t, st, net1, packets(1, 60), false)).TxID()
	for k, e := range b.Transactions {
		if e.Transaction != nil && k != *other.Sheet.TxID() {
			id = &k
		}
	}
	obj := append(binary.LittleEndian.AppendUint32(nil, transaction.ATOMIC_BEEF), id[:]...)
	if _, r := c.Check(context.Background(), append(obj, inner...), net1); r == nil || r.Reason != Malformed {
		t.Fatalf("another sheet beside the carrier: %v", r)
	}
}

// TestPublisherShare: a publisher that shows many sheets pushes out its own
// oldest and nobody else's, by count and by bytes.
func TestPublisherShare(t *testing.T) {
	ctx := context.Background()
	size := func(st Stamp) int64 {
		proof, err := st.Sheet.AtomicBEEF(false)
		if err != nil {
			t.Fatal(err)
		}
		return int64(len(proof))
	}
	for name, tune := range map[string]func(*Config, int64){
		"sheets": func(cfg *Config, _ int64) { cfg.MaxSheets = 8 },
		"bytes":  func(cfg *Config, one int64) { cfg.MaxSheetBytes = 8*one + 7 },
	} {
		t.Run(name, func(t *testing.T) {
			tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
			p, q := newPub(t, tr, 0x61), newPub(t, tr, 0x62)
			quiet := q.sheet(t, 2)
			c := newChecker(t, tr, func(cfg *Config) { tune(cfg, size(quiet)) })
			show := func(p *pub, st Stamp) {
				t.Helper()
				if _, r := c.Check(ctx, p.mint(t, st, net1, packets(1, 60), true), net1); r != nil {
					t.Fatal(r)
				}
			}
			show(q, quiet)
			var ids []chainhash.Hash
			for range 12 {
				st := p.sheet(t, 2)
				ids = append(ids, *st.Sheet.TxID())
				show(p, st)
			}
			if !c.Holds(*quiet.Sheet.TxID()) {
				t.Fatal("another publisher's sheet was pushed out")
			}
			if n, _ := c.Held(); n != 3 || !c.Holds(ids[11]) || !c.Holds(ids[10]) || c.Holds(ids[9]) || c.Counters.Evicted.Load() != 10 {
				t.Fatalf("%d held, %d evicted", n, c.Counters.Evicted.Load())
			}
		})
	}
	// The whole bound: the publisher that holds the most gives way.
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	c := newChecker(t, tr, func(cfg *Config) { cfg.MaxSheets = 8 })
	var first []chainhash.Hash
	for i := range 7 {
		p := newPub(t, tr, byte(0x70+i))
		for j := range 2 {
			st := p.sheet(t, 1)
			if _, r := c.Check(ctx, p.mint(t, st, net1, packets(1, 60), true), net1); r != nil {
				t.Fatal(r)
			}
			if j == 1 {
				first = append(first, *st.Sheet.TxID())
			}
		}
	}
	for i, id := range first {
		if !c.Holds(id) {
			t.Fatalf("publisher %d has no sheet left", i)
		}
	}
	if n, _ := c.Held(); n != 8 {
		t.Fatalf("%d held", n)
	}
}

// TestReplaysMoveNoSheet: a publisher's old carriers shown again with their
// sheets do not push its current sheets out, whatever the refusal. With
// room left, a replay's sheet is held.
func TestReplaysMoveNoSheet(t *testing.T) {
	ctx := context.Background()
	for _, sealedToo := range []bool{false, true} {
		tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
		p := newPub(t, tr, 0x61)
		var s *seal.TopicSender
		if sealedToo {
			var err error
			var count atomic.Uint64
			if s, err = seal.NewTopicSender(p.id, net1, &count); err != nil {
				t.Fatal(err)
			}
		}
		c := newChecker(t, tr, func(cfg *Config) {
			cfg.MaxSheets = 8 // two for one publisher
			cfg.Key = func([33]byte, [record.KeyRefSuite2]byte) Opener { return nil }
		})
		var old [][]byte
		var ids []chainhash.Hash
		take := func() {
			t.Helper()
			st := p.sheet(t, 2)
			obj := p.mint(t, st, net1, packets(1, 60), true)
			if _, r := c.Check(ctx, obj, net1); r != nil {
				t.Fatal(r)
			}
			ids = append(ids, *st.Sheet.TxID())
			if s != nil { // a batch no key is held for, on the sheet's other stamp
				st.Vout = 1
				obj = sealedObj(t, p, s, st, net1, packets(1, 60), true)
			}
			old = append(old, obj)
		}
		for range 5 {
			take()
		}
		want := Duplicate
		if sealedToo {
			want = NoKey
		}
		for _, obj := range old[:3] {
			if _, r := c.Check(ctx, obj, net1); r == nil || r.Reason != want {
				t.Fatalf("replay: %v, want %v", r, want)
			}
		}
		if !c.Holds(ids[4]) || !c.Holds(ids[3]) || c.Holds(ids[0]) || c.Counters.Evicted.Load() != 3 {
			t.Fatalf("sealed %v: replays moved the current sheets out (%d evicted)", sealedToo, c.Counters.Evicted.Load())
		}
		c.sheets.drop(ids[3], c.sheets.get(ids[3]))
		if _, r := c.Check(ctx, old[0], net1); r == nil || r.Reason != want || !c.Holds(ids[0]) {
			t.Fatalf("with room, the replay's sheet is not held: %v", r)
		}
	}
}

// TestNoKeySheetTakesAnOlderOnesPlace: a publisher at its share brings a
// batch no key is held for with its next sheet. The sheet is held, and the
// publisher's sheet from the lowest block goes; no other publisher's does,
// and the old batch shown again does not bring its sheet back.
func TestNoKeySheetTakesAnOlderOnesPlace(t *testing.T) {
	ctx := context.Background()
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p, q := newPub(t, tr, 0x61), newPub(t, tr, 0x62)
	var count atomic.Uint64
	s, err := seal.NewTopicSender(p.id, net1, &count)
	if err != nil {
		t.Fatal(err)
	}
	c := newChecker(t, tr, func(cfg *Config) {
		cfg.MaxSheets = 8 // two for one publisher
		cfg.Key = func([33]byte, [record.KeyRefSuite2]byte) Opener { return nil }
	})
	other := q.sheet(t, 2) // from the lowest block of all
	if _, r := c.Check(ctx, q.mint(t, other, net1, packets(1, 60), true), net1); r != nil {
		t.Fatal(r)
	}
	var ids []chainhash.Hash
	var objs [][]byte
	sealed := func() {
		t.Helper()
		st := p.sheet(t, 2)
		ids, objs = append(ids, *st.Sheet.TxID()), append(objs, sealedObj(t, p, s, st, net1, packets(1, 60), true))
		if _, r := c.Check(ctx, objs[len(objs)-1], net1); r == nil || r.Reason != NoKey {
			t.Fatalf("a batch no key is held for: %v", r)
		}
	}
	for range 3 {
		sealed()
	}
	if !c.Holds(ids[2]) || !c.Holds(ids[1]) || c.Holds(ids[0]) || !c.Holds(*other.Sheet.TxID()) || c.Counters.Evicted.Load() != 1 {
		t.Fatalf("held %v %v %v, the other publisher's %v, %d evicted", c.Holds(ids[0]), c.Holds(ids[1]), c.Holds(ids[2]),
			c.Holds(*other.Sheet.TxID()), c.Counters.Evicted.Load())
	}
	checked := c.Counters.Evicted.Load()
	if _, r := c.Check(ctx, objs[0], net1); r == nil || r.Reason != NoKey || c.Holds(ids[0]) || c.Counters.Evicted.Load() != checked {
		t.Fatalf("an old batch shown again moved a later sheet: %v", r)
	}
}

// TestReplaysMoveNoSheetInUse: batches no key is held for, on sheets from
// higher blocks, shown again and again do not move the sheet from a lower
// block that the publisher's batches pass on, and its next sheet still
// finds a place.
func TestReplaysMoveNoSheetInUse(t *testing.T) {
	ctx := context.Background()
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p := newPub(t, tr, 0x61)
	var count atomic.Uint64
	s, err := seal.NewTopicSender(p.id, net1, &count)
	if err != nil {
		t.Fatal(err)
	}
	c := newChecker(t, tr, func(cfg *Config) {
		cfg.MaxSheets = 8 // two for one publisher
		cfg.Key = func([33]byte, [record.KeyRefSuite2]byte) Opener { return nil }
	})
	live := p.sheet(t, 20)
	pass := func(withSheet bool) {
		t.Helper()
		if _, r := c.Check(ctx, p.mint(t, live, net1, packets(1, 60), withSheet), net1); r != nil {
			t.Fatalf("a batch on the sheet in use: %v", r)
		}
		live.Vout++
	}
	pass(true)
	var old [][]byte
	var last chainhash.Hash
	for range 3 {
		st := p.sheet(t, 1)
		old, last = append(old, sealedObj(t, p, s, st, net1, packets(1, 60), true)), *st.Sheet.TxID()
	}
	for range 6 {
		for _, obj := range old {
			_, _ = c.Check(ctx, obj, net1)
		}
		pass(false)
	}
	if !c.Holds(last) {
		t.Fatal("the publisher's next sheet found no place")
	}
}

// asks counts the questions about blocks.
type asks struct {
	*goldentest.Tracker
	n int
}

func (a *asks) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	a.n++
	return a.Tracker.IsValidRootForHeight(ctx, root, height)
}

// TestOldSheetIsNotChecked: a sheet no key is held for, from no higher a
// block than those held, is turned away by the height it states.
func TestOldSheetIsNotChecked(t *testing.T) {
	ctx := context.Background()
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p := newPub(t, tr, 0x61)
	var count atomic.Uint64
	s, err := seal.NewTopicSender(p.id, net1, &count)
	if err != nil {
		t.Fatal(err)
	}
	hs := &asks{Tracker: tr}
	c := newChecker(t, tr, func(cfg *Config) {
		cfg.MaxSheets = 4 // one for one publisher
		cfg.Verifier.Headers = hs
		cfg.Key = func([33]byte, [record.KeyRefSuite2]byte) Opener { return nil }
	})
	old := sealedObj(t, p, s, p.sheet(t, 1), net1, packets(1, 60), true)
	if _, r := c.Check(ctx, sealedObj(t, p, s, p.sheet(t, 1), net1, packets(1, 60), true), net1); r == nil || r.Reason != NoKey || hs.n == 0 {
		t.Fatalf("%v after %d questions", r, hs.n)
	}
	hs.n = 0
	if _, r := c.Check(ctx, old, net1); r == nil || r.Reason != NoKey || hs.n != 0 {
		t.Fatalf("an old sheet: %v after %d questions about its block", r, hs.n)
	}
}

// TestNewerRoomOrder: the sheet from the lowest block goes, whichever was
// held first, and none for a sheet from the same block.
func TestNewerRoomOrder(t *testing.T) {
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p := newPub(t, tr, 0x61)
	c := newChecker(t, tr, func(cfg *Config) { cfg.MaxSheets = 8 }) // two for one publisher
	var s [3]*postage.Sheet
	for i := range s {
		b, err := p.sheet(t, 2).Sheet.AtomicBEEF(false)
		if err != nil {
			t.Fatal(err)
		}
		s[i], _, _ = c.checkSheet(context.Background(), b)
	}
	by := &Claim{Publisher: p.id}
	c.hold(s[1], by, 100, anyRoom)
	c.hold(s[0], by, 100, anyRoom)
	if c.sheets.room(chainhash.Hash{1}, p.id, 100, s[0].Height(), newerRoom) {
		t.Fatal("a sheet would go for one from the same block")
	}
	if !c.hold(s[2], by, 100, newerRoom) || c.Holds(s[0].ID()) || !c.Holds(s[1].ID()) {
		t.Fatal("not the sheet from the lowest block went")
	}
}

// TestHalfTheShareIsKept: of the sheets a publisher's batches pass on, those
// used last are kept from newerRoom up to half its share, in number and in
// bytes, and the rest make room.
func TestHalfTheShareIsKept(t *testing.T) {
	for name, tune := range map[string]func(*Config){
		"number": func(c *Config) { c.MaxSheets = 8 },       // two for one publisher
		"bytes":  func(c *Config) { c.MaxSheetBytes = 800 }, // 200
	} {
		tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
		p := newPub(t, tr, 0x61)
		c := newChecker(t, tr, tune)
		var s [3]*postage.Sheet
		for i := range s {
			b, err := p.sheet(t, 2).Sheet.AtomicBEEF(false)
			if err != nil {
				t.Fatal(err)
			}
			s[i], _, _ = c.checkSheet(context.Background(), b)
		}
		by := &Claim{Publisher: p.id}
		for _, i := range []int{0, 1} {
			c.hold(s[i], by, 100, anyRoom)
			c.sheets.passed(s[i].ID())
		}
		c.sheets.passed(s[0].ID()) // the last used is the one from the lowest block
		if !c.hold(s[2], by, 100, newerRoom) || !c.Holds(s[0].ID()) || c.Holds(s[1].ID()) {
			t.Fatalf("%s: held %v %v %v, want the last used and the new one", name, c.Holds(s[0].ID()), c.Holds(s[1].ID()), c.Holds(s[2].ID()))
		}
	}
}

// TestNewerRoomInBytes: as many of the publisher's sheets from lower blocks
// go as the bytes need, and none when all of them would not be enough.
func TestNewerRoomInBytes(t *testing.T) {
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p, q := newPub(t, tr, 0x61), newPub(t, tr, 0x62)
	c := newChecker(t, tr, func(cfg *Config) { cfg.MaxSheetBytes = 4000 }) // 1000 for one publisher
	sheet := func() *postage.Sheet {
		t.Helper()
		b, err := p.sheet(t, 2).Sheet.AtomicBEEF(false)
		if err != nil {
			t.Fatal(err)
		}
		s, _, why := c.checkSheet(context.Background(), b)
		if s == nil {
			t.Fatal(why)
		}
		return s
	}
	low, mid, next, high := sheet(), sheet(), sheet(), sheet()
	by := &Claim{Publisher: p.id}
	for _, s := range []*postage.Sheet{high, mid, low} { // held in another order than mined
		c.hold(s, by, 300, anyRoom)
	}
	if c.hold(next, by, 900, newerRoom) || c.Counters.Evicted.Load() != 0 {
		t.Fatal("a sheet went for one that does not fit all the same")
	}
	if !c.hold(next, by, 500, newerRoom) || c.Holds(low.ID()) || c.Holds(mid.ID()) || !c.Holds(high.ID()) || c.Counters.Evicted.Load() != 2 {
		t.Fatalf("held: low %v, mid %v, high %v, %d evicted", c.Holds(low.ID()), c.Holds(mid.ID()), c.Holds(high.ID()), c.Counters.Evicted.Load())
	}
	// The bound of all publishers together: another's sheets never go.
	c.hold(low, &Claim{Publisher: q.id}, 3200, anyRoom)
	evicted := c.Counters.Evicted.Load()
	if c.hold(mid, &Claim{Publisher: [33]byte{9}}, 300, newerRoom) || c.Counters.Evicted.Load() != evicted {
		t.Fatal("another publisher's sheet went")
	}
}

// TestOnlyRoomIsJudgedAsItIsHeld: room that was there when it was looked for
// may be gone when the sheet is held; then nothing is dropped for it.
func TestOnlyRoomIsJudgedAsItIsHeld(t *testing.T) {
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p := newPub(t, tr, 0x61)
	c := newChecker(t, tr, func(cfg *Config) { cfg.MaxSheets = 4 }) // one for one publisher
	var held [2]*postage.Sheet
	for i := range held {
		b, err := p.sheet(t, 2).Sheet.AtomicBEEF(false)
		if err != nil {
			t.Fatal(err)
		}
		if held[i], _, _ = c.checkSheet(context.Background(), b); held[i] == nil {
			t.Fatal("a good sheet refused")
		}
	}
	by := &Claim{Publisher: p.id}
	c.hold(held[0], by, 100, anyRoom)
	c.hold(held[1], by, 100, onlyRoom)
	if !c.Holds(held[0].ID()) || c.Holds(held[1].ID()) || c.Counters.Evicted.Load() != 0 {
		t.Fatal("a sheet was dropped for one that may take only what is free")
	}
}

// TestWholeByteBound: publishers each inside their own share are held to
// the byte bound together.
func TestWholeByteBound(t *testing.T) {
	ctx := context.Background()
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	probe := newPub(t, tr, 0x60).sheet(t, 2)
	b, err := probe.Sheet.AtomicBEEF(false)
	if err != nil {
		t.Fatal(err)
	}
	bound := int64(len(b))*5 + 100
	c := newChecker(t, tr, func(cfg *Config) { cfg.MaxSheetBytes = bound })
	for i := range 8 {
		p := newPub(t, tr, byte(0x70+i))
		if _, r := c.Check(ctx, p.mint(t, p.sheet(t, 2), net1, packets(1, 60), true), net1); r != nil {
			t.Fatal(r)
		}
		if _, size := c.Held(); size > bound {
			t.Fatalf("%d bytes held, bound %d", size, bound)
		}
	}
	if n, _ := c.Held(); n != 5 {
		t.Fatalf("%d held, want 5", n)
	}
}

// TestDropLeavesAReplacedSheet: a recheck that judged the sheet as it was
// does not drop the one that came with its new path meanwhile.
func TestDropLeavesAReplacedSheet(t *testing.T) {
	ctx := context.Background()
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p := newPub(t, tr, 0x61)
	c := newChecker(t, tr, nil)
	st := p.sheet(t, 2)
	proof, err := st.Sheet.AtomicBEEF(false)
	if err != nil {
		t.Fatal(err)
	}
	id, r := c.AddSheet(ctx, proof)
	if r != nil {
		t.Fatal(r)
	}
	was := c.sheets.get(id)
	if _, r := c.AddSheet(ctx, proof); r != nil {
		t.Fatal(r)
	}
	if c.sheets.drop(id, was) || !c.Holds(id) {
		t.Fatal("the replaced sheet was dropped")
	}
	if !c.sheets.drop(id, c.sheets.get(id)) || c.Holds(id) {
		t.Fatal("the sheet held was not dropped")
	}
}

// panics is a header source that faults.
type panics struct{ *goldentest.Tracker }

func (panics) IsValidRootForHeight(context.Context, *chainhash.Hash, uint32) (bool, error) {
	panic("a fault")
}

// TestLoadSurvivesAFault: an entry whose check faults is left out, and the
// load ends.
func TestLoadSurvivesAFault(t *testing.T) {
	ctx := context.Background()
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p := newPub(t, tr, 0x61)
	c := newChecker(t, tr, nil)
	if _, r := c.Check(ctx, p.mint(t, p.sheet(t, 2), net1, packets(1, 60), true), net1); r != nil {
		t.Fatal(r)
	}
	path := filepath.Join(t.TempDir(), "s.sheets")
	if err := c.SaveSheets(path); err != nil {
		t.Fatal(err)
	}
	bad := newChecker(t, tr, func(cfg *Config) { cfg.Verifier.Headers = panics{tr} })
	if held, refused, err := bad.LoadSheets(ctx, path); held != 0 || refused != 1 || err != nil {
		t.Fatalf("%d held, %d refused, %v", held, refused, err)
	}
}

// chain is a header source a test reorganizes, stops and counts.
type chain struct {
	*goldentest.Tracker
	err   error
	mu    sync.Mutex // a load asks from several goroutines
	asked []uint32
}

func (c *chain) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	c.mu.Lock()
	c.asked = append(c.asked, height)
	c.mu.Unlock()
	if c.err != nil {
		return false, c.err
	}
	return c.Tracker.IsValidRootForHeight(ctx, root, height)
}

// TestRecheck: a sheet whose block a reorg took is dropped, and only then.
func TestRecheck(t *testing.T) {
	ctx := context.Background()
	tr := &chain{Tracker: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}}
	p := newPub(t, tr.Tracker, 0x61)
	c, err := New(Config{Verifier: &postage.Verifier{Headers: tr, MaxBytes: stamp.MaxProof,
		Policy: postage.Policy{MinValue: 1, MinConf: 1, Seen: &memSeen{m: map[postage.Outpoint][32]byte{}}}}})
	if err != nil {
		t.Fatal(err)
	}
	a, b := p.sheet(t, 4), p.sheet(t, 4) // heights 900 and 901
	for _, st := range []Stamp{a, b} {
		if _, r := c.Check(ctx, p.mint(t, st, net1, packets(1, 60), true), net1); r != nil {
			t.Fatal(r)
		}
	}
	recheck := func(what string, dropped, held, asked int, fails bool) {
		t.Helper()
		tr.asked = nil
		n, err := c.Recheck(ctx)
		if h, _ := c.Held(); n != dropped || h != held || len(tr.asked) != asked || (err != nil) != fails {
			t.Fatalf("%s: %d dropped, %d held, %d asked, %v", what, n, h, len(tr.asked), err)
		}
	}
	recheck("nothing changed", 0, 2, 2, false)
	tr.err = errors.New("down")
	recheck("no answer", 0, 2, 2, true)
	tr.err = nil
	// A reorg takes block 900, while the source is still behind it, then not.
	tr.Roots[900] = b.Sheet.TxID().String()
	tr.Tip = 899
	recheck("a source below both blocks", 0, 2, 0, false)
	tr.Tip = 1001
	recheck("a block a hundred deep", 0, 2, 1, false)
	tr.Tip = 1000
	recheck("the reorg", 1, 1, 2, false)
	if c.Holds(*a.Sheet.TxID()) || !c.Holds(*b.Sheet.TxID()) || c.Counters.Reorged.Load() != 1 {
		t.Fatal("the wrong sheet was dropped")
	}
	a.Vout = 1
	if _, r := c.Check(ctx, p.mint(t, a, net1, packets(1, 60), true), net1); r == nil || r.Reason != BadSheet {
		t.Fatalf("the sheet under its old path: %v", r)
	}
	// Mined again in another block, it is taken with its new path.
	goldentest.Proven(a.Sheet, 905)
	tr.Roots[905] = a.Sheet.TxID().String()
	if _, r := c.Check(ctx, p.mint(t, a, net1, packets(1, 60), true), net1); r != nil {
		t.Fatal(r)
	}
}

// TestSheetsFile: sheets held are kept, with whose they are, and are checked
// in full before they are held again. No file, however damaged, admits a
// sheet or a publisher that would not pass.
func TestSheetsFile(t *testing.T) {
	ctx := context.Background()
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p, q := newPub(t, tr, 0x61), newPub(t, tr, 0x62)
	c := newChecker(t, tr, nil)
	path := filepath.Join(t.TempDir(), "s.sheets")
	if err := c.SaveSheets(path); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("a checker that held nothing wrote a file")
	}
	if n, bad, err := c.LoadSheets(ctx, path); n != 0 || bad != 0 || err != nil {
		t.Fatalf("no file: %d %d %v", n, bad, err)
	}
	var sts []Stamp
	for _, w := range []*pub{p, q, p} {
		st := w.sheet(t, 4)
		sts = append(sts, st)
		if _, r := c.Check(ctx, w.mint(t, st, net1, packets(1, 60), true), net1); r != nil {
			t.Fatal(r)
		}
	}
	nobody := p.sheet(t, 1)
	proof, _ := nobody.Sheet.AtomicBEEF(false)
	if _, r := c.AddSheet(ctx, proof); r != nil {
		t.Fatal(r)
	}
	// A stale temporary file, open to all, is no obstacle and is not reused.
	if err := os.WriteFile(path+".tmp", []byte("x"), 0o644); err != nil { //nolint:gosec // the point of the test
		t.Fatal(err)
	}
	if err := c.SaveSheets(path); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(path)
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("%v %v", fi.Mode(), err)
	}
	good, err := os.ReadFile(path) //nolint:gosec // the test's own file
	if err != nil {
		t.Fatal(err)
	}
	// Unchanged, it is not written again.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := c.SaveSheets(path); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("written though nothing changed")
	}

	load := func(b []byte, headers *goldentest.Tracker, tune func(*Config)) (*Checker, int, int, error) {
		t.Helper()
		if err := os.WriteFile(path, b, 0o600); err != nil {
			t.Fatal(err)
		}
		c := newChecker(t, headers, tune)
		n, bad, err := c.LoadSheets(ctx, path)
		if held, _ := c.Held(); held != n {
			t.Fatalf("%d held, %d said", held, n)
		}
		return c, n, bad, err
	}
	owners := map[chainhash.Hash][33]byte{*sts[0].Sheet.TxID(): p.id, *sts[1].Sheet.TxID(): q.id, *sts[2].Sheet.TxID(): p.id}
	honest := func(c *Checker) {
		t.Helper()
		for id, e := range c.sheets.held {
			if owners[id] != e.by.Publisher {
				t.Fatalf("sheet %s is held for %x", id, e.by.Publisher)
			}
		}
	}
	again, n, bad, err := load(good, tr, nil)
	if n != 3 || bad != 0 || err != nil {
		t.Fatalf("%d held, %d refused, %v", n, bad, err)
	}
	honest(again)
	if list, _ := again.sheets.all(); list[0].s.ID() != *sts[2].Sheet.TxID() || list[2].s.ID() != *sts[0].Sheet.TxID() {
		t.Fatal("the order is lost")
	}
	st := sts[0]
	st.Vout = 1
	if _, r := again.Check(ctx, p.mint(t, st, net1, packets(1, 60), false), net1); r != nil {
		t.Fatalf("a batch after the restart: %v", r)
	}
	if err := again.SaveSheets(path); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(path); !bytes.Equal(b, good) { //nolint:gosec // the test's own file
		t.Fatal("what was loaded is not saved the same")
	}

	// Cut short anywhere, it gives the whole entries before the cut.
	for cut := 0; cut < len(good); cut += 13 {
		c, n, bad, err := load(good[:cut], tr, nil)
		if n > 2 || bad != 0 {
			t.Fatalf("cut at %d: %d held, %d refused, %v", cut, n, bad, err)
		}
		honest(c)
	}
	// One byte changed anywhere: never a panic, never a sheet or an owner
	// that is not genuine.
	for at := 0; at < len(good); at++ {
		b := bytes.Clone(good)
		b[at] ^= 0x01
		c, _, _, _ := load(b, tr, nil)
		honest(c)
	}
	// p's sheet written down as q's.
	first := len(sheetsMagic)
	b := bytes.Clone(good)
	copy(b[first:], q.id[:])
	if c, n, bad, _ := load(b, tr, nil); n != 2 || bad != 1 || c.Holds(*sts[2].Sheet.TxID()) {
		t.Fatalf("a changed owner: %d held, %d refused", n, bad)
	}
	// Headers that no longer have the block, that are gone, and an age that
	// has passed.
	reorg := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	for h, r := range tr.Roots {
		reorg.Roots[h] = r
	}
	delete(reorg.Roots, 900)
	if c, n, bad, _ := load(good, reorg, nil); n != 2 || bad != 1 || c.Holds(*sts[0].Sheet.TxID()) {
		t.Fatalf("a block gone: %d held, %d refused", n, bad)
	}
	late := &goldentest.Tracker{Roots: tr.Roots, Tip: 5000}
	if _, n, bad, _ := load(good, late, func(cfg *Config) { cfg.Verifier.Policy.MaxAge = 144 }); n != 0 || bad != 3 {
		t.Fatalf("too old: %d held, %d refused", n, bad)
	}
	down := newChecker(t, tr, func(cfg *Config) {
		cfg.Verifier.Headers = &chain{Tracker: tr, err: errors.New("down")}
	})
	if n, bad, err := down.LoadSheets(ctx, path); n != 0 || bad != 3 || err != nil {
		t.Fatalf("no headers: %d held, %d refused, %v", n, bad, err)
	}
	done, cancel := context.WithCancel(ctx)
	cancel()
	if n, _, _ := newChecker(t, tr, nil).LoadSheets(done, path); n != 0 {
		t.Fatalf("no time: %d held", n)
	}
	// Not the file at all.
	for name, b := range map[string][]byte{"empty": {}, "noise": []byte("hello"), "too large": append(bytes.Clone(good), make([]byte, MaxSheetsFile)...)} {
		if _, n, _, err := load(b, tr, nil); n != 0 || !errors.Is(err, ErrSheetsFile) {
			t.Fatalf("%s: %d held, %v", name, n, err)
		}
	}
	if _, _, err := newChecker(t, tr, nil).LoadSheets(ctx, t.TempDir()); !errors.Is(err, ErrSheetsFile) {
		t.Fatalf("a directory: %v", err)
	}
	if err := c.SaveSheets(filepath.Join(t.TempDir(), "none", "s")); err != nil {
		t.Fatal("a save with nothing changed failed")
	}
	if _, r := c.Check(ctx, p.mint(t, p.sheet(t, 1), net1, packets(1, 60), true), net1); r != nil {
		t.Fatal(r)
	}
	if err := c.SaveSheets(filepath.Join(t.TempDir(), "none", "s")); err == nil {
		t.Fatal("a save to nowhere passed")
	}
	if err := c.SaveSheets(path); err != nil {
		t.Fatalf("the save after a failed one: %v", err)
	}
}

// TestSheetsFileBounded: the file is bounded, keeps the newest, and one
// publisher's sheets leave room for another's.
func TestSheetsFileBounded(t *testing.T) {
	ctx := context.Background()
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p, q := newPub(t, tr, 0x61), newPub(t, tr, 0x62)
	c := newChecker(t, tr, nil)
	quiet := q.sheet(t, 1)
	if _, r := c.Check(ctx, q.mint(t, quiet, net1, packets(1, 60), true), net1); r != nil {
		t.Fatal(r)
	}
	var last Stamp
	for range 8 {
		last = p.sheet(t, 15000) // about 700 KB
		if _, r := c.Check(ctx, p.mint(t, last, net1, packets(1, 60), true), net1); r != nil {
			t.Fatal(r)
		}
	}
	path := filepath.Join(t.TempDir(), "s.sheets")
	if err := c.SaveSheets(path); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(path)
	if err != nil || fi.Size() > MaxSheetsFile/PublisherShare+4096 {
		t.Fatalf("%d bytes, %v", fi.Size(), err)
	}
	began := time.Now()
	c2 := newChecker(t, tr, nil)
	n, _, err := c2.LoadSheets(ctx, path)
	if err != nil || n < 4 || n > 8 || !c2.Holds(*last.Sheet.TxID()) || !c2.Holds(*quiet.Sheet.TxID()) {
		t.Fatalf("%d held, %v", n, err)
	}
	t.Logf("%d sheets, %d bytes, checked again in %v", n, fi.Size(), time.Since(began))
}

// TestSheetsConcurrent: checks, saves, rechecks and evictions at once (run
// with -race).
func TestSheetsConcurrent(t *testing.T) {
	ctx := context.Background()
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	type work struct{ objs [][]byte }
	var all []work
	for i := range 4 {
		p := newPub(t, tr, byte(0x61+i))
		var w work
		for range 6 {
			st := p.sheet(t, 4)
			for v := range uint32(4) {
				st.Vout = v
				w.objs = append(w.objs, p.mint(t, st, net1, packets(1, 60), true))
			}
		}
		all = append(all, w)
	}
	c := newChecker(t, tr, func(cfg *Config) { cfg.MaxSheets = 8 })
	path := filepath.Join(t.TempDir(), "s.sheets")
	var wg, side sync.WaitGroup
	stop := make(chan struct{})
	side.Add(1)
	go func() {
		defer side.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := c.Recheck(ctx); err != nil {
				t.Error(err)
			}
			if err := c.SaveSheets(path); err != nil {
				t.Error(err)
			}
		}
	}()
	for _, w := range all {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, o := range w.objs {
				if _, r := c.Check(ctx, o, net1); r != nil {
					t.Error(r)
				}
			}
		}()
	}
	wg.Wait()
	close(stop)
	side.Wait()
	n, size := c.Held()
	var sum int64
	for _, e := range c.sheets.held {
		sum += e.size
	}
	if n > 8 || size != sum {
		t.Fatalf("%d held, %d bytes counted, %d there", n, size, sum)
	}
	if c.Counters.Accepted.Load() != 96 {
		t.Fatalf("%d accepted", c.Counters.Accepted.Load())
	}
}

// BenchmarkMiss is what proving a claim costs: a genuine batch whose sheet
// is not held, and one forged under its publisher's key.
func BenchmarkMiss(b *testing.B) {
	ctx := context.Background()
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p, thief := newPub(b, tr, 0x61), newPub(b, tr, 0x62)
	st := p.sheet(b, 2)
	asP := *thief
	asP.id = p.id
	moved := subject(b, p.mint(b, st, net1, packets(8, 1280), false))
	moved.Inputs[0].SourceTXID = &chainhash.Hash{7}
	for name, obj := range map[string][]byte{
		"genuine":     p.mint(b, st, net1, packets(8, 1280), false),
		"another key": asP.mint(b, thief.sheet(b, 1), net1, packets(8, 1280), false),
		"moved":       bare(b, moved),
	} {
		b.Run(name, func(b *testing.B) {
			c := newChecker(b, tr, nil)
			for b.Loop() {
				if _, r := c.Check(ctx, obj, net1); r == nil {
					b.Fatal("passed")
				}
			}
		})
	}
}
