package fabric

import (
	"context"
	"crypto/sha256"
	"sync/atomic"
	"testing"

	"github.com/lightwebinc/bcommon/goldentest"

	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/seal"
)

// sealedObj mints one object sealed under s for network.
func sealedObj(tb testing.TB, p *pub, s *seal.TopicSender, st Stamp, network [32]byte, pkts [][]byte, withSheet bool) []byte {
	tb.Helper()
	plain, err := record.EncodePackets(pkts, 0)
	if err != nil {
		tb.Fatal(err)
	}
	seq, ref, body, err := s.Seal(record.Magic2, record.TypeIPPackets, plain)
	if err != nil {
		tb.Fatal(err)
	}
	obj, _, err := MintRecord(context.Background(), p.w, orig, st, &record.Batch{Publisher: p.id, Network: network, Seq: seq,
		Type: record.TypeIPPackets, Suite: record.SuiteTopic, KeyRef: ref, Body: body, Created: 1}, withSheet)
	if err != nil {
		tb.Fatal(err)
	}
	return obj
}

// memberKey is the key a member derives from the sender's handover.
func memberKey(tb testing.TB, s *seal.TopicSender, publisher [33]byte, network [32]byte) *seal.TopicKey {
	tb.Helper()
	var hand [seal.HandLen]byte
	period, _ := s.Current(&hand)
	k, err := seal.OpenOnly(&hand, seal.TopicNames{Publisher: publisher, Network: network, Run: s.Run(), Period: period})
	if err != nil {
		tb.Fatal(err)
	}
	return k
}

// TestSealedTopic: the sealed path of the checker (docs/topic-sealing.md,
// section 8). A batch whose key is not held is refused before the stamp and
// leaves it unused, so it is delivered once the key is there, and once
// only. A clear batch where none is allowed, another suite, and a sealed
// batch for another network are refused before the stamp. A body that does
// not open is refused after it.
func TestSealedTopic(t *testing.T) {
	ctx := context.Background()
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p := newPub(t, tr, 0x61)
	st := p.sheet(t, 16)
	at := func(v uint32) Stamp { s := st; s.Vout = v; return s }
	var count atomic.Uint64
	sender, err := seal.NewTopicSender(p.id, net1, &count)
	if err != nil {
		t.Fatal(err)
	}
	var held atomic.Pointer[seal.TopicKey]
	clear := false
	var asked [][record.KeyRefSuite2]byte
	c := newChecker(t, tr, func(cfg *Config) {
		cfg.Clear = func() bool { return clear }
		cfg.Key = func(pub [33]byte, ref [record.KeyRefSuite2]byte) Opener {
			asked = append(asked, ref)
			if k := held.Load(); k != nil && pub == p.id && ref == [record.KeyRefSuite2]byte(seal.TopicNames{Run: sender.Run(), Period: 1}.KeyRef()) {
				return k
			}
			return nil
		}
	})
	want := func(what string, obj []byte, network [32]byte, reason Reason) {
		t.Helper()
		before := c.Counters.Refused[reason].Load()
		b, r := c.Check(ctx, obj, network)
		if b != nil || r == nil || r.Reason != reason || c.Counters.Refused[reason].Load() != before+1 {
			t.Fatalf("%s: %v, want %s", what, r, reason)
		}
	}
	pk := packets(2, 100)
	first := sealedObj(t, p, sender, at(0), net1, pk, true)
	// No key: refused, and refused again, with the stamp unused.
	want("no key", first, net1, NoKey)
	want("no key, again", first, net1, NoKey)
	if len(asked) != 2 {
		t.Fatalf("the key was asked for %d times, want one lookup a batch", len(asked))
	}
	// The key arrives: the same object is delivered, once.
	held.Store(memberKey(t, sender, p.id, net1))
	b, r := c.Check(ctx, first, net1)
	if r != nil || !b.Sealed || len(b.Packets) != 2 || len(b.Packets[0]) != 100 {
		t.Fatalf("a sealed batch with its key: %v", r)
	}
	want("the same batch again", first, net1, Duplicate)
	// Another network's carry name: before the stamp.
	other := sha256.Sum256([]byte("tm_lab_other"))
	next := sealedObj(t, p, sender, at(1), net1, pk, false)
	want("another network", next, other, WrongNet)
	if b, r := c.Check(ctx, next, net1); r != nil || b == nil {
		t.Fatalf("the stamp was used by the refusal: %v", r)
	}
	// A clear batch while clear traffic is not allowed: before the stamp.
	clearObj := p.mint(t, at(2), net1, pk, false)
	want("a clear batch", clearObj, net1, Closed)
	clear = true
	if _, r := c.Check(ctx, clearObj, net1); r != nil {
		t.Fatalf("a clear batch where clear is allowed: %v", r)
	}
	// A link's suite on the topic: before the stamp.
	ref1 := make([]byte, record.KeyRefSuite1)
	copy(ref1, p.id[:])
	linkObj, _, err := MintRecord(ctx, p.w, orig, at(3), &record.Batch{Publisher: p.id, Network: net1, Seq: 99,
		Type: record.TypeIPPackets, Suite: record.SuiteOneTime, KeyRef: ref1, Body: make([]byte, 40), Created: 1}, false)
	if err != nil {
		t.Fatal(err)
	}
	want("suite 1 on the topic", linkObj, net1, Sealed)
	// A handover on the topic: before the stamp.
	hand, _, err := MintRecord(ctx, p.w, orig, at(3), &record.Batch{Publisher: p.id, Network: net1, Seq: 100,
		Type: record.TypeHandover, Suite: record.SuiteOneTime, KeyRef: ref1, Body: make([]byte, 73), Created: 1}, false)
	if err != nil {
		t.Fatal(err)
	}
	want("a handover on the topic", hand, net1, Type)
	// A body that does not open under the key held: after the stamp, which
	// is then used.
	wrongNet, err := seal.NewTopicSender(p.id, other, &count)
	if err != nil {
		t.Fatal(err)
	}
	plain, _ := record.EncodePackets(pk, 0)
	seq, _, body, _ := wrongNet.Seal(record.Magic2, record.TypeIPPackets, plain)
	forged, _, err := MintRecord(ctx, p.w, orig, at(4), &record.Batch{Publisher: p.id, Network: net1, Seq: seq,
		Type: record.TypeIPPackets, Suite: record.SuiteTopic, KeyRef: seal.TopicNames{Run: sender.Run(), Period: 1}.KeyRef(), Body: body, Created: 1}, false)
	if err != nil {
		t.Fatal(err)
	}
	want("a body sealed under another key", forged, net1, Unopened)
	want("the same again", forged, net1, Duplicate)
	// A sealed body that is not packets: after the stamp.
	seq, ref, body, _ := sender.Seal(record.Magic2, record.TypeIPPackets, []byte{0x01, 0x02})
	junk, _, err := MintRecord(ctx, p.w, orig, at(5), &record.Batch{Publisher: p.id, Network: net1, Seq: seq,
		Type: record.TypeIPPackets, Suite: record.SuiteTopic, KeyRef: ref, Body: body, Created: 1}, false)
	if err != nil {
		t.Fatal(err)
	}
	want("a sealed body that is not packets", junk, net1, BadBody)
	// A checker with no key source refuses every sealed batch, as before.
	plainChecker := newChecker(t, tr, nil)
	if _, r := plainChecker.Check(ctx, sealedObj(t, p, sender, at(6), net1, pk, true), net1); r == nil || r.Reason != Sealed {
		t.Fatalf("a checker with no keys: %v", r)
	}
}

// TestSealedSheetBeforeKey: the batch that carries a sender's sheet may come
// before the sender's handover does. It is refused for want of the key, and
// its sheet is taken all the same: the batches after the handover, which do
// not carry the sheet, are then delivered and do not wait for the next one
// that does.
func TestSealedSheetBeforeKey(t *testing.T) {
	ctx := context.Background()
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	p := newPub(t, tr, 0x63)
	st := p.sheet(t, 16)
	at := func(v uint32) Stamp { s := st; s.Vout = v; return s }
	var count atomic.Uint64
	sender, err := seal.NewTopicSender(p.id, net1, &count)
	if err != nil {
		t.Fatal(err)
	}
	var held atomic.Pointer[seal.TopicKey]
	c := newChecker(t, tr, func(cfg *Config) {
		cfg.Key = func([33]byte, [record.KeyRefSuite2]byte) Opener {
			if k := held.Load(); k != nil {
				return k
			}
			return nil
		}
	})
	first := sealedObj(t, p, sender, at(0), net1, packets(1, 60), true)
	bare := sealedObj(t, p, sender, at(1), net1, packets(1, 61), false)
	if _, r := c.Check(ctx, bare, net1); r == nil || r.Reason != NoKey || c.Counters.Sheets.Load() != 0 {
		t.Fatalf("a batch with no key and no sheet: %v", r)
	}
	if _, r := c.Check(ctx, first, net1); r == nil || r.Reason != NoKey {
		t.Fatalf("the batch that carries the sheet, before the key: %v", r)
	}
	if c.Counters.Sheets.Load() != 1 || c.Counters.Refused[Miss].Load() != 0 || c.Counters.Refused[BadSheet].Load() != 0 {
		t.Fatalf("%d sheets taken from a batch with no key", c.Counters.Sheets.Load())
	}
	held.Store(memberKey(t, sender, p.id, net1))
	later := sealedObj(t, p, sender, at(2), net1, packets(1, 62), false)
	for i, obj := range [][]byte{later, bare, first} {
		if b, r := c.Check(ctx, obj, net1); r != nil || b == nil {
			t.Fatalf("batch %d after the handover: %v", i, r)
		}
	}
}
