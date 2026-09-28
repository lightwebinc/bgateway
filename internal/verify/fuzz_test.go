package verify

import (
	"bytes"
	"context"
	"crypto/sha256"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/record"
)

// FuzzVerifyDelivery feeds arbitrary delivery records to two verifiers, one
// holding the tree (the steady path) and one empty (the tree check on a
// miss, and the pending cache). The invariants: nothing panics (a recovered
// panic counts), and a record is accepted only when its carrier is one the
// publisher signed, byte for byte, carrying that carrier's record.
//
// The expected txids are computed here, independently of the code under
// test: a double SHA-256 (crypto/sha256) of the serialised carrier bytes
// this test built and signed. An accepted input must contain one of those
// carriers' bytes verbatim, and the verifier's b.Carrier, the hash of the
// subject transaction as go-sdk parses it back out of the object, and that
// carrier's own txid must all be equal. The packets are compared with the
// signed record's byte for byte.
// Seeds are valid delivery records in every form, the hostile objects of the
// refusal table, and their truncations.
func FuzzVerifyDelivery(f *testing.F) {
	ctx := context.Background()
	fix := newFx(f, 97, "fuzz publisher", 8)
	type signed struct {
		raw     []byte // the carrier's serialised bytes, as this test built them
		seq     uint64
		topic   string
		packets [][]byte
	}
	carriers := map[[32]byte]signed{}
	var seeds [][]byte
	deliver := func(obj []byte) []byte {
		sub, err := carrier.Submission(testTopic, obj, carrier.MaxObjectOpen)
		if err != nil {
			f.Fatal(err)
		}
		return objfmt.EncodeBEEFDelivery(objfmt.TopicID(testTopic), sub)
	}
	for vout := uint32(0); vout < 4; vout++ {
		rb := fix.record(f, uint64(vout)+1, nil)
		rec, err := record.Decode(rb)
		if err != nil {
			f.Fatal(err)
		}
		k := fix.carrier(f, vout, rb)
		raw := k.Bytes()
		carriers[sha256d(raw)] = signed{raw, uint64(vout) + 1, testTopic, rec.Packets}
		seeds = append(seeds,
			deliver(atomicBEEF(f, k)),
			deliver(v2BEEF(f, k)),
			objfmt.EncodeBEEFDelivery(objfmt.TopicID(testTopic), v2BEEF(f, k)), // bare object
		)
	}
	// Hostile objects: a forged signature, truncations, inflated counts.
	k0 := fix.carrier(f, 0, fix.record(f, 1, nil))
	k5 := fix.carrier(f, 5, fix.record(f, 6, nil))
	seeds = append(seeds, deliver(forged(f, k0, k5)))
	first := atomicBEEF(f, k0)
	good := v2BEEF(f, k0)
	inflated := append([]byte{}, good...)
	inflated[4] = 0xfe
	inflated = append(inflated[:5], append([]byte{0xff, 0xff, 0xff, 0x7f}, inflated[5:]...)...)
	seeds = append(seeds, objfmt.EncodeBEEFDelivery(objfmt.TopicID(testTopic), inflated))
	for _, n := range []int{0, 1, 4, 36, 37, 40, 80, len(first) / 2, len(first) - 1} {
		d := deliver(first)
		seeds = append(seeds, d[:min(n, len(d))])
	}
	seeds = append(seeds, append(deliver(good), 0), objfmt.EncodeBEEFDelivery(objfmt.TopicID("tm_bgw_other"), good))
	for _, s := range seeds {
		f.Add(s)
	}

	held, err := New(Options{Tracker: fix.chain.Store})
	if err != nil {
		f.Fatal(err)
	}
	checked, err := held.AddTree(ctx, fix.tree, fix.id.PubKey())
	if err != nil {
		f.Fatal(err)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		steady, err := New(Options{Tracker: fix.chain.Store})
		if err != nil {
			t.Fatal(err)
		}
		if _, st, _ := steady.cache.Insert(checked); st != Present {
			t.Fatal("tree not inserted")
		}
		cold, err := New(Options{Tracker: fix.chain.Store})
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range []*Verifier{steady, cold} {
			in := bytes.Clone(data)
			b, err := v.VerifyDelivery(ctx, in)
			if v.Counters().Refused(ReasonPanic) != 0 {
				t.Fatalf("panic recovered: %v", err)
			}
			if err != nil {
				if reasonOf(err) == numReasons {
					t.Fatalf("refusal without a reason: %v", err)
				}
				continue
			}
			// The signed carriers whose bytes the input carries, by the
			// txids this test computed.
			var want *signed
			var wantID [32]byte
			for id, c := range carriers {
				if bytes.Contains(data, c.raw) && chainhash.Hash(id) == b.Carrier {
					want, wantID = &c, id
				}
			}
			if want == nil {
				t.Fatalf("accepted carrier %s is none of the signed carriers the input holds", b.Carrier)
			}
			_, sub, _, perr := transaction.ParseBeef(b.Object)
			if perr != nil || sub == nil {
				t.Fatalf("accepted object has no subject: %v", perr)
			}
			if sraw := sub.Bytes(); !bytes.Equal(sraw, want.raw) || sha256d(sraw) != wantID {
				t.Fatalf("accepted subject is not the signed carrier %x", wantID)
			}
			if b.Seq != want.seq || b.Topic != want.topic || b.Publisher != [33]byte(fix.id.PubKey().Compressed()) {
				t.Fatalf("accepted batch differs from the signed carrier: seq %d topic %q", b.Seq, b.Topic)
			}
			if len(b.Packets) != len(want.packets) {
				t.Fatalf("accepted %d packets, signed %d", len(b.Packets), len(want.packets))
			}
			for i := range want.packets {
				if !bytes.Equal(b.Packets[i], want.packets[i]) {
					t.Fatalf("packet %d differs from the signed record", i)
				}
			}
		}
	})
}

// sha256d is the double SHA-256 of b, as a txid in internal byte order,
// computed with crypto/sha256 alone.
func sha256d(b []byte) [32]byte {
	h := sha256.Sum256(b)
	return sha256.Sum256(h[:])
}
