package record

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/cbor"
)

func sampleBatch(t *testing.T) *Batch {
	t.Helper()
	body, err := EncodePackets([][]byte{{0x45, 1, 2}, {0x60, 3}}, 5)
	if err != nil {
		t.Fatal(err)
	}
	r := &Batch{Seq: 9, Type: TypeIPPackets, Body: body, Created: 1_800_000_000_000_000}
	// The generator point: a key in its one encoding.
	copy(r.Publisher[:], []byte{0x02, 0x79, 0xbe, 0x66, 0x7e, 0xf9, 0xdc, 0xbb, 0xac, 0x55, 0xa0, 0x62, 0x95, 0xce, 0x87, 0x0b, 0x07,
		0x02, 0x9b, 0xfc, 0xdb, 0x2d, 0xce, 0x28, 0xd9, 0x59, 0xf2, 0x81, 0x5b, 0x16, 0xf8, 0x17, 0x98})
	for i := range r.Network {
		r.Network[i] = byte(i)
	}
	for i := range r.SheetKey {
		r.SheetKey[i] = 0xa0 + byte(i)
	}
	return r
}

func TestBatchRoundTrip(t *testing.T) {
	r := sampleBatch(t)
	r.Unknown = map[uint64]RawMessage{12: {0x18, 0x2a}}
	b, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	back, err := DecodeBatch(b)
	if err != nil {
		t.Fatal(err)
	}
	again, err := back.Encode()
	if err != nil || !bytes.Equal(again, b) {
		t.Fatalf("does not read back: %v", err)
	}
	if v, ok := IsBatch(b); !ok || v != 2 {
		t.Fatal("not told as version 2")
	}
	pub, key, err := Peek(b)
	if err != nil || pub != r.Publisher || key != r.SheetKey {
		t.Fatalf("peek: %v", err)
	}
	// A seq of every head length keeps the peek's offsets right.
	for _, seq := range []uint64{1, 23, 24, 255, 256, 65536, 1 << 32, 1<<64 - 1} {
		r.Seq = seq
		b, err := r.Encode()
		if err != nil {
			t.Fatal(err)
		}
		if _, key, err := Peek(b); err != nil || key != r.SheetKey {
			t.Fatalf("peek at seq %d: %v", seq, err)
		}
	}
}

func TestBatchRefusals(t *testing.T) {
	edit := func(f func(*Batch)) error {
		r := sampleBatch(t)
		f(r)
		_, err := r.Encode()
		return err
	}
	for name, c := range map[string]struct {
		f    func(*Batch)
		want error
	}{
		"seq zero":           {func(r *Batch) { r.Seq = 0 }, ErrField},
		"type zero":          {func(r *Batch) { r.Type = 0 }, ErrField},
		"empty body":         {func(r *Batch) { r.Body = nil }, ErrField},
		"key ref, no suite":  {func(r *Batch) { r.KeyRef = []byte{1} }, ErrField},
		"suite 1, short ref": {func(r *Batch) { r.Suite = 1; r.KeyRef = make([]byte, 16) }, ErrField},
		"suite 1, bad key":   {func(r *Batch) { r.Suite = 1; r.KeyRef = make([]byte, KeyRefSuite1) }, ErrField},
		"suite 1, short body": {func(r *Batch) {
			r.Suite = 1
			r.KeyRef = append(r.Publisher[:], make([]byte, 16)...)
			r.Body = make([]byte, 16)
		}, ErrField},
		"long key ref":         {func(r *Batch) { r.Suite = 9; r.KeyRef = make([]byte, 65) }, ErrBounds},
		"sealed offer":         {func(r *Batch) { r.Type = TypeOffer; r.Suite = 9 }, ErrField},
		"clear body not array": {func(r *Batch) { r.Body = []byte{0x01} }, ErrShape},
		"bad padding":          {func(r *Batch) { r.Body = append(r.Body, 1) }, ErrMalformed},
		"clear probe":          {func(r *Batch) { r.Type = TypeProbe; r.Body = Probe(ProbeAsk) }, ErrField},
		"bad offer":            {func(r *Batch) { r.Type = TypeOffer; r.Body = make([]byte, OfferLen) }, ErrField},
		"publisher not a key":  {func(r *Batch) { r.Publisher[0] = 4 }, ErrField},
		"unknown key 64":       {func(r *Batch) { r.Unknown = map[uint64]RawMessage{64: {0x01}} }, ErrField},
		"unknown key 9":        {func(r *Batch) { r.Unknown = map[uint64]RawMessage{9: {0x01}} }, ErrField},
	} {
		if err := edit(c.f); !errors.Is(err, c.want) {
			t.Errorf("%s: %v, want %v", name, err, c.want)
		}
	}
	// An unknown suite and an unknown payload type are opaque, not refused.
	if err := edit(func(r *Batch) { r.Suite = 9; r.KeyRef = []byte{1, 2}; r.Body = []byte{7} }); err != nil {
		t.Errorf("an unknown suite: %v", err)
	}
	if err := edit(func(r *Batch) { r.Type = 200; r.Body = []byte{7} }); err != nil {
		t.Errorf("an unknown payload type: %v", err)
	}
}

// TestBatchCritical: a key of 64 or above refuses the record on decode, and a
// version 1 record is not a version 2 one.
// TestProbeBody: a probe's body is 1 to MaxProbe bytes and its first byte
// says which it is; a sealed probe is a record like any other.
func TestProbeBody(t *testing.T) {
	for _, k := range []byte{ProbeAsk, ProbeAnswer} {
		if got, err := ParseProbe(Probe(k)); err != nil || got != k {
			t.Fatalf("probe %d: %d, %v", k, got, err)
		}
	}
	if got, err := ParseProbe(append(Probe(ProbeAsk), make([]byte, MaxProbe-1)...)); err != nil || got != ProbeAsk {
		t.Fatalf("a probe with bytes after the first: %d, %v", got, err)
	}
	for _, b := range [][]byte{nil, make([]byte, MaxProbe+1)} {
		if _, err := ParseProbe(b); !errors.Is(err, ErrBounds) {
			t.Fatalf("a probe of %d bytes: %v", len(b), err)
		}
	}
	r := sampleBatch(t)
	r.Type, r.Suite, r.KeyRef, r.Body = TypeProbe, SuiteOneTime, append(r.Publisher[:], make([]byte, 16)...), make([]byte, SealOverhead+1)
	b, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if back, err := DecodeBatch(b); err != nil || back.Type != 4 {
		t.Fatalf("a sealed probe: %v", err)
	}
}

// TestOfferProbe: an offer's record states a probe interval under a key a
// reader may ignore, and one that states none, or something else there,
// states none.
func TestOfferProbe(t *testing.T) {
	r := sampleBatch(t)
	if _, ok := OfferedProbe(r); ok {
		t.Fatal("a record with no key 10 states an interval")
	}
	r.Unknown = OfferProbe(1500 * time.Millisecond)
	b, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	back, err := DecodeBatch(b)
	if err != nil {
		t.Fatal(err)
	}
	if d, ok := OfferedProbe(back); !ok || d != 1500*time.Millisecond || KOfferProbe != 10 {
		t.Fatalf("the interval read back: %s, %v", d, ok)
	}
	// A count of milliseconds too large for a duration states nothing: as
	// nanoseconds this one would wrap to a little over ten seconds.
	big := OfferProbe(0)
	big[KOfferProbe], err = cbor.Encode(uint64(18446744073710 + 10000))
	if err != nil {
		t.Fatal(err)
	}
	back.Unknown = big
	if d, ok := OfferedProbe(back); ok {
		t.Fatalf("a count that wraps read as %s", d)
	}
	back.Unknown[KOfferProbe] = RawMessage{0x41, 0x01} // a byte string
	if _, ok := OfferedProbe(back); ok {
		t.Fatal("a byte string read as an interval")
	}
}

func TestBatchCritical(t *testing.T) {
	r := sampleBatch(t)
	b, _ := r.Encode()
	v, err := cbor.DecodeValue(b)
	if err != nil {
		t.Fatal(err)
	}
	m := append(v.(cbor.Map), cbor.Pair{Key: uint64(64), Val: uint64(1)})
	crit, err := cbor.Encode(m)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeBatch(crit); !errors.Is(err, ErrCritical) {
		t.Fatalf("key 64: %v, want %v", err, ErrCritical)
	}
	m = append(v.(cbor.Map), cbor.Pair{Key: uint64(63), Val: uint64(1)})
	fine, _ := cbor.Encode(m)
	if _, err := DecodeBatch(fine); err != nil {
		t.Fatalf("key 63: %v", err)
	}
	if _, err := DecodeBatch(b[:len(b)-1]); err == nil {
		t.Fatal("a truncated record decoded")
	}
	if _, err := DecodeBatch(append(bytes.Clone(b), 0)); err == nil {
		t.Fatal("a record with a trailing byte decoded")
	}
}

func TestPacketsBody(t *testing.T) {
	if _, err := EncodePackets([][]byte{{1}}, int(^uint(0)>>1)); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("padding past any bound: %v", err)
	}
	if _, err := EncodePackets(nil, 0); !errors.Is(err, ErrBounds) {
		t.Fatalf("no packets: %v", err)
	}
	if _, err := EncodePackets([][]byte{make([]byte, MaxPacketSize+1)}, 0); !errors.Is(err, ErrBounds) {
		t.Fatalf("a long packet: %v", err)
	}
	b, err := EncodePackets([][]byte{{1}, {2, 3}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, pad := range []int{0, 1, 300} {
		got, err := DecodePackets(append(bytes.Clone(b), make([]byte, pad)...))
		if err != nil || len(got) != 2 || !bytes.Equal(got[1], []byte{2, 3}) {
			t.Fatalf("pad %d: %v", pad, err)
		}
	}
	if _, err := DecodePackets([]byte{0x80}); !errors.Is(err, ErrBounds) {
		t.Fatalf("an empty array: %v", err)
	}
	if _, err := DecodePackets([]byte{0x81, 0x01}); !errors.Is(err, ErrShape) {
		t.Fatalf("a packet that is a number: %v", err)
	}
	o := Offer{NotAfter: 1_900_000_000}
	copy(o.OneTime[:], sampleBatch(t).Publisher[:])
	o.Receiver, o.Answers = o.OneTime, [OfferRefLen]byte{1, 2, 3}
	enc := o.Bytes()
	if back, err := ParseOffer(enc); err != nil || back != o || len(enc) != 87 || enc[0] != 2 {
		t.Fatalf("offer: %v", err)
	}
	// Version 2, field by field: the one-time key at 1, the receiver at 34,
	// the offer answered at 67, the end at 83.
	if !bytes.Equal(enc[1:34], o.OneTime[:]) || !bytes.Equal(enc[34:67], o.Receiver[:]) || !bytes.Equal(enc[67:83], o.Answers[:]) ||
		binary.BigEndian.Uint32(enc[83:]) != o.NotAfter {
		t.Fatalf("offer layout: %x", enc)
	}
	bad := bytes.Clone(enc)
	bad[34] = 9 // the receiver is not a key
	if _, err := ParseOffer(bad); !errors.Is(err, ErrField) {
		t.Fatalf("an offer to no key: %v", err)
	}
	if _, err := ParseOffer(enc[:38]); !errors.Is(err, ErrField) {
		t.Fatalf("a version 1 length: %v", err)
	}
}

// TestSuite2AndHandover: the record's rules for suite 2 and payload type 3,
// and the handover body, each bound from both sides.
func TestSuite2AndHandover(t *testing.T) {
	ref := func(n int, period byte) []byte {
		b := make([]byte, n)
		b[n-1] = period
		return b
	}
	for name, c := range map[string]struct {
		typ, suite uint8
		ref        []byte
		body       int
		ok         bool
	}{
		"suite 2":                       {TypeIPPackets, SuiteTopic, ref(20, 1), 17, true},
		"suite 2, 19 byte reference":    {TypeIPPackets, SuiteTopic, ref(19, 1), 17, false},
		"suite 2, 21 byte reference":    {TypeIPPackets, SuiteTopic, ref(21, 1), 17, false},
		"suite 2, period 0":             {TypeIPPackets, SuiteTopic, ref(20, 0), 17, false},
		"suite 2, a body of the tag":    {TypeIPPackets, SuiteTopic, ref(20, 1), 16, false},
		"suite 2, another payload type": {200, SuiteTopic, ref(20, 1), 17, true},
		"a handover in the clear":       {TypeHandover, SuiteNone, nil, 57, false},
		"a handover, suite 2":           {TypeHandover, SuiteTopic, ref(20, 1), 73, true},
		"a handover, an unknown suite":  {TypeHandover, 9, []byte{1}, 73, true},
	} {
		r := sampleBatch(t)
		r.Type, r.Suite, r.KeyRef, r.Body = c.typ, c.suite, c.ref, make([]byte, c.body)
		b, err := r.Encode()
		if (err == nil) != c.ok {
			t.Errorf("%s: %v", name, err)
		}
		if err == nil {
			if _, err := DecodeBatch(b); err != nil {
				t.Errorf("%s: decode: %v", name, err)
			}
		}
	}
	h := Handover{Period: 7, NotAfter: 1_900_000_000}
	for i := range h.Run {
		h.Run[i] = byte(0xc0 + i)
	}
	for i := range h.Hand {
		h.Hand[i] = byte(i + 1)
	}
	enc := h.Bytes()
	if back, err := ParseHandover(enc); err != nil || back != h || len(enc) != 57 || enc[0] != 1 {
		t.Fatalf("handover: %v", err)
	}
	if !bytes.Equal(enc[1:17], h.Run[:]) || binary.BigEndian.Uint32(enc[17:]) != 7 || !bytes.Equal(enc[21:53], h.Hand[:]) ||
		binary.BigEndian.Uint32(enc[53:]) != h.NotAfter {
		t.Fatalf("handover layout: %x", enc)
	}
	if k := h.KeyRef(); !bytes.Equal(k[:16], h.Run[:]) || binary.BigEndian.Uint32(k[16:]) != 7 {
		t.Fatalf("key reference %x", k)
	}
	for name, bad := range map[string][]byte{
		"56 bytes":  enc[:56],
		"58 bytes":  append(bytes.Clone(enc), 0),
		"version 0": append([]byte{0}, enc[1:]...),
		"version 2": append([]byte{2}, enc[1:]...),
		"period 0":  append(append(bytes.Clone(enc[:17]), 0, 0, 0, 0), enc[21:]...),
		"empty":     nil,
	} {
		if got, err := ParseHandover(bad); !errors.Is(err, ErrField) || got != (Handover{}) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func FuzzParseHandover(f *testing.F) {
	h := Handover{Period: 1, NotAfter: 1}
	f.Add(h.Bytes())
	f.Add([]byte{1})
	f.Fuzz(func(t *testing.T, in []byte) {
		got, err := ParseHandover(in)
		if err != nil {
			if got != (Handover{}) {
				t.Fatal("a refused handover left fields behind")
			}
			return
		}
		if len(in) != HandoverLen || got.Period == 0 || !bytes.Equal(got.Bytes(), in) {
			t.Fatalf("an accepted handover does not encode back: %x", in)
		}
	})
}

func FuzzDecodeBatch(f *testing.F) {
	r := &Batch{Seq: 1, Type: 200, Body: []byte{1}}
	copy(r.Publisher[:], []byte{0x02, 0x79, 0xbe, 0x66, 0x7e, 0xf9, 0xdc, 0xbb, 0xac, 0x55, 0xa0, 0x62, 0x95, 0xce, 0x87, 0x0b, 0x07,
		0x02, 0x9b, 0xfc, 0xdb, 0x2d, 0xce, 0x28, 0xd9, 0x59, 0xf2, 0x81, 0x5b, 0x16, 0xf8, 0x17, 0x98})
	b, _ := r.Encode()
	f.Add(b)
	// Seeds of every suite, the clear payload types and unknown keys.
	pub := r.Publisher
	period := append(make([]byte, RunIDSize), 0, 0, 0, 1)
	offer := Offer{OneTime: pub, Receiver: pub, NotAfter: 1}
	packets, _ := EncodePackets([][]byte{{0x60}, {0x45, 1}}, 3)
	for _, edit := range []func(*Batch){
		func(r *Batch) { r.Type, r.Body = TypeIPPackets, packets },
		func(r *Batch) { r.Type, r.Body, r.Unknown = TypeOffer, offer.Bytes(), OfferProbe(1e9) },
		func(r *Batch) {
			r.Suite, r.KeyRef, r.Body = SuiteOneTime, append(pub[:], make([]byte, 16)...), make([]byte, 17)
		},
		func(r *Batch) { r.Type, r.Suite, r.KeyRef, r.Body = TypeHandover, SuiteTopic, period, make([]byte, 73) },
		func(r *Batch) { r.Suite, r.KeyRef, r.Seq = 9, []byte{1}, 1<<64-1 },
		func(r *Batch) { r.Unknown = map[uint64]RawMessage{10: {0x82, 0x41, 0x01, 0xf5}, 63: {0x61, 'x'}} },
	} {
		s := *r
		edit(&s)
		if b, err := s.Encode(); err == nil {
			f.Add(b)
		}
	}
	f.Add([]byte{0xa0})
	f.Fuzz(func(t *testing.T, in []byte) {
		got, err := DecodeBatch(in)
		if err != nil {
			if got != nil {
				t.Fatal("a refused record was returned")
			}
			return
		}
		// Decoding is strict, so the canonical form is the input itself.
		again, err := got.Encode()
		if err != nil || !bytes.Equal(again, in) {
			t.Fatalf("an accepted record does not encode back: %v", err)
		}
		if v, ok := IsBatch(in); !ok || v != 2 {
			t.Fatal("an accepted record is not told as version 2")
		}
		pub, network, key, err := PeekNetwork(in)
		if err != nil || pub != got.Publisher || network != got.Network || key != got.SheetKey {
			t.Fatalf("peek disagrees with decode: %v", err)
		}
	})
}
