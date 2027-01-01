package record

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

// Hand-built CBOR, so the refusal tests control every byte of a version 2
// record.

// hd is a minimal head.
func hd(major byte, n uint64) []byte {
	m := major << 5
	switch {
	case n < 24:
		return []byte{m | byte(n)}
	case n <= 0xff:
		return []byte{m | 24, byte(n)}
	case n <= 0xffff:
		return binary.BigEndian.AppendUint16([]byte{m | 25}, uint16(n))
	case n <= 0xffffffff:
		return binary.BigEndian.AppendUint32([]byte{m | 26}, uint32(n))
	default:
		return binary.BigEndian.AppendUint64([]byte{m | 27}, n)
	}
}

func cbUint(n uint64) []byte  { return hd(0, n) }
func cbBytes(b []byte) []byte { return append(hd(2, uint64(len(b))), b...) }
func cbText(s string) []byte  { return append(hd(3, uint64(len(s))), s...) }
func cbArray(items ...[]byte) []byte {
	out := hd(4, uint64(len(items)))
	for _, it := range items {
		out = append(out, it...)
	}
	return out
}

type pair struct{ k, v []byte }

func cbMap(pairs ...pair) []byte {
	out := hd(5, uint64(len(pairs)))
	for _, p := range pairs {
		out = append(out, p.k...)
		out = append(out, p.v...)
	}
	return out
}

// basePairs is sampleBatch as pairs in canonical order.
func basePairs(t *testing.T) []pair {
	r := sampleBatch(t)
	return []pair{
		{cbUint(K2Magic), cbBytes([]byte(Magic2))},
		{cbUint(K2Publisher), cbBytes(r.Publisher[:])},
		{cbUint(K2Network), cbBytes(r.Network[:])},
		{cbUint(K2Seq), cbUint(r.Seq)},
		{cbUint(K2SheetKey), cbBytes(r.SheetKey[:])},
		{cbUint(K2PayloadType), cbUint(uint64(r.Type))},
		{cbUint(K2Suite), cbUint(uint64(r.Suite))},
		{cbUint(K2KeyRef), cbBytes(nil)},
		{cbUint(K2Body), cbBytes(r.Body)},
		{cbUint(K2Created), cbUint(r.Created)},
	}
}

func withPair(ps []pair, i int, v []byte) []pair {
	out := append([]pair(nil), ps...)
	out[i] = pair{out[i].k, v}
	return out
}

func plus(ps []pair, more ...pair) []pair {
	return append(append([]pair(nil), ps...), more...)
}

// TestHandBuiltBatchDecodes: the hand-built base is exactly what Encode
// writes for sampleBatch.
func TestHandBuiltBatchDecodes(t *testing.T) {
	enc := cbMap(basePairs(t)...)
	want, err := sampleBatch(t).Encode()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(enc, want) {
		t.Fatalf("hand-built base differs from Encode:\n%x\n%x", enc, want)
	}
	if _, err := DecodeBatch(enc); err != nil {
		t.Fatalf("hand-built base refused: %v", err)
	}
}

// TestNestingIsCountedFromOne: the record's map is level 1, and a value may
// lie at level 8 and no deeper, whether the record is read or an unknown
// value is written.
func TestNestingIsCountedFromOne(t *testing.T) {
	for level := 2; level <= 10; level++ {
		v := cbUint(1) // at level, inside arrays from level 2 on
		for range level - 2 {
			v = cbArray(v)
		}
		_, err := DecodeBatch(cbMap(plus(basePairs(t), pair{cbUint(40), v})...))
		for what, err := range map[string]error{"read": err, "written": checkUnknown(v)} {
			if level <= 8 && err != nil || level > 8 && !errors.Is(err, ErrBounds) {
				t.Errorf("%s, a value at level %d: %v", what, level, err)
			}
		}
	}
}

// TestDecodeBatchRefusals: every refusal path of DecodeBatch, each with the
// sentinel it wraps.
func TestDecodeBatchRefusals(t *testing.T) {
	base := basePairs(t)
	enc := cbMap(base...)
	body := func(b []byte) []byte { return cbMap(withPair(base, K2Body, cbBytes(b))...) }

	deep := cbUint(1)
	for i := 0; i < maxNestedLevels; i++ {
		deep = cbArray(deep)
	}
	many := make([][]byte, MaxPackets+1)
	for i := range many {
		many[i] = cbBytes([]byte{0x60})
	}
	manyPairs := append([]pair(nil), base...)
	for k := uint64(10); len(manyPairs) <= maxMapPairs; k++ {
		manyPairs = append(manyPairs, pair{cbUint(k), cbUint(0)})
	}
	swapped := append([]pair(nil), base...)
	swapped[2], swapped[3] = swapped[3], swapped[2]
	badPoint := make([]byte, PublisherSize)
	badPoint[0] = 0x02
	for i := 1; i < len(badPoint); i++ {
		badPoint[i] = 0xff
	}
	suite := func(s uint64, ref, b []byte) []byte {
		ps := withPair(base, K2Suite, cbUint(s))
		ps = withPair(ps, K2KeyRef, cbBytes(ref))
		return cbMap(withPair(ps, K2Body, cbBytes(b))...)
	}
	typed := func(typ, s uint64, ref, b []byte) []byte {
		ps := withPair(base, K2PayloadType, cbUint(typ))
		ps = withPair(ps, K2Suite, cbUint(s))
		ps = withPair(ps, K2KeyRef, cbBytes(ref))
		return cbMap(withPair(ps, K2Body, cbBytes(b))...)
	}
	pkts := func(items ...[]byte) []byte { return body(cbArray(items...)) }

	cases := []struct {
		name string
		in   []byte
		want error
	}{
		// Length and structure.
		{"too large", make([]byte, MaxRecordSize+1), ErrTooLarge},
		{"empty", nil, ErrMalformed},
		{"trailing byte", append(bytes.Clone(enc), 0x00), ErrMalformed},
		{"truncated by one", enc[:len(enc)-1], ErrMalformed},
		{"truncated to the head", enc[:1], ErrMalformed},
		{"truncated head", []byte{0xb8}, ErrMalformed},
		{"string longer than input", append(hd(2, 1<<40), 0x00), ErrMalformed},
		{"array count beyond input", hd(4, 200), ErrMalformed},
		{"map count beyond input", hd(5, 20), ErrMalformed},
		{"reserved additional information", []byte{0x1c}, ErrMalformed},
		{"invalid UTF-8 in unknown", cbMap(plus(base, pair{cbUint(10), cbText("\xff\xfe")})...), ErrMalformed},
		{"indefinite map", append([]byte{0xbf}, append(bytes.Clone(enc[1:]), 0xff)...), ErrIndefinite},
		{"indefinite string in unknown", cbMap(plus(base, pair{cbUint(10), []byte{0x5f, 0x41, 0x60, 0xff}})...), ErrIndefinite},
		{"tag at top", append([]byte{0xd8, 0x18}, enc...), ErrTag},
		{"tag in unknown", cbMap(plus(base, pair{cbUint(10), append([]byte{0xc1}, cbUint(1)...)})...), ErrTag},
		{"float in unknown", cbMap(plus(base, pair{cbUint(10), []byte{0xf9, 0x3c, 0x00}})...), ErrFloat},
		{"undefined in unknown", cbMap(plus(base, pair{cbUint(10), []byte{0xf7}})...), ErrSimple},
		{"nested too deep", cbMap(plus(base, pair{cbUint(10), deep})...), ErrBounds},
		{"array too long in unknown", cbMap(plus(base, pair{cbUint(10), cbArray(many...)})...), ErrBounds},
		{"too many map pairs", cbMap(manyPairs...), ErrBounds},

		// Shape and keys.
		{"not a map", cbArray(cbUint(1)), ErrShape},
		{"a bare integer", cbUint(1), ErrShape},
		{"empty map", cbMap(), ErrShape},
		{"missing created", cbMap(base[:9]...), ErrShape},
		{"missing magic", cbMap(base[1:]...), ErrShape},
		{"negative key", cbMap(plus(base, pair{hd(1, 0), cbUint(0)})...), ErrShape},
		{"text key", cbMap(plus(base, pair{cbText("x"), cbUint(0)})...), ErrShape},
		{"duplicate key", cbMap(plus(base, base[9])...), ErrDuplicateKey},
		{"critical key 64", cbMap(plus(base, pair{cbUint(64), cbUint(1)})...), ErrCritical},
		{"critical key 2^64-1", cbMap(plus(base, pair{cbUint(1<<64 - 1), cbUint(1)})...), ErrCritical},
		{"magic as text", cbMap(withPair(base, K2Magic, cbText(Magic2))...), ErrShape},
		{"publisher as text", cbMap(withPair(base, K2Publisher, cbText("x"))...), ErrShape},
		{"network as uint", cbMap(withPair(base, K2Network, cbUint(1))...), ErrShape},
		{"seq negative", cbMap(withPair(base, K2Seq, hd(1, 0))...), ErrShape},
		{"seq as bytes", cbMap(withPair(base, K2Seq, cbBytes([]byte{1}))...), ErrShape},
		{"sheet key as uint", cbMap(withPair(base, K2SheetKey, cbUint(1))...), ErrShape},
		{"payload type as bytes", cbMap(withPair(base, K2PayloadType, cbBytes([]byte{1}))...), ErrShape},
		{"suite null", cbMap(withPair(base, K2Suite, []byte{0xf6})...), ErrShape},
		{"key reference as array", cbMap(withPair(base, K2KeyRef, cbArray())...), ErrShape},
		{"body as array", cbMap(withPair(base, K2Body, cbArray(cbBytes([]byte{1})))...), ErrShape},
		{"created negative", cbMap(withPair(base, K2Created, hd(1, 5))...), ErrShape},

		// Version.
		{"magic version 1", cbMap(withPair(base, K2Magic, cbBytes([]byte("gwr\x01")))...), ErrMagic},
		{"magic version 3", cbMap(withPair(base, K2Magic, cbBytes([]byte("gwr\x03")))...), ErrMagic},
		{"retired magic bgw 0x01", cbMap(withPair(base, K2Magic, cbBytes([]byte("bgw\x01")))...), ErrMagic},
		{"magic short", cbMap(withPair(base, K2Magic, cbBytes([]byte("gwr")))...), ErrMagic},
		{"magic empty", cbMap(withPair(base, K2Magic, cbBytes(nil))...), ErrMagic},

		// Canonical form.
		{"keys out of order", cbMap(swapped...), ErrNonCanonical},
		{"non-minimal seq", cbMap(withPair(base, K2Seq, []byte{0x18, 0x09})...), ErrNonCanonical},
		{"non-minimal map head", append([]byte{0xb8, 0x0a}, enc[1:]...), ErrNonCanonical},
		{"non-minimal string head", cbMap(withPair(base, K2KeyRef, []byte{0x58, 0x00})...), ErrNonCanonical},
		{"non-canonical unknown map", cbMap(plus(base, pair{cbUint(10), cbMap(pair{cbUint(2), cbUint(0)}, pair{cbUint(1), cbUint(0)})})...), ErrNonCanonical},

		// Field bounds.
		{"publisher 32 bytes", cbMap(withPair(base, K2Publisher, cbBytes(make([]byte, 32)))...), ErrField},
		{"publisher 34 bytes", cbMap(withPair(base, K2Publisher, cbBytes(make([]byte, 34)))...), ErrField},
		{"publisher off curve", cbMap(withPair(base, K2Publisher, cbBytes(badPoint))...), ErrField},
		{"network 31 bytes", cbMap(withPair(base, K2Network, cbBytes(make([]byte, 31)))...), ErrField},
		{"network 33 bytes", cbMap(withPair(base, K2Network, cbBytes(make([]byte, 33)))...), ErrField},
		{"sheet key 15 bytes", cbMap(withPair(base, K2SheetKey, cbBytes(make([]byte, 15)))...), ErrField},
		{"sheet key 17 bytes", cbMap(withPair(base, K2SheetKey, cbBytes(make([]byte, 17)))...), ErrField},
		{"payload type 256", cbMap(withPair(base, K2PayloadType, cbUint(256))...), ErrField},
		{"suite 256", cbMap(withPair(base, K2Suite, cbUint(256))...), ErrField},
		{"seq zero", cbMap(withPair(base, K2Seq, cbUint(0))...), ErrField},
		{"payload type 0", cbMap(withPair(base, K2PayloadType, cbUint(0))...), ErrField},
		{"empty body", body(nil), ErrField},
		{"key reference without a suite", cbMap(withPair(base, K2KeyRef, cbBytes([]byte{1}))...), ErrField},
		{"key reference of 65 bytes", suite(9, make([]byte, MaxKeyRef+1), []byte{1}), ErrBounds},
		{"suite 1, short reference", suite(1, make([]byte, KeyRefSuite1-1), make([]byte, 17)), ErrField},
		{"suite 1, one-time key not a key", suite(1, make([]byte, KeyRefSuite1), make([]byte, 17)), ErrField},
		{"suite 1, body of the tag", suite(1, append(sampleBatch(t).Publisher[:], make([]byte, 16)...), make([]byte, 16)), ErrField},
		{"suite 2, long reference", suite(2, append(make([]byte, KeyRefSuite2-1), 1, 1), make([]byte, 17)), ErrField},
		{"suite 2, period zero", suite(2, make([]byte, KeyRefSuite2), make([]byte, 17)), ErrField},
		{"suite 2, body of the tag", suite(2, append(make([]byte, KeyRefSuite2-1), 1), make([]byte, 16)), ErrField},

		// Payload types.
		{"handover in the clear", typed(uint64(TypeHandover), 0, nil, make([]byte, HandoverLen)), ErrField},
		{"probe in the clear", typed(uint64(TypeProbe), 0, nil, Probe(ProbeAsk)), ErrField},
		{"hop in the clear", typed(uint64(TypeHop), 0, nil, []byte{1}), ErrField},
		{"offer sealed", typed(uint64(TypeOffer), 9, []byte{1}, []byte{1}), ErrField},
		{"offer of the wrong length", typed(uint64(TypeOffer), 0, nil, make([]byte, OfferLen-1)), ErrField},
		{"offer with zero keys", typed(uint64(TypeOffer), 0, nil, append([]byte{OfferVersion}, make([]byte, OfferLen-1)...)), ErrField},
		{"packets: body not an array", body([]byte{0x01}), ErrShape},
		{"packets: zero packets", pkts(), ErrBounds},
		{"packets: empty packet", pkts(cbBytes(nil)), ErrBounds},
		{"packets: packet too large", pkts(cbBytes(make([]byte, MaxPacketSize+1))), ErrBounds},
		{"packets: too many", pkts(many...), ErrBounds},
		{"packets: a packet as text", pkts(cbText("x")), ErrShape},
		{"packets: padding not zero", body(append(cbArray(cbBytes([]byte{0x60})), 0, 1)), ErrMalformed},
		{"packets: truncated array", body(cbArray(cbBytes([]byte{0x60}))[:2]), ErrMalformed},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r, err := DecodeBatch(c.in)
			if !errors.Is(err, c.want) {
				t.Fatalf("got %v, want %v", err, c.want)
			}
			if r != nil {
				t.Fatal("a refused record was returned")
			}
		})
	}
}

// TestDecodeBatchOpaque: what a reader does not know but may ignore is
// accepted: an unknown suite, an unknown payload type, a sealed body of any
// type, and keys 10 to 63.
func TestDecodeBatchOpaque(t *testing.T) {
	base := basePairs(t)
	for name, in := range map[string][]byte{
		"unknown suite":        cbMap(withPair(withPair(withPair(base, K2Suite, cbUint(9)), K2KeyRef, cbBytes([]byte{1, 2})), K2Body, cbBytes([]byte{7}))...),
		"unknown payload type": cbMap(withPair(withPair(base, K2PayloadType, cbUint(200)), K2Body, cbBytes([]byte{7}))...),
		"key reference of 64":  cbMap(withPair(withPair(base, K2Suite, cbUint(9)), K2KeyRef, cbBytes(make([]byte, MaxKeyRef)))...),
		"payload type 255":     cbMap(withPair(withPair(base, K2PayloadType, cbUint(255)), K2Body, cbBytes([]byte{7}))...),
		"suite 255":            cbMap(withPair(withPair(base, K2Suite, cbUint(255)), K2Body, cbBytes([]byte{7}))...),
		"seq 2^64-1":           cbMap(withPair(base, K2Seq, cbUint(1<<64-1))...),
		"created 0":            cbMap(withPair(base, K2Created, cbUint(0))...),
		"key 10 and key 63":    cbMap(plus(base, pair{cbUint(10), cbUint(1)}, pair{cbUint(63), cbText("x")})...),
		"nested unknown value": cbMap(plus(base, pair{cbUint(10), cbMap(pair{cbUint(1), cbArray(cbBytes([]byte{1}), []byte{0xf5})})})...),
		"padding zeros":        cbMap(withPair(base, K2Body, cbBytes(append(cbArray(cbBytes([]byte{0x60})), 0, 0, 0)))...),
	} {
		r, err := DecodeBatch(in)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		again, err := r.Encode()
		if err != nil || !bytes.Equal(again, in) {
			t.Errorf("%s: does not encode back: %v", name, err)
		}
	}
}

// TestUnknownKeysPreserved: keys 10 to 63 come back byte for byte, through
// decode and encode, and Unknown is nil when there are none.
func TestUnknownKeysPreserved(t *testing.T) {
	r := sampleBatch(t)
	r.Unknown = map[uint64]RawMessage{
		10: cbUint(1500),
		33: cbText("kept"),
		63: cbMap(pair{cbUint(1), cbArray(cbBytes([]byte{9}))}),
	}
	b, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	back, err := DecodeBatch(b)
	if err != nil {
		t.Fatal(err)
	}
	if len(back.Unknown) != len(r.Unknown) {
		t.Fatalf("%d unknown keys, want %d", len(back.Unknown), len(r.Unknown))
	}
	for k, v := range r.Unknown {
		if !bytes.Equal(back.Unknown[k], v) {
			t.Errorf("key %d: %x, want %x", k, back.Unknown[k], v)
		}
	}
	plain, _ := sampleBatch(t).Encode()
	if back, err := DecodeBatch(plain); err != nil || back.Unknown != nil {
		t.Fatalf("no unknown keys: %v %v", err, back)
	}
}

// TestDecodeBatchNoAlias: the decoded record does not alias its input.
func TestDecodeBatchNoAlias(t *testing.T) {
	r := sampleBatch(t)
	r.Suite, r.KeyRef = 9, []byte{1, 2, 3}
	r.Unknown = map[uint64]RawMessage{10: cbBytes([]byte{4, 5})}
	b, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	back, err := DecodeBatch(b)
	if err != nil {
		t.Fatal(err)
	}
	keep := []byte(nil)
	keep = append(keep, back.KeyRef...)
	keep = append(keep, back.Body...)
	keep = append(keep, back.Unknown[10]...)
	for i := range b {
		b[i] = 0xff
	}
	got := append(append(append([]byte(nil), back.KeyRef...), back.Body...), back.Unknown[10]...)
	if !bytes.Equal(got, keep) {
		t.Fatal("the decoded record aliases its input")
	}
}

// TestEncodeBatchRefusals: what Encode refuses that Validate alone does not
// say, and the encode-only bounds.
func TestEncodeBatchRefusals(t *testing.T) {
	var nilBatch *Batch
	if _, err := nilBatch.Encode(); !errors.Is(err, ErrField) {
		t.Errorf("nil record: %v", err)
	}
	r := sampleBatch(t)
	r.Type, r.Body = 200, make([]byte, MaxRecordSize)
	if _, err := r.Encode(); !errors.Is(err, ErrTooLarge) {
		t.Errorf("too large: %v", err)
	}
	for name, c := range map[string]struct {
		v    RawMessage
		want error
	}{
		"empty unknown value":     {RawMessage{}, ErrMalformed},
		"two items":               {RawMessage{0x01, 0x02}, ErrMalformed},
		"truncated unknown value": {RawMessage{0x42, 0x01}, ErrMalformed},
		"float":                   {RawMessage{0xf9, 0x3c, 0x00}, ErrFloat},
		"tag":                     {RawMessage{0xc1, 0x01}, ErrTag},
		"indefinite":              {RawMessage{0x9f, 0xff}, ErrIndefinite},
		"non-minimal":             {RawMessage{0x18, 0x01}, ErrNonCanonical},
		"map keyed by an array":   {cbMap(pair{cbArray(), cbUint(1)}), ErrMalformed},
	} {
		r := sampleBatch(t)
		r.Unknown = map[uint64]RawMessage{10: c.v}
		if _, err := r.Encode(); !errors.Is(err, c.want) {
			t.Errorf("%s: %v, want %v", name, err, c.want)
		}
	}
	if _, err := EncodePackets(nil, 0); !errors.Is(err, ErrBounds) {
		t.Errorf("no packets: %v", err)
	}
	if _, err := EncodePackets(make([][]byte, MaxPackets+1), 0); !errors.Is(err, ErrBounds) {
		t.Errorf("too many packets: %v", err)
	}
	if _, err := EncodePackets([][]byte{{1}}, -1); !errors.Is(err, ErrBounds) {
		t.Errorf("negative padding: %v", err)
	}
	if _, err := EncodePackets([][]byte{{1}}, MaxRecordSize); !errors.Is(err, ErrTooLarge) {
		t.Errorf("padding past the record: %v", err)
	}
}

// TestBatchAtLeastOnePacket: a clear packets body holds one packet or more,
// on encode and on decode.
func TestBatchAtLeastOnePacket(t *testing.T) {
	r := sampleBatch(t)
	r.Body = []byte{0x80}
	if _, err := r.Encode(); !errors.Is(err, ErrBounds) {
		t.Fatalf("encode: %v", err)
	}
	if _, err := DecodeBatch(cbMap(withPair(basePairs(t), K2Body, cbBytes([]byte{0x80}))...)); !errors.Is(err, ErrBounds) {
		t.Fatalf("decode: %v", err)
	}
}

// TestBatchMaxShapeFits: 100 packets of MaxPacketSize bytes, and MaxPackets
// small ones, fit under MaxRecordSize and round-trip.
func TestBatchMaxShapeFits(t *testing.T) {
	for name, pk := range map[string][][]byte{
		"100 jumbo":  bytes.SplitAfter(bytes.Repeat([]byte{1}, 100*MaxPacketSize), bytes.Repeat([]byte{1}, MaxPacketSize)),
		"max count":  bytes.SplitAfter(bytes.Repeat([]byte{2}, MaxPackets), []byte{2}),
		"one packet": {bytes.Repeat([]byte{3}, MaxPacketSize)},
	} {
		var packets [][]byte
		for _, p := range pk {
			if len(p) > 0 {
				packets = append(packets, p)
			}
		}
		body, err := EncodePackets(packets, 0)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		r := sampleBatch(t)
		r.Body = body
		b, err := r.Encode()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		back, err := DecodeBatch(b)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got, err := DecodePackets(back.Body)
		if err != nil || len(got) != len(packets) {
			t.Fatalf("%s: %d packets, %v", name, len(got), err)
		}
	}
}

// TestBatchRoundTripSuites: one record of each suite and payload type reads
// back field for field.
func TestBatchRoundTripSuites(t *testing.T) {
	pub := sampleBatch(t).Publisher
	offer := Offer{OneTime: pub, Receiver: pub, NotAfter: 1_900_000_000}
	period := append(bytes.Repeat([]byte{0xc0}, RunIDSize), 0, 0, 0, 7)
	for name, edit := range map[string]func(*Batch){
		"packets": func(*Batch) {},
		"offer":   func(r *Batch) { r.Type, r.Body, r.Unknown = TypeOffer, offer.Bytes(), OfferProbe(1500e6) },
		"suite 1 packets": func(r *Batch) {
			r.Suite, r.KeyRef, r.Body = SuiteOneTime, append(pub[:], make([]byte, 16)...), make([]byte, 40)
		},
		"suite 2 handover": func(r *Batch) { r.Type, r.Suite, r.KeyRef, r.Body = TypeHandover, SuiteTopic, period, make([]byte, 73) },
		"suite 2 probe":    func(r *Batch) { r.Type, r.Suite, r.KeyRef, r.Body = TypeProbe, SuiteTopic, period, make([]byte, 17) },
		"suite 1 hop": func(r *Batch) {
			r.Type, r.Suite, r.KeyRef, r.Body = TypeHop, SuiteOneTime, append(pub[:], make([]byte, 16)...), make([]byte, 17)
		},
		"large seq/created": func(r *Batch) { r.Seq, r.Created = 1<<64-1, 1<<64-1 },
	} {
		r := sampleBatch(t)
		edit(r)
		b, err := r.Encode()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		back, err := DecodeBatch(b)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if back.Publisher != r.Publisher || back.Network != r.Network || back.Seq != r.Seq || back.SheetKey != r.SheetKey ||
			back.Type != r.Type || back.Suite != r.Suite || !bytes.Equal(back.KeyRef, r.KeyRef) || !bytes.Equal(back.Body, r.Body) ||
			back.Created != r.Created || len(back.Unknown) != len(r.Unknown) {
			t.Fatalf("%s: does not read back: %+v", name, back)
		}
		pub, network, key, err := PeekNetwork(b)
		if err != nil || pub != r.Publisher || network != r.Network || key != r.SheetKey {
			t.Fatalf("%s: peek: %v", name, err)
		}
	}
}
