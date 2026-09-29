package record

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"strings"
	"testing"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/lightwebinc/bcommon/cbor"
)

// testPublisher is a fixed key: SHA-256 of a label as the private scalar.
func testPublisher(t testing.TB) [PublisherSize]byte {
	t.Helper()
	d := sha256.Sum256([]byte("bgateway record test publisher"))
	priv, _ := ec.PrivateKeyFromBytes(d[:])
	var p [PublisherSize]byte
	copy(p[:], priv.PubKey().Compressed())
	return p
}

// ipv6Packet returns a well-formed IPv6/UDP packet with payload of n bytes.
func ipv6Packet(n int, fill byte) []byte {
	p := make([]byte, 40+8+n)
	p[0] = 0x60
	binary.BigEndian.PutUint16(p[4:], uint16(8+n))
	p[6] = 17 // UDP
	p[7] = 64
	// 2001:db8::1 to 2001:db8::2 (documentation prefix)
	copy(p[8:], []byte{0x20, 0x01, 0x0d, 0xb8})
	p[23] = 1
	copy(p[24:], []byte{0x20, 0x01, 0x0d, 0xb8})
	p[39] = 2
	binary.BigEndian.PutUint16(p[40:], 40000)
	binary.BigEndian.PutUint16(p[42:], 9)
	binary.BigEndian.PutUint16(p[44:], uint16(8+n))
	for i := 48; i < len(p); i++ {
		p[i] = fill
	}
	return p
}

func validRecord(t testing.TB) *Record {
	t.Helper()
	return &Record{
		Publisher: testPublisher(t),
		Topic:     "tm_bgw_lab",
		Seq:       42,
		Mode:      ModeStripEmit,
		Packets:   [][]byte{ipv6Packet(16, 0xaa), ipv6Packet(3, 0xbb)},
		Created:   1_790_000_000_000_000,
		Salt:      [SaltSize]byte{1, 2, 3, 4, 5, 6, 7, 8},
	}
}

func TestRoundTrip(t *testing.T) {
	r := validRecord(t)
	b, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	if got.Publisher != r.Publisher || got.Topic != r.Topic || got.Seq != r.Seq || got.Mode != r.Mode ||
		got.Created != r.Created || got.Salt != r.Salt || len(got.Packets) != len(r.Packets) {
		t.Fatalf("round trip mismatch: %+v", got)
	}
	for i := range r.Packets {
		if !bytes.Equal(got.Packets[i], r.Packets[i]) {
			t.Fatalf("packet %d differs", i)
		}
	}
	again, err := got.Encode()
	if err != nil || !bytes.Equal(again, b) {
		t.Fatalf("re-encode differs: %v", err)
	}
	// The decoded record does not alias the input.
	b[len(b)-1] ^= 0xff
	if got.Salt[SaltSize-1] != 8 {
		t.Fatal("decoded record aliases its input")
	}
}

func TestUnknownKeysPreserved(t *testing.T) {
	r := validRecord(t)
	r.Unknown = map[uint64]RawMessage{
		8:    mustCBOR(t, "future"),
		1000: mustCBOR(t, cbor.Map{{Key: uint64(1), Val: []byte{9}}, {Key: uint64(2), Val: uint64(3)}}),
	}
	b, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Unknown) != 2 || !bytes.Equal(got.Unknown[8], r.Unknown[8]) || !bytes.Equal(got.Unknown[1000], r.Unknown[1000]) {
		t.Fatalf("unknown keys not preserved: %v", got.Unknown)
	}
	again, err := got.Encode()
	if err != nil || !bytes.Equal(again, b) {
		t.Fatalf("re-encode with unknown keys differs: %v", err)
	}
}

func mustCBOR(t testing.TB, v cbor.Value) RawMessage {
	t.Helper()
	b, err := cbor.Encode(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Hand-built CBOR, so the refusal tests control every byte.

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

// basePairs is a valid record as pairs in canonical order.
func basePairs(t testing.TB) []pair {
	pub := testPublisher(t)
	return []pair{
		{cbUint(0), cbBytes([]byte(Magic))},
		{cbUint(1), cbBytes(pub[:])},
		{cbUint(2), cbText("tm_bgw_lab")},
		{cbUint(3), cbUint(7)},
		{cbUint(4), cbUint(1)},
		{cbUint(5), cbArray(cbBytes(ipv6Packet(4, 1)))},
		{cbUint(6), cbUint(123456)},
		{cbUint(7), cbBytes([]byte{1, 2, 3, 4, 5, 6, 7, 8})},
	}
}

func withPair(ps []pair, i int, v []byte) []pair {
	out := append([]pair(nil), ps...)
	out[i] = pair{out[i].k, v}
	return out
}

func TestHandBuiltBaseDecodes(t *testing.T) {
	if _, err := Decode(cbMap(basePairs(t)...)); err != nil {
		t.Fatalf("hand-built base record refused: %v", err)
	}
}

func TestDecodeRefusals(t *testing.T) {
	base := basePairs(t)
	enc := cbMap(base...)
	deep := cbUint(1)
	for i := 0; i < maxNestedLevels; i++ {
		deep = cbArray(deep)
	}
	many := make([][]byte, MaxPackets+1)
	for i := range many {
		many[i] = cbBytes([]byte{0x60})
	}
	manyPairs := append([]pair(nil), base...)
	for k := uint64(8); len(manyPairs) <= maxMapPairs; k++ {
		manyPairs = append(manyPairs, pair{cbUint(k), cbUint(0)})
	}
	nonMinimalSeq := []byte{0x18, 0x07} // 7 encoded in two bytes
	swapped := append([]pair(nil), base...)
	swapped[2], swapped[3] = swapped[3], swapped[2]
	unknownFloat := append(append([]pair(nil), base...), pair{cbUint(8), []byte{0xf9, 0x3c, 0x00}})
	unknownUndef := append(append([]pair(nil), base...), pair{cbUint(8), []byte{0xf7}})
	unknownTag := append(append([]pair(nil), base...), pair{cbUint(8), append([]byte{0xc1}, cbUint(1)...)})
	unknownNonCanon := append(append([]pair(nil), base...), pair{cbUint(8), cbMap(pair{cbUint(2), cbUint(0)}, pair{cbUint(1), cbUint(0)})})
	unknownDeep := append(append([]pair(nil), base...), pair{cbUint(8), deep})
	dup := append(append([]pair(nil), base...), pair{cbUint(7), cbBytes([]byte{1, 2, 3, 4, 5, 6, 7, 8})})
	negKey := append(append([]pair(nil), base...), pair{hd(1, 0), cbUint(0)})
	textKey := append(append([]pair(nil), base...), pair{cbText("x"), cbUint(0)})
	badPoint := make([]byte, PublisherSize)
	badPoint[0] = 0x02
	for i := 1; i < len(badPoint); i++ {
		badPoint[i] = 0xff
	}

	cases := []struct {
		name string
		in   []byte
		want error
	}{
		{"too large", make([]byte, MaxRecordSize+1), ErrTooLarge},
		{"empty", nil, ErrMalformed},
		{"trailing bytes", append(append([]byte(nil), enc...), 0x00), ErrMalformed},
		{"truncated", enc[:len(enc)-1], ErrMalformed},
		{"string longer than input", append(hd(2, 1<<40), 0x00), ErrMalformed},
		{"array count beyond input", hd(4, 200), ErrMalformed},
		{"reserved additional information", []byte{0x1c}, ErrMalformed},
		{"indefinite map", append([]byte{0xbf}, append(enc[1:], 0xff)...), ErrIndefinite},
		{"indefinite byte string in packets", cbMap(withPair(base, 5, cbArray([]byte{0x5f, 0x41, 0x60, 0xff}))...), ErrIndefinite},
		{"tag at top", append([]byte{0xd8, 0x18}, enc...), ErrTag},
		{"tag in unknown", cbMap(unknownTag...), ErrTag},
		{"float in unknown", cbMap(unknownFloat...), ErrFloat},
		{"undefined in unknown", cbMap(unknownUndef...), ErrSimple},
		{"nested too deep", cbMap(unknownDeep...), ErrBounds},
		{"too many packets", cbMap(withPair(base, 5, cbArray(many...))...), ErrBounds},
		{"too many map pairs", cbMap(manyPairs...), ErrBounds},
		{"duplicate key", cbMap(dup...), ErrDuplicateKey},
		{"not a map", cbArray(cbUint(1)), ErrShape},
		{"missing key", cbMap(base[:7]...), ErrShape},
		{"negative key", cbMap(negKey...), ErrShape},
		{"text key", cbMap(textKey...), ErrShape},
		{"topic as bytes", cbMap(withPair(base, 2, cbBytes([]byte("tm_bgw_lab")))...), ErrShape},
		{"seq negative", cbMap(withPair(base, 3, hd(1, 0))...), ErrShape},
		{"packets not an array", cbMap(withPair(base, 5, cbBytes([]byte{1}))...), ErrShape},
		{"bad magic", cbMap(withPair(base, 0, cbBytes([]byte("gwr\x02")))...), ErrMagic},
		{"retired magic bgw 0x01", cbMap(withPair(base, 0, cbBytes([]byte("bgw\x01")))...), ErrMagic},
		{"invalid UTF-8 topic", cbMap(withPair(base, 2, cbText("\xff\xfe"))...), ErrMalformed},
		{"keys out of order", cbMap(swapped...), ErrNonCanonical},
		{"non-minimal integer", cbMap(withPair(base, 3, nonMinimalSeq)...), ErrNonCanonical},
		{"non-canonical unknown value", cbMap(unknownNonCanon...), ErrNonCanonical},
		{"publisher short", cbMap(withPair(base, 1, cbBytes(make([]byte, 32)))...), ErrField},
		{"publisher off curve", cbMap(withPair(base, 1, cbBytes(badPoint))...), ErrField},
		{"salt short", cbMap(withPair(base, 7, cbBytes([]byte{1, 2, 3}))...), ErrField},
		{"mode zero", cbMap(withPair(base, 4, cbUint(0))...), ErrField},
		{"mode four", cbMap(withPair(base, 4, cbUint(4))...), ErrField},
		{"mode past a byte", cbMap(withPair(base, 4, cbUint(259))...), ErrField},
		{"topic empty", cbMap(withPair(base, 2, cbText(""))...), ErrField},
		{"topic too long", cbMap(withPair(base, 2, cbText(strings.Repeat("t", MaxTopicLen+1)))...), ErrField},
		{"zero packets", cbMap(withPair(base, 5, cbArray())...), ErrBounds},
		{"empty packet", cbMap(withPair(base, 5, cbArray(cbBytes(nil)))...), ErrBounds},
		{"packet too large", cbMap(withPair(base, 5, cbArray(cbBytes(make([]byte, MaxPacketSize+1))))...), ErrBounds},
	}
	pub := testPublisher(t)
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Decode(c.in)
			if !errors.Is(err, c.want) {
				t.Fatalf("got %v, want %v", err, c.want)
			}
			// The trusted decode refuses the same input for the same reason,
			// except the off-curve key, which is not the trusted one.
			want := c.want
			if c.name == "publisher off curve" {
				want = ErrPublisherMismatch
			}
			if _, err := DecodeTrusted(c.in, pub[:]); !errors.Is(err, want) {
				t.Fatalf("trusted: got %v, want %v", err, want)
			}
		})
	}
}

// TestDecodeTrusted: the trusted decode returns what Decode returns for a
// record under the held key, refuses any other publisher bytes, and does not
// parse the key (which is the caller's promise, shown here with bytes that
// are not a point).
func TestDecodeTrusted(t *testing.T) {
	r := validRecord(t)
	r.Unknown = map[uint64]RawMessage{9: mustCBOR(t, "kept")}
	b, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	want, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeTrusted(b, r.Publisher[:])
	if err != nil {
		t.Fatal(err)
	}
	again, err := got.Encode()
	if err != nil || !bytes.Equal(again, b) || got.Publisher != want.Publisher || got.Seq != want.Seq || len(got.Unknown) != 1 {
		t.Fatalf("trusted decode differs from Decode: %v", err)
	}
	saved := bytes.Clone(got.Packets[0])
	clear(b)
	if !bytes.Equal(got.Packets[0], saved) {
		t.Fatal("the trusted decode aliases its input")
	}
	b = again

	other := sha256.Sum256([]byte("another publisher"))
	priv, _ := ec.PrivateKeyFromBytes(other[:])
	if _, err := DecodeTrusted(b, priv.PubKey().Compressed()); !errors.Is(err, ErrPublisherMismatch) {
		t.Fatalf("other key: %v", err)
	}
	flipped := bytes.Clone(r.Publisher[:])
	flipped[32] ^= 1
	if _, err := DecodeTrusted(b, flipped); !errors.Is(err, ErrPublisherMismatch) {
		t.Fatalf("one bit off: %v", err)
	}
	for _, n := range []int{0, 32, 34, 65} {
		if _, err := DecodeTrusted(b, make([]byte, n)); !errors.Is(err, ErrField) {
			t.Fatalf("%d-byte trusted key: %v", n, err)
		}
	}
	if _, err := DecodeTrusted(b, nil); !errors.Is(err, ErrField) {
		t.Fatalf("nil trusted key: %v", err)
	}

	// Not a point: Decode refuses it, the trusted decode skips the parse.
	pairs := basePairs(t)
	notPoint := bytes.Repeat([]byte{0xff}, PublisherSize)
	notPoint[0] = 0x02
	enc := cbMap(withPair(pairs, 1, cbBytes(notPoint))...)
	if _, err := Decode(enc); !errors.Is(err, ErrField) {
		t.Fatalf("Decode accepted a key that is not a point: %v", err)
	}
	if _, err := DecodeTrusted(enc, notPoint); err != nil {
		t.Fatalf("the trusted decode parsed the key: %v", err)
	}
}

func TestEncodeRefusals(t *testing.T) {
	big := validRecord(t)
	big.Packets = make([][]byte, MaxPackets)
	for i := range big.Packets {
		big.Packets[i] = make([]byte, MaxPacketSize)
	}
	lowKey := validRecord(t)
	lowKey.Unknown = map[uint64]RawMessage{7: mustCBOR(t, uint64(1))}
	badUnknown := validRecord(t)
	badUnknown.Unknown = map[uint64]RawMessage{9: {0x18, 0x01}}
	var nilRec *Record

	cases := []struct {
		name string
		r    *Record
		want error
	}{
		{"nil", nilRec, ErrField},
		{"over 1 MiB", big, ErrTooLarge},
		{"unknown key collides", lowKey, ErrField},
		{"unknown value non-canonical", badUnknown, ErrNonCanonical},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, err := c.r.Encode(); !errors.Is(err, c.want) {
				t.Fatalf("got %v, want %v", err, c.want)
			}
		})
	}
}

func TestMaxShapeFits(t *testing.T) {
	// 100 packets of 9000 bytes fit under 1 MiB and round-trip.
	r := validRecord(t)
	r.Packets = make([][]byte, 100)
	for i := range r.Packets {
		r.Packets[i] = bytes.Repeat([]byte{byte(i)}, MaxPacketSize)
	}
	b, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Decode(b); err != nil {
		t.Fatal(err)
	}
}

func FuzzDecode(f *testing.F) {
	b, _ := validRecord(f).Encode()
	f.Add(b)
	f.Add([]byte{0xa0})
	f.Fuzz(func(t *testing.T, in []byte) {
		r, err := Decode(in)
		pub := testPublisher(t)
		if err != nil {
			// A record the strict decode refuses is refused under the only
			// key the trusted decode could compare equal to a valid one.
			if _, terr := DecodeTrusted(in, pub[:]); terr == nil {
				t.Fatalf("trusted decode accepted what Decode refused: %v", err)
			}
			return
		}
		out, err := r.Encode()
		if err != nil || !bytes.Equal(out, in) {
			t.Fatalf("accepted input does not re-encode to itself: %v", err)
		}
		tr, terr := DecodeTrusted(in, r.Publisher[:])
		if terr != nil {
			t.Fatalf("trusted decode refused what Decode accepted: %v", terr)
		}
		if tout, err := tr.Encode(); err != nil || !bytes.Equal(tout, in) {
			t.Fatalf("trusted decode differs: %v", err)
		}
	})
}

func BenchmarkDecodeTrusted8x1280(b *testing.B) {
	r := validRecord(b)
	r.Packets = make([][]byte, 8)
	for i := range r.Packets {
		r.Packets[i] = ipv6Packet(1280-48, byte(i))
	}
	enc, err := r.Encode()
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(enc)))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := DecodeTrusted(enc, r.Publisher[:]); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecode8x1280(b *testing.B) {
	r := validRecord(b)
	r.Packets = make([][]byte, 8)
	for i := range r.Packets {
		r.Packets[i] = ipv6Packet(1280-48, byte(i))
	}
	enc, err := r.Encode()
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(enc)))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Decode(enc); err != nil {
			b.Fatal(err)
		}
	}
}
