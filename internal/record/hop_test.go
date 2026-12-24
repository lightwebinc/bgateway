package record

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"os"
	"strings"
	"testing"
)

// hopVectors reads testdata/hop.txt, which testdata/hop.py writes, sharing
// no code with this package.
func hopVectors(t testing.TB) map[string][]byte {
	t.Helper()
	f, err := os.Open("testdata/hop.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	out := map[string][]byte{}
	sc := bufio.NewScanner(f)
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		name, val, ok := strings.Cut(sc.Text(), " ")
		b, err := hex.DecodeString(val)
		if !ok || err != nil {
			t.Fatalf("vector line %q", sc.Text())
		}
		out[name] = b
	}
	if len(out) != 21 {
		t.Fatalf("%d vectors, want 21", len(out))
	}
	return out
}

// TestHopVector holds the hop carrier's body and its whole record to the
// independent generator: each body reads to its fields and writes back to
// the same bytes, the record decodes as payload type 5 under suite 1, and
// every body the generator marks bad is refused.
func TestHopVector(t *testing.T) {
	v := hopVectors(t)
	var a, b, st [33]byte
	copy(a[:], v["origin"])
	copy(b[:], v["destination"])
	copy(st[:], v["station"])
	for name, want := range map[string]Hop{
		"first":  {Limit: 4, Origin: a, Destination: b, Previous: a, Stream: 0x0102030405060708, Kind: HopCarrier, Object: v["carrier"]},
		"second": {Limit: 3, Origin: a, Destination: b, Previous: st, Stream: 0x0102030405060708, Kind: HopCarrier, Object: v["carrier"]},
		"ask":    {Limit: 1, Origin: b, Destination: a, Previous: st, Stream: 0x0102030405060708, Kind: HopNeedSheet, Object: v["txid"]},
	} {
		got, err := ParseHop(v[name])
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got.Limit != want.Limit || got.Origin != want.Origin || got.Destination != want.Destination || got.Previous != want.Previous ||
			got.Stream != want.Stream || got.Kind != want.Kind || !bytes.Equal(got.Object, want.Object) {
			t.Fatalf("%s: read %+v", name, got)
		}
		enc, err := want.Bytes()
		if err != nil || !bytes.Equal(enc, v[name]) {
			t.Fatalf("%s: wrote %x, want %x (%v)", name, enc, v[name], err)
		}
	}
	for name, body := range v {
		if strings.HasPrefix(name, "bad_") {
			if h, err := ParseHop(body); err == nil {
				t.Errorf("%s: read %+v", name, h)
			}
		}
	}
	r, err := DecodeBatch(v["record"])
	if err != nil {
		t.Fatal(err)
	}
	if r.Type != TypeHop || r.Suite != SuiteOneTime || r.Seq != 9 || r.Publisher != st || !bytes.Equal(r.KeyRef, v["ref"]) ||
		!bytes.Equal(r.Body, v["sealed"]) || [32]byte(v["network"]) != r.Network {
		t.Fatalf("record: %+v", r)
	}
	if again, err := r.Encode(); err != nil || !bytes.Equal(again, v["record"]) {
		t.Fatalf("the record writes back to other bytes: %v", err)
	}
	// A hop carrier is never in the clear.
	r.Suite, r.KeyRef = SuiteNone, nil
	if _, err := r.Encode(); err == nil {
		t.Fatal("a hop carrier in the clear was written")
	}
}

// TestHopRefuses: what Bytes will not write.
func TestHopRefuses(t *testing.T) {
	v := hopVectors(t)
	good := func() Hop {
		h, err := ParseHop(v["first"])
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	for name, edit := range map[string]func(*Hop){
		"limit 0":        func(h *Hop) { h.Limit = 0 },
		"stream 0":       func(h *Hop) { h.Stream = 0 },
		"kind 4":         func(h *Hop) { h.Kind = 4 },
		"no object":      func(h *Hop) { h.Object = nil },
		"too large":      func(h *Hop) { h.Object = make([]byte, MaxHopObject+1) },
		"a short ask":    func(h *Hop) { h.Kind = HopNeedSheet },
		"a bad previous": func(h *Hop) { h.Previous = [33]byte{} },
		"to itself":      func(h *Hop) { h.Destination = h.Origin },
	} {
		h := good()
		edit(&h)
		if _, err := h.Bytes(); err == nil {
			t.Errorf("%s: written", name)
		}
	}
	h := good()
	h.Object = make([]byte, MaxHopObject)
	if _, err := h.Bytes(); err != nil {
		t.Fatalf("the largest object: %v", err)
	}
}

func FuzzParseHop(f *testing.F) {
	v := hopVectors(f)
	for _, k := range []string{"first", "second", "ask", "bad_key"} {
		f.Add(v[k])
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		h, err := ParseHop(b)
		if err != nil {
			return
		}
		again, err := h.Bytes()
		if err != nil || !bytes.Equal(again, b) {
			t.Fatalf("a body that reads does not write back: %v", err)
		}
	})
}
