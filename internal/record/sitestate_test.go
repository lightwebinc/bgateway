package record

import (
	"bytes"
	"encoding/hex"
	"errors"
	"testing"
)

// The site state's body, byte for byte, and what a reader refuses.
func TestSiteState(t *testing.T) {
	var t1, t2 [SiteStateTag]byte
	for i := range t1 {
		t1[i], t2[i] = byte(i), byte(0x10+i)
	}
	s := SiteState{Period: 3600, Tags: [][SiteStateTag]byte{t1, t2}}
	b, err := s.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	const want = "0100000e10" + "000102030405060708090a0b0c0d0e0f" + "101112131415161718191a1b1c1d1e1f"
	if hex.EncodeToString(b) != want {
		t.Fatalf("the body: %x", b)
	}
	got, err := ParseSiteState(b)
	if err != nil || got.Period != 3600 || len(got.Tags) != 2 || got.Tags[0] != t1 || got.Tags[1] != t2 {
		t.Fatalf("read back: %+v %v", got, err)
	}
	// No tags is a statement too: the sender can open nothing.
	none, _ := (&SiteState{Period: 1}).Bytes()
	if got, err := ParseSiteState(none); err != nil || len(none) != 5 || len(got.Tags) != 0 {
		t.Fatalf("no tags: %x %v", none, err)
	}
	full := make([]byte, 5+SiteStateTag*MaxSiteStateTags)
	full[0], full[4] = 1, 1
	for i := range MaxSiteStateTags {
		full[5+i*SiteStateTag], full[6+i*SiteStateTag] = byte(i>>8), byte(i)
	}
	if got, err := ParseSiteState(full); err != nil || len(got.Tags) != MaxSiteStateTags {
		t.Fatalf("the most tags: %v", err)
	}
	mod := func(f func(b []byte) []byte) []byte { return f(bytes.Clone(b)) }
	for name, c := range map[string]struct {
		b    []byte
		want error
	}{
		"another version": {mod(func(b []byte) []byte { b[0] = 2; return b }), ErrField},
		"no period":       {mod(func(b []byte) []byte { copy(b[1:5], make([]byte, 4)); return b }), ErrField},
		"short":           {b[:4], ErrBounds},
		"half a tag":      {b[:len(b)-1], ErrBounds},
		"too many":        {append(bytes.Clone(full), make([]byte, SiteStateTag)...), ErrBounds},
		"out of order":    {mod(func(b []byte) []byte { b[5], b[21] = 0x20, 0; return b }), ErrField},
		"a tag twice":     {mod(func(b []byte) []byte { copy(b[21:], b[5:21]); return b }), ErrField},
	} {
		if _, err := ParseSiteState(c.b); !errors.Is(err, c.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
	for name, s := range map[string]SiteState{
		"no period":    {Tags: [][SiteStateTag]byte{t1}},
		"out of order": {Period: 1, Tags: [][SiteStateTag]byte{t2, t1}},
		"twice":        {Period: 1, Tags: [][SiteStateTag]byte{t1, t1}},
		"too many":     {Period: 1, Tags: make([][SiteStateTag]byte, MaxSiteStateTags+1)},
	} {
		if _, err := s.Bytes(); err == nil {
			t.Errorf("%s was encoded", name)
		}
	}
}
