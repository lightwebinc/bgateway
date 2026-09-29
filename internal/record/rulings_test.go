package record

import (
	"errors"
	"testing"
)

// TestRulingG6AtLeastOnePacket: a batch record carries at least one packet.
// A record with none is refused when it is encoded and when it is decoded,
// by the strict and the trusted decode alike.
func TestRulingG6AtLeastOnePacket(t *testing.T) {
	for name, pkts := range map[string][][]byte{"nil": nil, "empty": {}} {
		r := validRecord(t)
		r.Packets = pkts
		if _, err := r.Encode(); !errors.Is(err, ErrBounds) {
			t.Fatalf("%s packets encoded: %v", name, err)
		}
		if err := r.Validate(); !errors.Is(err, ErrBounds) {
			t.Fatalf("%s packets validated: %v", name, err)
		}
	}
	pub := testPublisher(t)
	zero := cbMap(withPair(basePairs(t), KeyPackets, cbArray())...)
	if _, err := Decode(zero); !errors.Is(err, ErrBounds) {
		t.Fatalf("zero packets decoded: %v", err)
	}
	if _, err := DecodeTrusted(zero, pub[:]); !errors.Is(err, ErrBounds) {
		t.Fatalf("zero packets decoded under a trusted key: %v", err)
	}
	one := validRecord(t)
	one.Packets = one.Packets[:1]
	if _, err := one.Encode(); err != nil {
		t.Fatalf("one packet: %v", err)
	}
}
