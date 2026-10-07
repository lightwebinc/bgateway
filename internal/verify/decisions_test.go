package verify

import (
	"testing"
	"time"
)

// TestTreeWaitDefault: a txid-only batch waits 2 s for its tree by
// default, and a park built with no age takes that default.
func TestTreeWaitDefault(t *testing.T) {
	if DefaultParkMaxAge != 2*time.Second {
		t.Fatalf("DefaultParkMaxAge %v", DefaultParkMaxAge)
	}
	if got := NewPark(ParkOptions{}, func(int, Reason) {}).Options().MaxAge; got != 2*time.Second {
		t.Fatalf("park age %v", got)
	}
}
