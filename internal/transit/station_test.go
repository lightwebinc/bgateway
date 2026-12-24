package transit

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/bcommon/postage"

	"github.com/lightwebinc/bgateway/internal/link"
)

func verifier(t *testing.T, name string) *postage.Verifier {
	t.Helper()
	l, err := postage.OpenLog(filepath.Join(t.TempDir(), name))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return &postage.Verifier{Headers: &goldentest.Tracker{Roots: map[uint32]string{}}, Policy: postage.Policy{Seen: l}}
}

type noStamps struct{}

func (noStamps) Next(context.Context) (link.Stamp, error) { return link.Stamp{}, errors.New("none") }

// The origin's verifier must be its own: one record of stamps used for the
// hop links and the origins would refuse a hop carrier's stamp as an
// origin's, or the reverse.
func TestNewStationVerifiers(t *testing.T) {
	v, o := verifier(t, "one.log"), verifier(t, "two.log")
	k, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{7}, 32))
	pw, err := wallet.NewCompletedProtoWallet(k)
	if err != nil {
		t.Fatal(err)
	}
	links := Config{Wallet: pw, Verifier: v, Stamps: noStamps{}}
	if _, err := NewStation(StationConfig{Links: links, Origin: o}); err != nil {
		t.Fatalf("two verifiers: %v", err)
	}
	if _, err := NewStation(StationConfig{Links: links, Origin: v}); !errors.Is(err, link.ErrConfig) {
		t.Fatalf("one verifier for both: %v", err)
	}
	if _, err := NewStation(StationConfig{Links: Config{Verifier: v}}); !errors.Is(err, link.ErrConfig) {
		t.Fatalf("no origin verifier: %v", err)
	}
}

// One neighbor that brings many sheets pushes out only its own.
func TestStationShelvesPerNeighbor(t *testing.T) {
	s := &Station{shelves: map[[33]byte]*shelf{}}
	mk := func() *heldSheet { return &heldSheet{streams: map[uint64]struct{}{}} }
	a, b := [33]byte{2, 1}, [33]byte{2, 2}
	kb := sheetKey{origin: b, id: chainhash.Hash{0xbb}}
	s.shelve(b, kb, mk)
	for i := range MaxSheetsPerNeighbor + 10 {
		s.shelve(a, sheetKey{origin: [33]byte{2, byte(i), byte(i >> 8)}, id: chainhash.Hash{byte(i), byte(i >> 8)}}, mk)
	}
	if len(s.shelves[a].m) != MaxSheetsPerNeighbor || len(s.shelves[a].order) != MaxSheetsPerNeighbor {
		t.Fatalf("a's shelf holds %d", len(s.shelves[a].m))
	}
	if s.shelves[b].m[kb] == nil {
		t.Fatal("a pushed out b's sheet")
	}
	if _, ok := s.shelves[a].m[sheetKey{origin: [33]byte{2, 0, 0}, id: chainhash.Hash{0, 0}}]; ok {
		t.Fatal("a's oldest is still held")
	}
}

// A neighbor whose queue is full loses what it sends next, counted, and
// the link's goroutine does not wait.
func TestHopQueueFull(t *testing.T) {
	from := [33]byte{2, 9}
	q := make(chan []byte, 1)
	q <- nil
	s := &Station{inq: map[[33]byte]chan []byte{from: q}}
	s.hop(from, []byte{1})
	if s.Counters.QueueFull.Load() != 1 || s.Counters.Taken.Load() != 1 {
		t.Fatalf("queue full %d, taken %d", s.Counters.QueueFull.Load(), s.Counters.Taken.Load())
	}
}
