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
	"github.com/lightwebinc/bgateway/internal/record"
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

// One neighbor that brings many sheets pushes out only its own, by count
// and by bytes; a sheet shown again is held once.
func TestStationShelvesPerNeighbor(t *testing.T) {
	s := &Station{shelves: map[[33]byte]*shelf{}}
	a, b := [33]byte{2, 1}, [33]byte{2, 2}
	id := func(i int) chainhash.Hash { return chainhash.Hash{byte(i), byte(i >> 8), 1} }
	put := func(from [33]byte, i, size int) {
		s.shelf(from).put(id(i), nil, make([]byte, size), [32]byte{byte(i), byte(i >> 8)})
	}
	put(b, 0, 10)
	for i := range MaxSheetsPerNeighbor + 10 {
		put(a, i, 10)
	}
	put(a, 5000, 10) // again: held once
	put(a, 5000, 10)
	sa := s.shelves[a]
	if len(sa.m) != MaxSheetsPerNeighbor || len(sa.order) != MaxSheetsPerNeighbor || len(sa.raw) != MaxSheetsPerNeighbor {
		t.Fatalf("a's shelf holds %d", len(sa.m))
	}
	if s.shelves[b].m[id(0)] == nil {
		t.Fatal("a pushed out b's sheet")
	}
	if sa.m[id(0)] != nil || sa.m[id(10)] != nil {
		t.Fatal("a's oldest are still held")
	}
	// Bytes: three sheets of a third of the bound and a bit leave two.
	c := [33]byte{2, 3}
	for i := range 3 {
		put(c, i, MaxSheetBytesPerNeighbor/3+1)
	}
	if sc := s.shelves[c]; len(sc.m) != 2 || sc.bytes > MaxSheetBytesPerNeighbor || sc.m[id(0)] != nil {
		t.Fatalf("c's shelf: %d sheets, %d bytes", len(sc.m), sc.bytes)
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

// Toward one next hop each neighbor has a queue of its own, taken in turn:
// one that fills its queue drops only its own.
func TestStationFairQueues(t *testing.T) {
	key := func(b byte) (k [33]byte) {
		pk, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{b}, 32))
		copy(k[:], pk.PubKey().Compressed())
		return k
	}
	next, x, y, o, d := key(7), key(8), key(9), key(1), key(2)
	ob := &outbox{queues: map[[33]byte]chan outItem{}, wake: make(chan struct{}, 1)}
	s := &Station{outq: map[[33]byte]*outbox{next: ob}}
	h := func(from [33]byte) record.Hop {
		return record.Hop{Limit: 4, Origin: o, Destination: d, Previous: o, Stream: 1, Kind: record.HopCarrier, Object: from[:2]}
	}
	for range QueueLen + 5 {
		s.send(x, next, h(x), meterTo{})
	}
	s.send(y, next, h(y), meterTo{})
	if s.Counters.QueueFull.Load() != 5 {
		t.Fatalf("dropped %d, want x's 5 only", s.Counters.QueueFull.Load())
	}
	turn, fromY := -1, false
	for range 2 {
		it, _ := s.take(ob, &turn)
		hp, err := record.ParseHop(it.b)
		if err != nil {
			t.Fatal(err)
		}
		if hp.Previous == y {
			fromY = true
		}
	}
	if !fromY {
		t.Fatal("y's waited behind x's")
	}
}
