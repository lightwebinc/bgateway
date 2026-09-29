package main

import (
	"context"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/pubsink"
)

// TestFillTime covers the startup warning for the devnet procedure's
// parameters: 64 packets at 1000 pps need about 63 ms, so a 50 ms wait
// closes every batch early.
func TestFillTime(t *testing.T) {
	if w := fillTime(64, 1000); w != 63*time.Millisecond || 50*time.Millisecond >= w*6/5 {
		t.Fatalf("fillTime(64, 1000) = %v", w)
	}
	if fillTime(1, 1000) != 0 || fillTime(64, 0) != 0 {
		t.Fatal("unpaced or single-packet batches need no wait")
	}
}

// TestFeedRecordsShortfall is the regression for a silently missed rate: a
// consumer slower than the offered rate shows as an achieved rate below it,
// a lag behind schedule, and packets stamped when generated.
func TestFeedRecordsShortfall(t *testing.T) {
	in := make(chan pubsink.Packet)
	var st feedStats
	done := make(chan error, 1)
	next := func() ([]byte, error) { return []byte{1}, nil }
	go func() { done <- feed(context.Background(), in, next, 10000, 20, &st) }()
	var stamps []time.Time
	for p := range in {
		stamps = append(stamps, p.Gen)
		time.Sleep(2 * time.Millisecond) // a consumer at about 500 pps
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	e := st.entry(8, 10000)
	if e.Packets != 20 || e.AchievedPPS <= 0 || e.AchievedPPS > 0.95*10000 || e.MaxLagUs < 10_000 {
		t.Fatalf("phase %+v", e)
	}
	for i, s := range stamps {
		if s.IsZero() || (i > 0 && s.Before(stamps[i-1])) {
			t.Fatalf("stamp %d: %v", i, s)
		}
	}
}

// TestServeTrees: -tree-listen serves the publisher's own trees by txid and
// nothing else.
func TestServeTrees(t *testing.T) {
	ctx := context.Background()
	store := pubsink.NewTreeStore(0)
	chain := lab.NewChain(3, 8)
	p, err := pubsink.NewPublisher(ctx, pubsink.PublisherConfig{Identity: lab.Key("serve trees"), Topic: "tm_bgw_lab", Chain: chain, TreeOutputs: 4, Trees: store, Host: "h"})
	if err != nil {
		t.Fatal(err)
	}
	src, _ := pubsink.NewSyntheticSource(64)
	s, err := p.Publish(ctx, io.Discard, &pubsink.Batch{Packets: [][]byte{src.Next()}, MaxPackets: 1})
	if err != nil {
		t.Fatal(err)
	}
	addr, stop, err := serveTrees("127.0.0.1:0", store)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	k, _, err := carrier.DecodeBEEF(s.Object, carrier.MaxObjectOpen)
	if err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]int{
		pubsink.TreePath + k.Inputs[0].SourceTXID.String(): http.StatusOK,
		pubsink.TreePath + s.Entry.Tree:                    http.StatusBadRequest, // a prefix is not a txid
		pubsink.TreePath + "00" + s.Entry.Tree[2:] + "00":  http.StatusBadRequest,
		"/": http.StatusNotFound,
	} {
		resp, err := http.Get("http://" + addr.String() + path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("%s: %d, want %d", path, resp.StatusCode, want)
		}
	}
	if store.Len() != 1 {
		t.Fatalf("store holds %d trees", store.Len())
	}
}
