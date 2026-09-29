package pubsink

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/verify"
)

// TestTreeStoreServes: the publisher's trees are served by txid as Atomic
// BEEF that decodes to the tree with its BUMP; anything else is refused.
func TestTreeStoreServes(t *testing.T) {
	ctx := context.Background()
	chain := lab.NewChain(31, 8)
	store := NewTreeStore(2)
	p, err := NewPublisher(ctx, PublisherConfig{Identity: lab.Key("tree store publisher"), Topic: testTopic, Chain: chain, TreeOutputs: 2, Trees: store, Host: "h"})
	if err != nil {
		t.Fatal(err)
	}
	src, _ := NewSyntheticSource(64)
	var trees []chainhash.Hash
	for i := 0; i < 6; i++ {
		s, err := p.Build(ctx, &Batch{Packets: [][]byte{src.Next()}, MaxPackets: 1})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Prepare(ctx); err != nil {
			t.Fatal(err)
		}
		tx, _, _ := carrier.DecodeBEEF(s.Object, carrier.MaxObjectOpen)
		id := *tx.Inputs[0].SourceTXID
		if len(trees) == 0 || trees[len(trees)-1] != id {
			trees = append(trees, id)
		}
	}
	if store.Len() != 2 || p.Trees() < 3 {
		t.Fatalf("store holds %d of %d trees", store.Len(), p.Trees())
	}
	srv := httptest.NewServer(store)
	defer srv.Close()
	get := func(path string) (int, []byte) {
		t.Helper()
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, b
	}
	last := trees[len(trees)-1]
	code, body := get(TreePath + last.String())
	if code != http.StatusOK {
		t.Fatalf("recent tree: %d", code)
	}
	tree, err := verify.DecodeTreeBEEF(body, last, carrier.MaxObjectOpen)
	if err != nil || tree.MerklePath == nil {
		t.Fatalf("served tree: %v", err)
	}
	if code, _ := get(TreePath + trees[0].String()); code != http.StatusNotFound {
		t.Fatalf("evicted tree: %d", code)
	}
	for path, want := range map[string]int{
		TreePath + strings.Repeat("00", 32): http.StatusNotFound,
		TreePath + "zz":                     http.StatusBadRequest,
		TreePath + strings.Repeat("g", 64):  http.StatusBadRequest,
		"/other/" + last.String():           http.StatusBadRequest,
	} {
		if code, _ := get(path); code != want {
			t.Fatalf("%s: %d, want %d", path, code, want)
		}
	}
	resp, err := http.Post(srv.URL+TreePath+last.String(), "text/plain", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("POST: %d", resp.StatusCode)
	}
}

// TestTreeEvery: -tree-every N carries the tree in every Nth batch of a
// tree; zero keeps the first batch only.
func TestTreeEvery(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		every int
		want  string
	}{
		{0, "AVVVVVVVAVVVVVVV"},
		{4, "AVVVAVVVAVVVAVVV"},
		{1, "AAAAAAAAAAAAAAAA"},
	} {
		p, err := NewPublisher(ctx, PublisherConfig{Identity: lab.Key("tree every publisher"), Topic: testTopic, Chain: lab.NewChain(32, 8), TreeOutputs: 8, TreeEvery: c.every, Host: "h"})
		if err != nil {
			t.Fatal(err)
		}
		src, _ := NewSyntheticSource(64)
		var got strings.Builder
		for i := 0; i < 16; i++ {
			s, err := p.Publish(ctx, io.Discard, &Batch{Packets: [][]byte{src.Next()}, MaxPackets: 1})
			if err != nil {
				t.Fatal(err)
			}
			if s.Entry.Encoding == EncodingAtomic {
				got.WriteByte('A')
			} else {
				got.WriteByte('V')
			}
		}
		if got.String() != c.want {
			t.Fatalf("every %d: %s, want %s", c.every, got.String(), c.want)
		}
	}
	if _, err := NewPublisher(ctx, PublisherConfig{Identity: lab.Key("x"), Topic: testTopic, Chain: lab.NewChain(1, 8), TreeEvery: -1}); err == nil {
		t.Fatal("negative tree every accepted")
	}
}

// TestSinkParkExpiry: with the Atomic batch lost, the parked txid-only
// batches expire as tree_miss after the park's age, and the report counts
// them apart from the batches that verified after a wait.
func TestSinkParkExpiry(t *testing.T) {
	ctx := context.Background()
	chain := lab.NewChain(33, 8)
	var sendLog bytes.Buffer
	recvLog := &lockedBuffer{}
	pub := newTestPublisher(t, chain, &sendLog, 4)
	src, _ := NewSyntheticSource(64)
	var subs [][]byte
	for i := 0; i < 8; i++ { // two trees of four
		s, err := pub.Publish(ctx, io.Discard, &Batch{Packets: [][]byte{src.Next()}, MaxPackets: 1})
		if err != nil {
			t.Fatal(err)
		}
		subs = append(subs, s.Submission)
	}
	v, _ := NewSPVVerifier(chain.Store, 0)
	// Long enough for tree two's Atomic batch to verify and release its
	// parked batches on a loaded host under -race (a verify there can take
	// tens of milliseconds); tree one's batches still expire.
	v.SetPark(verify.ParkOptions{MaxAge: time.Second})
	sink, _ := NewSink(SinkConfig{Topics: []string{testTopic}, Verifier: v, Log: recvLog, Host: "h"})
	var stream []byte
	// Tree one: its Atomic batch (0) is lost. Tree two: its Atomic batch
	// (4) arrives after two of its txid-only batches.
	for _, i := range []int{1, 2, 3, 5, 6, 4, 7} {
		stream = append(stream, objfmt.EncodeBEEFDelivery(objfmt.TopicID(testTopic), subs[i])...)
	}
	if err := sink.ServeConn(ctx, bytes.NewReader(stream)); err != nil {
		t.Fatal(err)
	}
	dctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := v.Drain(dctx); err != nil {
		t.Fatal(err)
	}
	rep, err := JoinReaders(&sendLog, strings.NewReader(recvLog.String()))
	if err != nil {
		t.Fatal(err)
	}
	if rep.Lost != 1 || rep.Verified != 4 || rep.Parked != 5 || rep.ParkedVerified != 2 || rep.ParkExpired != 3 || rep.VerifyReasons[ReasonTreeMiss] != 3 {
		t.Fatalf("report %+v", rep)
	}
	if !hasWarning(rep, "within the park's age") {
		t.Fatalf("warnings %v", rep.Warnings)
	}
	if st := v.ParkStats(); st.Expired != 3 || st.ReleasedVerified != 2 {
		t.Fatalf("park stats %+v", st)
	}
}
