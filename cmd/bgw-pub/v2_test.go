package main

import (
	"context"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bcommon/publish"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/fabric"
	"github.com/lightwebinc/bgateway/internal/fakenode"
	"github.com/lightwebinc/bgateway/internal/pubsink"
	"github.com/lightwebinc/bgateway/internal/realtree"
	"github.com/lightwebinc/bgateway/internal/stamp"
)

type memSeen struct{ m map[postage.Outpoint][32]byte }

func (s *memSeen) Lookup(o postage.Outpoint) ([32]byte, bool) { c, ok := s.m[o]; return c, ok }
func (s *memSeen) Add(o postage.Outpoint, c [32]byte, _ uint32) error {
	s.m[o] = c
	return nil
}
func (s *memSeen) Sync() error   { return nil }
func (s *memSeen) Floor() uint32 { return 0 }

// TestPublishV2 runs the publisher on record version 2 as the command does,
// twice, writing delivery records to a listener that checks every object as
// a router will: every packet arrives once, the sheet rides in the first
// object of each run and in every fourth after, and the second run goes on
// from the first unused stamp.
func TestPublishV2(t *testing.T) {
	ctx := context.Background()
	f := fakenode.New(t, 1000, 3)
	f.Auth = "lab:secret"
	f.AutoMine = true
	n := realtree.Node{
		RPC:     &nodeapi.RPC{URL: f.RPCURL(), User: "lab", Pass: "secret", ID: "bgateway"},
		Asset:   &nodeapi.Asset{Base: f.AssetURL()},
		Settler: &publish.Arcade{Base: f.ArcadeURL(), Poll: 10 * time.Millisecond, Verdict: 200 * time.Millisecond},
	}
	dir := filepath.Join(t.TempDir(), "home")
	h, err := realtree.Init(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Fund(ctx, n, 1, 0); err != nil {
		t.Fatal(err)
	}
	f.Mine(100)
	rec, err := h.Mint(ctx, n, realtree.MintParams{Outputs: 32, Satoshis: 1, Topic: "tm_bgw_lab", LabBits: 1,
		SheetKey: &[16]byte{0xa1}, Timeout: 2 * time.Second, Poll: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	tx, _ := rec.Transaction()
	root, _ := tx.MerklePath.ComputeRoot(tx.TxID())
	var id [33]byte
	copy(id[:], h.Signer().Identity.Compressed())
	h.Close()

	tr := &goldentest.Tracker{Roots: map[uint32]string{rec.Height: root.String()}, Tip: rec.Height + 1}
	chk, err := fabric.New(fabric.Config{Verifier: &postage.Verifier{Headers: tr, MaxBytes: stamp.MaxProof,
		Policy: postage.Policy{MinValue: 1, MinConf: 1, Seen: &memSeen{m: map[postage.Outpoint][32]byte{}}}}})
	if err != nil {
		t.Fatal(err)
	}
	const topic = "tm_bgw_v2"
	network := objfmt.TopicID(topic)
	wantVout := uint32(0)
	for round := 1; round <= 2; round++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		got := make(chan []byte, 1)
		go func() {
			c, err := ln.Accept()
			if err != nil {
				got <- nil
				return
			}
			b, _ := io.ReadAll(c)
			_ = c.Close()
			got <- b
		}()
		c := config{addr: ln.Addr().String(), topic: topic, phases: []int{8}, batchBytes: pubsink.MaxBatchBytes,
			batchWait: 50 * time.Millisecond, packetSize: 200, count: 80, logPath: filepath.Join(t.TempDir(), "send.log"),
			labDepth: 4, treeOuts: 16, mode: "strip", limit: "open", chainHome: dir, v2: true, deliver: true,
			treeEvery: 4, src: "fd00::1", seqStart: uint64(round) * 1000} //nolint:gosec // a test count
		if err := run(c); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		stream := <-got
		_ = ln.Close()
		var packets, objects, withSheet int
		for len(stream) > 0 {
			tid, payload, used, err := objfmt.DecodeBEEFDelivery(stream)
			if err != nil {
				t.Fatalf("round %d: delivery framing after %d objects: %v", round, objects, err)
			}
			stream = stream[used:]
			obj, _, err := objfmt.SplitBEEFPayload(payload)
			if err != nil || tid != network {
				t.Fatalf("round %d: delivery under %x: %v", round, tid[:4], err)
			}
			b, r := chk.Check(ctx, obj, network)
			if r != nil {
				t.Fatalf("round %d, object %d: %v", round, objects, r)
			}
			if b.Publisher != id || b.Vout != wantVout || b.Seq != uint64(round)*1000+uint64(objects) { //nolint:gosec // a test count
				t.Fatalf("round %d, object %d: vout %d (want %d), seq %d", round, objects, b.Vout, wantVout, b.Seq)
			}
			sheet := len(obj) > 3500 // 1,600 bytes of packets; a sheet of 32 stamps adds a few kilobytes
			if want := objects == 0 || wantVout%4 == 0; sheet != want {
				t.Fatalf("round %d, object %d on stamp %d: carries its sheet %v, want %v (%d bytes)", round, objects, wantVout, sheet, want, len(obj))
			}
			if sheet {
				withSheet++
			}
			wantVout++
			objects++
			packets += len(b.Packets)
		}
		if objects != 10 || packets != 80 || withSheet < 3 {
			t.Fatalf("round %d: %d objects, %d packets, %d with the sheet", round, objects, packets, withSheet)
		}
	}
	// 20 stamps used of 32, and what was reserved beyond them given back.
	h, err = realtree.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if left := h.Stamps().Left(); left != 12 {
		t.Fatalf("%d stamps left, want 12", left)
	}
}

// TestV2Flags: version 2 needs a home, and takes no certified source.
func TestV2Flags(t *testing.T) {
	base := config{topic: "tm_x", phases: []int{8}, batchBytes: pubsink.MaxBatchBytes, packetSize: 200, count: 8,
		labDepth: 4, treeOuts: 16, mode: "strip", limit: "open", v2: true}
	if err := run(base); err == nil {
		t.Fatal("-v2 with no -chain-home ran")
	}
	c := base
	c.chainHome, c.src = t.TempDir(), "certified"
	if err := run(c); err == nil {
		t.Fatal("-v2 with -src certified ran")
	}
}
