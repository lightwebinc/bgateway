package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/publish"

	"github.com/lightwebinc/bgateway/internal/fakenode"
	"github.com/lightwebinc/bgateway/internal/realtree"
)

// home makes a lab home on node f with one version 2 sheet and returns its
// directory, its identity and the "HEIGHT ROOT" line of the sheet's block.
func home(t *testing.T, f *fakenode.Node, n realtree.Node, key byte, outputs int) (dir, identity, header string) {
	t.Helper()
	ctx := context.Background()
	dir = filepath.Join(t.TempDir(), "home")
	h, err := realtree.Init(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if _, err := h.Fund(ctx, n, 1, 0); err != nil {
		t.Fatal(err)
	}
	f.Mine(100)
	rec, err := h.Mint(ctx, n, realtree.MintParams{
		Outputs: outputs, Satoshis: 1, Topic: "tm_bgw_link", Modifiers: 4, LabBits: 1,
		Prefix:   netip.MustParsePrefix("2001:db8:0:1::/64"),
		SheetKey: &[16]byte{key}, Timeout: 2 * time.Second, Poll: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	tx, err := rec.Transaction()
	if err != nil {
		t.Fatal(err)
	}
	root, err := tx.MerklePath.ComputeRoot(tx.TxID())
	if err != nil {
		t.Fatal(err)
	}
	return dir, hex.EncodeToString(h.Signer().Identity.Compressed()), fmt.Sprintf("%d %s", rec.Height, root)
}

// syncBuf is a buffer two goroutines may use.
type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

// TestTwoEnds runs both ends of a link as the command does: one listens,
// one dials and sends made packets; every packet is delivered once, and a
// second run with the same homes and records spends new stamps and is
// delivered too.
func TestTwoEnds(t *testing.T) {
	f := fakenode.New(t, 1000, 3)
	f.Auth = "lab:secret"
	f.AutoMine = true
	n := realtree.Node{
		RPC:     &nodeapi.RPC{URL: f.RPCURL(), User: "lab", Pass: "secret", ID: "bgateway"},
		Asset:   &nodeapi.Asset{Base: f.AssetURL()},
		Settler: &publish.Arcade{Base: f.ArcadeURL(), Poll: 10 * time.Millisecond, Verdict: 200 * time.Millisecond},
	}
	dirA, idA, hdrA := home(t, f, n, 0xa1, 64)
	dirB, idB, hdrB := home(t, f, n, 0xb2, 64)
	work := t.TempDir()
	headers := filepath.Join(work, "headers.txt")
	if err := os.WriteFile(headers, []byte(hdrA+"\n"+hdrB+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()

	for round := 1; round <= 2; round++ {
		ctx, cancel := context.WithCancel(context.Background())
		var outB, errB, outA, errA syncBuf
		doneB := make(chan int, 1)
		go func() {
			doneB <- run(ctx, []string{"-home", dirB, "-peer", idA, "-headers", headers, "-seen", filepath.Join(work, "seen-b"),
				"-listen", addr, "-retry", "1s"}, &outB, &errB)
		}()
		for i := 0; !strings.Contains(errB.String(), "listening"); i++ {
			if i > 500 {
				t.Fatalf("the listener did not start: %s", errB.String())
			}
			time.Sleep(10 * time.Millisecond)
		}
		code := run(ctx, []string{"-home", dirA, "-peer", idB, "-headers", headers, "-seen", filepath.Join(work, "seen-a"),
			"-dial", addr, "-count", "40", "-rate", "0", "-batch-packets", "8", "-pad", "32", "-linger", "1s", "-retry", "1s"}, &outA, &errA)
		if code != 0 {
			t.Fatalf("round %d: the sender exited %d: %s", round, code, errA.String())
		}
		cancel()
		if code := <-doneB; code != 0 {
			t.Fatalf("round %d: the receiver exited %d: %s", round, code, errB.String())
		}
		var a, b summary
		if err := json.Unmarshal([]byte(outA.String()), &a); err != nil {
			t.Fatalf("sender summary %q: %v", outA.String(), err)
		}
		if err := json.Unmarshal([]byte(outB.String()), &b); err != nil {
			t.Fatalf("receiver summary %q: %v", outB.String(), err)
		}
		if a.Sent != 5 || a.SentPackets != 40 || b.Forwarded != 5 || b.Packets != 40 {
			t.Fatalf("round %d: sent %d batches (%d packets), delivered %d (%d)\nsender: %s\nreceiver: %s",
				round, a.Sent, a.SentPackets, b.Forwarded, b.Packets, errA.String(), errB.String())
		}
		if bad := b.Duplicates + b.DoubleUse + b.Stale + b.Refused + b.Unopened + b.NotAllowed + b.SyncFailed; bad != 0 {
			t.Fatalf("round %d: the receiver refused something: %+v", round, b)
		}
		// 64 stamps. A run spends 6 (an offer and five batches); the next
		// run starts past the 16 the last one reserved, never inside them.
		if want := 64 - 16*(round-1) - 6; a.StampsLeft != want {
			t.Fatalf("round %d: %d stamps left, want %d", round, a.StampsLeft, want)
		}
	}
}

func TestFlags(t *testing.T) {
	for name, args := range map[string][]string{
		"nothing":       {},
		"both ways":     {"-home", "x", "-peer", "02" + strings.Repeat("00", 32), "-headers", "h", "-seen", "s", "-listen", "a", "-dial", "b"},
		"peer not hex":  {"-home", "x", "-peer", "zz", "-headers", "h", "-seen", "s", "-listen", "a"},
		"peer not key":  {"-home", "x", "-peer", "04" + strings.Repeat("11", 32), "-headers", "h", "-seen", "s", "-listen", "a"},
		"retry too low": {"-home", "x", "-peer", "02" + strings.Repeat("11", 32), "-headers", "h", "-seen", "s", "-listen", "a", "-retry", "10ms"},
	} {
		var out, errb bytes.Buffer
		if code := run(context.Background(), args, &out, &errb); code != 1 {
			t.Errorf("%s: exit %d (%s)", name, code, errb.String())
		}
	}
}
