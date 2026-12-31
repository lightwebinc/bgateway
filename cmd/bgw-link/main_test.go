package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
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

// home makes a lab home on node f with one sheet and returns its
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
		Outputs: outputs, Satoshis: 1, Topic: "tm_bgw_link",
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

// listening waits for a run started with -listen 127.0.0.1:0 to say where
// it listens, and returns that address. The kernel picks the port at the
// bind itself, so nothing else can take it between a pick and the bind; a
// run that exits before it listens fails the test at once.
func listening(t *testing.T, errw *syncBuf, done <-chan int) string {
	t.Helper()
	const say = "bgw-link: listening on "
	for i := 0; ; i++ {
		s := errw.String()
		if at := strings.Index(s, say); at >= 0 {
			if end := strings.IndexByte(s[at:], '\n'); end >= 0 {
				return s[at+len(say) : at+end]
			}
		}
		select {
		case code := <-done:
			t.Fatalf("the listener exited %d before it listened: %s", code, s)
		default:
		}
		if i > 500 {
			t.Fatalf("the listener did not start: %s", s)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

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

	for round := 1; round <= 2; round++ {
		ctx, cancel := context.WithCancel(context.Background())
		var outB, errB, outA, errA syncBuf
		doneB := make(chan int, 1)
		go func() {
			doneB <- run(ctx, []string{"-home", dirB, "-peer", idA, "-headers", headers, "-seen", filepath.Join(work, "seen-b"),
				"-listen", "127.0.0.1:0", "-retry", "1s"}, &outB, &errB)
		}()
		addr := listening(t, &errB, doneB)
		// A stranger who connects costs the listener nothing.
		for range 2 {
			if c, err := net.Dial("tcp", addr); err == nil {
				_ = c.Close()
			}
		}
		// Five full batches: -batch-wait is long enough that a loaded
		// machine does not cut one short.
		code := run(ctx, []string{"-home", dirA, "-peer", idB, "-headers", headers, "-seen", filepath.Join(work, "seen-a"),
			"-dial", addr, "-count", "40", "-rate", "0", "-batch-packets", "8", "-batch-wait", "1m", "-pad", "32", "-linger", "1s", "-retry", "1s"}, &outA, &errA)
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
		if _, err := os.Stat(filepath.Join(work, "seen-b.mined")); err != nil { // a used stamp stays used across a reorg
			t.Fatal(err)
		}
		if bad := b.Duplicates + b.DoubleUse + b.Stale + b.Refused + b.Unopened + b.NotAllowed + b.SyncFailed; bad != 0 {
			t.Fatalf("round %d: the receiver refused something: %+v", round, b)
		}
		// 64 stamps each. The sender spends 6 a run (an offer and five
		// batches), the receiver its offer; a clean end gives back what it
		// reserved and did not use, so the next run goes on from there.
		if want := 64 - 6*round; a.StampsLeft != want {
			t.Fatalf("round %d: sender has %d stamps left, want %d", round, a.StampsLeft, want)
		}
		if want := 64 - round; b.StampsLeft != want {
			t.Fatalf("round %d: receiver has %d stamps left, want %d", round, b.StampsLeft, want)
		}
	}
}

func TestFlags(t *testing.T) {
	for name, args := range map[string][]string{
		"nothing":        {},
		"both ways":      {"-home", "x", "-peer", "02" + strings.Repeat("00", 32), "-headers", "h", "-seen", "s", "-listen", "a", "-dial", "b"},
		"peer not hex":   {"-home", "x", "-peer", "zz", "-headers", "h", "-seen", "s", "-listen", "a"},
		"peer not key":   {"-home", "x", "-peer", "04" + strings.Repeat("11", 32), "-headers", "h", "-seen", "s", "-listen", "a"},
		"period too low": {"-home", "x", "-peer", "02" + strings.Repeat("11", 32), "-headers", "h", "-seen", "s", "-listen", "a", "-period", "90s"},
		"two sources":    {"-home", "x", "-peer", "02" + strings.Repeat("11", 32), "-headers", "h", "-seen", "s", "-listen", "a", "-tun", "t0", "-count", "5"},
		"batch too big":  {"-home", "x", "-peer", "02" + strings.Repeat("11", 32), "-headers", "h", "-seen", "s", "-listen", "a", "-batch-packets", "100000"},
		"max age":        {"-home", "x", "-peer", "02" + strings.Repeat("11", 32), "-headers", "h", "-seen", "s", "-listen", "a", "-max-age", "4294967295"},
		"packet size":    {"-home", "x", "-peer", "02" + strings.Repeat("11", 32), "-headers", "h", "-seen", "s", "-listen", "a", "-count", "5", "-packet-size", "3"},
		"retry too low":  {"-home", "x", "-peer", "02" + strings.Repeat("11", 32), "-headers", "h", "-seen", "s", "-listen", "a", "-retry", "10ms"},
	} {
		var out, errb bytes.Buffer
		if code := run(context.Background(), args, &out, &errb); code != 1 {
			t.Errorf("%s: exit %d (%s)", name, code, errb.String())
		}
	}
}

// TestStrayArgument: a word that is no flag is refused, where it would
// otherwise hide every flag after it.
func TestStrayArgument(t *testing.T) {
	var out, errb bytes.Buffer
	if code := run(context.Background(), []string{"-home", "x", "stray", "-listen", "a"}, &out, &errb); code != 2 {
		t.Fatalf("exit %d (%s)", code, errb.String())
	}
}

// TestOutOfStamps: an end whose stamps run out says so and exits non-zero,
// where it would otherwise redial for ever at its peer's cost; an end with
// none does not start.
func TestOutOfStamps(t *testing.T) {
	f := fakenode.New(t, 1000, 3)
	f.Auth = "lab:secret"
	f.AutoMine = true
	n := realtree.Node{
		RPC:     &nodeapi.RPC{URL: f.RPCURL(), User: "lab", Pass: "secret", ID: "bgateway"},
		Asset:   &nodeapi.Asset{Base: f.AssetURL()},
		Settler: &publish.Arcade{Base: f.ArcadeURL(), Poll: 10 * time.Millisecond, Verdict: 200 * time.Millisecond},
	}
	dirA, idA, hdrA := home(t, f, n, 0xa1, 3)
	dirB, idB, hdrB := home(t, f, n, 0xb2, 64)
	work := t.TempDir()
	headers := filepath.Join(work, "headers.txt")
	if err := os.WriteFile(headers, []byte(hdrA+"\n"+hdrB+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var outB, errB, outA, errA syncBuf
	doneB := make(chan int, 1)
	go func() {
		doneB <- run(ctx, []string{"-home", dirB, "-peer", idA, "-headers", headers, "-seen", filepath.Join(work, "seen-b"),
			"-listen", "127.0.0.1:0", "-retry", "1s"}, &outB, &errB)
	}()
	addr := listening(t, &errB, doneB)
	// Three stamps: an offer and two batches, then none for the other three.
	argsA := []string{"-home", dirA, "-peer", idB, "-headers", headers, "-seen", filepath.Join(work, "seen-a"),
		"-dial", addr, "-count", "40", "-rate", "0", "-batch-packets", "8", "-linger", "100ms", "-retry", "1s"}
	if code := run(ctx, argsA, &outA, &errA); code != 1 {
		t.Fatalf("out of stamps: exit %d: %s", code, errA.String())
	}
	var a summary
	if err := json.Unmarshal([]byte(outA.String()), &a); err != nil {
		t.Fatalf("summary %q: %v", outA.String(), err)
	}
	if a.Sent != 2 || a.StampsLeft != 0 {
		t.Fatalf("sent %d batches, %d stamps left", a.Sent, a.StampsLeft)
	}
	// With none left it does not start, and so costs the peer nothing.
	var out2, err2 syncBuf
	if code := run(ctx, argsA, &out2, &err2); code != 1 || !strings.Contains(err2.String(), "no sheet with stamps left") {
		t.Fatalf("no stamps: exit %d: %s", code, err2.String())
	}
	cancel()
	<-doneB
	// The other way round: a listener with one stamp answers one stream,
	// and at the next says it has none and exits non-zero.
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	dirC, idC, hdrC := home(t, f, n, 0xc3, 1)
	if err := os.WriteFile(headers, []byte(hdrA+"\n"+hdrB+"\n"+hdrC+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var outC, errC syncBuf
	doneC := make(chan int, 1)
	go func() {
		doneC <- run(ctx, []string{"-home", dirC, "-peer", idB, "-headers", headers, "-seen", filepath.Join(work, "seen-c"),
			"-listen", "127.0.0.1:0", "-retry", "1s"}, &outC, &errC)
	}()
	addr = listening(t, &errC, doneC)
	var outD, errD syncBuf
	argsD := []string{"-home", dirB, "-peer", idC, "-headers", headers, "-seen", filepath.Join(work, "seen-b"),
		"-dial", addr, "-count", "8", "-rate", "0", "-linger", "200ms", "-retry", "1s"}
	if code := run(ctx, argsD, &outD, &errD); code != 0 {
		t.Fatalf("first stream to the one-stamp listener: exit %d: %s", code, errD.String())
	}
	doneD := make(chan int, 1)
	go func() { doneD <- run(ctx, argsD, &outD, &errD) }()
	select {
	case code := <-doneC:
		if code != 1 || !strings.Contains(errC.String(), "no stamp") {
			t.Fatalf("listener out of stamps: exit %d: %s", code, errC.String())
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("a listener with no stamps left stayed up: %s", errC.String())
	}
	cancel()
	<-doneD

	// A listen address that cannot be had is an error.
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	var outE, errE syncBuf
	if code := run(context.Background(), []string{"-home", dirB, "-peer", idA, "-headers", headers, "-seen", filepath.Join(work, "seen-b"),
		"-listen", busy.Addr().String()}, &outE, &errE); code != 1 {
		t.Fatalf("busy address: exit %d: %s", code, errE.String())
	}
	var b summary
	if err := json.Unmarshal([]byte(outB.String()), &b); err != nil {
		t.Fatalf("receiver summary %q: %v", outB.String(), err)
	}
	// The sender gave up at once and the receiver was stopped straight
	// after, so either of its two batches may not have been taken. What
	// is being checked is the one stamp the answer cost.
	if b.StampsLeft != 63 || b.Forwarded > 2 {
		t.Fatalf("the receiver: %d stamps left (want 63), %d batches", b.StampsLeft, b.Forwarded)
	}
}
