package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bgateway/internal/fakenode"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/pubsink"
	"github.com/lightwebinc/bgateway/internal/realtree"
)

// TestFillTime covers the startup warning for the plane run's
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

// TestServeTrees: -tree-listen serves the publisher's own sheets by txid and
// nothing else.
func TestServeTrees(t *testing.T) {
	store := pubsink.NewTreeStore(0)
	chain := lab.NewChain(3, 8)
	src, unlock, err := chain.Fund(lab.Key("serve trees"), 1000)
	if err != nil {
		t.Fatal(err)
	}
	tx := transaction.NewTransaction()
	tx.AddInputFromTx(src, 0, unlock)
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: src.Outputs[0].LockingScript})
	if err := tx.Sign(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := chain.Mine(tx); err != nil {
		t.Fatal(err)
	}
	if err := store.Add(tx); err != nil {
		t.Fatal(err)
	}
	addr, stop, err := serveTrees("127.0.0.1:0", store)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	id := tx.TxID().String()
	for path, want := range map[string]int{
		pubsink.TreePath + id:                       http.StatusOK,
		pubsink.TreePath + id[:16]:                  http.StatusBadRequest, // a prefix is not a txid
		pubsink.TreePath + "00" + id + "00":         http.StatusBadRequest,
		pubsink.TreePath + strings.Repeat("ab", 32): http.StatusNotFound,
		"/": http.StatusNotFound,
	} {
		resp, err := http.Get("http://" + addr.String() + path)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("%s: %d, want %d", path, resp.StatusCode, want)
		}
	}
	if store.Len() != 1 {
		t.Fatalf("store holds %d sheets", store.Len())
	}
}

// chainRun runs "bgw-pub chain args..." and returns its exit code and
// output.
func chainRun(t *testing.T, args ...string) (int, string) {
	t.Helper()
	var out, errs bytes.Buffer
	code := chainMain(context.Background(), args, &out, &errs)
	return code, out.String() + errs.String()
}

// TestChainCommands drives the real-chain commands against a fake node:
// init, fund, status, mint, headers, then a publishing run from the home
// written straight to a listener. The RPC credentials are read from the
// home and never printed.
func TestChainCommands(t *testing.T) {
	f := fakenode.New(t, 3000, 3)
	f.Auth = "lab:not-to-be-printed"
	home := filepath.Join(t.TempDir(), "home")
	var all strings.Builder
	must := func(want int, args ...string) string {
		t.Helper()
		code, out := chainRun(t, args...)
		all.WriteString(out)
		if code != want {
			t.Fatalf("chain %v: exit %d, want %d:\n%s", args, code, want, out)
		}
		return out
	}
	out := must(0, "init", "-home", home)
	if !strings.Contains(out, "identity key 0") || !strings.Contains(out, "fund address ") {
		t.Fatalf("init:\n%s", out)
	}
	must(2, "nonsense")
	must(1, "fund", "-home", home, "-rpc", f.RPCURL(), "-asset", f.AssetURL())                 // no -blocks
	must(1, "fund", "-home", home, "-rpc", f.RPCURL(), "-asset", f.AssetURL(), "-blocks", "1") // no credentials
	// Funding from a wallet: its flags, and a wallet on mainnet refused.
	src := "chaintracks:http://127.0.0.1:1/chaintracks/v2"
	must(1, "fund", "-home", home, "-asset", f.AssetURL(), "-from-wallet", "http://127.0.0.1:1")                                             // no -sats
	must(1, "fund", "-home", home, "-asset", f.AssetURL(), "-from-wallet", "http://127.0.0.1:1", "-sats", "5")                               // no -header-source
	must(1, "fund", "-home", home, "-asset", f.AssetURL(), "-from-wallet", "http://127.0.0.1:1", "-sats", "5", "-blocks", "1")               // two ways at once
	must(1, "fund", "-home", home, "-asset", f.AssetURL(), "-from-wallet", "http://wallet.example", "-sats", "5", "-header-source", src)     // not loopback
	must(1, "fund", "-home", home, "-asset", f.AssetURL(), "-from-wallet", "http://127.0.0.1:1", "-sats", "5", "-header-source", "woc:main") // a public chain
	realWallet := openWallet
	openWallet = func(string) (wallet.Interface, error) { return mainnetWallet{}, nil }
	// A header source that does not answer: refused before the wallet is
	// asked anything (the stand-in wallet would panic on a payment).
	if out := must(1, "fund", "-home", home, "-asset", f.AssetURL(), "-from-wallet", "http://127.0.0.1:1", "-sats", "5", "-header-source", src); !strings.Contains(out, "header source does not hold") {
		t.Fatalf("header source down: %s", out)
	}
	if out := must(1, "fund", "-home", home, "-asset", f.AssetURL(), "-take", strings.Repeat("ab", 32), "-header-source", src); !strings.Contains(out, "header source does not hold") {
		t.Fatalf("take with the header source down: %s", out)
	}
	// Each refusal by its own words: these also fail for want of a header
	// source, so the exit code alone would prove nothing.
	for want, args := range map[string][]string{
		"this host only":                          {"-from-wallet", "auth+https://wallet.example", "-sats", "5", "-header-source", src},
		"-rpc does not go":                        {"-from-wallet", "http://127.0.0.1:1", "-sats", "5", "-header-source", src, "-rpc", f.RPCURL()},
		"-sats does not go":                       {"-take", strings.Repeat("ab", 32), "-header-source", src, "-sats", "5"},
		"-header-source does not go with -blocks": {"-rpc", f.RPCURL(), "-blocks", "1", "-header-source", src},
		"-take needs a txid":                      {"-take", "", "-header-source", src},
		"-take needs a txid (64":                  {"-take", strings.Repeat("ab", 32)},
		"-forget needs a txid":                    {"-forget", "zz"},
		"two ways to fund":                        {"-take", strings.Repeat("ab", 32), "-forget", strings.Repeat("ab", 32)},
		"no payment " + strings.Repeat("ab", 32) + " is waiting": {"-forget", strings.Repeat("AB", 32)},
	} {
		if out := must(1, append([]string{"fund", "-home", home, "-asset", f.AssetURL()}, args...)...); !strings.Contains(out, want) {
			t.Fatalf("fund %v: want %q in:\n%s", args, want, out)
		}
	}
	openWallet = realWallet
	if err := os.WriteFile(filepath.Join(home, "rpc-auth"), []byte(f.Auth+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out = must(0, "fund", "-home", home, "-rpc", f.RPCURL(), "-asset", f.AssetURL(), "-blocks", "1")
	if !strings.Contains(out, "mined 1 block(s)") || !strings.Contains(out, "coinbase outputs added 1") {
		t.Fatalf("fund:\n%s", out)
	}
	f.Mine(100)
	f.AutoMine = true
	must(1, "mint", "-home", home, "-asset", f.AssetURL(), "-settle", "somewhere")
	out = must(0, "mint", "-home", home, "-asset", f.AssetURL(), "-settle", "arcade:"+f.ArcadeURL(), "-outputs", "8", "-poll", "10ms")
	if !strings.HasPrefix(out, "sheet ") || !strings.Contains(out, "stamps 8 x 1 sat") || !strings.Contains(out, "stamp key id ") {
		t.Fatalf("mint:\n%s", out)
	}
	// The retired mint flags are refused, not ignored.
	for _, flag := range [][]string{{"-v2"}, {"-prefix", "2001:db8:0:1::/64"}, {"-modifiers", "8"}, {"-lab-bits", "1"}, {"-outputs", "1024"}} {
		must(1, append([]string{"mint", "-home", home, "-asset", f.AssetURL(), "-settle", "arcade:" + f.ArcadeURL(), "-poll", "10ms"}, flag...)...)
	}
	out = must(0, "status", "-home", home, "-asset", f.AssetURL())
	if !strings.Contains(out, "\nsheet ") || !strings.Contains(out, " proven height ") || !strings.Contains(out, "reserved 0") {
		t.Fatalf("status:\n%s", out)
	}
	// Ending a sheet that will never mine: its flags, and one that did mine.
	for want, args := range map[string][]string{
		"-forget needs a txid":            {"-forget", ""},
		"-poll does not go with -forget":  {"-forget", strings.Repeat("ab", 32), "-poll", "1s"},
		"-settle goes with -forget":       {"-settle", "arcade:" + f.ArcadeURL()},
		"-settle must be":                 {"-forget", strings.Repeat("ab", 32), "-settle", "elsewhere"},
		"no pending sheet":                {"-forget", strings.Repeat("AB", 32), "-settle", "arcade:" + f.ArcadeURL()},
		"bgw-pub: no broadcaster asked: ": {"-forget", strings.Repeat("ab", 32)},
	} {
		if out := must(1, append([]string{"prove", "-home", home, "-asset", f.AssetURL()}, args...)...); !strings.Contains(out, want) {
			t.Fatalf("prove %v: want %q in:\n%s", args, want, out)
		}
	}
	// The station's one registration, and its certificates.
	must(1, "cert", "-home", home) // none yet
	out = must(0, "register", "-home", home, "-asset", f.AssetURL(), "-settle", "arcade:"+f.ArcadeURL(), "-prefix", "2001:db8:0:9::/64", "-modifiers", "3", "-poll", "10ms")
	if !strings.Contains(out, "registration ") || !strings.Contains(out, "first certified address 2001:db8:0:9:") {
		t.Fatalf("register:\n%s", out)
	}
	if out := must(1, "register", "-home", home, "-asset", f.AssetURL(), "-settle", "arcade:"+f.ArcadeURL(), "-poll", "10ms"); !strings.Contains(out, "registered already") {
		t.Fatalf("a second register:\n%s", out)
	}
	if out = must(0, "status", "-home", home); !strings.Contains(out, "registration ") || !strings.Contains(out, "prefix 2001:db8:0:9::/64, 3 modifiers") {
		t.Fatalf("status with a registration:\n%s", out)
	}
	certFile := filepath.Join(t.TempDir(), "cert.bin")
	if out = must(0, "cert", "-home", home, "-modifier", "2", "-out", certFile); !strings.Contains(out, "address 2001:db8:0:9:") {
		t.Fatalf("cert:\n%s", out)
	}
	if b, err := os.ReadFile(certFile); err != nil || string(b[:4]) != "cac\x02" {
		t.Fatalf("the certificate file: %v", err)
	}
	must(1, "cert", "-home", home, "-modifier", "3") // three modifiers: 0 to 2
	must(1, "cert", "-home", home, "-count", "3")
	hdrs := filepath.Join(t.TempDir(), "headers.txt")
	out = must(0, "headers", "-asset", f.AssetURL(), "-from", "3095", "-out", hdrs)
	if !strings.Contains(out, "exported ") || !strings.Contains(out, "nBits 207fffff") {
		t.Fatalf("headers:\n%s", out)
	}
	if b, err := os.ReadFile(hdrs); err != nil || strings.Count(string(b), "\n") != int(f.Tip())-3095+2 {
		t.Fatalf("headers file: %v", err)
	}

	// Publish from the home: two 8-packet batches, straight to a listener.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan int, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			got <- -1
			return
		}
		b, _ := io.ReadAll(conn)
		got <- len(b)
	}()
	logPath := filepath.Join(t.TempDir(), "send.log")
	c := config{addr: ln.Addr().String(), topic: "tm_bgw_lab", logPath: logPath, limit: "open", phases: []int{8},
		batchBytes: pubsink.MaxBatchBytes, batchWait: time.Second, packetSize: 256, count: 16,
		chainHome: home, deliver: true}
	if err := run(c); err != nil {
		t.Fatal(err)
	}
	if n := <-got; n < 2*8*256 {
		t.Fatalf("listener got %d bytes", n)
	}
	sent, _ := os.ReadFile(logPath)
	if !strings.Contains(string(sent), "record=2") || strings.Count(string(sent), "\nsend ") != 2 {
		t.Fatalf("send log:\n%s", sent)
	}
	// Two stamps used of eight, and what was reserved beyond them given
	// back. A run that needs more than the six left stops at the last one:
	// it never mints.
	if out = must(0, "status", "-home", home); !strings.Contains(out, "reserved 2,") {
		t.Fatalf("status after publishing:\n%s", out)
	}
	sinkTo := func() string {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			if conn, err := ln.Accept(); err == nil {
				_, _ = io.Copy(io.Discard, conn)
			}
		}()
		return ln.Addr().String()
	}
	c.addr, c.count = sinkTo(), 80
	if err := run(c); !errors.Is(err, realtree.ErrNoTree) {
		t.Fatalf("run past the last stamp: %v", err)
	}
	if sent, _ := os.ReadFile(logPath); strings.Count(string(sent), "\nsend ") != 8 {
		t.Fatalf("send log after the short run:\n%s", sent)
	}
	// With every stamp used the next run cannot start.
	c.addr, c.count = sinkTo(), 16
	if err := run(c); !errors.Is(err, realtree.ErrNoTree) {
		t.Fatalf("run with no stamp left: %v", err)
	}
	must(0, "mint", "-home", home, "-asset", f.AssetURL(), "-settle", "arcade:"+f.ArcadeURL(), "-outputs", "3", "-poll", "10ms")
	c.addr, c.count = sinkTo(), 48
	if err := run(c); !errors.Is(err, realtree.ErrNoTree) {
		t.Fatalf("run past the last sheet: %v", err)
	}
	if sent, _ := os.ReadFile(logPath); strings.Count(string(sent), "\nsend ") != 8+3 {
		t.Fatalf("send log after the second short run:\n%s", sent)
	}
	if strings.Contains(all.String(), "not-to-be-printed") {
		t.Fatal("a credential was printed")
	}

	// Flags that do not fit.
	for name, c := range map[string]config{
		"no home":        {},
		"certified":      {src: "certified", chainHome: home},
		"certified pcap": {src: "certified", chainHome: home, pcap: "x.pcap"},
		"src with pcap":  {src: "2001:db8::9", chainHome: home, pcap: "x.pcap"},
		"src not ipv6":   {src: "192.0.2.1", chainHome: home},
	} {
		c.phases, c.batchBytes, c.batchWait, c.packetSize, c.limit = []int{8}, pubsink.MaxBatchBytes, time.Millisecond, 256, "open"
		if err := run(c); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
}

// mainnetWallet is a wallet that says it is on mainnet and does nothing
// else.
type mainnetWallet struct{ wallet.Interface }

func (mainnetWallet) GetNetwork(context.Context, any, string) (*wallet.GetNetworkResult, error) {
	return &wallet.GetNetworkResult{Network: wallet.NetworkMainnet}, nil
}
