package main

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/fakenode"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/pubsink"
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
	if !strings.Contains(out, "certified address 2001:db8:0:1:") || !strings.Contains(out, "flow descriptor ") {
		t.Fatalf("mint:\n%s", out)
	}
	out = must(0, "status", "-home", home, "-asset", f.AssetURL())
	if !strings.Contains(out, " proven height ") || !strings.Contains(out, "reserved 0") {
		t.Fatalf("status:\n%s", out)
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
	c := config{addr: ln.Addr().String(), topic: "tm_bgw_lab", logPath: logPath, mode: "strip", limit: "open", phases: []int{8},
		batchBytes: pubsink.MaxBatchBytes, batchWait: time.Second, packetSize: 256, count: 16, labDepth: 20, treeOuts: 256,
		chainHome: home, deliver: true}
	if err := run(c); err != nil {
		t.Fatal(err)
	}
	if n := <-got; n < 2*8*256 {
		t.Fatalf("listener got %d bytes", n)
	}
	sent, _ := os.ReadFile(logPath)
	if !strings.Contains(string(sent), "chain=real") || strings.Count(string(sent), "\nsend ") != 2 {
		t.Fatalf("send log:\n%s", sent)
	}
	// With every output taken the next run cannot start; a run that
	// exhausts the home's last tree stops there (it never mints).
	c.count = 16
	if err := run(c); err == nil || !strings.Contains(err.Error(), "no minted tree") {
		t.Fatalf("run with no tree left: %v", err)
	}
	must(0, "mint", "-home", home, "-asset", f.AssetURL(), "-settle", "arcade:"+f.ArcadeURL(), "-outputs", "3", "-poll", "10ms")
	ln2, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		if conn, err := ln2.Accept(); err == nil {
			_, _ = io.Copy(io.Discard, conn)
		}
	}()
	c.addr, c.count = ln2.Addr().String(), 48
	if err := run(c); err == nil || !strings.Contains(err.Error(), "no minted tree") {
		t.Fatalf("run past the last tree: %v", err)
	}
	if sent, _ := os.ReadFile(logPath); strings.Count(string(sent), "\nsend ") != 2+3 {
		t.Fatalf("send log after the short run:\n%s", sent)
	}
	out = must(0, "status", "-home", home)
	if !strings.Contains(out, "reserved 8") { // M = 8: the first reservation takes them all
		t.Fatalf("status after publishing:\n%s", out)
	}
	if strings.Contains(all.String(), "not-to-be-printed") {
		t.Fatal("a credential was printed")
	}

	// Flags that do not fit the mode.
	for name, c := range map[string]config{
		"certified, lab trees": {src: "certified"},
		"certified pcap":       {src: "certified", chainHome: home, pcap: "x.pcap"},
		"src with pcap":        {src: "2001:db8::9", pcap: "x.pcap"},
		"src not ipv6":         {src: "192.0.2.1"},
	} {
		c.phases, c.labDepth, c.batchBytes, c.batchWait, c.packetSize, c.mode, c.limit = []int{8}, 20, pubsink.MaxBatchBytes, time.Millisecond, 256, "strip", "open"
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
