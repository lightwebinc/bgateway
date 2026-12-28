package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/block"
	"github.com/lightwebinc/bcommon/bca"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/publish"

	"github.com/lightwebinc/bgateway/internal/certspend/spendtest"
	"github.com/lightwebinc/bgateway/internal/fakenode"
	"github.com/lightwebinc/bgateway/internal/realtree"
)

// TestProvableNetwork runs a link on a provable topic as the commands do.
// One home owns the topic and proves it; both ends check the proof at
// start. The receiver asks for certified sources: packets from the sender's
// certified address arrive, packets from another address inside the
// network's prefix are counted as forged, and a made packet from outside
// the prefix is counted as outside it.
func TestProvableNetwork(t *testing.T) {
	ctx0 := context.Background()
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

	// A owns the network: a topic sheet, a proof of topic 3, and a station
	// registration in a /64 of the prefix the topic gives.
	h, err := realtree.Open(dirA)
	if err != nil {
		t.Fatal(err)
	}
	quick := func(p *realtree.MintParams) { p.Timeout, p.Poll = 2*time.Second, 10*time.Millisecond }
	mp := realtree.MintParams{Outputs: 2, Satoshis: 1, Topic: "tm_bgw_link", LabBits: 1, SheetKey: &[16]byte{0x7a}, Interest: true}
	quick(&mp)
	sheet, err := h.Mint(ctx0, n, mp)
	if err != nil {
		t.Fatal(err)
	}
	name, proof, err := h.TopicProof(ctx0, 3)
	if err != nil {
		t.Fatal(err)
	}
	proofFile := filepath.Join(work, "topic.proof")
	if err := os.WriteFile(proofFile, proof, 0o600); err != nil {
		t.Fatal(err)
	}
	pfx, err := bca.PrefixV1.Network(sha256.Sum256([]byte(name)))
	if err != nil {
		t.Fatal(err)
	}
	a16 := pfx.Addr().As16()
	a16[7] = 1
	subnet := netip.PrefixFrom(netip.AddrFrom16(a16), 64)
	reg, err := h.Register(ctx0, n, realtree.RegisterParams{Prefix: subnet, Modifiers: 2, LabBits: 1,
		Timeout: 2 * time.Second, Poll: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	cert, addr, err := h.Certificate(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	cb, err := cert.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	certFile := filepath.Join(work, "cert-0.bin")
	if err := os.WriteFile(certFile, cb, 0o600); err != nil {
		t.Fatal(err)
	}
	h.Close()

	// Whole headers for the topic sheet and the registration; roots do for
	// the batch sheets.
	headers := filepath.Join(work, "headers.txt")
	lines := fmt.Sprintf("%s\n%s\n%d %s\n%d %s\n", hdrA, hdrB, sheet.Height, sheet.Header, reg.Height, reg.Header)
	if err := os.WriteFile(headers, []byte(lines), 0o600); err != nil {
		t.Fatal(err)
	}

	// The same headers with one whole header of the main chain's work.
	mainHeaders := filepath.Join(work, "main.txt")
	mh := &block.Header{Version: 1, Timestamp: 1_700_000_000, Bits: 0x1d00ffff}
	if err := os.WriteFile(mainHeaders, fmt.Appendf([]byte(lines), "%d %x\n", max(sheet.Height, reg.Height)+1, mh.Bytes()), 0o600); err != nil {
		t.Fatal(err)
	}
	inside := subnet.Addr().Next().String()
	node, spent := spendtest.New(t), spendtest.New(t)
	spent.SpendAll()
	for _, tc := range []struct {
		name, source           string
		delivered, forged, out uint64
		chain                  *spendtest.Node
		taken, refused         uint64
	}{
		{"certified", addr.String(), 16, 0, 0, node, 1, 0},
		{"inside, not certified", inside, 0, 16, 0, node, 1, 0},
		{"outside the prefix", "", 0, 0, 16, node, 1, 0},
		// The registration was spent before the certificate came: refused
		// at acceptance, and its address counts for nothing.
		{"spent before", addr.String(), 0, 16, 0, spent, 0, 1},
	} {
		ctx, cancel := context.WithCancel(ctx0)
		var outB, errB, outA, errA syncBuf
		doneB := make(chan int, 1)
		go func() {
			doneB <- run(ctx, []string{"-home", dirB, "-peer", idA, "-headers", headers, "-seen", filepath.Join(work, "seen-b"),
				"-topic", name, "-topic-proof", proofFile, "-certified", "-chain", tc.chain.Spec(), "-allow-one-chain", "-lab-bits", "1", "-listen", "127.0.0.1:0", "-retry", "1s"}, &outB, &errB)
		}()
		listen := listening(t, &errB, doneB)
		args := []string{"-home", dirA, "-peer", idB, "-headers", headers, "-seen", filepath.Join(work, "seen-a"),
			"-topic", name, "-topic-proof", proofFile, "-cert", certFile,
			"-dial", listen, "-count", "16", "-rate", "0", "-batch-packets", "8", "-linger", "1s", "-retry", "1s"}
		if tc.source != "" {
			args = append(args, "-source", tc.source)
		}
		if code := run(ctx, args, &outA, &errA); code != 0 {
			t.Fatalf("%s: the sender exited %d: %s", tc.name, code, errA.String())
		}
		cancel()
		if code := <-doneB; code != 0 {
			t.Fatalf("%s: the receiver exited %d: %s", tc.name, code, errB.String())
		}
		var b summary
		if err := json.Unmarshal([]byte(outB.String()), &b); err != nil {
			t.Fatalf("%s: receiver summary %q: %v", tc.name, outB.String(), err)
		}
		if b.Certs != tc.taken || b.CertRefused != tc.refused || b.Packets != tc.delivered || b.ForgedSource != tc.forged || b.OutsidePrefix != tc.out {
			t.Fatalf("%s: %+v\nreceiver: %s", tc.name, b, errB.String())
		}
		if !strings.Contains(errB.String(), "is proven to "+idA) || !strings.Contains(errB.String(), pfx.String()) {
			t.Fatalf("%s: the receiver did not say whose topic it is: %s", tc.name, errB.String())
		}
	}

	// Refused at start, each for its own reason.
	other := strings.TrimSuffix(name, "3") + "4"
	for what, tc := range map[string]struct {
		args []string
		say  string
	}{
		"another topic's proof":     {[]string{"-peer", idA, "-topic", other, "-topic-proof", proofFile}, "does not prove"},
		"no proof":                  {[]string{"-peer", idA, "-topic", name}, "go together"},
		"a proof and a lab name":    {[]string{"-peer", idA, "-topic-proof", proofFile}, "go together"},
		"an owner at neither end":   {[]string{"-peer", idB, "-topic", name, "-topic-proof", proofFile}, "neither this gateway nor -peer"},
		"another key's certificate": {[]string{"-peer", idA, "-topic", name, "-topic-proof", proofFile, "-cert", certFile}, "another key"},
		"certified, no spend view":  {[]string{"-peer", idA, "-topic", name, "-topic-proof", proofFile, "-certified"}, "-certified needs -chain"},
		"one node, not allowed":     {[]string{"-peer", idA, "-topic", name, "-topic-proof", proofFile, "-certified", "-chain", node.Spec()}, "-certified needs -chain"},
		"a chain, not certified":    {[]string{"-peer", idA, "-topic", name, "-topic-proof", proofFile, "-chain", node.Spec()}, "go with -certified"},
		"lab bits off a lab chain":  {[]string{"-peer", idA, "-topic", name, "-topic-proof", proofFile, "-lab-bits", "1", "-headers", mainHeaders}, "lab chain only"},
	} {
		ctx, cancel := context.WithTimeout(ctx0, 20*time.Second)
		var out, errw syncBuf
		all := append([]string{"-home", dirB, "-headers", headers, "-seen", filepath.Join(work, "seen-x"),
			"-listen", "127.0.0.1:0", "-retry", "1s"}, tc.args...)
		code := run(ctx, all, &out, &errw)
		cancel()
		if code != 1 || !strings.Contains(errw.String(), tc.say) {
			t.Errorf("%s: exit %d: %s", what, code, errw.String())
		}
	}
}
