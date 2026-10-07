package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/publish"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/fakenode"
	"github.com/lightwebinc/bgateway/internal/pubsink"
	"github.com/lightwebinc/bgateway/internal/realtree"
)

// TestRealChainTrees is the real-chain path offline, on a fake node that mines real
// headers over real Merkle trees: a home funded by a mined coinbase mints
// two funding trees (fee from its pool, settled through arcade, proven),
// the router trusts exactly the exported headers and certifies under the
// lab rule the headers carry, and a publisher spending those trees from the
// home has every batch verified against the real tree, BUMP and header,
// its certified inner sources forwarded (across both trees, each with its
// own address), and a spoofed inner source refused.
func TestRealChainTrees(t *testing.T) {
	ctx := context.Background()
	f := fakenode.New(t, 2000, 4)
	dir := t.TempDir()
	h, err := realtree.Init(filepath.Join(dir, "home"))
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	n := realtree.Node{
		RPC:     &nodeapi.RPC{URL: f.RPCURL(), ID: "bgateway"},
		Asset:   &nodeapi.Asset{Base: f.AssetURL()},
		Settler: &publish.Arcade{Base: f.ArcadeURL(), Poll: 10 * time.Millisecond, Verdict: 200 * time.Millisecond},
	}
	if _, err := h.Fund(ctx, n, 1, 0); err != nil {
		t.Fatal(err)
	}
	f.Mine(100)
	f.AutoMine = true
	prefix := netip.MustParsePrefix("2001:db8:0:1::/64")
	var recs []*realtree.TreeRecord
	for _, m := range []int{6, 40} {
		r, err := h.Mint(ctx, n, realtree.MintParams{Outputs: m, Satoshis: 1, Topic: "tm_bgw_lab", Prefix: prefix, Modifiers: 4, LabBits: 1,
			Timeout: 2 * time.Second, Poll: 10 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		recs = append(recs, r)
	}
	var hdrs bytes.Buffer
	sum, err := realtree.ExportHeaders(ctx, n, recs[0].Height-1, f.Tip(), &hdrs)
	if err != nil {
		t.Fatal(err)
	}
	headers := writeFile(t, filepath.Join(dir, "headers.txt"), hdrs.Bytes())
	pubKey := hex.EncodeToString(h.Wallet().IdentityKey().Compressed())
	policy := writeFile(t, filepath.Join(dir, "router.json"), []byte(fmt.Sprintf(`{
  "publisher": {"allow": [%q]},
  "topic": ["tm_bgw_lab"],
  "inner_src": [{"prefix": %q, "certified": true}],
  "inner_dst": {"prefixes": ["2001:db8::/48"]},
  "mtu": 1500
}`, pubKey, prefix)))

	sink := certListen(t)
	var stderr bytes.Buffer
	r, ad, err := assemble(with(func(c *config) {
		c.policy, c.headers, c.flows, c.bcaLabBits = policy, headers, filepath.Join(h.Dir(), realtree.FlowsDir), sum.MinZeroBits
		c.emit = "udp:" + sink.LocalAddr().String()
	}), &stderr)
	if err != nil {
		t.Fatal(err)
	}
	defer r.out.Close()
	if ad.Len() != 2 || bytes.Contains(stderr.Bytes(), []byte("will be refused")) {
		t.Fatalf("adapter %d addresses:\n%s", ad.Len(), stderr.String())
	}
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- r.Serve(sctx, ln) }()
	mln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := metricsServer(r, func(w io.Writer) { writeBCAMetrics(w, ad) })
	go func() { _ = srv.Serve(mln) }()
	defer srv.Close()

	// Eight certified batches of two packets: all six outputs of the first
	// tree, then two of the second.
	var stream []byte
	pub, err := pubsink.NewPublisher(ctx, pubsink.PublisherConfig{Signer: h.Wallet(), Source: h.Source(), CertifiedSource: true, Topic: "tm_bgw_lab", Host: "h"})
	if err != nil {
		t.Fatal(err)
	}
	pkts, _ := pubsink.NewSyntheticSource(128)
	build := func(p *pubsink.Publisher, k int) {
		for i := 0; i < k; i++ {
			s, err := p.Build(ctx, &pubsink.Batch{Packets: [][]byte{pkts.Next(), pkts.Next()}, MaxPackets: 2})
			if err != nil {
				t.Fatal(err)
			}
			stream = append(stream, objfmt.EncodeBEEFDelivery(objfmt.TopicID("tm_bgw_lab"), s.Submission)...)
		}
	}
	build(pub, 8)
	// A second run from the same home (it starts past the first run's
	// reservation), its packets from another address in the certified /64:
	// every batch verifies, every packet is refused.
	spoof := netip.MustParseAddr(recs[1].Address).As16()
	spoof[15] ^= 0x5a
	pkts.Src = netip.AddrFrom16(spoof)
	pub2, err := pubsink.NewPublisher(ctx, pubsink.PublisherConfig{Signer: h.Wallet(), Source: h.Source(), Topic: "tm_bgw_lab", Host: "h"})
	if err != nil {
		t.Fatal(err)
	}
	build(pub2, 2)
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(stream); err != nil {
		t.Fatal(err)
	}
	conn.Close()

	got := certReceive(t, sink, 16)
	for i, pk := range got {
		want := recs[0].Address
		if i >= 12 {
			want = recs[1].Address
		}
		if a := netip.AddrFrom16([16]byte(pk[8:24])); a.String() != want {
			t.Fatalf("packet %d from %v, want %s", i, a, want)
		}
	}
	resp, err := http.Get("http://" + mln.Addr().String() + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	requireMetrics(t, string(body),
		"bgw_router_records_total 10",
		"bgw_router_accepted_total 10",
		"bgw_router_trees_verified_total 2",
		"bgw_router_signatures_total 10",
		"bgw_router_policy_allowed_packets_total 16",
		`bgw_router_policy_dropped_packets_total{reason="not_certified"} 4`,
		"bgw_router_emitted_packets_total 16",
		"bgw_router_bca_full_verifies_total 2",
		`bgw_router_bca_refused_total{reason="unregistered"} 4`,
		`bgw_router_bca_refused_total{reason="work"} 0`,
		`bgw_router_bca_refused_total{reason="chain"} 0`,
	)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if st := h.Trees(); st[0].Reserved != 6 || st[1].Reserved != 2*realtree.DefaultReserve {
		t.Fatalf("reserved %d and %d", st[0].Reserved, st[1].Reserved)
	}
	if _, err := os.Stat(filepath.Join(h.Dir(), "rpc-auth")); !os.IsNotExist(err) {
		t.Fatal("the home grew a credentials file")
	}
}
