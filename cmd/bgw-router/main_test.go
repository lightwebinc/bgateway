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
	"strings"
	"testing"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/emit"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/policy/packet"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/verify"
)

const topic = "tm_bgw_lab"

// with returns the flag defaults changed by set.
func with(set func(*config)) config {
	c := defaults()
	set(&c)
	return c
}

type pub struct {
	chain *lab.Chain
	id    *ec.PrivateKey
	s     *carrier.FlowSigner
	tree  *transaction.Transaction
}

func newPub(t *testing.T) *pub {
	t.Helper()
	c := lab.NewChain(5, 16)
	c.GrindBits = 1
	id := lab.Key("router e2e publisher")
	s, err := carrier.NewFlowSigner(id)
	if err != nil {
		t.Fatal(err)
	}
	src, unlock, err := c.Fund(lab.Key("router e2e funder"), 100_000)
	if err != nil {
		t.Fatal(err)
	}
	tree, err := carrier.BuildTree(context.Background(), s, carrier.TreeParams{Outputs: 8, Satoshis: 1, Change: src.Outputs[0].LockingScript},
		carrier.Funding{Source: src, Vout: 0, Unlocker: unlock})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Mine(tree); err != nil {
		t.Fatal(err)
	}
	return &pub{chain: c, id: id, s: s, tree: tree}
}

// delivery mints the carrier for packets on output vout and wraps it as the
// plane would deliver it: a submission record inside a delivery record.
func (p *pub) delivery(t *testing.T, vout uint32, seq uint64, atomic bool, pkts ...[]byte) []byte {
	t.Helper()
	r := &record.Record{Topic: topic, Seq: seq, Mode: record.ModeStripEmit, Created: uint64(time.Now().UnixMicro()), Salt: [8]byte{byte(seq)}}
	copy(r.Publisher[:], p.id.PubKey().Compressed())
	for _, k := range pkts {
		r.Packets = append(r.Packets, append([]byte{}, k...))
	}
	rec, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	k, err := carrier.BuildCarrier(context.Background(), p.s, p.tree, vout, rec)
	if err != nil {
		t.Fatal(err)
	}
	var obj []byte
	if atomic {
		obj, err = carrier.AtomicBEEF(k)
	} else {
		obj, err = carrier.BEEFTxidOnly(k)
	}
	if err != nil {
		t.Fatal(err)
	}
	sub, err := carrier.Submission(topic, obj, carrier.MaxObjectOpen)
	if err != nil {
		t.Fatal(err)
	}
	return objfmt.EncodeBEEFDelivery(objfmt.TopicID(topic), sub)
}

func (p *pub) policyFile(t *testing.T) string {
	t.Helper()
	doc := fmt.Sprintf(`{
  "publisher": {"allow": [%q]},
  "topic": [%q],
  "inner_src": [{"prefix": "2001:db8:1::/48"}],
  "inner_dst": {"prefixes": ["2001:db8:2::/48"], "groups": ["ff3e::/16"]},
  "proto_port": {"default": "allow", "rules": [{"proto": 17, "dst_ports": "22", "action": "deny"}]},
  "rewrite": {"nptv6": [{"inside": "2001:db8:1::/48", "outside": "2001:db8:99::/48", "field": "src"}]},
  "mtu": 1500
}`, hex.EncodeToString(p.id.PubKey().Compressed()), topic)
	path := filepath.Join(t.TempDir(), "router.json")
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func (p *pub) headersFile(t *testing.T) string {
	t.Helper()
	h := p.tree.MerklePath.BlockHeight
	hdr, ok := p.chain.Store.Header(h)
	if !ok {
		t.Fatal("no header")
	}
	path := filepath.Join(t.TempDir(), "headers.txt")
	body := fmt.Sprintf("# lab chain\n%d %s\n", h, hdr.MerkleRoot.String())
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func udp6(src, dst string, hop uint8, payload string) []byte {
	return packet.BuildUDP(netip.MustParseAddrPort(src), netip.MustParseAddrPort(dst), hop, []byte(payload))
}

// expect is what the router should emit for pkt under the test policy.
func expect(t *testing.T, pkt []byte) []byte {
	t.Helper()
	out := append([]byte{}, pkt...)
	nptSrc := netip.MustParsePrefix("2001:db8:1::/48")
	m, _ := emit.NewNPTv6(nptSrc, netip.MustParsePrefix("2001:db8:99::/48"))
	in, _ := packet.Parse(out)
	na, ok, err := m.Outbound(in.Src)
	if !ok || err != nil {
		t.Fatal("expected source not translatable")
	}
	b := na.As16()
	copy(out[8:24], b[:])
	out[7]--
	return out
}

func listenUDP(t *testing.T) *net.UDPConn {
	t.Helper()
	c, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func receive(t *testing.T, c *net.UDPConn, n int) [][]byte {
	t.Helper()
	var got [][]byte
	buf := make([]byte, 65536)
	for len(got) < n {
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		k, err := c.Read(buf)
		if err != nil {
			t.Fatalf("received %d of %d: %v", len(got), n, err)
		}
		got = append(got, append([]byte{}, buf[:k]...))
	}
	// Nothing more may arrive.
	_ = c.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	if k, err := c.Read(buf); err == nil {
		t.Fatalf("unexpected extra packet %x", buf[:k])
	}
	return got
}

// scenario is the stream both end-to-end tests feed: an Atomic BEEF first
// batch, a V2 txid-only batch with one packet policy drops, a replay (double
// spend), and a hop-limit-1 packet the rewriter drops, sent two sequence
// numbers late (a gap of 2).
func scenario(t *testing.T, p *pub) (stream []byte, want [][]byte) {
	a1 := udp6("[2001:db8:1::10]:4000", "[2001:db8:2::20]:5000", 64, "first")
	a2 := udp6("[2001:db8:1::11]:4001", "[ff3e::1234]:5001", 8, "group")
	b1 := udp6("[2001:db8:1::12]:4002", "[2001:db8:2::21]:5002", 64, "second")
	denied := udp6("[2001:db8:1::13]:4003", "[2001:db8:2::22]:22", 64, "ssh")
	expired := udp6("[2001:db8:1::14]:4004", "[2001:db8:2::23]:5004", 1, "dying")
	first := p.delivery(t, 0, 1, true, a1, a2)
	second := p.delivery(t, 1, 2, false, b1, denied)
	third := p.delivery(t, 2, 5, false, expired) // skips seq 3 and 4
	for _, r := range [][]byte{first, second, second, third} {
		stream = append(stream, r...)
	}
	return stream, [][]byte{expect(t, a1), expect(t, a2), expect(t, b1)}
}

func checkMetrics(t *testing.T, text string, p *pub) {
	t.Helper()
	label := hex.EncodeToString(p.id.PubKey().Compressed())[:pubLabelLen]
	for _, line := range []string{
		"bgw_router_records_total 4",
		"bgw_router_accepted_total 3",
		`bgw_router_refused_total{reason="double_spend"} 1`,
		"bgw_router_signatures_total 3",
		"bgw_router_trees_verified_total 1",
		`bgw_router_policy_dropped_packets_total{reason="proto_port"} 1`,
		`bgw_router_rewrite_dropped_packets_total{reason="hop_expired"} 1`,
		"bgw_router_emitted_packets_total 3",
		fmt.Sprintf(`bgw_router_seq_gaps_total{publisher="%s",topic="%s"} 2`, label, topic),
	} {
		if !strings.Contains(text, line+"\n") {
			t.Fatalf("metrics lack %q:\n%s", line, text)
		}
	}
	// The gap family is labelled only: no unlabelled total beside the
	// split, so summing the family counts each gap once.
	if strings.Contains(text, "\nbgw_router_seq_gaps_total ") {
		t.Fatal("unlabelled seq gap total sample present")
	}
	if got := familySum(t, text, "bgw_router_seq_gaps_total"); got != 2 {
		t.Fatalf("seq gap family sums to %d, want 2", got)
	}
}

// TestEndToEndTCP builds a tree and carriers with the foundation, feeds the
// router over TCP on 127.0.0.1, receives the emitted inner packets on a UDP
// socket and compares bytes, then reads the counters over HTTP.
func TestEndToEndTCP(t *testing.T) {
	for _, sigPath := range []string{"direct", "interpreter"} {
		t.Run(sigPath, func(t *testing.T) {
			p := newPub(t)
			sink := listenUDP(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			r, err := build(with(func(c *config) {
				c.policy, c.headers, c.emit = p.policyFile(t), p.headersFile(t), "udp:"+sink.LocalAddr().String()
				c.sigPath, c.maxTrees = sigPath, 16
			}), io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			defer r.out.Close()
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- r.Serve(ctx, ln) }()
			mln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			srv := metricsServer(r)
			go func() { _ = srv.Serve(mln) }()
			defer srv.Close()

			stream, want := scenario(t, p)
			conn, err := net.Dial("tcp", ln.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := conn.Write(stream); err != nil {
				t.Fatal(err)
			}
			conn.Close()

			got := receive(t, sink, len(want))
			for i := range want {
				if !bytes.Equal(got[i], want[i]) {
					t.Fatalf("packet %d:\n got %x\nwant %x", i, got[i], want[i])
				}
				if ok, err := packet.L4ChecksumValid(got[i]); !ok || err != nil {
					t.Fatalf("packet %d checksum invalid after NPTv6", i)
				}
			}
			resp, err := http.Get("http://" + mln.Addr().String() + "/metrics")
			if err != nil {
				t.Fatal(err)
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			checkMetrics(t, string(body), p)
			cancel()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestRunFromFile drives the command through its flags with a file of
// records.
func TestRunFromFile(t *testing.T) {
	p := newPub(t)
	sink := listenUDP(t)
	stream, want := scenario(t, p)
	in := filepath.Join(t.TempDir(), "records.bin")
	if err := os.WriteFile(in, stream, 0o600); err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	code := run(context.Background(), []string{
		"-policy", p.policyFile(t), "-headers", p.headersFile(t), "-in", in,
		"-emit", "udp:" + sink.LocalAddr().String(), "-backend", "decred",
	}, nil, &stderr)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, stderr.String())
	}
	got := receive(t, sink, len(want))
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("packet %d differs", i)
		}
	}
	checkMetrics(t, stderr.String(), p)
}

func TestRunRefusesBadInvocations(t *testing.T) {
	p := newPub(t)
	pol, hdr := p.policyFile(t), p.headersFile(t)
	for name, args := range map[string][]string{
		"no policy":     {"-in", "-", "-headers", hdr},
		"no trust":      {"-in", "-", "-policy", pol},
		"both inputs":   {"-in", "-", "-listen", "127.0.0.1:0", "-policy", pol, "-headers", hdr},
		"bad emit":      {"-in", "-", "-policy", pol, "-headers", hdr, "-emit", "carrier-pigeon"},
		"bad path":      {"-in", "-", "-policy", pol, "-headers", hdr, "-sig-path", "psychic"},
		"bad limit":     {"-in", "-", "-policy", pol, "-headers", hdr, "-limit", "huge"},
		"trust and hdr": {"-in", "-", "-policy", pol, "-headers", hdr, "-trust-any-root"},
		"unknown flag":  {"-frobnicate"},
		"meter < 0":     {"-in", "-", "-policy", pol, "-headers", hdr, "-meter-publishers", "-1"},
		"meter > max":   {"-in", "-", "-policy", pol, "-headers", hdr, "-meter-publishers", "1025"},
		"pending < 0":   {"-in", "-", "-policy", pol, "-headers", hdr, "-max-pending", "-1"},
		"pbytes < 0":    {"-in", "-", "-policy", pol, "-headers", hdr, "-max-pending-bytes", "-1"},
		"pquota < 0":    {"-in", "-", "-policy", pol, "-headers", hdr, "-max-pending-per-publisher", "-1"},
		"trees > cap":   {"-in", "-", "-policy", pol, "-headers", hdr, "-max-trees", "1048577"},
		"pending > cap": {"-in", "-", "-policy", pol, "-headers", hdr, "-max-pending", "2000000000"},
		"pbytes > cap":  {"-in", "-", "-policy", pol, "-headers", hdr, "-max-pending-bytes", "9223372036854775807"},
	} {
		if code := run(context.Background(), args, strings.NewReader(""), io.Discard); code == 0 {
			t.Fatalf("%s: exit 0", name)
		}
	}
	// Regression: the cache bounds once had no upper cap, so these ran with
	// the caches unbounded in practice.
	for _, f := range [][2]string{{"-max-trees", "1048577"}, {"-max-pending", "2000000000"}, {"-max-pending-bytes", "9223372036854775807"}} {
		var stderr bytes.Buffer
		args := []string{"-in", "-", "-policy", pol, "-headers", hdr, f[0], f[1]}
		if code := run(context.Background(), args, strings.NewReader(""), &stderr); code == 0 || !strings.Contains(stderr.String(), f[0]+" "+f[1]+" is above") {
			t.Fatalf("%s %s: exit %d, %q", f[0], f[1], code, stderr.String())
		}
	}
	var help bytes.Buffer
	if code := run(context.Background(), []string{"-h"}, nil, &help); code != 0 || !strings.Contains(help.String(), "-trust-any-root") {
		t.Fatalf("-h: %d %s", code, help.String())
	}
	for _, f := range []string{"-meter-publishers", "-max-pending ", "-max-pending-bytes", "-max-pending-per-publisher"} {
		if !strings.Contains(help.String(), f) {
			t.Fatalf("-h lacks %s", f)
		}
	}
}

// TestBoundFlags: the metering and pending-cache flags reach the router, and
// without them the router runs with the package defaults.
func TestBoundFlags(t *testing.T) {
	p := newPub(t)
	base := []string{"-in", "-", "-policy", p.policyFile(t), "-headers", p.headersFile(t)}
	for _, c := range []struct {
		args              []string
		meter, trees, per int
		bytes             int64
	}{
		{nil, DefaultMeterPublishers, verify.DefaultMaxPending, verify.DefaultMaxPendingPerPublisher, verify.DefaultMaxPendingBytes},
		{[]string{"-meter-publishers", "3", "-max-pending", "5", "-max-pending-bytes", "4096", "-max-pending-per-publisher", "2"}, 3, 5, 2, 4096},
		{[]string{"-meter-publishers", "0"}, 0, verify.DefaultMaxPending, verify.DefaultMaxPendingPerPublisher, verify.DefaultMaxPendingBytes},
		{[]string{"-meter-publishers", "1024", "-max-pending", "4", "-max-pending-per-publisher", "9"}, 1024, 4, 4, verify.DefaultMaxPendingBytes},
		{[]string{"-max-pending", "1048576", "-max-pending-bytes", "1073741824"}, DefaultMeterPublishers, 1 << 20, verify.DefaultMaxPendingPerPublisher, 1 << 30},
	} {
		cfg, err := parseArgs(append(append([]string{}, base...), c.args...), io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		r, err := build(cfg, io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		if r.meter.n != c.meter {
			t.Fatalf("%v: meter publishers %d, want %d", c.args, r.meter.n, c.meter)
		}
		var m bytes.Buffer
		r.WriteMetrics(&m)
		if !strings.Contains(m.String(), fmt.Sprintf("bgw_router_meter_publisher_slots %d\n", c.meter)) {
			t.Fatalf("%v: slots gauge", c.args)
		}
		gt, gp, gb := r.v.Pending().Bounds()
		if gt != c.trees || gp != c.per || gb != c.bytes {
			t.Fatalf("%v: pending bounds %d, %d, %d", c.args, gt, gp, gb)
		}
		r.out.Close()
	}
}

// TestStreamFramingGuard: a declared length beyond the bound ends the
// stream before any allocation, and a truncated record is a framing error.
func TestStreamFramingGuard(t *testing.T) {
	p := newPub(t)
	r, err := build(with(func(c *config) { c.policy, c.headers, c.maxTrees = p.policyFile(t), p.headersFile(t), 4 }), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	huge := make([]byte, 36)
	huge[32], huge[33], huge[34], huge[35] = 0xff, 0xff, 0xff, 0xff
	if err := r.ReadStream(context.Background(), bytes.NewReader(huge)); err == nil {
		t.Fatal("4 GiB declaration accepted")
	}
	rec := p.delivery(t, 0, 1, true, udp6("[2001:db8:1::10]:1", "[2001:db8:2::20]:2", 64, "x"))
	if err := r.ReadStream(context.Background(), bytes.NewReader(rec[:len(rec)-1])); err == nil {
		t.Fatal("truncated record accepted")
	}
	if r.framingErrors.Load() != 2 || r.records.Load() != 0 {
		t.Fatal("framing counters")
	}
	if err := r.ReadStream(context.Background(), bytes.NewReader(rec)); err != nil || r.records.Load() != 1 {
		t.Fatalf("good record: %v", err)
	}
}
