package main

import (
	"bytes"
	"context"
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

	"github.com/lightwebinc/bgateway/internal/emit"
	"github.com/lightwebinc/bgateway/internal/park"
	"github.com/lightwebinc/bgateway/internal/policy/packet"
)

const topic = "tm_bgw_lab"

// with returns the flag defaults changed by set.
func with(set func(*config)) config {
	c := defaults()
	set(&c)
	return c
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
	t.Cleanup(func() { _ = c.Close() })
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

// scenario is the stream both end-to-end tests feed: a first batch that
// carries its sheet, a txid-only batch with one packet policy drops, its
// replay, and a hop-limit-1 packet the rewriter drops, sent two sequence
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
	label := p.label()
	for _, line := range []string{
		"bgw_router_records_total 4",
		"bgw_router_accepted_total 3",
		`bgw_router_refused_total{reason="duplicate"} 1`,
		"bgw_router_sheets_total 1",
		`bgw_router_policy_dropped_packets_total{reason="proto_port"} 1`,
		`bgw_router_rewrite_dropped_packets_total{reason="hop_expired"} 1`,
		"bgw_router_emitted_packets_total 3",
		fmt.Sprintf(`bgw_router_seq_gaps_total{publisher="%s",topic="%s"} 2`, label, topic),
	} {
		if !strings.Contains(text, line+"\n") {
			t.Fatalf("metrics lack %q:\n%s", line, text)
		}
	}
	// The gap family is labeled only: no unlabelled total beside the
	// split, so summing the family counts each gap once.
	if strings.Contains(text, "\nbgw_router_seq_gaps_total ") {
		t.Fatal("unlabelled seq gap total sample present")
	}
	if got := familySum(t, text, "bgw_router_seq_gaps_total"); got != 2 {
		t.Fatalf("seq gap family sums to %d, want 2", got)
	}
}

// TestEndToEndTCP feeds the router over TCP on 127.0.0.1, receives the
// emitted inner packets on a UDP socket and compares bytes, then reads the
// counters over HTTP.
func TestEndToEndTCP(t *testing.T) {
	p := newPub(t)
	sink := listenUDP(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := with(func(c *config) {
		c.policy, c.headers, c.emit = p.policyFile(t), p.headersFile(t), "udp:"+sink.LocalAddr().String()
		c.listen, c.stampsLog = "127.0.0.1:0", filepath.Join(t.TempDir(), "stamps.log")
	})
	r, err := build(c, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer r.out.Close()
	defer closeIntake(r, c)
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
	srv := metricsServer(r, r.in.writeMetrics)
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
	_ = conn.Close()

	got := receive(t, sink, len(want))
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("packet %d:\n got %x\nwant %x", i, got[i], want[i])
		}
		if ok, err := packet.L4ChecksumValid(got[i]); !ok || err != nil {
			t.Fatalf("packet %d checksum invalid after NPTv6", i)
		}
	}
	waitFor(t, "every record handled", func() bool { return r.records.Load() == 4 && r.inFlight.Load() == 0 })
	resp, err := http.Get("http://" + mln.Addr().String() + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	checkMetrics(t, string(body), p)
	checkExposition(t, string(body))
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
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
		"bad limit":     {"-in", "-", "-policy", pol, "-headers", hdr, "-limit", "huge"},
		"trust and hdr": {"-in", "-", "-policy", pol, "-headers", hdr, "-trust-any-root"},
		"unknown flag":  {"-frobnicate"},
		"meter < 0":     {"-in", "-", "-policy", pol, "-headers", hdr, "-meter-publishers", "-1"},
		"meter > max":   {"-in", "-", "-policy", pol, "-headers", hdr, "-meter-publishers", "1025"},
		"listen no log": {"-listen", "127.0.0.1:0", "-policy", pol, "-headers", hdr},
		"retired -v2":   {"-in", "-", "-policy", pol, "-headers", hdr, "-v2"},
		"retired flows": {"-in", "-", "-policy", pol, "-headers", hdr, "-flows", hdr},
		"retired path":  {"-in", "-", "-policy", pol, "-headers", hdr, "-sig-path", "direct"},
		"retired trees": {"-in", "-", "-policy", pol, "-headers", hdr, "-max-trees", "4"},
	} {
		// A deadline, so a case that wrongly starts a listener ends and
		// fails here instead of holding the test.
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		code := run(ctx, args, strings.NewReader(""), io.Discard)
		cancel()
		if code == 0 {
			t.Fatalf("%s: exit 0", name)
		}
	}
	var help bytes.Buffer
	if code := run(context.Background(), []string{"-h"}, nil, &help); code != 0 || !strings.Contains(help.String(), "-trust-any-root") {
		t.Fatalf("-h: %d %s", code, help.String())
	}
	for _, f := range []string{"-meter-publishers", "-stamps-log", "-cert", "-park-max-age"} {
		if !strings.Contains(help.String(), f) {
			t.Fatalf("-h lacks %s", f)
		}
	}
	for _, f := range []string{"-v2", "-flows", "-sig-path", "-max-trees", "-max-pending", "-tree-fetch-queue"} {
		if strings.Contains(help.String(), "  "+f+" ") || strings.Contains(help.String(), "  "+f+"\n") {
			t.Fatalf("-h still lists %s", f)
		}
	}
}

// TestBoundFlags: the metering, park and fetch flags reach the router, and
// without them the router runs with the package defaults.
func TestBoundFlags(t *testing.T) {
	p := newPub(t)
	base := []string{"-in", "-", "-policy", p.policyFile(t), "-headers", p.headersFile(t)}
	defaultPark := park.Options{MaxAge: park.DefaultMaxAge, MaxEntries: park.DefaultMaxEntries, MaxBytes: park.DefaultMaxBytes,
		MaxPerPublisher: park.DefaultMaxPerPublisher, MaxPerTree: park.DefaultMaxPerTree,
		MaxUnknownEntries: park.DefaultMaxEntries / park.DefaultUnknownShareDiv, MaxUnknownBytes: park.DefaultMaxBytes / park.DefaultUnknownShareDiv}
	for _, c := range []struct {
		args            []string
		meter, attempts int
		park            park.Options
	}{
		{nil, DefaultMeterPublishers, DefaultFetchAttempts, defaultPark},
		{[]string{"-meter-publishers", "3", "-tree-fetch-attempts", "5"}, 3, 5, defaultPark},
		{[]string{"-meter-publishers", "0", "-tree-fetch-attempts", "0"}, 0, DefaultFetchAttempts, defaultPark},
		{[]string{"-meter-publishers", "1024", "-park-max-age", "500ms", "-park-max", "10", "-park-max-bytes", "4096", "-park-max-per-publisher", "20", "-park-max-per-tree", "3"},
			1024, DefaultFetchAttempts, park.Options{MaxAge: 500 * time.Millisecond, MaxEntries: 10, MaxBytes: 4096, MaxPerPublisher: 10, MaxPerTree: 3,
				MaxUnknownEntries: 10 / park.DefaultUnknownShareDiv, MaxUnknownBytes: 4096 / park.DefaultUnknownShareDiv}},
		{[]string{"-park-max-age", "0", "-park-max", "0"}, DefaultMeterPublishers, DefaultFetchAttempts, defaultPark},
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
		if got := r.in.park.Options(); got != c.park {
			t.Fatalf("%v: park options %+v, want %+v", c.args, got, c.park)
		}
		if r.in.attempts != c.attempts {
			t.Fatalf("%v: %d fetch attempts, want %d", c.args, r.in.attempts, c.attempts)
		}
		closeIntake(r, cfg)
		_ = r.out.Close()
	}
	for name, args := range map[string][]string{
		"age < 0":        {"-park-max-age", "-1s"},
		"age > cap":      {"-park-max-age", "2m"},
		"park < 0":       {"-park-max", "-1"},
		"park > cap":     {"-park-max", "1048577"},
		"bytes > cap":    {"-park-max-bytes", "1073741825"},
		"per pub < 0":    {"-park-max-per-publisher", "-1"},
		"per tree < 0":   {"-park-max-per-tree", "-1"},
		"fetch timeout":  {"-tree-fetch-timeout", "-1s"},
		"fetch url":      {"-tree-fetch-url", "ftp://example.invalid/"},
		"fetch url path": {"-tree-fetch-url", "http://"},
		"attempts < 0":   {"-tree-fetch-attempts", "-1"},
		"attempts > cap": {"-tree-fetch-attempts", "17"},
	} {
		if code := run(context.Background(), append(append([]string{}, base...), args...), strings.NewReader(""), io.Discard); code == 0 {
			t.Fatalf("%s: exit 0", name)
		}
	}
}

// TestStreamFramingGuard: a declared length beyond the bound ends the
// stream before any allocation, and a truncated record is a framing error.
func TestStreamFramingGuard(t *testing.T) {
	p := newPub(t)
	r, err := build(with(func(c *config) { c.policy, c.headers = p.policyFile(t), p.headersFile(t) }), io.Discard)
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
