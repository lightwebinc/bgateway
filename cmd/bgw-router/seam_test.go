package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/policy"
)

// newPubOutputs is newPub with a funding tree of n outputs.
func newPubOutputs(t *testing.T, n int) *pub {
	t.Helper()
	c := lab.NewChain(7, 16)
	c.GrindBits = 1
	id := lab.Key("router seam publisher")
	s, err := carrier.NewFlowSigner(id)
	if err != nil {
		t.Fatal(err)
	}
	src, unlock, err := c.Fund(lab.Key("router seam funder"), 100_000)
	if err != nil {
		t.Fatal(err)
	}
	tree, err := carrier.BuildTree(context.Background(), s, carrier.TreeParams{Outputs: n, Satoshis: 1, Change: src.Outputs[0].LockingScript},
		carrier.Funding{Source: src, Vout: 0, Unlocker: unlock})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Mine(tree); err != nil {
		t.Fatal(err)
	}
	return &pub{chain: c, id: id, s: s, tree: tree}
}

// fakeFeed stands in for bflow's funded-state feed (a payee or bflow-agent,
// GET /v1/funded): the document shape of bflow's feed v1 golden.
type fakeFeed struct {
	mu       sync.Mutex
	state    string
	up       bool
	bps, pps uint64
	pub      string
}

func (f *fakeFeed) set(state string, up bool) {
	f.mu.Lock()
	f.state, f.up = state, up
	f.mu.Unlock()
}

func (f *fakeFeed) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.up || r.URL.Path != "/v1/funded" {
		http.Error(w, "down", http.StatusServiceUnavailable)
		return
	}
	now := time.Now().UTC().Format("2006-01-02T15:04:05Z")
	fmt.Fprintf(w, `{"credit_window_ms":60000,"generated_at":%q,"payers":{},"publishers":{%q:{"since":%q,"state":%q}},"subjects":{},"throttle":{"bytes_per_second":%d,"packets_per_second":%d},"v":1}`,
		now, f.pub, now, f.state, f.bps, f.pps)
}

// TestBflowSeamLoopback runs the router over TCP with a fake funded-state
// feed on loopback and its usage tap: funded forwards everything, throttled
// forwards the feed's token bucket, dropped forwards nothing, a feed outage
// holds the last state for the credit window and then throttles, and a
// funded feed restores forwarding. The tap's leaves account for every
// forwarded byte.
func TestBflowSeamLoopback(t *testing.T) {
	p := newPubOutputs(t, 32)
	pubHex := hex.EncodeToString(p.id.PubKey().Compressed())
	feed := &fakeFeed{state: "funded", up: true, bps: 100_000, pps: 1, pub: pubHex}
	fsrv := httptest.NewServer(feed) // 127.0.0.1
	defer fsrv.Close()

	doc := fmt.Sprintf(`{
  "publisher": {"allow": [%q]},
  "topic": [%q],
  "inner_src": [{"prefix": "2001:db8:1::/48"}],
  "inner_dst": {"prefixes": ["2001:db8:2::/48"]},
  "funded": {"credit_window_ms": 600}
}`, pubHex, topic)
	polPath := filepath.Join(t.TempDir(), "router.json")
	if err := os.WriteFile(polPath, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}
	// A funded rule needs -funded-feed, and -funded-feed a loopback URL.
	if _, err := build(with(func(c *config) { c.policy, c.headers = polPath, p.headersFile(t) }), io.Discard); err == nil {
		t.Fatal("a funded rule without -funded-feed was accepted")
	}
	for _, bad := range []string{"http://192.0.2.1:1/v1/funded", "https://127.0.0.1:1/v1/funded", "http://localhost:1/v1/funded"} {
		if _, err := build(with(func(c *config) { c.policy, c.headers, c.fundedFeed = polPath, p.headersFile(t), bad }), io.Discard); err == nil {
			t.Errorf("-funded-feed %s accepted", bad)
		}
	}
	if _, err := build(with(func(c *config) { c.policy, c.headers, c.usageListen = polPath, p.headersFile(t), "0.0.0.0:0" }), io.Discard); err == nil {
		t.Error("a non-loopback -usage-listen was accepted")
	}

	r, err := build(with(func(c *config) {
		c.policy, c.headers = polPath, p.headersFile(t)
		c.usageListen, c.usagePeriod = "127.0.0.1:0", time.Second
		c.fundedFeed = fsrv.URL + "/v1/funded"
	}), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.feed.run(ctx, 20*time.Millisecond, io.Discard)
	tsrv := httptest.NewServer(r.usage.handler())
	defer tsrv.Close()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = r.Serve(ctx, ln) }()
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var pk [33]byte
	copy(pk[:], p.id.PubKey().Compressed())
	waitState := func(want policy.FeedState) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for r.p.Funded().State(pk, time.Now()) != want {
			if time.Now().After(deadline) {
				t.Fatalf("the router never saw %v", want)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	vout, seq := uint32(0), uint64(0)
	var forwardedBytes uint64
	send := func(n int) (emitted uint64) {
		t.Helper()
		var pkts [][]byte
		for i := 0; i < n; i++ {
			pkts = append(pkts, udp6("[2001:db8:1::10]:4000", "[2001:db8:2::20]:5000", 64, strings.Repeat("x", 100)))
		}
		seq++
		rec := p.delivery(t, vout, seq, true, pkts...) // Atomic BEEF: every batch carries its tree
		vout++
		before, recs := r.emitted.Load(), r.records.Load()
		if _, err := conn.Write(rec); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(5 * time.Second)
		// Handled: counted, and its bytes released after Handle returned.
		for r.records.Load() == recs || r.inFlight.Load() != 0 {
			if time.Now().After(deadline) {
				t.Fatal("record not handled")
			}
			time.Sleep(time.Millisecond)
		}
		emitted = r.emitted.Load() - before
		forwardedBytes += emitted * uint64(len(pkts[0]))
		return emitted
	}

	waitState(policy.FeedFunded)
	if n := send(3); n != 3 {
		t.Fatalf("funded: %d of 3 emitted", n)
	}
	feed.set("throttled", true)
	waitState(policy.FeedThrottled)
	if n := send(3); n != 1 {
		t.Fatalf("throttled: %d of 3 emitted (the feed's bucket is one packet per second)", n)
	}
	feed.set("dropped", true)
	waitState(policy.FeedDropped)
	if n := send(3); n != 0 {
		t.Fatalf("dropped: %d emitted", n)
	}
	// Outage: the last state holds for the credit window (600 ms), then
	// every publisher is throttled; never dropped for the outage alone.
	feed.set("dropped", false)
	down := time.Now()
	if n := send(2); n != 0 {
		t.Fatalf("outage within the window: %d emitted", n)
	}
	waitState(policy.FeedThrottled)
	if held := time.Since(down); held < 500*time.Millisecond {
		t.Fatalf("throttled after %v, before the credit window", held)
	}
	time.Sleep(time.Second) // refill the one-packet bucket
	if n := send(2); n != 1 {
		t.Fatalf("outage past the window: %d of 2 emitted", n)
	}
	feed.set("funded", true)
	waitState(policy.FeedFunded)
	if n := send(4); n != 4 {
		t.Fatalf("recovered: %d of 4 emitted", n)
	}

	var m bytes.Buffer
	r.WriteMetrics(&m)
	r.feed.writeMetrics(printer(&m))
	for _, want := range []string{
		`bgw_router_policy_dropped_packets_total{reason="unfunded"} 5`,
		`bgw_router_policy_dropped_packets_total{reason="unfunded_throttle"} 3`,
		`bgw_router_funded_feed_stale 0`,
		`bgw_router_funded_publishers{state="funded"} 1`,
		`stage="policy",reason="unfunded"} 5`,
	} {
		if !strings.Contains(m.String(), want) {
			t.Errorf("metrics lack %q", want)
		}
	}
	if !strings.Contains(m.String(), `bgw_router_funded_feed_polls_total{result="error"}`) || strings.Contains(m.String(), `bgw_router_funded_feed_polls_total{result="error"} 0`) {
		t.Error("the outage's failed polls were not counted")
	}

	// The tap: once the period rolls, the leaves account for every
	// forwarded byte, and the cumulative is the running total.
	time.Sleep(time.Until(time.Now().Truncate(time.Second).Add(1100 * time.Millisecond)))
	resp, err := http.Get(tsrv.URL + "/v1/usage")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var sum, lastCum uint64
	for _, line := range strings.Split(strings.TrimSpace(string(body)), "\n") {
		l := leafMap(t, []byte(line))
		if l["publisher"] != pubHex || l["dst_class"] != "2001:db8:2::/48" || l["topic"] != topic {
			t.Fatalf("leaf %v", l)
		}
		sum += num(t, l, "bytes")
		if c := num(t, l, "bytes_cumulative"); c != sum || c < lastCum {
			t.Fatalf("cumulative %d after deltas summing to %d", c, sum)
		} else {
			lastCum = c
		}
	}
	if sum != forwardedBytes {
		t.Fatalf("tap bytes %d, forwarded %d", sum, forwardedBytes)
	}
}
