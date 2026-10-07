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
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/pubsink"
	"github.com/lightwebinc/bgateway/internal/verify"
)

// parkLab is three publishers' trees of 8 outputs on one lab chain, with
// the policy and headers files a router needs for them.
type parkLab struct {
	c               *lab.Chain
	pubs            []*mpub
	policy, headers string
	batches         map[string][][]byte // publisher label -> delivery records by output
	pkt             []byte
	dir             string
	trees           *pubsink.TreeStore
}

func newParkLab(t *testing.T) *parkLab {
	t.Helper()
	c := lab.NewChain(83, 12)
	c.GrindBits = 1
	l := &parkLab{c: c, batches: map[string][][]byte{}, dir: t.TempDir(), trees: pubsink.NewTreeStore(0)}
	l.pkt = udp6("[2001:db8:1::10]:4000", "[2001:db8:2::20]:5000", 64, "parked")
	var keys []string
	var hdrs strings.Builder
	for _, name := range []string{"a", "b", "c"} {
		p := newMPub(t, c, "park e2e publisher "+name, 8)
		l.pubs = append(l.pubs, p)
		keys = append(keys, fmt.Sprintf("%q", hex.EncodeToString(p.id.PubKey().Compressed())))
		for vout := uint32(0); vout < 8; vout++ {
			l.batches[name] = append(l.batches[name], p.delivery(t, vout, uint64(vout)+1, vout == 0, l.pkt))
		}
		h := p.tree.MerklePath.BlockHeight
		hdr, ok := c.Store.Header(h)
		if !ok {
			t.Fatal("no header")
		}
		fmt.Fprintf(&hdrs, "%d %s\n", h, hdr.MerkleRoot.String())
		if err := l.trees.Add(p.tree); err != nil {
			t.Fatal(err)
		}
	}
	doc := fmt.Sprintf(`{
  "publisher": {"allow": [%s]},
  "topic": [%q],
  "inner_src": [{"prefix": "2001:db8:1::/48"}],
  "inner_dst": {"prefixes": ["2001:db8:2::/48"]},
  "mtu": 1500
}`, strings.Join(keys, ", "), topic)
	l.policy = writeFile(t, filepath.Join(l.dir, "router.json"), []byte(doc))
	l.headers = writeFile(t, filepath.Join(l.dir, "headers.txt"), []byte(hdrs.String()))
	return l
}

// reordered is the stream the measured plane reordering describes: tree a's Atomic batch
// repaired late (three txid-only batches ahead of it), tree b's after all
// seven, tree c in order. Without parking 10 batches are tree misses.
func (l *parkLab) reordered() []byte {
	a, b, c := l.batches["a"], l.batches["b"], l.batches["c"]
	var out []byte
	for _, rec := range [][]byte{a[1], c[0], a[2], b[1], a[3], c[1], b[2], a[0], b[3], a[4], c[2], b[4], b[5], a[5], c[3], b[6], a[6], c[4], b[7], c[5], b[0], a[7], c[6], c[7]} {
		out = append(out, rec...)
	}
	return out
}

func metric(t *testing.T, text, line string) bool {
	t.Helper()
	return strings.Contains(text, "\n"+line+"\n") || strings.HasPrefix(text, line+"\n")
}

// waitMetrics polls the router's counters until every line is present.
func waitMetrics(t *testing.T, r *Router, lines ...string) string {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		var b bytes.Buffer
		r.WriteMetrics(&b)
		text := b.String()
		ok := true
		for _, l := range lines {
			if !metric(t, text, l) {
				ok = false
				break
			}
		}
		if ok {
			return text
		}
		if time.Now().After(deadline) {
			t.Fatalf("metrics never showed %q:\n%s", lines, text)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestParkReorderedStreamTCP is the tree_miss scenario end to end over
// loopback TCP: txid-only batches precede their tree's Atomic batch. With
// parking every batch verifies and no tree miss is refused; without it the
// router refuses the ten batches as tree misses.
func TestParkReorderedStreamTCP(t *testing.T) {
	l := newParkLab(t)
	for _, c := range []struct {
		name                     string
		park                     bool
		accepted, missed, parked int
	}{
		{"parking", true, 24, 0, 10},
		{"no parking", false, 14, 10, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			r, err := build(with(func(cf *config) { cf.policy, cf.headers = l.policy, l.headers }), io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			defer r.out.Close()
			r.SetParking(c.park)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- r.Serve(ctx, ln) }()
			conn, err := net.Dial("tcp", ln.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := conn.Write(l.reordered()); err != nil {
				t.Fatal(err)
			}
			conn.Close()
			text := waitMetrics(t, r,
				"bgw_router_records_total 24",
				fmt.Sprintf("bgw_router_accepted_total %d", c.accepted),
				fmt.Sprintf(`bgw_router_refused_total{reason="tree_miss"} %d`, c.missed),
				fmt.Sprintf("bgw_router_parked_total %d", c.parked),
				fmt.Sprintf(`bgw_router_park_released_total{outcome="verified"} %d`, c.parked),
				fmt.Sprintf("bgw_router_emitted_packets_total %d", c.accepted),
			)
			for _, line := range []string{
				"bgw_router_park_expired_total 0",
				"bgw_router_park_full_total 0",
				"bgw_router_parked 0",
				`bgw_router_refused_total{reason="park_full"} 0`,
				"bgw_router_trees_verified_total 3",
			} {
				if !metric(t, text, line) {
					t.Fatalf("metrics lack %q:\n%s", line, text)
				}
			}
			checkExposition(t, text)
			cancel()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestParkLostAtomicRun: tree b's Atomic batch is lost. With
// -tree-fetch-url on a publisher's tree server (bgw-pub -tree-listen) the
// tree is fetched, checked and its seven batches released; without it they
// expire as tree_miss after -park-max-age, exactly the refusal the plane
// run counted. The fetch case gates the tree server until all seven have
// parked, so the counts do not race the fetch.
func TestParkLostAtomicRun(t *testing.T) {
	l := newParkLab(t)
	gate := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		select {
		case <-gate:
		case <-req.Context().Done():
			return
		}
		l.trees.ServeHTTP(w, req)
	}))
	defer srv.Close()
	var stream []byte
	for _, name := range []string{"a", "b", "c"} {
		for vout, rec := range l.batches[name] {
			if name == "b" && vout == 0 {
				continue // lost
			}
			stream = append(stream, rec...)
		}
	}
	in := writeFile(t, filepath.Join(l.dir, "records.bin"), stream)
	t.Run("fetch", func(t *testing.T) {
		r, err := build(with(func(cf *config) {
			cf.policy, cf.headers, cf.treeFetchURL = l.policy, l.headers, srv.URL
		}), io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		defer r.out.Close()
		ctx := context.Background()
		if err := r.ReadStream(ctx, bytes.NewReader(stream)); err != nil {
			t.Fatal(err)
		}
		if st := r.v.ParkStats(); st.Len != 7 || st.Unknown != 0 {
			t.Fatalf("parked %+v", st)
		}
		close(gate)
		dctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if err := r.v.Drain(dctx); err != nil {
			t.Fatal(err)
		}
		if err := r.v.Close(dctx); err != nil {
			t.Fatal(err)
		}
		var b bytes.Buffer
		r.WriteMetrics(&b)
		writeTreeFetchMetrics(&b, r.httpSrc)
		for _, line := range []string{
			"bgw_router_records_total 23",
			"bgw_router_accepted_total 23",
			`bgw_router_refused_total{reason="tree_miss"} 0`,
			"bgw_router_parked_total 7",
			`bgw_router_park_released_total{outcome="verified"} 7`,
			"bgw_router_parked 0",
			"bgw_router_parked_unknown 0",
			"bgw_router_tree_fetches_total 1",
			"bgw_router_trees_fetched_total 1",
			"bgw_router_tree_fetch_dropped_full_total 0",
			"bgw_router_tree_fetch_enqueued_total 0",
			"bgw_router_tree_fetch_queue 0",
			`bgw_router_tree_fetch_http_total{result="found"} 1`,
			`bgw_router_tree_fetch_http_total{result="rate_limited"} 0`,
			"bgw_router_trees_verified_total 3",
		} {
			if !metric(t, b.String(), line) {
				t.Fatalf("metrics lack %q:\n%s", line, b.String())
			}
		}
	})
	t.Run("expiry", func(t *testing.T) {
		var stderr bytes.Buffer
		args := []string{"-policy", l.policy, "-headers", l.headers, "-in", in, "-park-max-age", "100ms"}
		if code := run(context.Background(), args, nil, &stderr); code != 0 {
			t.Fatalf("exit %d: %s", code, stderr.String())
		}
		for _, line := range []string{
			"bgw_router_accepted_total 16",
			`bgw_router_refused_total{reason="tree_miss"} 7`,
			"bgw_router_parked_total 7",
			"bgw_router_park_expired_total 7",
			"bgw_router_tree_fetches_total 0",
			"bgw_router_parked 0",
			"bgw_router_records_total 23",
		} {
			if !metric(t, stderr.String(), line) {
				t.Fatalf("metrics lack %q:\n%s", line, stderr.String())
			}
		}
	})
	t.Run("fetch run", func(t *testing.T) {
		// The command end to end with the fetch: the counts that do not
		// depend on when the fetch answers.
		var stderr bytes.Buffer
		args := []string{"-policy", l.policy, "-headers", l.headers, "-in", in, "-tree-fetch-url", srv.URL}
		if code := run(context.Background(), args, nil, &stderr); code != 0 {
			t.Fatalf("exit %d: %s", code, stderr.String())
		}
		for _, line := range []string{
			"bgw_router_accepted_total 23",
			`bgw_router_refused_total{reason="tree_miss"} 0`,
			"bgw_router_parked 0",
			"bgw_router_records_total 23",
		} {
			if !metric(t, stderr.String(), line) {
				t.Fatalf("metrics lack %q:\n%s", line, stderr.String())
			}
		}
	})
}

// TestParkKnownClaims: the router's allow list makes a claim known to the
// park and the tree source; any other claim is unknown.
func TestParkKnownClaims(t *testing.T) {
	l := newParkLab(t)
	r, err := build(with(func(cf *config) { cf.policy, cf.headers = l.policy, l.headers }), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer r.out.Close()
	for _, p := range l.pubs {
		if !r.v.KnownClaim([33]byte(p.id.PubKey().Compressed())) {
			t.Fatal("an allow-listed publisher is unknown")
		}
	}
	if r.v.KnownClaim([33]byte{2, 1, 2, 3}) {
		t.Fatal("a stranger is known")
	}
}

// TestParkFlags: the park and fetch flags reach the verifier, a zero takes
// the default, and a negative or uncapped value is refused.
func TestParkFlags(t *testing.T) {
	defaultPark := verify.ParkOptions{MaxAge: verify.DefaultParkMaxAge, MaxEntries: verify.DefaultMaxParked, MaxBytes: verify.DefaultMaxParkedBytes,
		MaxPerPublisher: verify.DefaultMaxParkedPerPublisher, MaxPerTree: verify.DefaultMaxParkedPerTree,
		MaxUnknownEntries: verify.DefaultMaxParked / verify.DefaultUnknownShareDiv, MaxUnknownBytes: verify.DefaultMaxParkedBytes / verify.DefaultUnknownShareDiv}
	p := newPub(t)
	pol, hdr := p.policyFile(t), p.headersFile(t)
	base := []string{"-in", "-", "-policy", pol, "-headers", hdr}
	for _, c := range []struct {
		args []string
		want verify.ParkOptions
	}{
		{nil, defaultPark},
		{[]string{"-park-max-age", "500ms", "-park-max", "10", "-park-max-bytes", "4096", "-park-max-per-publisher", "20", "-park-max-per-tree", "3"},
			verify.ParkOptions{MaxAge: 500 * time.Millisecond, MaxEntries: 10, MaxBytes: 4096, MaxPerPublisher: 10, MaxPerTree: 3,
				MaxUnknownEntries: 10 / verify.DefaultUnknownShareDiv, MaxUnknownBytes: 4096 / verify.DefaultUnknownShareDiv}},
		{[]string{"-park-max-age", "0", "-park-max", "0"}, defaultPark},
	} {
		cfg, err := parseArgs(append(append([]string{}, base...), c.args...), io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		r, err := build(cfg, io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		if got := r.v.ParkOptions(); got != c.want {
			t.Fatalf("%v: park options %+v, want %+v", c.args, got, c.want)
		}
		r.out.Close()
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
		"queue < 0":      {"-tree-fetch-queue", "-1"},
		"queue > cap":    {"-tree-fetch-queue", "4097"},
		"attempts < 0":   {"-tree-fetch-attempts", "-1"},
		"attempts > cap": {"-tree-fetch-attempts", "17"},
	} {
		if code := run(context.Background(), append(append([]string{}, base...), args...), strings.NewReader(""), io.Discard); code == 0 {
			t.Fatalf("%s: exit 0", name)
		}
	}
	var help bytes.Buffer
	if code := run(context.Background(), []string{"-h"}, nil, &help); code != 0 {
		t.Fatal("-h")
	}
	for _, f := range []string{"-park-max-age", "-park-max ", "-park-max-bytes", "-park-max-per-publisher", "-park-max-per-tree", "-tree-fetch-url", "-tree-fetch-timeout",
		"-tree-fetch-queue", "-tree-fetch-attempts"} {
		if !strings.Contains(help.String(), f) {
			t.Fatalf("-h lacks %s", f)
		}
	}
}

// strangerForged is a txid-only delivery on p's tree output vout whose
// record claims p and whose output 0 is locked to p's flow key, signed over
// the right preimage by a stranger's flow key.
func strangerForged(tb testing.TB, p *mpub, vout uint32, seq uint64, pkts ...[]byte) []byte {
	tb.Helper()
	ctx := context.Background()
	genuine := p.carrier(tb, vout, seq, pkts...)
	stranger, err := carrier.NewFlowSigner(lab.Key("router G2 stranger"))
	if err != nil {
		tb.Fatal(err)
	}
	tx := transaction.NewTransaction()
	tx.LockTime = carrier.LockTime
	tx.AddInput(&transaction.TransactionInput{
		SourceTXID:              p.tree.TxID(),
		SourceTxOutIndex:        vout,
		SourceTransaction:       p.tree,
		SequenceNumber:          carrier.Sequence,
		UnlockingScriptTemplate: carrier.FlowUnlocker(ctx, stranger),
	})
	tx.AddOutput(genuine.Outputs[0])
	if err := tx.Sign(); err != nil {
		tb.Fatal(err)
	}
	return wrap(tb, tx, false)
}

// TestParkForgedClaimTakesNoShare is verify-before-park end to end: records naming an
// allow-listed publisher but signed by a stranger are refused for their
// signature before they park, and take none of that publisher's park
// quota; its genuine txid-only batches park up to the quota and are
// released, verified, when its tree-carrying batch arrives.
func TestParkForgedClaimTakesNoShare(t *testing.T) {
	l := newParkLab(t)
	a := l.pubs[0]
	var stream []byte
	for i := range 5 {
		stream = append(stream, strangerForged(t, a, uint32(1+i), uint64(100+i), l.pkt)...)
	}
	for vout := 1; vout <= 3; vout++ {
		stream = append(stream, l.batches["a"][vout]...)
	}
	stream = append(stream, l.batches["a"][0]...)
	in := writeFile(t, filepath.Join(l.dir, "forged.bin"), stream)
	var stderr bytes.Buffer
	args := []string{"-policy", l.policy, "-headers", l.headers, "-in", in, "-park-max-per-publisher", "3"}
	if code := run(context.Background(), args, nil, &stderr); code != 0 {
		t.Fatalf("exit %d: %s", code, stderr.String())
	}
	for _, line := range []string{
		"bgw_router_records_total 9",
		`bgw_router_refused_total{reason="signature"} 5`,
		"bgw_router_parked_total 3",
		"bgw_router_park_full_total 0",
		"bgw_router_park_refused_total 0",
		`bgw_router_park_released_total{outcome="verified"} 3`,
		"bgw_router_accepted_total 4",
		"bgw_router_signatures_total 9",
		"bgw_router_signatures_carried_total 3",
		`bgw_router_refused_total{reason="tree_miss"} 0`,
		"bgw_router_emitted_packets_total 4",
	} {
		if !metric(t, stderr.String(), line) {
			t.Fatalf("metrics lack %q:\n%s", line, stderr.String())
		}
	}
}

// TestTreeFetchFlags: -tree-fetch-queue and -tree-fetch-attempts reach the
// verifier, and a zero takes the default (64 and 3).
func TestTreeFetchFlags(t *testing.T) {
	p := newPub(t)
	base := []string{"-in", "-", "-policy", p.policyFile(t), "-headers", p.headersFile(t)}
	for _, c := range []struct {
		args            []string
		queue, attempts int
	}{
		{nil, 64, 3},
		{[]string{"-tree-fetch-queue", "8", "-tree-fetch-attempts", "5"}, 8, 5},
		{[]string{"-tree-fetch-queue", "0", "-tree-fetch-attempts", "0"}, 64, 3},
	} {
		cfg, err := parseArgs(append(append([]string{}, base...), c.args...), io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		r, err := build(cfg, io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		slots, queue, attempts := r.v.FetchLimits()
		r.out.Close()
		if slots != verify.DefaultMaxFetches || queue != c.queue || attempts != c.attempts {
			t.Fatalf("%v: slots %d, queue %d, attempts %d", c.args, slots, queue, attempts)
		}
	}
}
