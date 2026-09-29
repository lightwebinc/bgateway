package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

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

// reordered is the stream the R1.1 finding describes: tree a's Atomic batch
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

// TestParkReorderedStreamTCP is the R1.1 tree_miss scenario end to end over
// loopback TCP: txid-only batches precede their tree's Atomic batch. With
// parking every batch verifies and no tree miss is refused; without it the
// router refuses the ten batches R1.1-style.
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
				fmt.Sprintf(`bgw_router_refused_total{reason="tree_unknown"} %d`, c.missed),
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

// TestParkLostAtomicRun drives the command over a file of records in which
// tree b's Atomic batch is lost: with -tree-fetch-url on a publisher's tree
// server (bgw-pub -tree-listen) the tree is fetched, checked and its seven
// batches released; without it they expire as tree_unknown after
// -park-max-age, exactly the refusal R1.1 counted.
func TestParkLostAtomicRun(t *testing.T) {
	l := newParkLab(t)
	srv := httptest.NewServer(l.trees)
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
	for _, c := range []struct {
		name  string
		extra []string
		lines []string
	}{
		{"fetch", []string{"-tree-fetch-url", srv.URL}, []string{
			"bgw_router_accepted_total 23",
			`bgw_router_refused_total{reason="tree_unknown"} 0`,
			"bgw_router_parked_total 7",
			`bgw_router_park_released_total{outcome="verified"} 7`,
			"bgw_router_tree_fetches_total 1",
			"bgw_router_trees_fetched_total 1",
			`bgw_router_tree_fetch_http_total{result="found"} 1`,
			"bgw_router_trees_verified_total 3",
		}},
		{"expiry", []string{"-park-max-age", "100ms"}, []string{
			"bgw_router_accepted_total 16",
			`bgw_router_refused_total{reason="tree_unknown"} 7`,
			"bgw_router_parked_total 7",
			"bgw_router_park_expired_total 7",
			"bgw_router_tree_fetches_total 0",
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			var stderr bytes.Buffer
			args := append([]string{"-policy", l.policy, "-headers", l.headers, "-in", in}, c.extra...)
			if code := run(context.Background(), args, nil, &stderr); code != 0 {
				t.Fatalf("exit %d: %s", code, stderr.String())
			}
			for _, line := range append(c.lines, "bgw_router_parked 0", "bgw_router_records_total 23") {
				if !metric(t, stderr.String(), line) {
					t.Fatalf("metrics lack %q:\n%s", line, stderr.String())
				}
			}
		})
	}
}

// TestParkFlags: the park and fetch flags reach the verifier, a zero takes
// the default, and a negative or uncapped value is refused.
func TestParkFlags(t *testing.T) {
	p := newPub(t)
	pol, hdr := p.policyFile(t), p.headersFile(t)
	base := []string{"-in", "-", "-policy", pol, "-headers", hdr}
	for _, c := range []struct {
		args []string
		want verify.ParkOptions
	}{
		{nil, verify.ParkOptions{MaxAge: verify.DefaultParkMaxAge, MaxEntries: verify.DefaultMaxParked, MaxBytes: verify.DefaultMaxParkedBytes,
			MaxPerPublisher: verify.DefaultMaxParkedPerPublisher, MaxPerTree: verify.DefaultMaxParkedPerTree}},
		{[]string{"-park-max-age", "500ms", "-park-max", "10", "-park-max-bytes", "4096", "-park-max-per-publisher", "20", "-park-max-per-tree", "3"},
			verify.ParkOptions{MaxAge: 500 * time.Millisecond, MaxEntries: 10, MaxBytes: 4096, MaxPerPublisher: 10, MaxPerTree: 3}},
		{[]string{"-park-max-age", "0", "-park-max", "0"}, verify.ParkOptions{MaxAge: verify.DefaultParkMaxAge, MaxEntries: verify.DefaultMaxParked,
			MaxBytes: verify.DefaultMaxParkedBytes, MaxPerPublisher: verify.DefaultMaxParkedPerPublisher, MaxPerTree: verify.DefaultMaxParkedPerTree}},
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
	} {
		if code := run(context.Background(), append(append([]string{}, base...), args...), strings.NewReader(""), io.Discard); code == 0 {
			t.Fatalf("%s: exit 0", name)
		}
	}
	var help bytes.Buffer
	if code := run(context.Background(), []string{"-h"}, nil, &help); code != 0 {
		t.Fatal("-h")
	}
	for _, f := range []string{"-park-max-age", "-park-max ", "-park-max-bytes", "-park-max-per-publisher", "-park-max-per-tree", "-tree-fetch-url", "-tree-fetch-timeout"} {
		if !strings.Contains(help.String(), f) {
			t.Fatalf("-h lacks %s", f)
		}
	}
}
