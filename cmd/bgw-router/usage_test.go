package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/policy"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) set(t time.Time) {
	c.mu.Lock()
	c.t = t
	c.mu.Unlock()
}

func testTap(t *testing.T, clk *fakeClock, cfg usageConfig) (*usageTap, *dstClasses) {
	t.Helper()
	classes := newDstClasses(policy.DstRule{Prefixes: []string{"2001:db8:2::/48"}, Groups: []string{"ff3e::/16"}})
	cfg.Now = clk.now
	if cfg.Period == 0 {
		cfg.Period = time.Second
	}
	tap, err := newUsageTap(cfg, classes.names, [32]byte{0xab})
	if err != nil {
		t.Fatal(err)
	}
	return tap, classes
}

// tally makes a batch's forwarded packets: n packets of size bytes in class.
func tally(classes *dstClasses, class, n, size int) *batchTally {
	t := &batchTally{fwdP: make([]uint64, classes.len()), fwdBy: make([]uint64, classes.len())}
	for i := 0; i < n; i++ {
		t.forward(class, size)
	}
	return t
}

// leafMap decodes a leaf, checking that its members are in byte order of
// their keys (canonical JSON) and that it has exactly the bgw-v1 members.
func leafMap(t *testing.T, line []byte) map[string]any {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.UseNumber()
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		t.Fatalf("leaf %s: %v", line, err)
	}
	var keys []string
	m := map[string]any{}
	for dec.More() {
		k, _ := dec.Token()
		var v any
		if err := dec.Decode(&v); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, k.(string))
		m[k.(string)] = v
	}
	if !sort.StringsAreSorted(keys) {
		t.Fatalf("leaf members not in key order: %v", keys)
	}
	want := "batches,batches_cumulative,bytes,bytes_cumulative,dst_class,packets,packets_cumulative,period_end,period_start,policy,publisher,schema,topic"
	if strings.Join(keys, ",") != want {
		t.Fatalf("leaf members %v", keys)
	}
	return m
}

func num(t *testing.T, m map[string]any, k string) uint64 {
	t.Helper()
	n, ok := m[k].(json.Number)
	if !ok {
		t.Fatalf("%s is %T", k, m[k])
	}
	var v uint64
	if err := json.Unmarshal([]byte(n), &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestUsageTapPeriods(t *testing.T) {
	t0 := time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)
	clk := &fakeClock{t: t0.Add(500 * time.Millisecond)}
	tap, classes := testTap(t, clk, usageConfig{})
	a := [33]byte(lab.Key("usage a").PubKey().Compressed())
	b := [33]byte(lab.Key("usage b").PubKey().Compressed())
	pfx, v6u := 0, 2+coarseV6Unicast // "2001:db8:2::/48", then the coarse classes after the two prefixes
	if classes.names[pfx] != "2001:db8:2::/48" || classes.names[v6u] != "ipv6_unicast" {
		t.Fatalf("classes %v", classes.names)
	}
	tap.add(a, "tm_bgw_lab", tally(classes, pfx, 2, 100))
	tap.add(a, "tm_bgw_lab", tally(classes, pfx, 1, 50))
	tap.add(b, "tm_bgw_lab", tally(classes, v6u, 3, 10))
	tap.add(b, "tm_bgw_lab", &batchTally{fwdP: make([]uint64, classes.len()), fwdBy: make([]uint64, classes.len())}) // nothing forwarded
	if recs, cur := tap.read(0, 64); len(recs) != 0 || cur != 0 {
		t.Fatalf("open period served: %d records", len(recs))
	}
	clk.set(t0.Add(1200 * time.Millisecond))
	tap.add(a, "tm_bgw_lab", tally(classes, pfx, 4, 10))
	recs, cur := tap.read(0, 64)
	if len(recs) != 1 || cur != 1 || recs[0].seq != 1 || len(recs[0].leaves) != 2 {
		t.Fatalf("records %d cursor %d", len(recs), cur)
	}
	la := leafMap(t, recs[0].leaves[0])
	lb := leafMap(t, recs[0].leaves[1])
	pa := la
	if la["dst_class"] != "2001:db8:2::/48" {
		pa = lb
	}
	if num(t, pa, "batches") != 2 || num(t, pa, "bytes") != 250 || num(t, pa, "packets") != 3 ||
		num(t, pa, "bytes_cumulative") != 250 || pa["period_start"] != "2026-09-28T00:00:00Z" || pa["period_end"] != "2026-09-28T00:00:01Z" ||
		pa["schema"] != "bgw-v1" || pa["topic"] != "tm_bgw_lab" || pa["policy"] != "ab"+strings.Repeat("00", 31) {
		t.Fatalf("leaf %v", pa)
	}
	// Idle periods make no record; the next record's cumulative carries on.
	clk.set(t0.Add(5 * time.Second))
	recs, cur = tap.read(1, 64)
	if len(recs) != 1 || cur != 2 {
		t.Fatalf("second period: %d records, cursor %d", len(recs), cur)
	}
	l := leafMap(t, recs[0].leaves[0])
	if num(t, l, "bytes") != 40 || num(t, l, "bytes_cumulative") != 290 || num(t, l, "batches_cumulative") != 3 ||
		l["period_start"] != "2026-09-28T00:00:01Z" {
		t.Fatalf("second leaf %v", l)
	}
	if recs, _ := tap.read(2, 64); len(recs) != 0 {
		t.Fatal("records past the cursor")
	}

	// Both endpoints serve the same records.
	srv := httptest.NewServer(tap.handler())
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/v1/usage?since=0")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	lines := strings.Split(strings.TrimSuffix(string(body), "\n"), "\n")
	if len(lines) != 3 || resp.Header.Get("Bgw-Usage-Cursor") != "2" || resp.Header.Get("Bgw-Usage-Epoch") == "" {
		t.Fatalf("json lines: %d lines, headers %v", len(lines), resp.Header)
	}
	resp, err = http.Get(srv.URL + "/v1/bflow/usage?since=1&limit=5")
	if err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	var doc struct {
		Cursor, Epoch, V uint64
		Records          []struct {
			Leaves      []json.RawMessage
			PeriodEnd   string `json:"period_end"`
			PeriodStart string `json:"period_start"`
			Seq         uint64
		}
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatalf("%v: %s", err, body)
	}
	if doc.V != 1 || doc.Cursor != 2 || doc.Epoch != uint64(t0.Unix()) || len(doc.Records) != 1 || doc.Records[0].Seq != 2 || len(doc.Records[0].Leaves) != 1 ||
		doc.Records[0].PeriodStart != "2026-09-28T00:00:01Z" {
		t.Fatalf("tap document %s", body)
	}
	for _, q := range []string{"since=x", "limit=0", "limit=257", "since=-1", "since=" + strings.Repeat("1", 200)} {
		resp, err := http.Get(srv.URL + "/v1/usage?" + q)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s: status %d", q, resp.StatusCode)
		}
	}
	resp, err = http.Post(srv.URL+"/v1/bflow/usage", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("POST: %d", resp.StatusCode)
	}
}

func TestUsageTapBounds(t *testing.T) {
	t0 := time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)
	clk := &fakeClock{t: t0}
	tap, classes := testTap(t, clk, usageConfig{MaxKeys: 2, RingSize: 2})
	for i, label := range []string{"k1", "k2", "k3"} {
		tap.add([33]byte(lab.Key(label).PubKey().Compressed()), "tm_bgw_lab", tally(classes, 0, 1, 10))
		clk.set(t0.Add(time.Duration(i+1) * time.Second))
		tap.roll()
	}
	if tap.overflow.Load() != 1 || len(tap.cum) != 2 {
		t.Fatalf("overflow %d keys %d", tap.overflow.Load(), len(tap.cum))
	}
	// Periods 1 and 2 made records 1 and 2; period 3's key overflowed, so it
	// made none; k1 again makes record 3, and the ring of 2 drops record 1.
	tap.add([33]byte(lab.Key("k1").PubKey().Compressed()), "tm_bgw_lab", tally(classes, 0, 1, 10))
	clk.set(t0.Add(10 * time.Second))
	recs, cur := tap.read(0, 64)
	if cur != 3 || len(recs) != 2 || recs[0].seq != 2 || tap.dropped.Load() != 1 {
		t.Fatalf("ring: cursor %d, %d records from %d, dropped %d", cur, len(recs), recs[0].seq, tap.dropped.Load())
	}
	var metrics bytes.Buffer
	tap.writeMetrics(printer(&metrics))
	for _, want := range []string{"bgw_router_usage_overflow_total 1", "bgw_router_usage_records_total 3", "bgw_router_usage_records_dropped_total 1", "bgw_router_usage_keys 2"} {
		if !strings.Contains(metrics.String(), want) {
			t.Errorf("metrics lack %q", want)
		}
	}
	for _, bad := range []usageConfig{{Period: 1500 * time.Millisecond}, {Period: 48 * time.Hour}, {MaxKeys: capUsageMaxKeys + 1}, {RingSize: capUsageRing + 1}} {
		if _, err := newUsageTap(bad, classes.names, [32]byte{}); err == nil {
			t.Errorf("%+v accepted", bad)
		}
	}
}

func TestCanonString(t *testing.T) {
	var b bytes.Buffer
	canonString(&b, "a\"b\\c\x01\x1f<>& é")
	if got, want := b.String(), `"a\"b\\c\u0001\u001f<>&`+" é\""; got != want {
		t.Fatalf("got %s want %s", got, want)
	}
}

func TestCheckLoopback(t *testing.T) {
	for _, ok := range []string{"127.0.0.1:0", "[::1]:9"} {
		if err := checkLoopback(ok); err != nil {
			t.Errorf("%s: %v", ok, err)
		}
	}
	for _, bad := range []string{"0.0.0.0:1", "localhost:1", "192.0.2.1:1", "[::]:1", "127.0.0.1"} {
		if err := checkLoopback(bad); err == nil {
			t.Errorf("%s accepted", bad)
		}
	}
}

// A closed period is never reopened: a clock read that falls before the end
// of the last closed period (a stepped-back clock, or a read that raced the
// roll) counts in the open period, so no second record repeats a period.
func TestUsageTapNeverReopensAClosedPeriod(t *testing.T) {
	t0 := time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)
	clk := &fakeClock{t: t0.Add(30 * time.Second)}
	tap, classes := testTap(t, clk, usageConfig{Period: time.Minute})
	a := [33]byte(lab.Key("usage a").PubKey().Compressed())
	tap.add(a, "tm_bgw_lab", tally(classes, 0, 1, 100))
	clk.set(t0.Add(65 * time.Second))
	tap.roll() // closes 00:00..00:01
	clk.set(t0.Add(59 * time.Second))
	tap.add(a, "tm_bgw_lab", tally(classes, 0, 1, 100))
	clk.set(t0.Add(125 * time.Second))
	recs, _ := tap.read(0, 64)
	if len(recs) != 2 {
		t.Fatalf("%d records, want 2", len(recs))
	}
	if !recs[0].start.Equal(t0) || !recs[1].start.Equal(t0.Add(time.Minute)) {
		t.Fatalf("periods %v and %v", recs[0].start, recs[1].start)
	}
	l := leafMap(t, recs[1].leaves[0])
	if num(t, l, "bytes") != 100 || num(t, l, "bytes_cumulative") != 200 {
		t.Fatalf("second leaf %v", l)
	}
}

// Traffic the tap cannot meter is shed, never forwarded free: with the key
// bound spent, a batch to a new destination class is refused whole with
// reason unmetered, while a batch whose keys are held still forwards.
func TestRouterShedsUnmeteredBatch(t *testing.T) {
	p := newPub(t)
	r, err := build(with(func(c *config) {
		c.policy, c.headers = p.policyFile(t), p.headersFile(t)
		c.usageListen, c.usagePeriod, c.usageMaxKeys = "127.0.0.1:0", time.Second, 1
	}), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	uni := udp6("[2001:db8:1::10]:4000", "[2001:db8:2::20]:5000", 64, "unicast")
	grp := udp6("[2001:db8:1::11]:4001", "[ff3e::1234]:5001", 64, "group")
	r.Handle(ctx, p.delivery(t, 0, 1, true, uni))
	if n := r.emitted.Load(); n != 1 {
		t.Fatalf("first batch: %d emitted", n)
	}
	r.Handle(ctx, p.delivery(t, 1, 2, false, uni, grp)) // needs a second key
	if n := r.emitted.Load(); n != 1 {
		t.Fatalf("a batch past the key bound forwarded %d packets", n-1)
	}
	r.Handle(ctx, p.delivery(t, 2, 3, false, uni))
	if n := r.emitted.Load(); n != 2 {
		t.Fatalf("a batch whose key is held: %d emitted", n-1)
	}
	var m bytes.Buffer
	r.WriteMetrics(&m)
	r.usage.writeMetrics(printer(&m))
	for _, want := range []string{"bgw_router_usage_overflow_total 1", "bgw_router_usage_keys 1",
		`bgw_router_publisher_batches_refused_total{publisher="` + hex.EncodeToString(p.id.PubKey().Compressed())[:pubLabelLen] + `",stage="forward",reason="unmetered"} 1`,
		`dst_class="ff3e::/16",stage="forward",reason="unmetered"} 1`} {
		if !strings.Contains(m.String(), want) {
			t.Errorf("metrics lack %q", want)
		}
	}
}
