package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestParkedBatchesPassTheSeams: a batch released from the park takes the
// same path as one verified directly: policy B with the funded rule, then
// the usage tap, then emit. In the reordered stream three of publisher a's
// batches and seven of b's park. a is funded, so all eight of its batches
// are emitted and metered; b is dropped, so all eight are refused as
// unfunded, parked or not, and none is metered; c is funded and never
// parks.
func TestParkedBatchesPassTheSeams(t *testing.T) {
	l := newParkLab(t)
	var keys, entries []string
	now := time.Now().UTC().Format("2006-01-02T15:04:05Z")
	for i, p := range l.pubs {
		k := hex.EncodeToString(p.id.PubKey().Compressed())
		keys = append(keys, fmt.Sprintf("%q", k))
		state := "funded"
		if i == 1 {
			state = "dropped"
		}
		entries = append(entries, fmt.Sprintf(`%q:{"since":%q,"state":%q}`, k, now, state))
	}
	doc := fmt.Sprintf(`{
  "publisher": {"allow": [%s]},
  "topic": [%q],
  "inner_src": [{"prefix": "2001:db8:1::/48"}],
  "inner_dst": {"prefixes": ["2001:db8:2::/48"]},
  "mtu": 1500,
  "funded": {"credit_window_ms": 60000}
}`, strings.Join(keys, ", "), topic)
	pol := writeFile(t, filepath.Join(l.dir, "funded.json"), []byte(doc))
	feed := writeFile(t, filepath.Join(l.dir, "feed.json"), []byte(fmt.Sprintf(
		`{"credit_window_ms":60000,"generated_at":%q,"payers":{},"publishers":{%s},"subjects":{},"throttle":{"bytes_per_second":0,"packets_per_second":0},"v":1}`,
		now, strings.Join(entries, ","))))

	r, err := build(with(func(c *config) {
		c.policy, c.headers, c.fundedFeed = pol, l.headers, feed
		c.usageListen, c.usagePeriod = "127.0.0.1:0", time.Minute
	}), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer r.out.Close()
	ctx := context.Background()
	if err := r.feed.poll(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.ReadStream(ctx, bytes.NewReader(l.reordered())); err != nil {
		t.Fatal(err)
	}
	dctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := r.v.Drain(dctx); err != nil {
		t.Fatal(err)
	}
	if err := r.v.Close(dctx); err != nil {
		t.Fatal(err)
	}
	var m bytes.Buffer
	r.WriteMetrics(&m)
	for _, line := range []string{
		"bgw_router_records_total 24",
		"bgw_router_accepted_total 24",
		"bgw_router_parked_total 10",
		`bgw_router_park_released_total{outcome="verified"} 10`,
		`bgw_router_refused_total{reason="tree_unknown"} 0`,
		`bgw_router_policy_dropped_packets_total{reason="unfunded"} 8`,
		"bgw_router_emitted_packets_total 16",
	} {
		if !metric(t, m.String(), line) {
			t.Fatalf("metrics lack %q:\n%s", line, m.String())
		}
	}
	r.usage.mu.Lock()
	defer r.usage.mu.Unlock()
	got := map[[33]byte]usageCount{}
	for k, c := range r.usage.cum {
		got[k.pub] = usageCount{got[k.pub].batches + c.batches, got[k.pub].bytes + c.bytes, got[k.pub].packets + c.packets}
	}
	for i, p := range l.pubs {
		want := usageCount{8, 8 * uint64(len(l.pkt)), 8}
		if i == 1 {
			want = usageCount{}
		}
		if c := got[p.key()]; c != want {
			t.Errorf("publisher %d metered %+v, want %+v", i, c, want)
		}
	}
}
