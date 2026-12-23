package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// parkLab is three publishers' sheets of 8 stamps and one batch on each
// stamp, the first carrying its sheet.
type parkLab struct {
	pubs    []*pub
	headers string
	batches [][][]byte // publisher -> delivery records by stamp
	pkt     []byte
	dir     string
}

func newParkLab(t *testing.T) *parkLab {
	t.Helper()
	l := &parkLab{dir: t.TempDir()}
	l.pkt = udp6("[2001:db8:1::10]:4000", "[2001:db8:2::20]:5000", 64, "parked")
	for i := range 3 {
		var first *pub
		if i > 0 {
			first = l.pubs[0]
		}
		p := newPubWith(t, first, byte(0x61+i), 8)
		l.pubs = append(l.pubs, p)
		var recs [][]byte
		for vout := uint32(0); vout < 8; vout++ {
			recs = append(recs, p.delivery(t, vout, uint64(vout)+1, vout == 0, l.pkt))
		}
		l.batches = append(l.batches, recs)
	}
	l.headers = l.pubs[0].headersFile(t)
	return l
}

// reordered is the stream the measured plane reordering describes: sheet
// a's batch repaired late (three txid-only batches ahead of it), sheet b's
// after all seven, sheet c in order. Without the park 10 batches are misses.
func (l *parkLab) reordered() []byte {
	a, b, c := l.batches[0], l.batches[1], l.batches[2]
	var out []byte
	for _, rec := range [][]byte{a[1], c[0], a[2], b[1], a[3], c[1], b[2], a[0], b[3], a[4], c[2], b[4], b[5], a[5], c[3], b[6], a[6], c[4], b[7], c[5], b[0], a[7], c[6], c[7]} {
		out = append(out, rec...)
	}
	return out
}

func writeFile(t *testing.T, path string, b []byte) string {
	t.Helper()
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestParkedBatchesPassTheSeams: a batch released from the park takes the
// same path as one checked directly: policy B with the funded rule, then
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
		k := hex.EncodeToString(p.id[:])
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
	if err := r.v2.drain(dctx); err != nil {
		t.Fatal(err)
	}
	if err := r.v2.close(dctx); err != nil {
		t.Fatal(err)
	}
	var m bytes.Buffer
	m.WriteString(metrics2(r))
	for _, line := range []string{
		"bgw_router_records_total 24",
		"bgw_router_accepted_total 24",
		"bgw_router_parked_total 10",
		"bgw_router_park_released_total 10",
		`bgw_router_refused_total{reason="sheet_miss"} 0`,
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
