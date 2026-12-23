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

	"github.com/lightwebinc/bcommon/door"

	"github.com/lightwebinc/bgateway/internal/policy"
)

// fakeChannelFeed stands in for bflow's funded-state feed with the payer's
// entry: its key, its channels and its state (bflow's gate maps a lapsed
// channel to "throttled", a delinquent one to "dropped"). It lists no
// publishers, so a registered publisher is judged on its channel alone.
type fakeChannelFeed struct {
	mu      sync.Mutex
	state   string
	gate    string
	up      bool
	payer   string
	channel string
}

func (f *fakeChannelFeed) set(state, gate string, up bool) {
	f.mu.Lock()
	f.state, f.gate, f.up = state, gate, up
	f.mu.Unlock()
}

func (f *fakeChannelFeed) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.up || r.URL.Path != "/v1/funded" {
		http.Error(w, "down", http.StatusServiceUnavailable)
		return
	}
	now := time.Now().UTC().Format("2006-01-02T15:04:05Z")
	fmt.Fprintf(w, `{"credit_window_ms":60000,"generated_at":%q,"payers":{%q:{"channels":[%q],"gate":%q,"since":%q,"state":%q}},"publishers":{},"subjects":{},"throttle":{"bytes_per_second":100000,"packets_per_second":1},"v":1}`,
		now, f.payer, f.channel, f.gate, now, f.state)
}

// TestChannelSeamLoopback: a publisher that pays the router by a channel
// is admitted by the door on its channel id. Funded forwards everything; a
// lapsed channel is slowed to the feed's bucket; a delinquent one is
// stopped; paying again resumes forwarding. A feed outage holds the last
// answer for the credit window, then slows the sender, never stops it.
func TestChannelSeamLoopback(t *testing.T) {
	p := newPubOutputs(t, 32)
	pubHex := hex.EncodeToString(p.id[:])
	chHex := strings.Repeat("ab", 32)
	feed := &fakeChannelFeed{state: "funded", gate: "funded", up: true, payer: pubHex, channel: chHex}
	fsrv := httptest.NewServer(feed)
	defer fsrv.Close()

	polDoc := func(ch string) string {
		return fmt.Sprintf(`{
  "publisher": {"allow": [%q]},
  "topic": [%q],
  "inner_src": [{"prefix": "2001:db8:1::/48"}],
  "inner_dst": {"prefixes": ["2001:db8:2::/48"]},
  "funded": {"credit_window_ms": 600, "channels": {%q: %q}}
}`, pubHex, topic, pubHex, ch)
	}
	dir := t.TempDir()
	polPath := filepath.Join(dir, "router.json")
	if err := os.WriteFile(polPath, []byte(polDoc(chHex)), 0o600); err != nil {
		t.Fatal(err)
	}
	r, err := build(with(func(c *config) {
		c.policy, c.headers = polPath, p.headersFile(t)
		c.fundedFeed = fsrv.URL + "/v1/funded"
	}), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if r.feed.channels == nil || r.p.Funded().Channels() != 1 {
		t.Fatal("no channel door for a registered publisher")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.feed.run(ctx, 20*time.Millisecond, io.Discard)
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

	pk := p.id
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
	send := func(n int) uint64 {
		t.Helper()
		var pkts [][]byte
		for i := 0; i < n; i++ {
			pkts = append(pkts, udp6("[2001:db8:1::10]:4000", "[2001:db8:2::20]:5000", 64, strings.Repeat("x", 100)))
		}
		seq++
		rec := p.delivery(t, vout, seq, true, pkts...)
		vout++
		before, recs := r.emitted.Load(), r.records.Load()
		if _, err := conn.Write(rec); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(5 * time.Second)
		for r.records.Load() == recs || r.inFlight.Load() != 0 {
			if time.Now().After(deadline) {
				t.Fatal("record not handled")
			}
			time.Sleep(time.Millisecond)
		}
		return r.emitted.Load() - before
	}

	waitState(policy.FeedFunded)
	if n := send(3); n != 3 {
		t.Fatalf("funded: %d of 3 emitted", n)
	}
	// Slow: the channel lapsed.
	feed.set("throttled", "lapsed", true)
	waitState(policy.FeedThrottled)
	if n := send(3); n != 1 {
		t.Fatalf("lapsed: %d of 3 emitted (one packet per second)", n)
	}
	// Stop: delinquent.
	feed.set("dropped", "delinquent", true)
	waitState(policy.FeedDropped)
	if n := send(3); n != 0 {
		t.Fatalf("delinquent: %d emitted", n)
	}
	// Resume on payment.
	feed.set("funded", "funded", true)
	waitState(policy.FeedFunded)
	if n := send(4); n != 4 {
		t.Fatalf("paid: %d of 4 emitted", n)
	}
	// An outage holds the last answer for the credit window (600 ms plus
	// the second of generated_at's rounding), then slows; never stops.
	feed.set("funded", "funded", false)
	waitState(policy.FeedThrottled)

	var m bytes.Buffer
	r.WriteMetrics(&m)
	r.feed.writeMetrics(printer(&m))
	for _, want := range []string{
		`bgw_router_policy_dropped_packets_total{reason="unfunded"} 3`,
		`bgw_router_policy_dropped_packets_total{reason="unfunded_throttle"} 2`,
		`bgw_router_channel_publishers 1`,
		`bgw_router_channel_decisions_total{result="funded"}`,
		`bgw_router_channel_decisions_total{result="slow"}`,
		`bgw_router_channel_decisions_total{result="stopped"}`,
		`bgw_router_channel_decisions_total{result="stale"}`,
	} {
		if !strings.Contains(m.String(), want) {
			t.Errorf("metrics lack %q", want)
		}
	}
	for _, zero := range []string{"funded", "slow", "stopped", "stale"} {
		if strings.Contains(m.String(), `bgw_router_channel_decisions_total{result="`+zero+`"} 0`) {
			t.Errorf("no %s decision counted", zero)
		}
	}
}

// TestChannelJudge: the door's answers on the feed held, case by case.
func TestChannelJudge(t *testing.T) {
	p := newPubOutputs(t, 1)
	pubHex := hex.EncodeToString(p.id[:])
	ch := strings.Repeat("cd", 32)
	doc := fmt.Sprintf(`{
  "publisher": {"allow": [%q]},
  "topic": [%q],
  "inner_src": [{"prefix": "2001:db8:1::/48"}],
  "inner_dst": {"prefixes": ["2001:db8:2::/48"]},
  "funded": {"credit_window_ms": 2000, "channels": {%q: %q}}
}`, pubHex, topic, pubHex, ch)
	pol, err := policy.Parse([]byte(doc), nil)
	if err != nil {
		t.Fatal(err)
	}
	f := pol.Funded()
	now := time.Now().UTC().Truncate(time.Second)
	if _, err := newChannelDoor(f, func() time.Time { return now }); err != nil {
		t.Fatal(err)
	}
	apply := func(gen time.Time, payers string) {
		t.Helper()
		fd, err := policy.ParseFeed([]byte(fmt.Sprintf(`{"credit_window_ms":60000,"generated_at":%q,"payers":{%s},"publishers":{%q:{"since":"x","state":"funded"}},"subjects":{},"throttle":{"bytes_per_second":1,"packets_per_second":1},"v":1}`,
			gen.Format("2006-01-02T15:04:05Z"), payers, pubHex)))
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Apply(fd, now); err != nil {
			t.Fatal(err)
		}
	}
	entry := func(state, chans string) string {
		return fmt.Sprintf(`%q:{"channels":[%s],"gate":"x","since":"x","state":%q}`, pubHex, chans, state)
	}
	// No feed yet: slowed.
	if st := f.State(p.id, now); st != policy.FeedThrottled {
		t.Fatalf("no feed: %v", st)
	}
	for _, c := range []struct {
		name   string
		payers string
		want   policy.FeedState
	}{
		{"funded", entry("funded", fmt.Sprintf("%q", ch)), policy.FeedFunded},
		{"lapsed", entry("throttled", fmt.Sprintf("%q", ch)), policy.FeedThrottled},
		{"delinquent", entry("dropped", fmt.Sprintf("%q", ch)), policy.FeedDropped},
		{"one of several", entry("funded", fmt.Sprintf("%q,%q", strings.Repeat("01", 32), ch)), policy.FeedFunded},
		// The publishers member says funded; a registered publisher is the
		// door's, and its channel is not this payer's.
		{"another channel", entry("funded", fmt.Sprintf("%q", strings.Repeat("ef", 32))), policy.FeedDropped},
		{"payer not listed", "", policy.FeedDropped},
	} {
		now = now.Add(time.Second)
		apply(now, c.payers)
		if st := f.State(p.id, now); st != c.want {
			t.Errorf("%s: %v, want %v", c.name, st, c.want)
		}
	}
	// Stale (past the rule's window of 2 s plus the rounding): slowed.
	apply(now, entry("dropped", fmt.Sprintf("%q", ch)))
	now = now.Add(3 * time.Second)
	if st := f.State(p.id, now); st != policy.FeedThrottled {
		t.Fatalf("stale: %v", st)
	}
	now = now.Add(-3 * time.Second)

	// The source maps the feed to the door's states.
	src := feedChannels{f}
	var k [33]byte
	copy(k[:], p.id[:])
	var id [32]byte
	_, _ = hex.Decode(id[:], []byte(ch))
	apply(now.Add(time.Second), entry("throttled", fmt.Sprintf("%q", ch)))
	if a := src.Channel(k, id); a.State != door.ChannelLapsed || a.Window != 3*time.Second {
		t.Fatalf("source: %+v", a)
	}
}

// A registered channel id that does not parse refuses the policy.
func TestChannelRuleRefused(t *testing.T) {
	p := newPubOutputs(t, 1)
	pubHex := hex.EncodeToString(p.id[:])
	for _, bad := range []string{
		fmt.Sprintf(`{%q: %q}`, pubHex, strings.Repeat("AB", 32)),
		fmt.Sprintf(`{%q: %q}`, pubHex, strings.Repeat("ab", 31)),
		fmt.Sprintf(`{%q: %q}`, strings.ToUpper(pubHex), strings.Repeat("ab", 32)),
	} {
		doc := fmt.Sprintf(`{"publisher": {"allow": [%q]}, "topic": [%q], "inner_src": [{"prefix": "2001:db8:1::/48"}],
  "inner_dst": {"prefixes": ["2001:db8:2::/48"]}, "funded": {"channels": %s}}`, pubHex, topic, bad)
		if _, err := policy.Parse([]byte(doc), nil); err == nil {
			t.Errorf("%s accepted", bad)
		}
	}
}
