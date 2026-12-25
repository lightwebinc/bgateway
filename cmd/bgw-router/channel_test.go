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

	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/policy"
)

// fakeChannelFeed stands in for bflow's funded-state feed with one entry
// of its channels member: the channel's payer and state (bflow's gate maps a lapsed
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
	_, _ = fmt.Fprintf(w, `{"channels":{%q:{"gate":%q,"payer":%q,"schema":"gateway-v1","since":%q,"state":%q,"subjects":[]}},"credit_window_ms":60000,"generated_at":%q,"payers":{},"publishers":{},"subjects":{},"throttle":{"bytes_per_second":100000,"packets_per_second":1},"v":1}`,
		f.channel, f.gate, f.payer, now, f.state, now)
}

// TestChannelSeamLoopback: a publisher that pays the router by a channel
// is admitted by the door on its channel id. Funded forwards everything; a
// lapsed channel is slowed to the feed's bucket; a delinquent one is
// stopped; paying again resumes forwarding. A feed outage holds the last
// answer for the credit window, then slows a paying sender (never stops
// it) and keeps a stopped one stopped.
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
	// A stopped sender stays stopped through an outage, and resumes on
	// the first fresh feed that shows its channel funded.
	feed.set("dropped", "delinquent", true)
	waitState(policy.FeedDropped)
	feed.set("dropped", "delinquent", false)
	time.Sleep(2 * time.Second) // past the window and the rounding
	if st := r.p.Funded().State(pk, time.Now()); st != policy.FeedDropped {
		t.Fatalf("a stop lifted by an outage: %v", st)
	}
	if n := send(2); n != 0 {
		t.Fatalf("stopped through the outage: %d emitted", n)
	}
	feed.set("funded", "funded", true)
	waitState(policy.FeedFunded)

	var m bytes.Buffer
	r.WriteMetrics(&m)
	r.feed.writeMetrics(printer(&m))
	for _, want := range []string{
		`bgw_router_policy_dropped_packets_total{reason="unfunded"} 5`,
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

// judgeRig is a policy registering one publisher's channel under a rule
// credit window, its channel door on a test clock, and a feed builder.
type judgeRig struct {
	t      *testing.T
	pub    [33]byte
	pubHex string
	ch     string
	f      *policy.Funded
	now    time.Time
}

func newJudgeRig(t *testing.T, windowMs int) *judgeRig {
	t.Helper()
	p := newPubOutputs(t, 1)
	j := &judgeRig{t: t, pub: p.id, pubHex: hex.EncodeToString(p.id[:]), ch: strings.Repeat("cd", 32),
		now: time.Now().UTC().Truncate(time.Second)}
	doc := fmt.Sprintf(`{
  "publisher": {"allow": [%q]},
  "topic": [%q],
  "inner_src": [{"prefix": "2001:db8:1::/48"}],
  "inner_dst": {"prefixes": ["2001:db8:2::/48"]},
  "funded": {"credit_window_ms": %d, "channels": {%q: %q}}
}`, j.pubHex, topic, windowMs, j.pubHex, j.ch)
	pol, err := policy.Parse([]byte(doc), nil)
	if err != nil {
		t.Fatal(err)
	}
	j.f = pol.Funded()
	if _, err := newChannelDoor(j.f, func() time.Time { return j.now }); err != nil {
		t.Fatal(err)
	}
	return j
}

// chanEntry is a channels member entry.
func chanEntry(id, payer, state string) string {
	return chanEntrySchema(id, payer, "gateway-v1", state)
}

func chanEntrySchema(id, payer, schema, state string) string {
	return fmt.Sprintf(`%q:{"gate":"x","payer":%q,"schema":%q,"since":"x","state":%q,"subjects":[%q]}`, id, payer, schema, state, payer)
}

// apply applies a feed generated at gen with these channels entries; the
// payer's aggregate in payers says funded, which the door never reads.
func (j *judgeRig) apply(gen time.Time, channels ...string) {
	j.t.Helper()
	fd, err := policy.ParseFeed([]byte(fmt.Sprintf(`{"channels":{%s},"credit_window_ms":60000,"generated_at":%q,"payers":{%q:{"channels":[],"gate":"funded","since":"x","state":"funded"}},"publishers":{%q:{"since":"x","state":"funded"}},"subjects":{},"throttle":{"bytes_per_second":1,"packets_per_second":1},"v":1}`,
		strings.Join(channels, ","), gen.Format("2006-01-02T15:04:05Z"), j.pubHex, j.pubHex)))
	if err != nil {
		j.t.Fatal(err)
	}
	if err := j.f.Apply(fd, j.now); err != nil {
		j.t.Fatal(err)
	}
}

func (j *judgeRig) state() policy.FeedState { return j.f.State(j.pub, j.now) }

// TestChannelJudge: the door's answers on the feed held, case by case. The
// registered channel's own state decides, never its payer's aggregate.
func TestChannelJudge(t *testing.T) {
	j := newJudgeRig(t, 2000)
	other := strings.Repeat("01", 32)
	stranger := hex.EncodeToString(lab.Key("channel judge stranger").PubKey().Compressed())
	if stranger == j.pubHex {
		t.Fatal("keys")
	}
	// No feed yet: slowed.
	if st := j.state(); st != policy.FeedThrottled {
		t.Fatalf("no feed: %v", st)
	}
	for _, c := range []struct {
		name     string
		channels []string
		want     policy.FeedState
	}{
		{"funded", []string{chanEntry(j.ch, j.pubHex, "funded")}, policy.FeedFunded},
		{"lapsed", []string{chanEntry(j.ch, j.pubHex, "throttled")}, policy.FeedThrottled},
		{"delinquent", []string{chanEntry(j.ch, j.pubHex, "dropped")}, policy.FeedDropped},
		// A closed registered channel beside a funded one of the same payer
		// (the payer's aggregate reads funded): refused.
		{"closed beside a funded one", []string{chanEntry(j.ch, j.pubHex, "dropped"), chanEntry(other, j.pubHex, "funded")}, policy.FeedDropped},
		{"funded beside a closed one", []string{chanEntry(j.ch, j.pubHex, "funded"), chanEntry(other, j.pubHex, "dropped")}, policy.FeedFunded},
		{"another payer's channel", []string{chanEntry(j.ch, stranger, "funded")}, policy.FeedDropped},
		{"another schema", []string{chanEntrySchema(j.ch, j.pubHex, "usage-v1", "funded")}, policy.FeedDropped},
		{"no schema", []string{chanEntrySchema(j.ch, j.pubHex, "", "funded")}, policy.FeedDropped},
		{"channel absent", []string{chanEntry(other, j.pubHex, "funded")}, policy.FeedDropped},
		{"no channels", nil, policy.FeedDropped},
	} {
		j.now = j.now.Add(time.Second)
		j.apply(j.now, c.channels...)
		if st := j.state(); st != c.want {
			t.Errorf("%s: %v, want %v", c.name, st, c.want)
		}
	}

	// Stale (past the rule's window of 2 s plus the rounding): a funded or
	// lapsed channel is slowed; a stopped one stays stopped until a fresh
	// feed shows it funded.
	j.now = j.now.Add(time.Second)
	j.apply(j.now, chanEntry(j.ch, j.pubHex, "funded"))
	j.now = j.now.Add(3 * time.Second)
	if st := j.state(); st != policy.FeedThrottled {
		t.Fatalf("stale, was funded: %v", st)
	}
	j.apply(j.now, chanEntry(j.ch, j.pubHex, "dropped"))
	j.now = j.now.Add(3 * time.Second)
	if st := j.state(); st != policy.FeedDropped {
		t.Fatalf("stale, was stopped: %v", st)
	}
	j.apply(j.now, chanEntry(other, j.pubHex, "funded"))
	j.now = j.now.Add(3 * time.Second)
	if st := j.state(); st != policy.FeedDropped {
		t.Fatalf("stale, was absent: %v", st)
	}
	j.apply(j.now, chanEntry(j.ch, j.pubHex, "funded"))
	if st := j.state(); st != policy.FeedFunded {
		t.Fatalf("paid: %v", st)
	}

	// The source maps the feed to the door's states.
	src := feedChannels{j.f}
	var id [32]byte
	_, _ = hex.Decode(id[:], []byte(j.ch))
	j.apply(j.now, chanEntry(j.ch, j.pubHex, "throttled"))
	if a := src.Channel(j.pub, id); a.State != door.ChannelLapsed || a.Window != 3*time.Second {
		t.Fatalf("source: %+v", a)
	}
}

// TestChannelJudgeLongWindow: under a credit window of five minutes a
// funded channel stays funded for the whole window, past the door's own
// one-minute default, and is slowed only once the window has passed.
func TestChannelJudgeLongWindow(t *testing.T) {
	j := newJudgeRig(t, 300_000)
	gen := j.now
	j.apply(gen, chanEntry(j.ch, j.pubHex, "funded"))
	for _, d := range []time.Duration{0, 2 * time.Minute, 4 * time.Minute, 5 * time.Minute} {
		j.now = gen.Add(d)
		if st := j.state(); st != policy.FeedFunded {
			t.Fatalf("t+%v: %v", d, st)
		}
	}
	j.now = gen.Add(5*time.Minute + time.Second)
	if st := j.state(); st != policy.FeedThrottled {
		t.Fatalf("past the window: %v", st)
	}
}

// TestChannelJudgeStaleWindows: a channel entry's stale_windows multiplies
// how long its last known state holds once the feed is stale. Absent, zero
// or out of range holds one window.
func TestChannelJudgeStaleWindows(t *testing.T) {
	entry := func(j *judgeRig, sw string) string {
		return fmt.Sprintf(`%q:{"gate":"x","payer":%q,"schema":"gateway-v1","since":"x",%s"state":"funded","subjects":[]}`, j.ch, j.pubHex, sw)
	}
	for _, c := range []struct {
		name    string
		sw      string
		windows int
	}{
		{"absent", ``, 1},
		{"zero", `"stale_windows":0,`, 1},
		{"one", `"stale_windows":1,`, 1},
		{"three", `"stale_windows":3,`, 3},
		{"four", `"stale_windows":4,`, 4},
		{"five", `"stale_windows":5,`, 1},
	} {
		j := newJudgeRig(t, 10_000)
		gen := j.now
		j.apply(gen, entry(j, c.sw))
		hold := time.Duration(c.windows) * 10 * time.Second
		j.now = gen.Add(hold + time.Second - time.Millisecond)
		if st := j.state(); st != policy.FeedFunded {
			t.Errorf("%s: at the end of %d windows: %v", c.name, c.windows, st)
		}
		j.now = gen.Add(hold + time.Second)
		if st := j.state(); st != policy.FeedThrottled {
			t.Errorf("%s: past %d windows: %v", c.name, c.windows, st)
		}
	}
	// A stop is not lifted by the longer hold, and a channel the feed does
	// not list holds one window.
	j := newJudgeRig(t, 10_000)
	j.apply(j.now, fmt.Sprintf(`%q:{"payer":%q,"schema":"gateway-v1","stale_windows":4,"state":"dropped"}`, j.ch, j.pubHex))
	j.now = j.now.Add(time.Minute)
	if st := j.state(); st != policy.FeedDropped {
		t.Errorf("stopped, stale: %v", st)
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

// overCap is a channels member past MaxFeedChannels, the registered
// channel among them, funded.
func (j *judgeRig) overCap() []string {
	out := make([]string, 0, policy.MaxFeedChannels+1)
	out = append(out, chanEntry(j.ch, j.pubHex, "funded"))
	for i := 0; len(out) <= policy.MaxFeedChannels; i++ {
		out = append(out, chanEntry(fmt.Sprintf("%064x", i), j.pubHex, "funded"))
	}
	return out
}

// TestChannelJudgeOverCap: a feed whose channels member is past the cap
// cannot vouch for any channel. The channels of the last feed that could
// are kept, aging from its generated_at: a stop holds, a funded sender
// stays funded within the window and is then slowed, never lifted by the
// oversized feed (which lists the channel funded).
func TestChannelJudgeOverCap(t *testing.T) {
	// With no earlier feed: no answer, slowed.
	j := newJudgeRig(t, 2000)
	j.apply(j.now, j.overCap()...)
	if st := j.state(); st != policy.FeedThrottled {
		t.Fatalf("over the cap, nothing before: %v", st)
	}

	// After a stop.
	j = newJudgeRig(t, 2000)
	j.apply(j.now, chanEntry(j.ch, j.pubHex, "dropped"))
	j.now = j.now.Add(time.Second)
	j.apply(j.now, j.overCap()...)
	if st := j.state(); st != policy.FeedDropped {
		t.Fatalf("over the cap after a stop: %v", st)
	}
	j.now = j.now.Add(3 * time.Second)
	j.apply(j.now, j.overCap()...)
	if st := j.state(); st != policy.FeedDropped {
		t.Fatalf("over the cap, aged, after a stop: %v", st)
	}

	// After funded: held for the window from that feed, then slowed.
	j = newJudgeRig(t, 2000)
	gen := j.now
	j.apply(gen, chanEntry(j.ch, j.pubHex, "funded"))
	j.now = gen.Add(time.Second)
	j.apply(j.now, j.overCap()...)
	if st := j.state(); st != policy.FeedFunded {
		t.Fatalf("over the cap within the window: %v", st)
	}
	j.now = gen.Add(3 * time.Second)
	j.apply(j.now, j.overCap()...)
	if st := j.state(); st != policy.FeedThrottled {
		t.Fatalf("over the cap past the window: %v", st)
	}
	// A readable feed vouches again.
	j.apply(j.now, chanEntry(j.ch, j.pubHex, "funded"))
	if st := j.state(); st != policy.FeedFunded {
		t.Fatalf("readable again: %v", st)
	}
}
