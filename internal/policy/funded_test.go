package policy

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bgateway/internal/policy/packet"
)

// feedDocFor builds a feed document naming pub in state st.
func feedDocFor(gen time.Time, windowMs uint64, bps, pps uint64, entries map[[33]byte]string) string {
	var pubs []string
	for k, st := range entries {
		pubs = append(pubs, fmt.Sprintf(`%q:{"since":"2026-09-28T00:00:00Z","state":%q}`, hexKey(k), st))
	}
	return fmt.Sprintf(`{"credit_window_ms":%d,"generated_at":%q,"payers":{},"publishers":{%s},"subjects":{},"throttle":{"bytes_per_second":%d,"packets_per_second":%d},"v":1}`,
		windowMs, gen.UTC().Format(feedTimeLayout), strings.Join(pubs, ","), bps, pps)
}

func TestParseFeedGolden(t *testing.T) {
	// The golden is bflow's internal/enforce/testdata/feed-v1.json, copied:
	// the seam is this document, not a Go import.
	raw, err := os.ReadFile("testdata/bflow-feed-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	f, err := ParseFeed(raw)
	if err != nil {
		t.Fatal(err)
	}
	pub, err := parseFeedKey("02c52ad140685d95edd46819b4fcea6cf852bf67547e98d24c81aab51e920c97a2")
	if err != nil {
		t.Fatal(err)
	}
	if len(f.Publishers) != 1 || f.Publishers[pub] != FeedThrottled {
		t.Fatalf("publishers %v", f.Publishers)
	}
	if f.CreditWindow != time.Minute || f.Throttle != (FeedThrottle{BytesPerSecond: 125000, PacketsPerSecond: 100}) {
		t.Fatalf("window %v throttle %+v", f.CreditWindow, f.Throttle)
	}
	if got := f.GeneratedAt.Format(feedTimeLayout); got != "2026-09-28T00:00:00Z" {
		t.Fatalf("generated_at %s", got)
	}
}

func TestParseFeedRefuses(t *testing.T) {
	gen := time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)
	good := feedDocFor(gen, 1000, 1, 1, map[[33]byte]string{pubA: "funded"})
	if _, err := ParseFeed([]byte(good)); err != nil {
		t.Fatal(err)
	}
	a := hexKey(pubA)
	cases := map[string]string{
		"duplicate key":        strings.Replace(good, `"v":1}`, `"v":1,"v":1}`, 1),
		"case-fold key":        strings.Replace(good, `"v":1}`, `"v":1,"Publishers":{}}`, 1),
		"version":              strings.Replace(good, `"v":1}`, `"v":2}`, 1),
		"float":                strings.Replace(good, `"credit_window_ms":1000`, `"credit_window_ms":1e3`, 1),
		"trailing":             good + "{}",
		"not an object":        `[1]`,
		"scalar":               `7`,
		"deep":                 strings.Replace(good, `"payers":{}`, `"payers":{"a":{"b":{"c":{}}}}`, 1),
		"state":                strings.Replace(good, `"funded"`, `"lapsed"`, 1),
		"uppercase key":        strings.Replace(good, a, strings.ToUpper(a), 1),
		"short key":            strings.Replace(good, a, a[:64], 1),
		"x not below p":        strings.Replace(good, a, "02"+strings.Repeat("ff", 32), 1),
		"uncompressed prefix":  strings.Replace(good, a, "04"+a[2:], 1),
		"generated_at":         strings.Replace(good, `"generated_at":"2026-09-28T00:00:00Z"`, `"generated_at":"2026-09-28 00:00:00"`, 1),
		"credit window":        strings.Replace(good, `"credit_window_ms":1000`, `"credit_window_ms":99999999999`, 1),
		"too large":            `{"v":1,"x":"` + strings.Repeat("a", MaxFeedBytes) + `"}`,
		"negative throttle":    strings.Replace(good, `"bytes_per_second":1`, `"bytes_per_second":-1`, 1),
		"unterminated":         good[:len(good)-1],
		"string for throttle":  strings.Replace(good, `"bytes_per_second":1`, `"bytes_per_second":"1"`, 1),
		"duplicate publishers": strings.Replace(good, `"publishers":{`, `"publishers":{"`+a+`":{"since":"x","state":"dropped"},`, 1),
	}
	for name, d := range cases {
		if _, err := ParseFeed([]byte(d)); !errors.Is(err, ErrFeed) {
			t.Errorf("%s: err %v, want ErrFeed", name, err)
		}
	}
}

func TestFundedStates(t *testing.T) {
	f, err := newFunded(FundedRule{CreditWindowMs: 2000}, 1280)
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)
	// No feed yet: every publisher is throttled, under the rule's trickle.
	if st := f.State(pubA, t0); st != FeedThrottled {
		t.Fatalf("before any feed: %v", st)
	}
	feed, err := ParseFeed([]byte(feedDocFor(t0, 60_000, 0, 0, map[[33]byte]string{pubA: "funded", pubB: "dropped"})))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Apply(feed, t0); err != nil {
		t.Fatal(err)
	}
	unknown := key("policy publisher unknown")
	for _, c := range []struct {
		pub  [33]byte
		want FeedState
	}{{pubA, FeedFunded}, {pubB, FeedDropped}, {unknown, FeedDropped}} {
		if st := f.State(c.pub, t0.Add(time.Second)); st != c.want {
			t.Errorf("fresh %x: %v, want %v", c.pub[:4], st, c.want)
		}
	}
	// The rule's window (2 s) wins over the feed's (60 s). Within it (plus
	// the whole-second rounding of generated_at) the last known state
	// holds; past it a funded publisher is throttled, and a dropped one
	// (listed, or unknown under the rule's unknown "dropped") stays dropped:
	// staleness never lifts a stop.
	if st := f.State(pubB, t0.Add(3*time.Second)); st != FeedDropped {
		t.Fatalf("within the window: %v", st)
	}
	for _, c := range []struct {
		pub  [33]byte
		want FeedState
	}{{pubA, FeedThrottled}, {pubB, FeedDropped}, {unknown, FeedDropped}} {
		if st := f.State(c.pub, t0.Add(3*time.Second+time.Millisecond)); st != c.want {
			t.Fatalf("past the window %x: %v, want %v", c.pub[:4], st, c.want)
		}
	}
	// A regressed feed and a stale document change nothing.
	old, _ := ParseFeed([]byte(feedDocFor(t0.Add(-time.Second), 0, 0, 0, nil)))
	if err := f.Apply(old, t0.Add(time.Second)); !errors.Is(err, ErrFeedRegressed) {
		t.Fatalf("regressed: %v", err)
	}
	if err := f.Apply(feed, t0.Add(10*time.Second)); !errors.Is(err, ErrFeedStale) {
		t.Fatalf("stale document: %v", err)
	}
	if st := f.Status(t0.Add(10 * time.Second)); !st.Stale || !st.Have || st.Counts != [3]int{1, 0, 1} {
		t.Fatalf("status %+v", st)
	}
	// A fresh feed recovers at once.
	fresh, _ := ParseFeed([]byte(feedDocFor(t0.Add(10*time.Second), 0, 0, 0, map[[33]byte]string{pubA: "funded"})))
	if err := f.Apply(fresh, t0.Add(10*time.Second)); err != nil {
		t.Fatal(err)
	}
	if st := f.State(pubA, t0.Add(10*time.Second)); st != FeedFunded {
		t.Fatalf("recovered: %v", st)
	}
	// The feed's throttle of zero passes nothing.
	if f.take(pubA, 1, t0.Add(10*time.Second)) {
		t.Fatal("a zero throttle passed a packet")
	}
}

func TestFundedRuleParse(t *testing.T) {
	for _, bad := range []string{
		`"funded": {"unknown": "lapsed"}`,
		`"funded": {"credit_window_ms": 999999999999}`,
		`"funded": {"extra": 1}`,
	} {
		d := doc(func(s string) string { return strings.Replace(s, `"mtu": 1400,`, `"mtu": 1400, `+bad+`,`, 1) })
		if _, err := Parse([]byte(d), certs{}); err == nil {
			t.Errorf("%s: accepted", bad)
		}
	}
	p := mustParse(t, doc(nil), certs{})
	if p.Funded() != nil {
		t.Fatal("a policy with no funded rule has one")
	}
	q := mustParse(t, doc(func(s string) string {
		return strings.Replace(s, `"mtu": 1400,`, `"mtu": 1400, "funded": {"unknown": "throttled"},`, 1)
	}), certs{})
	if q.Funded() == nil || q.ID() == p.ID() {
		t.Fatal("funded rule or policy id")
	}
}

func TestDecideFunded(t *testing.T) {
	p := mustParse(t, doc(func(s string) string {
		return strings.Replace(s, `"mtu": 1400,`, `"mtu": 1400, "funded": {"credit_window_ms": 5000},`, 1)
	}), certs{})
	t0 := time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)
	now := t0
	p.SetClock(func() time.Time { return now })
	pkt := packet.BuildUDP(ap("[2001:db8:1::1]:1"), ap("[2001:db8:2::1]:5000"), 64, make([]byte, 100))
	apply := func(st string, bps, pps uint64) {
		t.Helper()
		f, err := ParseFeed([]byte(feedDocFor(now, 0, bps, pps, map[[33]byte]string{pubA: st})))
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Funded().Apply(f, now); err != nil {
			t.Fatal(err)
		}
	}
	apply("funded", 0, 0)
	if d := p.Decide(batch(pubA, pkt, pkt, pkt)); d.Allowed() != 3 {
		t.Fatalf("funded: %d allowed", d.Allowed())
	}
	apply("dropped", 0, 0)
	d := p.Decide(batch(pubA, pkt, pkt))
	if d.Action != ActionDrop || d.Reason != ReasonUnfunded || p.Dropped(ReasonUnfunded) != 2 {
		t.Fatalf("dropped: %+v, counted %d", d, p.Dropped(ReasonUnfunded))
	}
	// Throttled: the feed's bucket, one packet per second.
	apply("throttled", 100_000, 1)
	d = p.Decide(batch(pubA, pkt, pkt, pkt))
	if d.Allowed() != 1 || d.Packets[1].Reason != ReasonUnfundedThrottle || p.Dropped(ReasonUnfundedThrottle) != 2 {
		t.Fatalf("throttled: %d allowed, %+v", d.Allowed(), d.Packets)
	}
	now = now.Add(time.Second)
	apply("throttled", 100_000, 1)
	if d := p.Decide(batch(pubA, pkt, pkt)); d.Allowed() != 1 {
		t.Fatalf("throttle refill: %d allowed", d.Allowed())
	}
	// A throttled publisher whose feed went silent stays throttled past
	// the credit window; a dropped one stays dropped (a stop is never
	// lifted by staleness) until a fresh feed shows it funded.
	apply("dropped", 100_000, 1)
	now = now.Add(6*time.Second + time.Millisecond)
	if d := p.Decide(batch(pubA, pkt)); d.Allowed() != 0 || d.Reason != ReasonUnfunded {
		t.Fatalf("outage past the window: %+v", d)
	}
	apply("funded", 100_000, 1)
	if d := p.Decide(batch(pubA, pkt)); d.Allowed() != 1 {
		t.Fatalf("funded again: %+v", d)
	}
	apply("throttled", 100_000, 1)
	now = now.Add(6*time.Second + time.Millisecond)
	if d := p.Decide(batch(pubA, pkt)); d.Allowed() != 1 {
		t.Fatalf("throttled through an outage: %+v", d)
	}
	if Reason(ReasonUnfunded).String() != "unfunded" || ReasonUnfundedThrottle.String() != "unfunded_throttle" {
		t.Fatal("reason names")
	}
}

func FuzzParseFeed(f *testing.F) {
	if raw, err := os.ReadFile("testdata/bflow-feed-v1.json"); err == nil {
		f.Add(raw)
	}
	f.Add([]byte(`{"v":1,"generated_at":"2026-09-28T00:00:00Z","publishers":{}}`))
	f.Fuzz(func(t *testing.T, data []byte) {
		feed, err := ParseFeed(data)
		if err != nil {
			return
		}
		if len(feed.Publishers) > MaxFeedPublishers || feed.CreditWindow > MaxCreditWindow {
			t.Fatalf("bounds not held: %d publishers, window %v", len(feed.Publishers), feed.CreditWindow)
		}
	})
}

// A feed generated in the future is refused and never pins the state; a
// held feed the clock has fallen behind (a step back) counts as stale, and
// then an older, genuine feed is accepted.
func TestFundedFutureFeed(t *testing.T) {
	f, err := newFunded(FundedRule{CreditWindowMs: 5000}, 1280)
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)
	feedAt := func(gen time.Time, st string) *Feed {
		t.Helper()
		fd, err := ParseFeed([]byte(feedDocFor(gen, 0, 1, 1, map[[33]byte]string{pubA: st})))
		if err != nil {
			t.Fatal(err)
		}
		return fd
	}
	if err := f.Apply(feedAt(t0.Add(time.Hour), "dropped"), t0); !errors.Is(err, ErrFeedFuture) {
		t.Fatalf("future feed: %v", err)
	}
	// Within the skew (a writer whose clock is a little ahead) is accepted.
	if err := f.Apply(feedAt(t0.Add(time.Second), "funded"), t0); err != nil {
		t.Fatalf("within the skew: %v", err)
	}
	for i := 1; i <= 3; i++ {
		now := t0.Add(time.Duration(i) * 10 * time.Second)
		if err := f.Apply(feedAt(now, "funded"), now); err != nil {
			t.Fatalf("genuine feed %d: %v", i, err)
		}
		if st := f.State(pubA, now); st != FeedFunded {
			t.Fatalf("genuine feed %d: %v", i, st)
		}
	}
	// The router's clock steps back an hour: the held feed is an hour
	// ahead, so it is stale, and the older genuine feed is not refused as
	// regressed.
	back := t0.Add(-time.Hour)
	if st := f.State(pubA, back); st != FeedThrottled {
		t.Fatalf("held feed ahead of the clock: %v", st)
	}
	if err := f.Apply(feedAt(back, "funded"), back); err != nil {
		t.Fatalf("after a clock step back: %v", err)
	}
	if st := f.State(pubA, back); st != FeedFunded {
		t.Fatalf("after a clock step back: %v", st)
	}
}

// A document whose writer died, re-read every second, holds the state for
// one credit window (plus the rounding) from its generated_at, not longer:
// past it a funded publisher is throttled; a dropped one stays dropped.
func TestFundedStaleFileHoldsOneWindow(t *testing.T) {
	f, err := newFunded(FundedRule{CreditWindowMs: 5000}, 1280)
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)
	fd, err := ParseFeed([]byte(feedDocFor(t0, 0, 1, 1, map[[33]byte]string{pubA: "funded", pubB: "dropped"})))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i <= 12; i++ {
		now := t0.Add(time.Duration(i) * time.Second)
		_ = f.Apply(fd, now)
		want := FeedFunded
		if i > 6 { // 5 s window + 1 s rounding
			want = FeedThrottled
		}
		if st := f.State(pubA, now); st != want {
			t.Fatalf("t+%ds: %v, want %v", i, st, want)
		}
		if st := f.State(pubB, now); st != FeedDropped {
			t.Fatalf("t+%ds: a stop lifted: %v", i, st)
		}
	}
	if st := f.Status(t0.Add(12 * time.Second)); !st.Stale || st.Age != 12*time.Second {
		t.Fatalf("status %+v", st)
	}
}

// Past the credit window the bucket is never smaller than the rule's own
// throttle, so a held feed's throttle of zero does not cut every publisher
// off during an outage; a fresh feed's zero throttle still passes nothing.
func TestFundedStaleThrottleFloor(t *testing.T) {
	f, err := newFunded(FundedRule{CreditWindowMs: 2000, Throttle: &FeedThrottle{BytesPerSecond: 10_000, PacketsPerSecond: 10}}, 1280)
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)
	fd, err := ParseFeed([]byte(feedDocFor(t0, 0, 0, 0, map[[33]byte]string{pubA: "throttled"})))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Apply(fd, t0); err != nil {
		t.Fatal(err)
	}
	if f.take(pubA, 1, t0) {
		t.Fatal("a fresh zero throttle passed a packet")
	}
	late := t0.Add(10 * time.Second)
	if st := f.State(pubA, late); st != FeedThrottled {
		t.Fatalf("past the window: %v", st)
	}
	if !f.take(pubA, 100, late) {
		t.Fatal("past the window the rule's throttle passed nothing")
	}
	if st := f.Status(late); st.Throttle != (FeedThrottle{BytesPerSecond: 10_000, PacketsPerSecond: 10}) {
		t.Fatalf("status throttle %+v", st.Throttle)
	}
}

// Keys equal under encoding/json's Unicode folding are duplicates: U+017F
// (long s) folds to s and U+212A (Kelvin sign) to k.
func TestParseFeedUnicodeFoldDuplicate(t *testing.T) {
	gen := time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)
	good := feedDocFor(gen, 1000, 1, 1, map[[33]byte]string{pubA: "dropped"})
	for name, d := range map[string]string{
		"long s":       strings.Replace(good, `"state":"dropped"`, `"state":"dropped","\u017ftate":"funded"`, 1),
		"long s raw":   strings.Replace(good, `"state":"dropped"`, `"state":"dropped","ſtate":"funded"`, 1),
		"kelvin":       strings.Replace(good, `"throttle":{`, `"Keep":1,"keep":2,"throttle":{`, 1),
		"member ascii": strings.Replace(good, `"v":1}`, `"v":1,"V":1}`, 1),
	} {
		if _, err := ParseFeed([]byte(d)); !errors.Is(err, ErrFeed) {
			t.Errorf("%s: err %v, want ErrFeed", name, err)
		}
	}
	if foldKey("s\\tate") == foldKey("state") || foldKey("ſtate") != foldKey("STATE") || foldKey("K") != foldKey("k") {
		t.Fatal("foldKey")
	}
}

// BEEF-through forwards the object whole, so a throttled publisher's
// bucket is spent for the whole object before the action is returned: an
// object the bucket cannot pass is refused outright, never forwarded with
// per-packet verdicts the router ignores. The same holds for the rate rule.
func TestDecideFundedBEEFThrough(t *testing.T) {
	p := mustParse(t, doc(func(s string) string {
		s = strings.Replace(s, `"mtu": 1400,`, `"mtu": 1400, "funded": {"credit_window_ms": 5000},`, 1)
		return strings.Replace(s, `"mode": {"strip_emit": true}`, `"mode": {"strip_emit": false, "beef_through": ["peer"]}`, 1)
	}), certs{})
	t0 := time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)
	now := t0
	p.SetClock(func() time.Time { return now })
	pkt := packet.BuildUDP(ap("[2001:db8:1::1]:1"), ap("[2001:db8:2::1]:5000"), 64, make([]byte, 100))
	apply := func(st string, bps, pps uint64) {
		t.Helper()
		f, err := ParseFeed([]byte(feedDocFor(now, 0, bps, pps, map[[33]byte]string{pubA: st})))
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Funded().Apply(f, now); err != nil {
			t.Fatal(err)
		}
	}
	beef := func() *Batch { return batch(pubA, pkt, pkt, pkt, pkt) }
	apply("funded", 0, 0)
	if d := p.Decide(beef()); d.Action != ActionBEEFThrough || d.Allowed() != 4 {
		t.Fatalf("funded: %+v", d)
	}
	// Throttled at one packet per second: the first object passes (it
	// borrows the bucket down), the next four in the same second are
	// refused whole.
	apply("throttled", 1_000_000, 1)
	if d := p.Decide(beef()); d.Action != ActionBEEFThrough || d.Allowed() != 4 {
		t.Fatalf("throttled, first object: %+v", d)
	}
	for i := 0; i < 4; i++ {
		d := p.Decide(beef())
		if d.Action != ActionDrop || d.Reason != ReasonUnfundedThrottle || d.Allowed() != 0 {
			t.Fatalf("throttled object %d: action %v reason %v allowed %d", i, d.Action, d.Reason, d.Allowed())
		}
	}
	if n := p.Dropped(ReasonUnfundedThrottle); n != 16 {
		t.Fatalf("counted %d unfunded_throttle drops, want 16", n)
	}
	// The debt of a 4-packet object at 1 pps refills in 4 s, then one
	// object passes again: the average rate holds.
	now = now.Add(2 * time.Second)
	apply("throttled", 1_000_000, 1)
	if d := p.Decide(beef()); d.Action != ActionDrop {
		t.Fatalf("still in debt: %+v", d)
	}
	now = now.Add(2 * time.Second)
	apply("throttled", 1_000_000, 1)
	if d := p.Decide(beef()); d.Action != ActionBEEFThrough {
		t.Fatalf("after the debt refilled: %+v", d)
	}
}

func TestParseFeedChannels(t *testing.T) {
	raw, err := os.ReadFile("testdata/bflow-feed-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	f, err := ParseFeed(raw)
	if err != nil {
		t.Fatal(err)
	}
	funded, _ := parseFeedKey("02540319a515c4f9133cc39774f82cdf5f63d03e54a4bf4d679fbcd1008112dec8")
	lapsed, _ := parseFeedKey("02a18943a025bdb7368315b16536c42b36681f8b9899475e30ff2726398e27c596")
	ab, _ := ParseChannelID(strings.Repeat("ab", 32))
	cd, _ := ParseChannelID(strings.Repeat("cd", 32))
	if len(f.Channels) != 2 || f.Channels[ab] != (FeedChannel{Payer: funded, Schema: "usage-v1", State: FeedFunded, StaleWindows: 1}) ||
		f.Channels[cd] != (FeedChannel{Payer: lapsed, Schema: ChannelSchema, State: FeedThrottled, StaleWindows: 1}) {
		t.Fatalf("channels %+v", f.Channels)
	}
}

// A bad entry in the channels member (or in payers, which the router does
// not read) is left out; it never refuses the document, which would make
// the feed stale and lift every stop.
func TestParseFeedBadChannelEntry(t *testing.T) {
	gen := time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)
	a := hexKey(pubA)
	entry := func(id, payer, state string) string {
		return fmt.Sprintf(`%q:{"gate":"x","payer":%q,"since":"x","state":%q}`, id, payer, state)
	}
	good := strings.Repeat("ab", 32)
	bad := []string{
		entry(strings.Repeat("CD", 32), a, "funded"),
		entry(strings.Repeat("ab", 31), a, "funded"),
		entry(strings.Repeat("01", 32), a[:64], "funded"),
		entry(strings.Repeat("02", 32), a, "lapsed"),
		fmt.Sprintf(`%q:{"gate":1,"payer":7,"since":"x","state":[]}`, strings.Repeat("03", 32)),
		fmt.Sprintf(`%q:"x"`, strings.Repeat("04", 32)),
	}
	chans := strings.Join(append([]string{entry(good, a, "funded")}, bad...), ",")
	doc := strings.Replace(feedDocFor(gen, 1000, 1, 1, map[[33]byte]string{pubB: "dropped"}), `"payers":{}`,
		`"channels":{`+chans+`},"payers":{"`+a[:10]+`":{"channels":"x","state":7}}`, 1)
	f, err := ParseFeed([]byte(doc))
	if err != nil {
		t.Fatalf("a bad entry refused the document: %v", err)
	}
	id, _ := ParseChannelID(good)
	if len(f.Channels) != 1 || f.Channels[id].State != FeedFunded || f.Publishers[pubB] != FeedDropped {
		t.Fatalf("channels %+v publishers %+v", f.Channels, f.Publishers)
	}
}

// Past MaxFeedChannels the channels member is not read (ChannelsOver); the
// rest of the document applies.
func TestParseFeedChannelsCap(t *testing.T) {
	gen := time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)
	a := hexKey(pubA)
	var b strings.Builder
	for i := 0; i <= MaxFeedChannels; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `"%064x":{"gate":"funded","payer":%q,"since":"x","state":"funded"}`, i, a)
	}
	doc := strings.Replace(feedDocFor(gen, 1000, 1, 1, map[[33]byte]string{pubB: "dropped"}), `"payers":{}`,
		`"channels":{`+b.String()+`},"payers":{}`, 1)
	f, err := ParseFeed([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	if len(f.Channels) != 0 || !f.ChannelsOver || f.Publishers[pubB] != FeedDropped {
		t.Fatalf("over the cap: %d channels, over %v", len(f.Channels), f.ChannelsOver)
	}
}

func TestFundedChannels(t *testing.T) {
	ch := strings.Repeat("ab", 32)
	for _, bad := range []map[string]string{
		{hexKey(pubA): strings.Repeat("ab", 31)},
		{hexKey(pubA)[:64]: ch},
	} {
		if _, err := newFunded(FundedRule{Channels: bad}, 1280); err == nil {
			t.Errorf("%v accepted", bad)
		}
	}
	f, err := newFunded(FundedRule{Channels: map[string]string{hexKey(pubA): ch}}, 1280)
	if err != nil {
		t.Fatal(err)
	}
	if f.Channels() != 1 {
		t.Fatalf("channels %d", f.Channels())
	}
	t0 := time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)
	feed, _ := ParseFeed([]byte(feedDocFor(t0, 60_000, 0, 0, map[[33]byte]string{pubA: "funded", pubB: "funded"})))
	if err := f.Apply(feed, t0); err != nil {
		t.Fatal(err)
	}
	// Registered with no judge: slowed, whatever the publishers member says.
	if st := f.State(pubA, t0); st != FeedThrottled {
		t.Fatalf("no judge: %v", st)
	}
	id, _ := ParseChannelID(ch)
	var asked [32]byte
	// The judge is asked outside the rule's lock: it may read the feed.
	f.SetJudge(func(pub [33]byte, c [32]byte) FeedState {
		asked = c
		if a := f.Payer(pub, c); !a.Have || a.Listed {
			t.Errorf("payer answer %+v", a)
		}
		return FeedDropped
	})
	if st := f.State(pubA, t0); st != FeedDropped || asked != id {
		t.Fatalf("judge: %v asked %x", st, asked)
	}
	// An unregistered publisher reads the publishers member as before.
	if st := f.State(pubB, t0); st != FeedFunded {
		t.Fatalf("unregistered: %v", st)
	}
	if a := (&Funded{}).Payer(pubA, id); a.Have {
		t.Fatal("an answer with no feed")
	}
}

// Channels kept from an earlier feed (the later one lists too many to
// read) age under the earlier feed's credit window, not the later one's.
func TestFundedKeptChannelsWindow(t *testing.T) {
	ch := strings.Repeat("ab", 32)
	f, err := newFunded(FundedRule{Channels: map[string]string{hexKey(pubA): ch}}, 1280)
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)
	first := strings.Replace(feedDocFor(t0, 10_000, 1, 1, nil), `"payers":{}`,
		fmt.Sprintf(`"channels":{%q:{"payer":%q,"schema":"gateway-v1","stale_windows":4,"state":"funded"}},"payers":{}`, ch, hexKey(pubA)), 1)
	fa, err := ParseFeed([]byte(first))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Apply(fa, t0); err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for i := 0; i <= MaxFeedChannels; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `"%064x":{"payer":%q,"schema":"gateway-v1","state":"funded"}`, i, hexKey(pubA))
	}
	t1 := t0.Add(time.Second)
	over := strings.Replace(feedDocFor(t1, 86_400_000, 1, 1, nil), `"payers":{}`, `"channels":{`+b.String()+`},"payers":{}`, 1)
	fb, err := ParseFeed([]byte(over))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Apply(fb, t1); err != nil {
		t.Fatal(err)
	}
	id, _ := ParseChannelID(ch)
	a := f.Payer(pubA, id)
	if !a.Listed || !a.GeneratedAt.Equal(t0) || a.Window != 4*10*time.Second+feedRounding {
		t.Fatalf("kept channels: %+v", a)
	}
}
