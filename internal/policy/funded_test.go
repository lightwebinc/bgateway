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
	// The rule's window (2 s) wins over the feed's (60 s). Within it the
	// last known state holds; past it everyone is throttled, never dropped.
	if st := f.State(pubB, t0.Add(2*time.Second)); st != FeedDropped {
		t.Fatalf("within the window: %v", st)
	}
	for _, p := range [][33]byte{pubA, pubB, unknown} {
		if st := f.State(p, t0.Add(2*time.Second+time.Millisecond)); st != FeedThrottled {
			t.Fatalf("past the window: %v", st)
		}
	}
	// A regressed feed and a stale document change nothing.
	old, _ := ParseFeed([]byte(feedDocFor(t0.Add(-time.Second), 0, 0, 0, nil)))
	if err := f.Apply(old, t0.Add(3*time.Second)); !errors.Is(err, ErrFeedRegressed) {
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
	// A dropped publisher whose feed went silent is throttled once the
	// credit window passes: fail functional, never dropped on an outage.
	apply("dropped", 100_000, 1)
	now = now.Add(5*time.Second + time.Millisecond)
	if d := p.Decide(batch(pubA, pkt)); d.Allowed() != 1 {
		t.Fatalf("outage past the window: %+v", d)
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
