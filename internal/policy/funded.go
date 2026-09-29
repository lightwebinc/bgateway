package policy

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
)

// The funded rule (design section 3.2 step 6): the router forwards for a
// publisher only while that publisher's pay-per-flow channel is funded. The
// state comes from a funded-state feed that bflow's payee or verify-only
// agent serves (GET /v1/funded, or the same document written to a file).
// The seam is that JSON document, v 1; bgateway does not import bflow
// (docs/bflow-seam.md).
//
// Fail functional: a feed that goes stale or unreachable changes nothing at
// once. The last known state holds for the credit window; past it every
// publisher is throttled (never dropped for an outage alone, never funded
// without a feed). Before the first feed arrives every publisher is
// throttled under the rule's own throttle.

// FundedRule is the policy document's "funded" member.
type FundedRule struct {
	// Unknown is the state of a publisher the feed does not list: "dropped"
	// (the default: no channel, no forwarding), "throttled" or "funded".
	Unknown string `json:"unknown"`
	// CreditWindowMs is how long the last known feed holds while the feed
	// is stale or unreachable. Zero takes the feed's own credit_window_ms,
	// or DefaultCreditWindow when the feed carries none.
	CreditWindowMs uint64 `json:"credit_window_ms"`
	// Throttle is the token bucket a throttled publisher gets before the
	// first feed arrives (a feed's own throttle replaces it). Absent, it is
	// one packet and one MTU per second.
	Throttle *FeedThrottle `json:"throttle,omitempty"`
}

// FeedThrottle is the feed's token bucket for a throttled publisher.
type FeedThrottle struct {
	BytesPerSecond   uint64 `json:"bytes_per_second"`
	PacketsPerSecond uint64 `json:"packets_per_second"`
}

// FeedState is one publisher's state in the feed.
type FeedState uint8

// Feed states: the feed's vocabulary (bflow enforce.Action).
const (
	FeedFunded FeedState = iota
	FeedThrottled
	FeedDropped
)

func (s FeedState) String() string {
	switch s {
	case FeedFunded:
		return "funded"
	case FeedThrottled:
		return "throttled"
	case FeedDropped:
		return "dropped"
	}
	return "invalid"
}

func parseFeedState(s string) (FeedState, error) {
	switch s {
	case "funded":
		return FeedFunded, nil
	case "throttled":
		return FeedThrottled, nil
	case "dropped":
		return FeedDropped, nil
	}
	return 0, fmt.Errorf("state %q is not funded, throttled or dropped", s)
}

// Bounds on a feed document, checked before it is decoded.
const (
	// MaxFeedBytes bounds a feed document (bflow enforce.FeedLimits).
	MaxFeedBytes = 8 << 20
	// MaxFeedPublishers bounds the publishers a feed may list.
	MaxFeedPublishers = 1 << 16
	// MaxCreditWindow bounds a credit window, from the rule or the feed.
	MaxCreditWindow = 24 * time.Hour
	// DefaultCreditWindow applies when neither the rule nor the feed names
	// one.
	DefaultCreditWindow = time.Minute
	// FeedVersion is the feed's v.
	FeedVersion = 1

	maxFeedDepth   = 4
	maxFeedMembers = 1 << 18
	feedTimeLayout = "2006-01-02T15:04:05Z"
)

// Errors a feed consumer may test for.
var (
	ErrFeed          = errors.New("policy: invalid funded-state feed")
	ErrFeedStale     = errors.New("policy: funded-state feed is older than the credit window")
	ErrFeedRegressed = errors.New("policy: funded-state feed is older than the one held")
)

// Feed is a decoded funded-state feed: only what the router reads.
type Feed struct {
	GeneratedAt  time.Time
	CreditWindow time.Duration // zero when the feed names none
	Throttle     FeedThrottle
	Publishers   map[[33]byte]FeedState
}

type feedDoc struct {
	CreditWindowMS uint64               `json:"credit_window_ms"`
	GeneratedAt    string               `json:"generated_at"`
	Publishers     map[string]feedEntry `json:"publishers"`
	Throttle       FeedThrottle         `json:"throttle"`
	V              uint64               `json:"v"`
}

type feedEntry struct {
	Since string `json:"since"`
	State string `json:"state"`
}

// ParseFeed decodes a funded-state feed document. The byte bound comes
// first, then a token scan that bounds depth and members and refuses
// duplicate keys (including keys equal under case folding, which
// encoding/json would merge), floats and trailing data, and only then the
// typed decode. Every publisher key must be 66 lowercase hex characters of a
// compressed key the strict secp256k1 parser accepts (it refuses x >= p,
// which go-sdk v1.5.2 lets through).
func ParseFeed(data []byte) (*Feed, error) {
	if len(data) > MaxFeedBytes {
		return nil, fmt.Errorf("%w: %d bytes, at most %d", ErrFeed, len(data), MaxFeedBytes)
	}
	if err := scanJSON(data, maxFeedDepth, maxFeedMembers); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrFeed, err)
	}
	var d feedDoc
	if err := json.Unmarshal(data, &d); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrFeed, err)
	}
	if d.V != FeedVersion {
		return nil, fmt.Errorf("%w: v %d, want %d", ErrFeed, d.V, FeedVersion)
	}
	if len(d.Publishers) > MaxFeedPublishers {
		return nil, fmt.Errorf("%w: %d publishers, at most %d", ErrFeed, len(d.Publishers), MaxFeedPublishers)
	}
	gen, err := time.Parse(feedTimeLayout, d.GeneratedAt)
	if err != nil {
		return nil, fmt.Errorf("%w: generated_at %q", ErrFeed, d.GeneratedAt)
	}
	if d.CreditWindowMS > uint64(MaxCreditWindow/time.Millisecond) {
		return nil, fmt.Errorf("%w: credit_window_ms %d", ErrFeed, d.CreditWindowMS)
	}
	f := &Feed{
		GeneratedAt:  gen,
		CreditWindow: time.Duration(d.CreditWindowMS) * time.Millisecond,
		Throttle:     d.Throttle,
		Publishers:   make(map[[33]byte]FeedState, len(d.Publishers)),
	}
	for k, e := range d.Publishers {
		pub, err := parseFeedKey(k)
		if err != nil {
			return nil, fmt.Errorf("%w: publisher: %v", ErrFeed, err)
		}
		st, err := parseFeedState(e.State)
		if err != nil {
			return nil, fmt.Errorf("%w: publisher %s: %v", ErrFeed, k, err)
		}
		f.Publishers[pub] = st
	}
	return f, nil
}

// parseFeedKey reads a publisher key: 66 lowercase hex characters, a
// compressed point the strict parser accepts.
func parseFeedKey(s string) ([33]byte, error) {
	var out [33]byte
	if len(s) != 66 || strings.ToLower(s) != s {
		return out, fmt.Errorf("key %.70q is not 66 lowercase hex characters", s)
	}
	if _, err := hex.Decode(out[:], []byte(s)); err != nil {
		return out, fmt.Errorf("key %q: %v", s, err)
	}
	if _, err := secp256k1.ParsePubKey(out[:]); err != nil {
		return out, fmt.Errorf("key %q: %v", s, err)
	}
	return out, nil
}

type scanFrame struct {
	obj     bool
	wantKey bool
	keys    map[string]struct{}
}

// scanJSON walks one JSON value token by token, bounding depth and members
// before anything is built, refusing duplicate keys under case folding,
// non-integer numbers and trailing data.
func scanJSON(data []byte, maxDepth, maxMembers int) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var stack []*scanFrame
	members := 0
	valueDone := func() {
		if n := len(stack); n > 0 && stack[n-1].obj {
			stack[n-1].wantKey = true
		}
	}
	for started := false; !started || len(stack) > 0; started = true {
		tok, err := dec.Token()
		if err != nil {
			return err
		}
		switch t := tok.(type) {
		case json.Delim:
			switch t {
			case '{', '[':
				if len(stack) >= maxDepth {
					return fmt.Errorf("deeper than %d", maxDepth)
				}
				fr := &scanFrame{obj: t == '{', wantKey: t == '{'}
				if fr.obj {
					fr.keys = map[string]struct{}{}
				}
				stack = append(stack, fr)
			default:
				stack = stack[:len(stack)-1]
				valueDone()
			}
		default:
			if n := len(stack); n > 0 && stack[n-1].obj && stack[n-1].wantKey {
				k, _ := t.(string)
				fk := strings.ToLower(k)
				if _, dup := stack[n-1].keys[fk]; dup {
					return fmt.Errorf("duplicate key %.70q", k)
				}
				if members++; members > maxMembers {
					return fmt.Errorf("more than %d members", maxMembers)
				}
				stack[n-1].keys[fk] = struct{}{}
				stack[n-1].wantKey = false
				continue
			}
			if num, ok := t.(json.Number); ok && strings.ContainsAny(string(num), ".eE") {
				return fmt.Errorf("number %.40s is not an integer", num)
			}
			if len(stack) == 0 {
				return errors.New("not an object")
			}
			valueDone()
		}
	}
	if _, err := dec.Token(); err != io.EOF {
		return errors.New("trailing data after the document")
	}
	return nil
}

// Funded holds the last feed the router applied and answers the funded
// rule. Safe for concurrent use.
type Funded struct {
	mu      sync.Mutex
	unknown FeedState
	window  time.Duration // from the rule; zero defers to the feed
	mtu     int
	pre     FeedThrottle // before the first feed
	feed    *Feed
	applied time.Time
	lim     *limiter
	limFor  FeedThrottle
	limSet  bool
}

func newFunded(r FundedRule, mtu int) (*Funded, error) {
	f := &Funded{mtu: mtu, unknown: FeedDropped}
	if r.Unknown != "" {
		st, err := parseFeedState(r.Unknown)
		if err != nil {
			return nil, fmt.Errorf("policy: funded.unknown: %v", err)
		}
		f.unknown = st
	}
	if r.CreditWindowMs > uint64(MaxCreditWindow/time.Millisecond) {
		return nil, fmt.Errorf("policy: funded.credit_window_ms %d is above %v", r.CreditWindowMs, MaxCreditWindow)
	}
	f.window = time.Duration(r.CreditWindowMs) * time.Millisecond
	f.pre = FeedThrottle{BytesPerSecond: uint64(mtu), PacketsPerSecond: 1}
	if r.Throttle != nil {
		f.pre = *r.Throttle
	}
	return f, nil
}

// windowLocked is the credit window in force.
func (f *Funded) windowLocked(feed *Feed) time.Duration {
	switch {
	case f.window > 0:
		return f.window
	case feed != nil && feed.CreditWindow > 0:
		return feed.CreditWindow
	}
	return DefaultCreditWindow
}

// Apply installs a feed read at now. A feed generated longer than the
// credit window ago is refused (ErrFeedStale: a file whose writer died
// keeps parsing but must not keep the state fresh), and so is one older than
// the feed held (ErrFeedRegressed). A refused feed changes nothing.
func (f *Funded) Apply(feed *Feed, now time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.feed != nil && feed.GeneratedAt.Before(f.feed.GeneratedAt) {
		return fmt.Errorf("%w: generated %s, held %s", ErrFeedRegressed, feed.GeneratedAt.Format(feedTimeLayout), f.feed.GeneratedAt.Format(feedTimeLayout))
	}
	// generated_at has whole seconds: allow one more second of age.
	if age := now.Sub(feed.GeneratedAt); age > f.windowLocked(feed)+time.Second {
		return fmt.Errorf("%w: generated %v ago", ErrFeedStale, age.Truncate(time.Millisecond))
	}
	f.feed, f.applied = feed, now
	return nil
}

func (f *Funded) staleLocked(now time.Time) bool {
	return f.feed == nil || now.Sub(f.applied) > f.windowLocked(f.feed)
}

// State is the publisher's state at now: the feed's entry (or the rule's
// unknown state) while the feed is fresh or within its credit window, and
// throttled once the window has passed or before any feed.
func (f *Funded) State(pub [33]byte, now time.Time) FeedState {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.staleLocked(now) {
		return FeedThrottled
	}
	if st, ok := f.feed.Publishers[pub]; ok {
		return st
	}
	return f.unknown
}

// take spends n bytes and one packet of pub's throttle bucket. A throttle
// of zero bytes and zero packets passes nothing.
func (f *Funded) take(pub [33]byte, n int, now time.Time) bool {
	f.mu.Lock()
	th := f.pre
	if f.feed != nil {
		th = f.feed.Throttle
	}
	if !f.limSet || th != f.limFor {
		f.lim, f.limFor, f.limSet = nil, th, true
		if th.BytesPerSecond > 0 || th.PacketsPerSecond > 0 {
			f.lim = newLimiter(RateRule{PacketsPerSecond: float64(th.PacketsPerSecond), BytesPerSecond: float64(th.BytesPerSecond)}, f.mtu)
		}
	}
	lim := f.lim
	f.mu.Unlock()
	return lim != nil && lim.take(pub, n, now)
}

// FundedStatus is what the router exports about the feed.
type FundedStatus struct {
	Have        bool
	GeneratedAt time.Time
	Age         time.Duration // since the last applied feed
	Window      time.Duration
	Stale       bool
	Throttle    FeedThrottle
	Counts      [3]int // publishers per FeedState in the feed held
}

// Status reports the feed held at now.
func (f *Funded) Status(now time.Time) FundedStatus {
	f.mu.Lock()
	defer f.mu.Unlock()
	st := FundedStatus{Have: f.feed != nil, Window: f.windowLocked(f.feed), Stale: f.staleLocked(now), Throttle: f.pre}
	if f.feed != nil {
		st.GeneratedAt, st.Age, st.Throttle = f.feed.GeneratedAt, now.Sub(f.applied), f.feed.Throttle
		for _, s := range f.feed.Publishers {
			if int(s) < len(st.Counts) {
				st.Counts[s]++
			}
		}
	}
	return st
}
