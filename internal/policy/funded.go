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
	"unicode"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
)

// The funded rule: the router forwards for a
// publisher only while that publisher's pay-per-flow channel is funded. The
// state comes from a funded-state feed that bflow's payee or verify-only
// agent serves (GET /v1/funded, or the same document written to a file).
// The seam is that JSON document, v 1; bgateway does not import bflow
// (docs/bflow-seam.md).
//
// Fail functional: a feed that goes stale or unreachable changes nothing at
// once. The last known state holds for the credit window, measured from the
// feed's own generated_at (plus one second for its whole-second rounding);
// past it every publisher is throttled (never newly dropped for an outage
// alone, never funded without a feed) under a bucket no smaller than the
// rule's own throttle, except one the last fresh feed stopped: staleness
// never lifts a stop, which holds until a fresh feed shows the publisher
// funded (ruling of 2026-12-23). Before the first feed arrives every
// publisher is throttled under the rule's own throttle.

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
	// Channels registers publishers that pay by a channel: publisher key
	// (66 lowercase hex) to the channel id it presents (64 lowercase hex).
	// The publisher key is the channel's payer key: one registration. A
	// registered publisher is judged by the door on its channel (SetJudge:
	// the feed's payers member), not by the feed's publishers member.
	Channels map[string]string `json:"channels,omitempty"`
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
	// MaxFeedChannels bounds the channels member: of a feed that lists
	// more the router cannot vouch for any channel, so it keeps the
	// channels of the last feed it could read them from, aging from that
	// feed's generated_at (stale in time: a stop holds, a funded sender is
	// slowed); the rest of the document still applies.
	MaxFeedChannels = 1 << 14
	// MaxRuleChannels bounds the channels a funded rule may register.
	MaxRuleChannels = 1 << 16
	// FeedVersion is the feed's v.
	FeedVersion = 1

	maxFeedDepth   = 4
	maxFeedMembers = 1 << 18
	feedTimeLayout = "2006-01-02T15:04:05Z"
	// feedRounding is generated_at's whole-second rounding: a feed may be
	// up to this much younger than its generated_at says.
	feedRounding = time.Second
	// MaxFeedSkew bounds how far in the future of the router's clock a
	// feed's generated_at may be. Past it the feed is refused (ErrFeedFuture),
	// and a held feed that far ahead of the clock (the clock stepped back)
	// counts as stale, so no document can pin the state.
	MaxFeedSkew = time.Second
)

// Errors a feed consumer may test for.
var (
	ErrFeed          = errors.New("policy: invalid funded-state feed")
	ErrFeedStale     = errors.New("policy: funded-state feed is older than the credit window")
	ErrFeedRegressed = errors.New("policy: funded-state feed is older than the one held")
	ErrFeedFuture    = errors.New("policy: funded-state feed is generated in the future")
)

// Feed is a decoded funded-state feed: only what the router reads.
type Feed struct {
	GeneratedAt  time.Time
	CreditWindow time.Duration // zero when the feed names none
	Throttle     FeedThrottle
	Publishers   map[[33]byte]FeedState
	// Channels is each channel's own payer and state (the feed's channels
	// member): what the door reads for a publisher that pays by a
	// registered channel. An entry that does not parse is left out, as if
	// the feed did not list it.
	Channels map[[32]byte]FeedChannel
	// ChannelsOver: the channels member listed more than MaxFeedChannels
	// and was not read.
	ChannelsOver bool
	// channelsAt is when the channels held were generated: GeneratedAt,
	// or, for a feed whose channels could not be read, the last feed's
	// that could (zero: none).
	channelsAt time.Time
	// channelsWindow is the credit window of the feed the channels held
	// came from, so that kept channels age under their own feed's window.
	channelsWindow time.Duration
}

// FeedChannel is one channel's entry in the feed.
type FeedChannel struct {
	Payer  [33]byte
	Schema string
	State  FeedState
	// StaleWindows is how many credit windows the channel's last known
	// state holds once the feed is stale (the contract's term): 1 to
	// MaxStaleWindows. An entry that names none, or a number outside the
	// range, holds one window.
	StaleWindows uint64
}

// MaxStaleWindows bounds a channel entry's stale_windows (bflow
// contract.MaxStaleWindows).
const MaxStaleWindows = 4

// ChannelSchema is the leaf schema of a channel that pays a router;
// LinkSchema that of a channel that pays for a link's carriage (a site's
// link meter, a transit station's).
const (
	ChannelSchema = "gateway-v1"
	LinkSchema    = "flow5-v1"
)

type feedDoc struct {
	CreditWindowMS uint64                     `json:"credit_window_ms"`
	GeneratedAt    string                     `json:"generated_at"`
	Channels       map[string]json.RawMessage `json:"channels"`
	Publishers     map[string]feedEntry       `json:"publishers"`
	Throttle       FeedThrottle               `json:"throttle"`
	V              uint64                     `json:"v"`
}

type feedEntry struct {
	Since string `json:"since"`
	State string `json:"state"`
}

// channelDoc is a channel's entry, decoded one entry at a time so that an
// entry that does not decode is left out rather than refusing the document.
type channelDoc struct {
	Payer  string `json:"payer"`
	Schema string `json:"schema"`
	State  string `json:"state"`
	// StaleWindows is absent from a feed that predates it.
	StaleWindows uint64 `json:"stale_windows"`
}

// ParseFeed decodes a funded-state feed document. The byte bound comes
// first, then a token scan that bounds depth and members and refuses
// duplicate keys (including keys equal under encoding/json's Unicode case
// folding, which it would merge), floats and trailing data, and only then the
// typed decode. Every publisher key must be 66 lowercase hex characters of a
// compressed key the strict secp256k1 parser accepts (it refuses x >= p,
// which go-sdk through v1.7.6 let through).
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
	f.channelsAt, f.channelsWindow = gen, f.CreditWindow
	if len(d.Channels) > MaxFeedChannels {
		f.ChannelsOver = true
	} else {
		f.Channels = parseFeedChannels(d.Channels)
	}
	return f, nil
}

// parseFeedChannels reads the channels member, leaving out each entry that
// does not parse (a channel id, a payer key or a state); past
// MaxFeedChannels it reads none (ParseFeed). A bad entry never refuses
// the document: that would make the feed stale for every publisher.
func parseFeedChannels(m map[string]json.RawMessage) map[[32]byte]FeedChannel {
	if len(m) == 0 {
		return nil
	}
	out := make(map[[32]byte]FeedChannel, len(m))
	for k, raw := range m {
		id, err := ParseChannelID(k)
		if err != nil {
			continue
		}
		var e channelDoc
		if json.Unmarshal(raw, &e) != nil {
			continue
		}
		pk, err := parseFeedKey(e.Payer)
		if err != nil {
			continue
		}
		st, err := parseFeedState(e.State)
		if err != nil {
			continue
		}
		sw := e.StaleWindows
		if sw < 1 || sw > MaxStaleWindows {
			sw = 1
		}
		out[id] = FeedChannel{Payer: pk, Schema: e.Schema, State: st, StaleWindows: sw}
	}
	return out
}

// ParseChannelID reads a channel id: 64 lowercase hex characters.
func ParseChannelID(s string) ([32]byte, error) {
	var out [32]byte
	if len(s) != 64 || strings.ToLower(s) != s {
		return out, fmt.Errorf("channel %.70q is not 64 lowercase hex characters", s)
	}
	if _, err := hex.Decode(out[:], []byte(s)); err != nil {
		return out, fmt.Errorf("channel %q: %v", s, err)
	}
	return out, nil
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

// foldKey folds a key the way encoding/json matches member names to fields:
// every rune to the smallest rune of its unicode.SimpleFold orbit, so
// "state", "STATE", "\u017ftate" (long s) and "\u212a" (Kelvin sign) against
// "k" fold alike.
func foldKey(k string) string {
	var b strings.Builder
	b.Grow(len(k))
	for _, r := range k {
		for {
			r2 := unicode.SimpleFold(r)
			if r2 <= r {
				r = r2
				break
			}
			r = r2
		}
		b.WriteRune(r)
	}
	return b.String()
}

// scanJSON walks one JSON value token by token, bounding depth and members
// before anything is built, refusing duplicate keys under encoding/json's
// case folding, non-integer numbers and trailing data.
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
				fk := foldKey(k)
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
	lim     *limiter
	limFor  FeedThrottle
	limSet  bool
	// channels is the rule's registrations; judge decides a registered
	// publisher on its channel (SetJudge).
	channels map[[33]byte][32]byte
	judge    func(pub [33]byte, channel [32]byte) FeedState
}

// NewFunded makes a funded rule standing alone, for a component that judges
// by the feed outside a policy document (a transit station's door). mtu
// sizes the throttle bucket's burst.
func NewFunded(r FundedRule, mtu int) (*Funded, error) { return newFunded(r, mtu) }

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
	if len(r.Channels) > MaxRuleChannels {
		return nil, fmt.Errorf("policy: funded.channels: %d, at most %d", len(r.Channels), MaxRuleChannels)
	}
	for k, c := range r.Channels {
		pub, err := parseFeedKey(k)
		if err != nil {
			return nil, fmt.Errorf("policy: funded.channels: %v", err)
		}
		id, err := ParseChannelID(c)
		if err != nil {
			return nil, fmt.Errorf("policy: funded.channels: publisher %s: %v", k, err)
		}
		if f.channels == nil {
			f.channels = map[[33]byte][32]byte{}
		}
		f.channels[pub] = id
	}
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

// Apply installs a feed read at now. A feed generated more than MaxFeedSkew
// in the future is refused (ErrFeedFuture), and so is one generated longer
// than the credit window ago (ErrFeedStale) and one older than a held feed
// that is still fresh (ErrFeedRegressed). A refused feed changes nothing.
// Freshness is always the feed's own generated_at, never when it was read,
// so re-reading a file whose writer died never keeps the state fresh.
func (f *Funded) Apply(feed *Feed, now time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	age := now.Sub(feed.GeneratedAt)
	if age < -MaxFeedSkew {
		return fmt.Errorf("%w: generated %s, %v ahead of the clock", ErrFeedFuture, feed.GeneratedAt.Format(feedTimeLayout), (-age).Truncate(time.Millisecond))
	}
	if age > f.windowLocked(feed)+feedRounding {
		return fmt.Errorf("%w: generated %v ago", ErrFeedStale, age.Truncate(time.Millisecond))
	}
	if f.feed != nil && feed.GeneratedAt.Before(f.feed.GeneratedAt) && !f.staleLocked(now) {
		return fmt.Errorf("%w: generated %s, held %s", ErrFeedRegressed, feed.GeneratedAt.Format(feedTimeLayout), f.feed.GeneratedAt.Format(feedTimeLayout))
	}
	if feed.ChannelsOver {
		// Keep the channels of the last feed that could vouch for them,
		// aging from when it was generated.
		cp := *feed
		cp.Channels, cp.channelsAt, cp.channelsWindow = nil, time.Time{}, 0
		if f.feed != nil {
			cp.Channels, cp.channelsAt, cp.channelsWindow = f.feed.Channels, f.feed.channelsAt, f.feed.channelsWindow
		}
		feed = &cp
	}
	f.feed = feed
	return nil
}

// staleLocked: no feed, a feed older than the credit window (plus the
// whole-second rounding), or one further ahead of the clock than
// MaxFeedSkew (the clock stepped back after it was applied).
func (f *Funded) staleLocked(now time.Time) bool {
	if f.feed == nil {
		return true
	}
	age := now.Sub(f.feed.GeneratedAt)
	return age > f.windowLocked(f.feed)+feedRounding || age < -MaxFeedSkew
}

// State is the publisher's state at now: the feed's entry (or the rule's
// unknown state) while the feed is fresh or within its credit window, and
// throttled once the window has passed or before any feed, except that a
// publisher the last fresh feed dropped stays dropped. A publisher the
// rule registers a channel for is the judge's (SetJudge), asked outside the
// rule's lock; throttled while no judge is set.
func (f *Funded) State(pub [33]byte, now time.Time) FeedState {
	f.mu.Lock()
	if ch, ok := f.channels[pub]; ok {
		judge := f.judge
		f.mu.Unlock()
		if judge == nil {
			return FeedThrottled
		}
		return judge(pub, ch)
	}
	defer f.mu.Unlock()
	if f.feed == nil {
		return FeedThrottled
	}
	st, ok := f.feed.Publishers[pub]
	if !ok {
		st = f.unknown
	}
	if f.staleLocked(now) && st != FeedDropped {
		// Stale: slowed, but a stop is never lifted.
		return FeedThrottled
	}
	return st
}

// throttleLocked is the bucket in force at now: the fresh feed's throttle,
// or, while no fresh feed is held, the rule's throttle raised to the held
// feed's in each field. A fresh feed's throttle of zero bytes and zero
// packets passes nothing (the feed's choice); an outage never lowers the
// bucket below the rule's, so it never cuts a publisher off.
func (f *Funded) throttleLocked(now time.Time) FeedThrottle {
	if f.feed == nil {
		return f.pre
	}
	if !f.staleLocked(now) {
		return f.feed.Throttle
	}
	return FeedThrottle{
		BytesPerSecond:   max(f.pre.BytesPerSecond, f.feed.Throttle.BytesPerSecond),
		PacketsPerSecond: max(f.pre.PacketsPerSecond, f.feed.Throttle.PacketsPerSecond),
	}
}

// limiterLocked returns the throttle's limiter at now (nil passes nothing).
func (f *Funded) limiterLocked(now time.Time) *limiter {
	th := f.throttleLocked(now)
	if !f.limSet || th != f.limFor {
		f.lim, f.limFor, f.limSet = nil, th, true
		if th.BytesPerSecond > 0 || th.PacketsPerSecond > 0 {
			f.lim = newLimiter(RateRule{PacketsPerSecond: float64(th.PacketsPerSecond), BytesPerSecond: float64(th.BytesPerSecond)}, f.mtu)
		}
	}
	return f.lim
}

// take spends n bytes and one packet of pub's throttle bucket.
func (f *Funded) take(pub [33]byte, n int, now time.Time) bool {
	f.mu.Lock()
	lim := f.limiterLocked(now)
	f.mu.Unlock()
	return lim != nil && lim.take(pub, n, now)
}

// Take spends n bytes and one packet of key's share of the throttle bucket
// in force at now; false when the bucket has none left (or passes nothing).
func (f *Funded) Take(key [33]byte, n int, now time.Time) bool { return f.take(key, n, now) }

// takeObject spends a whole object's packets and bytes from pub's throttle
// bucket at once (BEEF-through forwards the object whole).
func (f *Funded) takeObject(pub [33]byte, packets, n int, now time.Time) bool {
	f.mu.Lock()
	lim := f.limiterLocked(now)
	f.mu.Unlock()
	return lim != nil && lim.takeObject(pub, packets, n, now)
}

// SetJudge sets what decides a publisher the rule registers a channel for:
// the router's door, on the channel's standing in the feed (Payer).
func (f *Funded) SetJudge(judge func(pub [33]byte, channel [32]byte) FeedState) {
	f.mu.Lock()
	f.judge = judge
	f.mu.Unlock()
}

// Channels is how many publishers the rule registers a channel for.
func (f *Funded) Channels() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.channels)
}

// PayerAnswer is the feed's word on one payer's channel.
type PayerAnswer struct {
	// Have: a feed is held. GeneratedAt and Window are its generated_at
	// and how long the answer stands: the credit window in force, times
	// the channel's stale_windows when the channel is listed (plus
	// generated_at's whole-second rounding). A held feed is always the
	// last one that was fresh when applied.
	Have        bool
	GeneratedAt time.Time
	Window      time.Duration
	// Listed: the feed lists this channel with this payer; State is then
	// the channel's own state.
	Listed bool
	State  FeedState
}

// Payer answers from the feed held whether it lists channel, paid by
// payer under the router's schema (ChannelSchema), and in which state: the
// channel's own, never the payer's across its channels. A channel of
// another schema or payer is not listed. The answer dates from the last
// feed whose channels could be read. It never reads the network.
func (f *Funded) Payer(payer [33]byte, channel [32]byte) PayerAnswer {
	return f.PayerOf(payer, channel, ChannelSchema)
}

// PayerOf is Payer for a channel of the given leaf schema.
func (f *Funded) PayerOf(payer [33]byte, channel [32]byte, schema string) PayerAnswer {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.feed == nil || f.feed.channelsAt.IsZero() {
		return PayerAnswer{}
	}
	w := f.window
	if w <= 0 {
		w = f.feed.channelsWindow
	}
	if w <= 0 {
		w = DefaultCreditWindow
	}
	a := PayerAnswer{Have: true, GeneratedAt: f.feed.channelsAt, Window: w + feedRounding}
	if e, ok := f.feed.Channels[channel]; ok && e.Payer == payer && e.Schema == schema {
		a.Listed, a.State = true, e.State
		a.Window = time.Duration(e.StaleWindows)*w + feedRounding
	}
	return a
}

// FundedStatus is what the router exports about the feed.
type FundedStatus struct {
	Have        bool
	GeneratedAt time.Time
	Age         time.Duration // since the held feed's generated_at
	Window      time.Duration
	Stale       bool
	Throttle    FeedThrottle
	Counts      [3]int // publishers per FeedState in the feed held
}

// Status reports the feed held at now.
func (f *Funded) Status(now time.Time) FundedStatus {
	f.mu.Lock()
	defer f.mu.Unlock()
	st := FundedStatus{Have: f.feed != nil, Window: f.windowLocked(f.feed), Stale: f.staleLocked(now), Throttle: f.throttleLocked(now)}
	if f.feed != nil {
		st.GeneratedAt, st.Age = f.feed.GeneratedAt, now.Sub(f.feed.GeneratedAt)
		for _, s := range f.feed.Publishers {
			if int(s) < len(st.Counts) {
				st.Counts[s]++
			}
		}
	}
	return st
}
