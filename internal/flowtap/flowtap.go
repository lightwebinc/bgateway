// Package flowtap is the site gateway's link meter (docs/bflow-seam.md,
// "The link meter"): exact per-period counters of what each sealed link
// carried, in each direction, per network, served read-only on a loopback
// listener as bflow flow5-v1 leaves.
//
// A link here is directed: (network, sending gateway, receiving gateway).
// The sender counts a batch when the link took it; the receiver counts it
// when the link delivered it, checked. Both name the link by the same id
// (LinkID), so a bflow station on each side reads the two meters of one
// direction under one leaf key, and the lower settles. One flow5-v1 leaf
// stands for the whole directed link: src and dst "::", ports 0 and
// protocol 0 mean every inner packet of every flow, and bytes_ab and
// packets_ab are the inner packets' bytes and count from the sender to the
// receiver ("a" is always the sender). bytes_ba and packets_ba are 0: the
// other direction is a link of its own, so a contract that pays for one
// direction names one link id.
//
// The tap's document is the one bflow's bgw tap reader takes (bflow
// internal/meter bgw.go, format v 1), with flow5-v1 leaves in place of
// gateway-v1 ones:
//
//	GET /v1/bflow/usage?since=<seq>&limit=<n>
//	 -> {"cursor":n,"epoch":n,"records":[{"leaves":[...],"period_end":"...",
//	     "period_start":"...","seq":n}],"v":1}
//	GET /v1/usage?since=<seq>&limit=<n>   the same leaves as JSON lines,
//	                                      headers Bgw-Usage-Epoch and Bgw-Usage-Cursor
//
// The /v1/usage lines carry no period bounds: a reader that needs them
// reads the tap document.
//
// bflow does not read flow5-v1 taps yet: its bgw tap reader takes gateway-v1
// leaves, and a flow5-v1 reader is coming in bflow. Until then the tap is
// evidence a station can fetch, not one it settles from.
//
// Periods are whole seconds aligned to the unix epoch (a period starts at
// a unix second that is a multiple of its length), and only move forward.
// A period's record is made when it closes: on the first add or read after
// its end, or on Roll, which the gateway calls on a timer so a period
// closes off the packet path. Flush closes the open period early, at a
// clean stop; a crash loses the open period, and that side then counts
// less than the other (the lower settles). A period in which no link
// carried anything makes no record. A record holds one leaf for every link
// that has carried anything in the epoch, its delta zero when it was quiet,
// so both sides report the same keys. Cumulatives run from the tap's
// start; its epoch, an opaque integer (unix nanoseconds at the start,
// never the same twice in one process), names the start, and a restart is
// a new epoch, which bflow's meter reads as a counter reset.
package flowtap

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// Schema is the leaf schema the tap writes.
const Schema = "flow5-v1"

// Defaults and bounds.
const (
	DefaultPeriod    = time.Minute
	MaxPeriod        = 24 * time.Hour
	DefaultRing      = 256
	MaxRing          = 1 << 16
	DefaultRingBytes = 16 << 20
	// MaxLinks bounds the directed links one tap meters: a record holds a
	// leaf for each, and bflow reads at most 2048 leaves a record
	// (meter.MaxTapLeaves).
	MaxLinks = 2048
	// MaxLimit is the most records one read returns (bflow
	// meter.MaxTapRecords); responseBudget bounds the leaf bytes of one
	// response (bflow reads at most 8 MiB).
	MaxLimit       = 256
	defaultLimit   = 64
	responseBudget = 4 << 20
	maxQuery       = 128
	timeLayout     = "2006-01-02T15:04:05Z"
	// TapPath and LinesPath are the tap's paths.
	TapPath   = "/v1/bflow/usage"
	LinesPath = "/v1/usage"
)

// ErrLinks is a tap with no room for another link.
var ErrLinks = errors.New("flowtap: the meter holds at most 2048 links")

// LinkID is the id of the directed link (network, from, to): the leaf's
// link, the subject a bflow contract names. Both ends compute it alone,
// from what both hold: "gw-" and the first 16 bytes of SHA-256 over a
// label, the network's TopicID, the sender's identity key and the
// receiver's, in hex.
func LinkID(network [32]byte, from, to [33]byte) string {
	h := sha256.New()
	h.Write([]byte("ip gateway site link v1"))
	h.Write(network[:])
	h.Write(from[:])
	h.Write(to[:])
	return "gw-" + hex.EncodeToString(h.Sum(nil)[:16])
}

// Flow5 is one flow5-v1 leaf (bflow internal/leaf Flow5V1; pay-per-flow
// docs/metering.md). Encode writes it.
type Flow5 struct {
	BytesAB, BytesABCumulative     uint64
	BytesBA, BytesBACumulative     uint64
	Dport                          uint16
	Dst                            string
	FirstSeen, LastSeen            uint64
	Link                           string
	PacketsAB, PacketsABCumulative uint64
	PacketsBA, PacketsBACumulative uint64
	Proto                          uint8
	Sport                          uint16
	Src                            string
}

// Encode writes the leaf in canonical JSON (bflow core/canon: members in
// byte order of their keys, integers only, strings escaping only '"', '\'
// and the controls below 0x20, as \u00xx in lowercase hex).
func (f *Flow5) Encode() []byte {
	var b bytes.Buffer
	sep := byte('{')
	num := func(key string, v uint64) {
		b.WriteByte(sep)
		sep = ','
		canonString(&b, key)
		b.WriteByte(':')
		b.WriteString(strconv.FormatUint(v, 10))
	}
	str := func(key, v string) {
		b.WriteByte(sep)
		sep = ','
		canonString(&b, key)
		b.WriteByte(':')
		canonString(&b, v)
	}
	num("bytes_ab", f.BytesAB)
	num("bytes_ab_cumulative", f.BytesABCumulative)
	num("bytes_ba", f.BytesBA)
	num("bytes_ba_cumulative", f.BytesBACumulative)
	num("dport", uint64(f.Dport))
	str("dst", f.Dst)
	num("first_seen", f.FirstSeen)
	num("last_seen", f.LastSeen)
	str("link", f.Link)
	num("packets_ab", f.PacketsAB)
	num("packets_ab_cumulative", f.PacketsABCumulative)
	num("packets_ba", f.PacketsBA)
	num("packets_ba_cumulative", f.PacketsBACumulative)
	num("proto", uint64(f.Proto))
	str("schema", Schema)
	num("sport", uint64(f.Sport))
	str("src", f.Src)
	b.WriteByte('}')
	return b.Bytes()
}

func canonString(b *bytes.Buffer, s string) {
	const hexdig = "0123456789abcdef"
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '"' || c == '\\':
			b.WriteByte('\\')
			b.WriteByte(c)
		case c < 0x20:
			b.WriteString(`\u00`)
			b.WriteByte(hexdig[c>>4])
			b.WriteByte(hexdig[c&0xf])
		default:
			b.WriteByte(c)
		}
	}
	b.WriteByte('"')
}

// Config configures a tap.
type Config struct {
	// Period is the metering period, whole seconds from 1s to MaxPeriod;
	// zero is DefaultPeriod. Set it to the contract's interval_sec.
	Period time.Duration
	// Ring and RingBytes bound the records held; zero is the default.
	Ring, RingBytes int
	// Now is the clock; nil is time.Now.
	Now func() time.Time
}

// Link is one directed link the tap meters.
type Link struct {
	ID       string
	From, To [33]byte
	idx      int
}

type count struct{ bytes, packets uint64 }

type linkState struct {
	l           *Link
	delta, cum  count
	first, last uint64 // unix seconds of the first and last count in the epoch
}

type record struct {
	seq        uint64
	start, end time.Time
	leaves     [][]byte
	size       int
}

// Tap holds the counters and the ring. Safe for concurrent use.
type Tap struct {
	period    time.Duration
	ringMax   int
	ringBytes int
	now       func() time.Time
	epoch     uint64

	mu       sync.Mutex
	links    []*linkState
	byID     map[string]*Link
	cur      time.Time // start of the open period; zero when nothing was counted in it
	closed   time.Time // end of the last closed period
	ring     []*record
	ringSize int
	seq      uint64

	dropped atomic.Uint64 // records the ring dropped
}

// lastEpoch is the last epoch made in this process: each new one is
// later, so two taps never share one.
var lastEpoch atomic.Uint64

// newEpoch is the clock's now in unix nanoseconds, or one past the last
// epoch made when that is later.
func newEpoch(now time.Time) uint64 {
	e := uint64(max(now.UnixNano(), 0)) //nolint:gosec // not negative
	for {
		last := lastEpoch.Load()
		if e <= last {
			e = last + 1
		}
		if lastEpoch.CompareAndSwap(last, e) {
			return e
		}
	}
}

// New makes a tap. Its epoch is the clock's now in unix nanoseconds, made
// later when needed so it is never one an earlier tap had.
func New(cfg Config) (*Tap, error) {
	if cfg.Period == 0 {
		cfg.Period = DefaultPeriod
	}
	if cfg.Period < time.Second || cfg.Period%time.Second != 0 || cfg.Period > MaxPeriod {
		return nil, fmt.Errorf("flowtap: period %v is not a whole number of seconds from 1s to %v", cfg.Period, MaxPeriod)
	}
	if cfg.Ring == 0 {
		cfg.Ring = DefaultRing
	}
	if cfg.Ring < 1 || cfg.Ring > MaxRing {
		return nil, fmt.Errorf("flowtap: ring %d is outside 1 to %d", cfg.Ring, MaxRing)
	}
	if cfg.RingBytes <= 0 {
		cfg.RingBytes = DefaultRingBytes
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Tap{period: cfg.Period, ringMax: cfg.Ring, ringBytes: cfg.RingBytes, now: cfg.Now,
		epoch: newEpoch(cfg.Now()), byID: map[string]*Link{}}, nil
}

// Epoch is the tap's epoch.
func (t *Tap) Epoch() uint64 { return t.epoch }

// Period is the tap's period.
func (t *Tap) Period() time.Duration { return t.period }

// Link registers the directed link (network, from, to) and returns it. The
// same link asked for again is the same Link. A link past MaxLinks is
// ErrLinks.
func (t *Tap) Link(network [32]byte, from, to [33]byte) (*Link, error) {
	id := LinkID(network, from, to)
	t.mu.Lock()
	defer t.mu.Unlock()
	if l, ok := t.byID[id]; ok {
		return l, nil
	}
	if len(t.links) >= MaxLinks {
		return nil, ErrLinks
	}
	l := &Link{ID: id, From: from, To: to, idx: len(t.links)}
	t.links = append(t.links, &linkState{l: l})
	t.byID[id] = l
	return l, nil
}

// Links returns the registered links.
func (t *Tap) Links() []Link {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]Link, len(t.links))
	for i, s := range t.links {
		out[i] = *s.l
	}
	return out
}

// Totals is a link's cumulative count in this epoch.
type Totals struct {
	Bytes, Packets uint64
}

// Totals returns l's cumulative count.
func (t *Tap) Totals(l *Link) Totals {
	t.mu.Lock()
	defer t.mu.Unlock()
	c := t.links[l.idx].cum
	return Totals{Bytes: c.bytes, Packets: c.packets}
}

// Add counts one batch the link carried: its inner packets' bytes and
// count. It returns the start of the period they were counted in, in unix
// seconds. A nil Link or tap counts nothing and returns 0.
func (t *Tap) Add(l *Link, bytes, packets uint64) int64 {
	if t == nil || l == nil || packets == 0 {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.nowLocked()
	t.rollLocked(now)
	sec := max(now.Unix(), 0)
	if t.cur.IsZero() {
		t.cur = time.Unix(t.startLocked(now), 0).UTC()
	}
	s := t.links[l.idx]
	if s.cum.packets == 0 {
		s.first = uint64(sec) //nolint:gosec // not negative
	}
	s.last = max(s.last, uint64(sec)) //nolint:gosec // not negative
	s.delta.bytes += bytes
	s.delta.packets += packets
	s.cum.bytes += bytes
	s.cum.packets += packets
	return t.cur.Unix()
}

// Now returns the start of the period a count made now goes in, in unix
// seconds.
func (t *Tap) Now() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.nowLocked()
	t.rollLocked(now)
	return t.startLocked(now)
}

// startLocked is the start of the open period, or with none open of the
// one now is in.
func (t *Tap) startLocked(now time.Time) int64 {
	if !t.cur.IsZero() {
		return t.cur.Unix()
	}
	sec := max(now.Unix(), 0)
	return sec - sec%int64(t.period/time.Second)
}

// nowLocked reads the clock, never before the end of the last closed period.
func (t *Tap) nowLocked() time.Time {
	now := t.now()
	if now.Before(t.closed) {
		now = t.closed
	}
	return now
}

// Roll closes the open period when the clock is past it.
func (t *Tap) Roll() {
	t.mu.Lock()
	t.rollLocked(t.nowLocked())
	t.mu.Unlock()
}

// Flush closes the open period now, its record made before its end: at a
// clean stop, so the ring and the last report hold what was counted in it.
// A count after it opens the next period.
func (t *Tap) Flush() {
	t.mu.Lock()
	if !t.cur.IsZero() {
		t.rollLocked(t.cur.Add(t.period))
	}
	t.mu.Unlock()
}

func (t *Tap) rollLocked(now time.Time) {
	if t.cur.IsZero() || now.Before(t.cur.Add(t.period)) {
		return
	}
	t.closeLocked(t.cur, t.cur.Add(t.period))
	t.closed = t.cur.Add(t.period)
	t.cur = time.Time{}
}

func (t *Tap) closeLocked(start, end time.Time) {
	var keep []*linkState
	for _, s := range t.links {
		if s.cum.packets > 0 {
			keep = append(keep, s)
		}
	}
	sort.Slice(keep, func(i, j int) bool { return keep[i].l.ID < keep[j].l.ID })
	t.seq++
	rec := &record{seq: t.seq, start: start, end: end}
	for _, s := range keep {
		f := Flow5{
			BytesAB: s.delta.bytes, BytesABCumulative: s.cum.bytes,
			PacketsAB: s.delta.packets, PacketsABCumulative: s.cum.packets,
			Src: "::", Dst: "::", Link: s.l.ID, FirstSeen: s.first, LastSeen: s.last,
		}
		leaf := f.Encode()
		rec.leaves = append(rec.leaves, leaf)
		rec.size += len(leaf) + 1
		s.delta = count{}
	}
	t.ring = append(t.ring, rec)
	t.ringSize += rec.size
	for len(t.ring) > 1 && (len(t.ring) > t.ringMax || t.ringSize > t.ringBytes) {
		t.ringSize -= t.ring[0].size
		t.ring[0] = nil
		t.ring = t.ring[1:]
		t.dropped.Add(1)
	}
}

// read returns the records after since, at most limit, within the response
// budget (always at least one when one is due), and the last sequence
// number made in this epoch.
func (t *Tap) read(since uint64, limit int) ([]*record, uint64) {
	t.Roll()
	t.mu.Lock()
	defer t.mu.Unlock()
	var out []*record
	size := 0
	for _, r := range t.ring {
		if r.seq <= since {
			continue
		}
		if len(out) >= limit || (len(out) > 0 && size+r.size > responseBudget) {
			break
		}
		out = append(out, r)
		size += r.size
	}
	return out, t.seq
}

var errQuery = errors.New("bad query")

func query(r *http.Request) (since uint64, limit int, err error) {
	if len(r.URL.RawQuery) > maxQuery {
		return 0, 0, errQuery
	}
	q := r.URL.Query()
	limit = defaultLimit
	if s := q.Get("since"); s != "" {
		if since, err = strconv.ParseUint(s, 10, 64); err != nil {
			return 0, 0, errQuery
		}
	}
	if s := q.Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > MaxLimit {
			return 0, 0, errQuery
		}
		limit = n
	}
	return since, limit, nil
}

// cursorOf is the cursor a reader resumes from: the last record returned,
// or when none is due the tap's own last sequence number (never above
// since), so a reader that asked past a restart's records learns the new
// epoch's position.
func cursorOf(recs []*record, since, seq uint64) uint64 {
	if len(recs) > 0 {
		return recs[len(recs)-1].seq
	}
	return min(since, seq)
}

// Handler serves the tap read-only.
func (t *Tap) Handler() http.Handler {
	mux := http.NewServeMux()
	get := func(w http.ResponseWriter, r *http.Request) (uint64, int, bool) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			http.Error(w, "method", http.StatusMethodNotAllowed)
			return 0, 0, false
		}
		since, limit, err := query(r)
		if err != nil {
			http.Error(w, "query: since=<seq>&limit=<1 to 256>", http.StatusBadRequest)
			return 0, 0, false
		}
		w.Header().Set("Cache-Control", "no-store")
		return since, limit, true
	}
	mux.HandleFunc(LinesPath, func(w http.ResponseWriter, r *http.Request) {
		since, limit, ok := get(w, r)
		if !ok {
			return
		}
		recs, seq := t.read(since, limit)
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.Header().Set("Bgw-Usage-Epoch", strconv.FormatUint(t.epoch, 10))
		w.Header().Set("Bgw-Usage-Cursor", strconv.FormatUint(cursorOf(recs, since, seq), 10))
		var b bytes.Buffer
		for _, rec := range recs {
			for _, l := range rec.leaves {
				b.Write(l)
				b.WriteByte('\n')
			}
		}
		_, _ = w.Write(b.Bytes())
	})
	mux.HandleFunc(TapPath, func(w http.ResponseWriter, r *http.Request) {
		since, limit, ok := get(w, r)
		if !ok {
			return
		}
		recs, seq := t.read(since, limit)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(t.doc(recs, cursorOf(recs, since, seq)))
	})
	return mux
}

// doc is bflow's tap document, format v 1.
func (t *Tap) doc(recs []*record, cursor uint64) []byte {
	var b bytes.Buffer
	fmt.Fprintf(&b, `{"cursor":%d,"epoch":%d,"records":[`, cursor, t.epoch)
	for i, rec := range recs {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`{"leaves":[`)
		for j, l := range rec.leaves {
			if j > 0 {
				b.WriteByte(',')
			}
			b.Write(l)
		}
		fmt.Fprintf(&b, `],"period_end":"%s","period_start":"%s","seq":%d}`,
			rec.end.Format(timeLayout), rec.start.Format(timeLayout), rec.seq)
	}
	b.WriteString(`],"v":1}`)
	return b.Bytes()
}

// Stats are the tap's counters, for metrics.
type Stats struct {
	Links, RingRecords   int
	Records, RingDropped uint64
}

// Stats returns the tap's counters.
func (t *Tap) Stats() Stats {
	t.mu.Lock()
	defer t.mu.Unlock()
	return Stats{Links: len(t.links), RingRecords: len(t.ring), Records: t.seq, RingDropped: t.dropped.Load()}
}

// CheckLoopback refuses an address that is not a loopback IP literal with
// a port: the tap carries billing evidence and never leaves the host.
func CheckLoopback(hostport string) error {
	host, _, err := net.SplitHostPort(hostport)
	if err != nil {
		return err
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("%q is not a loopback IP literal", host)
	}
	return nil
}
