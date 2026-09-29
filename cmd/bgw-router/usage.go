package main

import (
	"bytes"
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

// The usage tap (design section 3.2 step 6; docs/bflow-seam.md): exact
// per-period counters of what the router forwarded, keyed (publisher, topic,
// destination class), served read-only on a loopback listener as bflow
// bgw-v1 leaves. A leaf carries the period's delta and the cumulative since
// the router started (its epoch) for batches, bytes and packets. Only
// forwarded traffic is counted: inner packet bytes as the publisher sent
// them, before any rewrite. A batch counts once in every class it forwarded
// a packet to.
//
//	GET /v1/usage?since=<seq>&limit=<n>        JSON lines, one bgw-v1 leaf per line,
//	                                           headers Bgw-Usage-Epoch and Bgw-Usage-Cursor
//	GET /v1/bflow/usage?since=<seq>&limit=<n>  the same records in bflow's tap v1 document
//
// A period's record is made when the period closes (the first event, read
// or tick after its end); a period with no forwarded traffic makes no
// record. Records carry a sequence number that starts at 1 in each epoch;
// the ring keeps the newest records under a count and a byte bound, and a
// reader that falls behind it heals from the next record's cumulatives.
//
// Bounds: at most usageMaxKeys keys in an epoch (bflow's reader takes at
// most 2048 leaves per record), the ring, and the bytes one response holds.
// A batch that would need a key past the bound is shed, not forwarded: the
// router reserves its keys before it forwards (reserve), refuses the batch
// with reason "unmetered" when they do not fit, and counts it in
// bgw_router_usage_overflow_total. Traffic the tap cannot bill is never
// carried free. Keys live for the whole epoch: evicting an idle key would
// restart its cumulative below the value bflow's meter holds for it, and a
// later cumulative that passed the old one would be undercounted.
//
// Periods only move forward: the clock is read under the tap's lock, and a
// time before the end of the last closed period (a clock stepped back) is
// counted in the open period, so a closed period is never reopened.

// Usage tap defaults and caps.
const (
	DefaultUsagePeriod   = time.Minute
	DefaultUsageRing     = 256
	DefaultUsageRingByte = 16 << 20
	DefaultUsageMaxKeys  = 2048
	capUsageMaxKeys      = 2048 // bflow meter.MaxTapLeaves
	capUsageRing         = 1 << 16
	maxUsagePeriod       = 24 * time.Hour
	defaultUsageLimit    = 64
	maxUsageLimit        = 256     // bflow meter.MaxTapRecords
	usageResponseBudget  = 4 << 20 // bflow meter.MaxTapBytes is 8 MiB
	maxUsageQuery        = 128
	usageTimeLayout      = "2006-01-02T15:04:05Z"
	usageTapPath         = "/v1/usage"
	usageBflowTapPath    = "/v1/bflow/usage"
)

type usageKey struct {
	pub   [33]byte
	topic string
	class int
}

type usageCount struct{ batches, bytes, packets uint64 }

func (c *usageCount) add(d usageCount) {
	c.batches += d.batches
	c.bytes += d.bytes
	c.packets += d.packets
}

// usageRecord is one closed period: its leaves, encoded once.
type usageRecord struct {
	seq        uint64
	start, end time.Time
	leaves     [][]byte
	size       int
}

// usageTap holds the counters and the ring. Safe for concurrent use.
type usageTap struct {
	mu        sync.Mutex
	period    time.Duration
	names     []string // destination class names, from the meter
	policy    string   // policy id, 64 hex
	epoch     uint64
	maxKeys   int
	ringMax   int
	ringBytes int
	now       func() time.Time

	cur      time.Time // start of the open period (zero before any traffic)
	closed   time.Time // end of the last closed period
	delta    map[usageKey]*usageCount
	cum      map[usageKey]*usageCount
	ring     []*usageRecord
	ringSize int
	seq      uint64

	overflow atomic.Uint64 // batches shed: their keys did not fit the bound
	dropped  atomic.Uint64 // records the ring dropped
}

// usageConfig is the tap's configuration.
type usageConfig struct {
	Period            time.Duration
	MaxKeys, RingSize int
	RingBytes         int
	Now               func() time.Time
}

func newUsageTap(cfg usageConfig, names []string, policyID [32]byte) (*usageTap, error) {
	if cfg.Period <= 0 {
		cfg.Period = DefaultUsagePeriod
	}
	if cfg.Period%time.Second != 0 || cfg.Period > maxUsagePeriod {
		return nil, fmt.Errorf("-usage-period %v is not a whole number of seconds from 1s to %v", cfg.Period, maxUsagePeriod)
	}
	if cfg.MaxKeys <= 0 {
		cfg.MaxKeys = DefaultUsageMaxKeys
	}
	if cfg.MaxKeys > capUsageMaxKeys {
		return nil, fmt.Errorf("-usage-max-keys %d is above %d", cfg.MaxKeys, capUsageMaxKeys)
	}
	if cfg.RingSize <= 0 {
		cfg.RingSize = DefaultUsageRing
	}
	if cfg.RingSize > capUsageRing {
		return nil, fmt.Errorf("-usage-ring %d is above %d", cfg.RingSize, capUsageRing)
	}
	if cfg.RingBytes <= 0 {
		cfg.RingBytes = DefaultUsageRingByte
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &usageTap{
		period: cfg.Period, names: names, policy: hex.EncodeToString(policyID[:]),
		epoch: uint64(cfg.Now().Unix()), maxKeys: cfg.MaxKeys, ringMax: cfg.RingSize, ringBytes: cfg.RingBytes,
		now: cfg.Now, delta: map[usageKey]*usageCount{}, cum: map[usageKey]*usageCount{},
	}, nil
}

// periodStart aligns t down to the period (periods are aligned to the unix
// epoch, so a bflow contract whose effective_from is on a boundary and whose
// interval is the same period sees one record per contract period).
func (u *usageTap) periodStart(t time.Time) time.Time {
	return t.UTC().Truncate(u.period)
}

// nowLocked reads the clock under the lock, never before the end of the last
// closed period.
func (u *usageTap) nowLocked() time.Time {
	now := u.now()
	if now.Before(u.closed) {
		now = u.closed
	}
	return now
}

// reserve makes room for pub's keys in the given destination classes before
// the router forwards a batch there. It returns false, counting an
// overflow, when a key is new and the key bound has no room for it: the
// router then sheds the batch.
func (u *usageTap) reserve(pub [33]byte, topic string, classes []int) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	missing := 0
	for _, class := range classes {
		if _, ok := u.cum[usageKey{pub, topic, class}]; !ok {
			missing++
		}
	}
	if len(u.cum)+missing > u.maxKeys {
		u.overflow.Add(1)
		return false
	}
	for _, class := range classes {
		k := usageKey{pub, topic, class}
		if _, ok := u.cum[k]; !ok {
			u.cum[k] = &usageCount{}
		}
	}
	return true
}

// add counts one verified batch's forwarded packets.
func (u *usageTap) add(pub [33]byte, topic string, t *batchTally) {
	if !t.forwarded {
		return
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	now := u.nowLocked()
	u.rollLocked(now)
	if u.cur.IsZero() {
		u.cur = u.periodStart(now)
	}
	for class, p := range t.fwdP {
		if p == 0 {
			continue
		}
		k := usageKey{pub, topic, class}
		c := u.cum[k]
		if c == nil {
			// Not reserved (a caller that forwards without reserve): meter
			// it while the bound has room.
			if len(u.cum) >= u.maxKeys {
				u.overflow.Add(1)
				continue
			}
			c = &usageCount{}
			u.cum[k] = c
		}
		d := u.delta[k]
		if d == nil {
			d = &usageCount{}
			u.delta[k] = d
		}
		v := usageCount{batches: 1, bytes: t.fwdBy[class], packets: p}
		c.add(v)
		d.add(v)
	}
}

// roll closes the open period when now is past it.
func (u *usageTap) roll() {
	u.mu.Lock()
	u.rollLocked(u.nowLocked())
	u.mu.Unlock()
}

func (u *usageTap) rollLocked(now time.Time) {
	if u.cur.IsZero() || u.periodStart(now).Equal(u.cur) || now.Before(u.cur) {
		return
	}
	if len(u.delta) > 0 {
		u.closeLocked(u.cur, u.cur.Add(u.period))
	}
	u.closed = u.cur.Add(u.period)
	u.cur = time.Time{}
	u.delta = map[usageKey]*usageCount{}
}

func (u *usageTap) closeLocked(start, end time.Time) {
	keys := make([]usageKey, 0, len(u.delta))
	for k := range u.delta {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.pub != b.pub {
			return bytes.Compare(a.pub[:], b.pub[:]) < 0
		}
		if a.topic != b.topic {
			return a.topic < b.topic
		}
		return u.names[a.class] < u.names[b.class]
	})
	u.seq++
	rec := &usageRecord{seq: u.seq, start: start, end: end}
	ps, pe := start.Format(usageTimeLayout), end.Format(usageTimeLayout)
	for _, k := range keys {
		l := u.leaf(k, *u.delta[k], *u.cum[k], ps, pe)
		rec.leaves = append(rec.leaves, l)
		rec.size += len(l) + 1
	}
	u.ring = append(u.ring, rec)
	u.ringSize += rec.size
	for len(u.ring) > 1 && (len(u.ring) > u.ringMax || u.ringSize > u.ringBytes) {
		u.ringSize -= u.ring[0].size
		u.ring[0] = nil
		u.ring = u.ring[1:]
		u.dropped.Add(1)
	}
}

// leaf writes one bgw-v1 leaf in canonical JSON (bflow core/canon: members
// in byte order of their keys, integers only, strings escaping only '"',
// '\' and the controls below 0x20, as \u00xx in lowercase hex).
func (u *usageTap) leaf(k usageKey, d, c usageCount, ps, pe string) []byte {
	var b bytes.Buffer
	num := func(key string, v uint64, first bool) {
		if !first {
			b.WriteByte(',')
		}
		canonString(&b, key)
		b.WriteByte(':')
		b.WriteString(strconv.FormatUint(v, 10))
	}
	str := func(key, v string) {
		b.WriteByte(',')
		canonString(&b, key)
		b.WriteByte(':')
		canonString(&b, v)
	}
	b.WriteByte('{')
	num("batches", d.batches, true)
	num("batches_cumulative", c.batches, false)
	num("bytes", d.bytes, false)
	num("bytes_cumulative", c.bytes, false)
	str("dst_class", u.names[k.class])
	num("packets", d.packets, false)
	num("packets_cumulative", c.packets, false)
	str("period_end", pe)
	str("period_start", ps)
	str("policy", u.policy)
	str("publisher", hex.EncodeToString(k.pub[:]))
	str("schema", "bgw-v1")
	str("topic", k.topic)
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

// read returns the records after since, at most limit, within the response
// budget (always at least one record when one is due), and the cursor: the
// last sequence number made in this epoch.
func (u *usageTap) read(since uint64, limit int) ([]*usageRecord, uint64) {
	u.roll()
	u.mu.Lock()
	defer u.mu.Unlock()
	var out []*usageRecord
	size := 0
	for _, r := range u.ring {
		if r.seq <= since {
			continue
		}
		if len(out) >= limit || (len(out) > 0 && size+r.size > usageResponseBudget) {
			break
		}
		out = append(out, r)
		size += r.size
	}
	return out, u.seq
}

var errUsageQuery = errors.New("bad query")

func usageQuery(r *http.Request) (since uint64, limit int, err error) {
	if len(r.URL.RawQuery) > maxUsageQuery {
		return 0, 0, errUsageQuery
	}
	q := r.URL.Query()
	limit = defaultUsageLimit
	if s := q.Get("since"); s != "" {
		if since, err = strconv.ParseUint(s, 10, 64); err != nil {
			return 0, 0, errUsageQuery
		}
	}
	if s := q.Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > maxUsageLimit {
			return 0, 0, errUsageQuery
		}
		limit = n
	}
	return since, limit, nil
}

// handler serves the tap read-only.
func (u *usageTap) handler() http.Handler {
	mux := http.NewServeMux()
	get := func(w http.ResponseWriter, r *http.Request) (uint64, int, bool) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			http.Error(w, "method", http.StatusMethodNotAllowed)
			return 0, 0, false
		}
		since, limit, err := usageQuery(r)
		if err != nil {
			http.Error(w, "query: since=<seq>&limit=<1 to 256>", http.StatusBadRequest)
			return 0, 0, false
		}
		w.Header().Set("Cache-Control", "no-store")
		return since, limit, true
	}
	mux.HandleFunc(usageTapPath, func(w http.ResponseWriter, r *http.Request) {
		since, limit, ok := get(w, r)
		if !ok {
			return
		}
		recs, cursor := u.read(since, limit)
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.Header().Set("Bgw-Usage-Epoch", strconv.FormatUint(u.epoch, 10))
		w.Header().Set("Bgw-Usage-Cursor", strconv.FormatUint(lastSeq(recs, since, cursor), 10))
		var b bytes.Buffer
		for _, rec := range recs {
			for _, l := range rec.leaves {
				b.Write(l)
				b.WriteByte('\n')
			}
		}
		_, _ = w.Write(b.Bytes())
	})
	mux.HandleFunc(usageBflowTapPath, func(w http.ResponseWriter, r *http.Request) {
		since, limit, ok := get(w, r)
		if !ok {
			return
		}
		recs, cursor := u.read(since, limit)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(u.tapDoc(recs, lastSeq(recs, since, cursor)))
	})
	return mux
}

// lastSeq is the cursor a reader resumes from: the last record returned, or
// (when none is due) the tap's own last sequence number, so a reader that
// asked past a restart's records learns the new epoch's position.
func lastSeq(recs []*usageRecord, since, cursor uint64) uint64 {
	if len(recs) > 0 {
		return recs[len(recs)-1].seq
	}
	return min(since, cursor)
}

// tapDoc is bflow's tap v1 document (bflow internal/meter bgw.go):
// {"cursor":n,"epoch":n,"records":[{"leaves":[...],"period_end":"...",
// "period_start":"...","seq":n}],"v":1}.
func (u *usageTap) tapDoc(recs []*usageRecord, cursor uint64) []byte {
	var b bytes.Buffer
	fmt.Fprintf(&b, `{"cursor":%d,"epoch":%d,"records":[`, cursor, u.epoch)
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
			rec.end.Format(usageTimeLayout), rec.start.Format(usageTimeLayout), rec.seq)
	}
	b.WriteString(`],"v":1}`)
	return b.Bytes()
}

// writeMetrics writes the tap's counters.
func (u *usageTap) writeMetrics(w func(format string, args ...any)) {
	u.mu.Lock()
	keys, recs, seq := len(u.cum), len(u.ring), u.seq
	u.mu.Unlock()
	w("# HELP bgw_router_usage_records_total Usage tap period records made.\n# TYPE bgw_router_usage_records_total counter\nbgw_router_usage_records_total %d\n", seq)
	w("# HELP bgw_router_usage_records_dropped_total Usage tap records the ring dropped (a reader behind it heals from the cumulatives).\n# TYPE bgw_router_usage_records_dropped_total counter\nbgw_router_usage_records_dropped_total %d\n", u.dropped.Load())
	w("# HELP bgw_router_usage_overflow_total Batches shed (reason unmetered) because their usage keys did not fit the key bound.\n# TYPE bgw_router_usage_overflow_total counter\nbgw_router_usage_overflow_total %d\n", u.overflow.Load())
	w("# HELP bgw_router_usage_keys Usage keys (publisher, topic, destination class) metered in this epoch.\n# TYPE bgw_router_usage_keys gauge\nbgw_router_usage_keys %d\n", keys)
	w("# HELP bgw_router_usage_ring_records Usage tap records held.\n# TYPE bgw_router_usage_ring_records gauge\nbgw_router_usage_ring_records %d\n", recs)
}

// checkLoopback refuses an address that is not a loopback IP literal with a
// port: the tap carries billing evidence and the feed carries the gate.
func checkLoopback(hostport string) error {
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
