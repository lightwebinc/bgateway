package main

import (
	"bufio"
	"encoding/hex"
	"fmt"
	"net/netip"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/lightwebinc/bgateway/internal/policy"
	"github.com/lightwebinc/bgateway/internal/verify"
)

// Labeled metering: per publisher key and
// destination prefix class, what the router forwarded and what it refused,
// and why. Every label set is bounded so that no sender can drive the
// metric cardinality:
//
//   - publisher: the first 16 hex characters of the compressed identity key
//     for at most N publishers (N is DefaultMeterPublishers unless
//     SetMeterPublishers says otherwise), plus "other" for everyone else and
//     "unknown" for a refusal made before any tree was known. Only verified
//     traffic (batches whose tree derivation and ONE signature verified)
//     earns a slot or weight: a slot goes to a publisher while slots are
//     free, and after that to the heaviest publishers by verified bytes (a
//     publisher in "other" whose exactly counted weight passes the lightest
//     slot's takes that slot; the lighter one's counts are folded into
//     "other" and its own series stop being written, so a sum over any
//     family never goes down). A refusal is attributed to the tree's verified owner
//     (a forged carrier on a real tree counts against the tree it abuses),
//     never to the record's unverified claim.
//   - dst_class: the longest of at most maxDstClassPrefixes of the policy's
//     inner_dst prefixes and groups containing the inner destination, else a
//     coarse class (ipv6_multicast, ipv6_unicast, ipv4_multicast,
//     ipv4_unicast, unparsed).
//   - stage and reason: fixed sets (the verifier's refusal reasons, policy
//     B's drop reasons, the rewriter's and emitter's failures).
//   - topic (sequence gaps only): at most maxTopicLabels topics, then
//     "other".

// DefaultMeterPublishers is N, the number of publishers metered under their
// own label.
const DefaultMeterPublishers = 64

const (
	maxMeterPublishers  = 1024
	maxDstClassPrefixes = 16
	maxTopicLabels      = 16
	pubLabelLen         = 16

	labelOther   = "other"
	labelUnknown = "unknown"
)

// Stages of a refusal.
const (
	stageVerify  = "verify"
	stagePolicy  = "policy"
	stageRewrite = "rewrite"
	stageEmit    = "emit"
	stageForward = "forward"
)

// pktReason is a packet refusal's (stage, reason), as a small code: the
// policy's drop reasons first, then the rewriter's and emitter's.
type pktReason uint8

const (
	pktHopExpired pktReason = iota + 128
	pktNPTSubnet
	pktRewriteMalformed
	pktEmitError
	pktForwardError
	pktUnmetered
)

func (c pktReason) labels() (stage, reason string) {
	switch c {
	case pktHopExpired:
		return stageRewrite, "hop_expired"
	case pktNPTSubnet:
		return stageRewrite, "npt_subnet"
	case pktRewriteMalformed:
		return stageRewrite, "malformed"
	case pktEmitError:
		return stageEmit, "emit_error"
	case pktForwardError:
		return stageForward, "beef_through"
	case pktUnmetered:
		return stageForward, "unmetered"
	}
	return stagePolicy, policy.Reason(c).String()
}

// dstClasses maps an inner destination to its class index.
type dstClasses struct {
	prefixes []netip.Prefix // longest first
	names    []string       // prefixes' names, then the coarse classes
}

const (
	coarseV6Multicast = iota
	coarseV6Unicast
	coarseV4Multicast
	coarseV4Unicast
	coarseUnparsed
	numCoarse
)

var coarseNames = [numCoarse]string{"ipv6_multicast", "ipv6_unicast", "ipv4_multicast", "ipv4_unicast", "unparsed"}

func newDstClasses(r policy.DstRule) *dstClasses {
	var ps []netip.Prefix
	for _, s := range append(append([]string{}, r.Prefixes...), r.Groups...) {
		p, err := netip.ParsePrefix(strings.TrimSpace(s))
		if err != nil {
			continue
		}
		p = p.Masked()
		if !slices.Contains(ps, p) && len(ps) < maxDstClassPrefixes {
			ps = append(ps, p)
		}
	}
	sort.SliceStable(ps, func(i, j int) bool { return ps[i].Bits() > ps[j].Bits() })
	c := &dstClasses{prefixes: ps}
	for _, p := range ps {
		c.names = append(c.names, p.String())
	}
	c.names = append(c.names, coarseNames[:]...)
	return c
}

func (c *dstClasses) len() int { return len(c.names) }

// classify reads the destination straight from the IP header (the policy's
// parse is not available for a batch it dropped whole) and returns its class.
func (c *dstClasses) classify(pkt []byte) int {
	var a netip.Addr
	switch {
	case len(pkt) >= 40 && pkt[0]>>4 == 6:
		a = netip.AddrFrom16([16]byte(pkt[24:40]))
	case len(pkt) >= 20 && pkt[0]>>4 == 4:
		a = netip.AddrFrom4([4]byte(pkt[16:20]))
	default:
		return len(c.prefixes) + coarseUnparsed
	}
	for i, p := range c.prefixes {
		if p.Contains(a) {
			return i
		}
	}
	switch {
	case a.Is6() && a.IsMulticast():
		return len(c.prefixes) + coarseV6Multicast
	case a.Is6():
		return len(c.prefixes) + coarseV6Unicast
	case a.IsMulticast():
		return len(c.prefixes) + coarseV4Multicast
	}
	return len(c.prefixes) + coarseV4Unicast
}

type refKey struct {
	stage, reason string
}

type pktKey struct {
	class  int
	reason pktReason
}

// pubStats is one publisher label's counters.
type pubStats struct {
	label   string
	pub     [33]byte
	weight  uint64
	fwdB    uint64            // batches forwarded
	refB    map[refKey]uint64 // batches refused
	refBB   map[refKey]uint64 // bytes of batches refused (delivery record bytes)
	fwdP    []uint64          // packets forwarded, per class
	fwdBy   []uint64          // bytes forwarded, per class
	refP    map[pktKey]uint64 // packets refused
	refBy   map[pktKey]uint64 // bytes refused
	seqGaps map[string]uint64 // per topic label
}

func newPubStats(label string, pub [33]byte, classes int) *pubStats {
	return &pubStats{
		label: label, pub: pub,
		refB: map[refKey]uint64{}, refBB: map[refKey]uint64{},
		fwdP: make([]uint64, classes), fwdBy: make([]uint64, classes),
		refP: map[pktKey]uint64{}, refBy: map[pktKey]uint64{},
		seqGaps: map[string]uint64{},
	}
}

// batchTally is one batch's packet outcomes, gathered without the meter's
// lock and committed under it once.
type batchTally struct {
	fwdP, fwdBy []uint64
	ref         []pktEvent
	forwarded   bool
	refused     *refKey
}

type pktEvent struct {
	key   pktKey
	bytes int
}

func (t *batchTally) forward(class, n int) {
	t.fwdP[class]++
	t.fwdBy[class] += uint64(n)
	t.forwarded = true
}

func (t *batchTally) refuse(class int, r pktReason, n int) {
	t.ref = append(t.ref, pktEvent{pktKey{class, r}, n})
}

// meter holds the labeled counters.
type meter struct {
	mu      sync.Mutex
	n       int
	classes *dstClasses
	slots   map[[33]byte]*pubStats
	labels  map[string]struct{}
	cand    map[[33]byte]uint64 // candidates in "other", at most n
	other   *pubStats
	unknown *pubStats
	topics  map[string]struct{}
	// promoted counts slot reassignments to a heavier publisher.
	promoted uint64
}

func newMeter(n int, classes *dstClasses) *meter {
	n = min(max(n, 0), maxMeterPublishers)
	return &meter{
		n: n, classes: classes,
		slots:   map[[33]byte]*pubStats{},
		labels:  map[string]struct{}{},
		cand:    map[[33]byte]uint64{},
		other:   newPubStats(labelOther, [33]byte{}, classes.len()),
		unknown: newPubStats(labelUnknown, [33]byte{}, classes.len()),
		topics:  map[string]struct{}{},
	}
}

func pubLabel(pub [33]byte) string { return hex.EncodeToString(pub[:])[:pubLabelLen] }

// lv quotes a label value by the Prometheus text format's rules: backslash,
// double quote and newline escaped, every other byte as it is (a topic is
// valid UTF-8 of at most 64 bytes). Go's %q would write \x and \u escapes,
// which the format does not have.
func lv(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		default:
			b.WriteByte(c)
		}
	}
	b.WriteByte('"')
	return b.String()
}

func (m *meter) newTally() *batchTally {
	return &batchTally{fwdP: make([]uint64, m.classes.len()), fwdBy: make([]uint64, m.classes.len())}
}

// statsLocked returns pub's counters: its slot, or "other".
func (m *meter) statsLocked(pub [33]byte) *pubStats {
	if s := m.slots[pub]; s != nil {
		return s
	}
	return m.other
}

// admitLocked credits verified weight to pub and gives it a slot when one is
// free, or when its tracked weight passes the lightest slot's. Candidates in
// "other" are counted exactly (no inherited weight), at most n of them, the
// lightest dropped for a heavier one: a flood of new publishers with little
// verified traffic can neither take a slot nor push a heavy candidate out,
// so labels change hands only for verified bytes beyond a slot holder's.
func (m *meter) admitLocked(pub [33]byte, w uint64) {
	if s := m.slots[pub]; s != nil {
		s.weight += w
		return
	}
	if m.n == 0 {
		return
	}
	label := pubLabel(pub)
	if _, taken := m.labels[label]; taken {
		// A second key with the same label prefix stays in "other", so no
		// two series ever share a label set.
		return
	}
	cw := m.cand[pub] + w
	if len(m.slots) < m.n {
		delete(m.cand, pub)
		m.slotLocked(pub, label, cw)
		return
	}
	var light *pubStats
	for _, s := range m.slots {
		if light == nil || s.weight < light.weight || (s.weight == light.weight && s.label > light.label) {
			light = s
		}
	}
	if cw <= light.weight {
		m.candLocked(pub, cw)
		return
	}
	delete(m.slots, light.pub)
	delete(m.labels, light.label)
	m.other.fold(light)
	delete(m.cand, pub)
	m.candLocked(light.pub, light.weight)
	m.slotLocked(pub, label, cw)
	m.promoted++
}

// fold adds every counter of d into s. A demoted slot's counts are folded
// into "other" before its series stop, so the sum of every family over its
// label sets never goes down when a slot changes hands.
func (s *pubStats) fold(d *pubStats) {
	s.fwdB += d.fwdB
	for k, v := range d.refB {
		s.refB[k] += v
	}
	for k, v := range d.refBB {
		s.refBB[k] += v
	}
	for i := range d.fwdP {
		s.fwdP[i] += d.fwdP[i]
		s.fwdBy[i] += d.fwdBy[i]
	}
	for k, v := range d.refP {
		s.refP[k] += v
	}
	for k, v := range d.refBy {
		s.refBy[k] += v
	}
	for k, v := range d.seqGaps {
		s.seqGaps[k] += v
	}
}

func (m *meter) slotLocked(pub [33]byte, label string, w uint64) {
	s := newPubStats(label, pub, m.classes.len())
	s.weight = w
	m.slots[pub] = s
	m.labels[label] = struct{}{}
}

// candLocked tracks pub's weight as a candidate, dropping the lightest
// candidate when full and pub is heavier (else pub is not tracked).
func (m *meter) candLocked(pub [33]byte, w uint64) {
	if _, ok := m.cand[pub]; ok || len(m.cand) < m.n {
		m.cand[pub] = w
		return
	}
	var minPub [33]byte
	minW := ^uint64(0)
	for p, cw := range m.cand {
		if cw < minW {
			minPub, minW = p, cw
		}
	}
	if w > minW {
		delete(m.cand, minPub)
		m.cand[pub] = w
	}
}

// accepted commits one verified batch's outcomes.
func (m *meter) accepted(pub [33]byte, weight uint64, t *batchTally) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.admitLocked(pub, weight)
	s := m.statsLocked(pub)
	for i := range t.fwdP {
		s.fwdP[i] += t.fwdP[i]
		s.fwdBy[i] += t.fwdBy[i]
	}
	for _, e := range t.ref {
		s.refP[e.key]++
		s.refBy[e.key] += uint64(e.bytes)
	}
	switch {
	case t.refused != nil:
		s.refB[*t.refused]++
	case t.forwarded:
		s.fwdB++
	default:
		s.refB[refKey{stageEmit, "no_packet_forwarded"}]++
	}
}

// refusedAs commits a batch refused before policy for reason, against pub
// when the refusal is tied to a verified publisher (nil otherwise).
func (m *meter) refusedAs(reason string, pub *[33]byte, bytes int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.unknown
	if pub != nil {
		s = m.statsLocked(*pub)
	}
	k := refKey{stageVerify, reason}
	s.refB[k]++
	s.refBB[k] += uint64(bytes)
}

// refused commits a batch the verifier refused.
func (m *meter) refused(r *verify.Refusal, bytes int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.unknown
	reason := labelUnknown
	if r != nil {
		reason = r.Reason.String()
		if r.HasPublisher {
			s = m.statsLocked(r.Publisher)
		}
	}
	k := refKey{stageVerify, reason}
	s.refB[k]++
	s.refBB[k] += uint64(bytes)
}

// seqGap counts n skipped sequence numbers for a verified publisher's topic.
func (m *meter) seqGap(pub [33]byte, topic string, n uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.topics[topic]; !ok {
		if len(m.topics) >= maxTopicLabels {
			topic = labelOther
		} else {
			m.topics[topic] = struct{}{}
		}
	}
	m.statsLocked(pub).seqGaps[topic] += n
}

// snapshot copies the counters in label order, so the exposition is written
// without the lock.
func (m *meter) snapshot() (all []*pubStats, promoted uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := func(s *pubStats) *pubStats {
		c := *s
		c.refB, c.refBB = maps(s.refB), maps(s.refBB)
		c.refP, c.refBy = maps(s.refP), maps(s.refBy)
		c.seqGaps = maps(s.seqGaps)
		c.fwdP, c.fwdBy = slices.Clone(s.fwdP), slices.Clone(s.fwdBy)
		return &c
	}
	for _, s := range m.slots {
		all = append(all, cp(s))
	}
	sort.Slice(all, func(i, j int) bool { return all[i].label < all[j].label })
	all = append(all, cp(m.other), cp(m.unknown))
	return all, m.promoted
}

func maps[K comparable](in map[K]uint64) map[K]uint64 {
	out := make(map[K]uint64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func sortedKeys[K comparable](in map[K]uint64, less func(a, b K) bool) []K {
	ks := make([]K, 0, len(in))
	for k := range in {
		ks = append(ks, k)
	}
	sort.Slice(ks, func(i, j int) bool { return less(ks[i], ks[j]) })
	return ks
}

// writeMeter writes the labeled families. Only non-zero series are
// written; every one of them is inside the bounded label sets above.
func (r *Router) writeMeter(bw *bufio.Writer) {
	all, promoted := r.meter.snapshot()
	names := r.meter.classes.names
	family := func(name, help string) {
		fmt.Fprintf(bw, "# HELP %s %s\n# TYPE %s counter\n", name, help, name)
	}
	refLess := func(a, b refKey) bool { return a.stage < b.stage || (a.stage == b.stage && a.reason < b.reason) }
	pktLess := func(a, b pktKey) bool { return a.class < b.class || (a.class == b.class && a.reason < b.reason) }

	family("bgw_router_publisher_batches_forwarded_total", "Verified batches with at least one packet forwarded, per publisher (16 hex characters of the key; top N plus other).")
	for _, s := range all {
		if s.fwdB > 0 {
			fmt.Fprintf(bw, "bgw_router_publisher_batches_forwarded_total{publisher=%s} %d\n", lv(s.label), s.fwdB)
		}
	}
	family("bgw_router_publisher_batches_refused_total", "Batches refused, per publisher (the tree's verified owner, or unknown), stage and reason.")
	for _, s := range all {
		for _, k := range sortedKeys(s.refB, refLess) {
			fmt.Fprintf(bw, "bgw_router_publisher_batches_refused_total{publisher=%s,stage=%s,reason=%s} %d\n", lv(s.label), lv(k.stage), lv(k.reason), s.refB[k])
		}
	}
	family("bgw_router_publisher_batch_bytes_refused_total", "Delivery record bytes of batches the verifier refused, per publisher and reason.")
	for _, s := range all {
		for _, k := range sortedKeys(s.refBB, refLess) {
			fmt.Fprintf(bw, "bgw_router_publisher_batch_bytes_refused_total{publisher=%s,stage=%s,reason=%s} %d\n", lv(s.label), lv(k.stage), lv(k.reason), s.refBB[k])
		}
	}
	family("bgw_router_publisher_packets_forwarded_total", "Inner packets forwarded, per publisher and destination prefix class.")
	for _, s := range all {
		for c, v := range s.fwdP {
			if v > 0 {
				fmt.Fprintf(bw, "bgw_router_publisher_packets_forwarded_total{publisher=%s,dst_class=%s} %d\n", lv(s.label), lv(names[c]), v)
			}
		}
	}
	family("bgw_router_publisher_bytes_forwarded_total", "Inner packet bytes forwarded, per publisher and destination prefix class.")
	for _, s := range all {
		for c, v := range s.fwdBy {
			if v > 0 {
				fmt.Fprintf(bw, "bgw_router_publisher_bytes_forwarded_total{publisher=%s,dst_class=%s} %d\n", lv(s.label), lv(names[c]), v)
			}
		}
	}
	family("bgw_router_publisher_packets_refused_total", "Inner packets of verified batches refused, per publisher, destination prefix class, stage and reason.")
	for _, s := range all {
		for _, k := range sortedKeys(s.refP, pktLess) {
			st, rs := k.reason.labels()
			fmt.Fprintf(bw, "bgw_router_publisher_packets_refused_total{publisher=%s,dst_class=%s,stage=%s,reason=%s} %d\n", lv(s.label), lv(names[k.class]), lv(st), lv(rs), s.refP[k])
		}
	}
	family("bgw_router_publisher_bytes_refused_total", "Inner packet bytes of verified batches refused, per publisher, destination prefix class, stage and reason.")
	for _, s := range all {
		for _, k := range sortedKeys(s.refBy, pktLess) {
			st, rs := k.reason.labels()
			fmt.Fprintf(bw, "bgw_router_publisher_bytes_refused_total{publisher=%s,dst_class=%s,stage=%s,reason=%s} %d\n", lv(s.label), lv(names[k.class]), lv(st), lv(rs), s.refBy[k])
		}
	}
	fmt.Fprintf(bw, "# HELP bgw_router_meter_publisher_slots Publishers metered under their own label (N; the rest are other).\n# TYPE bgw_router_meter_publisher_slots gauge\nbgw_router_meter_publisher_slots %d\n", r.meter.n)
	fmt.Fprintf(bw, "# HELP bgw_router_meter_slot_promotions_total Publisher label slots handed to a heavier publisher (the lighter one's counts fold into other and its series stop).\n# TYPE bgw_router_meter_slot_promotions_total counter\nbgw_router_meter_slot_promotions_total %d\n", promoted)

	// Sequence gaps: labeled samples only (top N publishers plus other, at
	// most maxTopicLabels topics plus other). There is no unlabelled total
	// sample in the family, so a sum over it counts every gap once, and a
	// demoted slot's gaps fold into other, so that sum never goes down.
	family("bgw_router_seq_gaps_total", "Batch sequence numbers skipped, per publisher (top N plus other) and topic (bounded, plus other); sum the family for the total (a demoted publisher's gaps fold into other).")
	for _, s := range all {
		for _, topic := range sortedKeys(s.seqGaps, func(a, b string) bool { return a < b }) {
			fmt.Fprintf(bw, "bgw_router_seq_gaps_total{publisher=%s,topic=%s} %d\n", lv(s.label), lv(topic), s.seqGaps[topic])
		}
	}
}
