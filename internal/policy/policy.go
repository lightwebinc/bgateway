package policy

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/decred/dcrd/dcrec/secp256k1/v4"

	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/policy/packet"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/verify"
)

// MaxPolicySize bounds a policy file.
const MaxPolicySize = 1 << 20

// DefaultMTU is the inner MTU when the policy names none.
const DefaultMTU = 1280

// Config is the policy record. The JSON names are the
// schema.
type Config struct {
	// Publisher is the allow or block list of identity keys (hex, compressed),
	// or any funded publisher.
	Publisher PublisherRule `json:"publisher"`
	// Topic lists the topics served.
	Topic []string `json:"topic"`
	// InnerSrc lists the prefixes allowed as inner source. The longest
	// matching prefix decides; certified requires a BCA match.
	InnerSrc []SrcRule `json:"inner_src"`
	// InnerDst lists the unicast prefixes forwarded and the multicast groups
	// allowed for re-emission.
	InnerDst DstRule `json:"inner_dst"`
	// ProtoPort is the 5-tuple filter.
	ProtoPort ProtoPortRule `json:"proto_port"`
	// Rewrite is applied by the emitter.
	Rewrite RewriteRule `json:"rewrite"`
	// MTU is the largest inner packet accepted; zero means 1280.
	MTU int `json:"mtu"`
	// Rate bounds each publisher.
	Rate RateRule `json:"rate"`
	// Mode says how this router emits.
	Mode ModeRule `json:"mode"`
	// Terms is carried for the commercial layer and not read here.
	Terms json.RawMessage `json:"terms,omitempty"`
	// MixedFamilies allows a batch to mix IPv4 and IPv6 packets.
	MixedFamilies bool `json:"mixed_families"`
	// MaxAgeMs, when set, is the router's own age policy: a batch whose
	// created time is older than this is dropped as late. Lateness is the
	// router's decision; the plane always repairs.
	MaxAgeMs uint64 `json:"max_age_ms"`
	// AllowSourceRouted admits inner packets whose header destination is not
	// their final one (an IPv6 Routing header with segments left, an IPv4
	// source route option). Off by default: inner_dst checks only the header
	// destination, so such a packet could reach a destination the rule does
	// not name.
	AllowSourceRouted bool `json:"allow_source_routed"`
	// Funded, when present, gates every publisher on the pay-per-flow
	// funded-state feed (bflow): a funded
	// publisher passes, a throttled one gets the feed's token bucket, a
	// dropped one is refused. The router reads the feed with -funded-feed
	// (funded.go and docs/bflow-seam.md).
	Funded *FundedRule `json:"funded,omitempty"`
}

// PublisherRule is the publisher allow or block list.
type PublisherRule struct {
	Allow     []string `json:"allow"`
	Block     []string `json:"block"`
	AnyFunded bool     `json:"any_funded"`
}

// SrcRule is one inner-source prefix.
type SrcRule struct {
	Prefix    string `json:"prefix"`
	Certified bool   `json:"certified"`
}

// DstRule is the inner-destination rule.
type DstRule struct {
	Prefixes []string `json:"prefixes"`
	Groups   []string `json:"groups"`
}

// ProtoPortRule is an ordered 5-tuple filter; the first matching rule
// decides, and Default ("allow" or "deny", "allow" when empty) decides the
// rest.
type ProtoPortRule struct {
	Default string      `json:"default"`
	Rules   []ProtoPort `json:"rules"`
}

// ProtoPort is one filter rule. Zero or empty fields match anything; a rule
// with ports never matches a packet without them (a later fragment).
type ProtoPort struct {
	Proto    uint8  `json:"proto"`
	Src      string `json:"src"`
	Dst      string `json:"dst"`
	SrcPorts string `json:"src_ports"`
	DstPorts string `json:"dst_ports"`
	Action   string `json:"action"`
}

// RewriteRule is what the emitter changes in a forwarded packet.
type RewriteRule struct {
	// NPTv6 lists RFC 6296 prefix translations.
	NPTv6 []NPTv6Rule `json:"nptv6"`
	// DSCP, when set (0 to 63), overwrites the packet's DSCP.
	DSCP *int `json:"dscp"`
	// DecrementHopLimit is true unless set false: the router is a hop.
	DecrementHopLimit *bool `json:"decrement_hop_limit"`
}

// NPTv6Rule translates Field ("src" or "dst") from Inside to Outside.
type NPTv6Rule struct {
	Inside  string `json:"inside"`
	Outside string `json:"outside"`
	Field   string `json:"field"`
}

// RateRule is a per-publisher token bucket; zero means unlimited. A burst
// left at zero defaults to one second of the rate, raised to one packet (and
// to the MTU for bytes) so a packet can always pass at the average rate; an
// explicit burst below that is refused, since the bucket could never hold one
// packet.
type RateRule struct {
	PacketsPerSecond float64 `json:"packets_per_second"`
	BytesPerSecond   float64 `json:"bytes_per_second"`
	BurstPackets     float64 `json:"burst_packets"`
	BurstBytes       float64 `json:"burst_bytes"`
	MaxBatchPackets  int     `json:"max_batch_packets"`
}

// ModeRule is how this router emits.
type ModeRule struct {
	// StripEmit is true unless set false.
	StripEmit *bool `json:"strip_emit"`
	// BEEFThrough lists next hops for BEEF-through; empty means none.
	BEEFThrough []string `json:"beef_through"`
}

// CertChecker answers whether src is an address the publisher certifies
// under the BCA registration its tree carries.
type CertChecker interface {
	Certified(publisher [33]byte, tree chainhash.Hash, reg carrier.Registration, src netip.Addr) bool
}

// Reason is why a packet or a batch was dropped.
type Reason uint8

// Reasons.
const (
	ReasonNone Reason = iota
	ReasonPublisher
	ReasonTopic
	ReasonMode
	ReasonLate
	ReasonBatchSize
	ReasonMixedFamilies
	ReasonMalformed
	ReasonMTU
	ReasonSrc
	ReasonNotCertified
	ReasonDst
	ReasonGroup
	ReasonProtoPort
	ReasonRate
	ReasonSourceRoute
	// ReasonUnfunded: the funded-state feed says the publisher is dropped
	// (a delinquent channel, or no channel at all).
	ReasonUnfunded
	// ReasonUnfundedThrottle: the publisher is throttled (a lapsed channel,
	// or a stale feed past its credit window) and the packet was over the
	// throttle's token bucket.
	ReasonUnfundedThrottle
	numReasons
)

var reasonNames = [numReasons]string{
	"none", "publisher", "topic", "mode", "late", "batch_size", "mixed_families",
	"malformed", "mtu", "src", "not_certified", "dst", "group", "proto_port", "rate",
	"source_route", "unfunded", "unfunded_throttle",
}

func (r Reason) String() string {
	if r < numReasons {
		return reasonNames[r]
	}
	return "reason_" + strconv.Itoa(int(r))
}

// Reasons lists every drop reason (not ReasonNone), for metrics.
func Reasons() []Reason {
	out := make([]Reason, 0, numReasons-1)
	for r := ReasonNone + 1; r < numReasons; r++ {
		out = append(out, r)
	}
	return out
}

// Action is what to do with a batch.
type Action uint8

// Actions.
const (
	ActionDrop Action = iota
	ActionStripEmit
	ActionBEEFThrough
)

func (a Action) String() string {
	switch a {
	case ActionStripEmit:
		return "strip_emit"
	case ActionBEEFThrough:
		return "beef_through"
	}
	return "drop"
}

// Verdict is one packet's outcome.
type Verdict struct {
	Allow  bool
	Reason Reason
	Info   packet.Info
}

// Decision is a batch's outcome. When Action is ActionDrop, Reason says
// why and every packet verdict carries it. Otherwise each packet has its own
// verdict.
type Decision struct {
	Action  Action
	Reason  Reason
	Packets []Verdict
}

// Allowed counts the allowed packets.
func (d Decision) Allowed() int {
	n := 0
	for _, v := range d.Packets {
		if v.Allow {
			n++
		}
	}
	return n
}

type srcRule struct {
	prefix    netip.Prefix
	certified bool
}

type portRange struct{ lo, hi uint16 }

func (r *portRange) match(p uint16) bool { return r == nil || (p >= r.lo && p <= r.hi) }

type ppRule struct {
	proto    uint8
	src, dst netip.Prefix
	sp, dp   *portRange
	allow    bool
}

// Policy is a compiled Config. Decide is safe for concurrent use.
type Policy struct {
	cfg        Config
	allow      map[[33]byte]struct{}
	block      map[[33]byte]struct{}
	topics     map[string]struct{}
	topicIDs   map[[32]byte]string
	src        []srcRule
	dst        []netip.Prefix
	groups     []netip.Prefix
	pp         []ppRule
	ppDefault  bool
	mtu        int
	stripEmit  bool
	cert       CertChecker
	maxAge     time.Duration
	rate       *limiter
	funded     *Funded
	id         [32]byte
	now        func() time.Time
	dropped    [numReasons]atomic.Uint64
	allowedCnt atomic.Uint64
}

// Load reads and compiles a policy file.
func Load(path string, cert CertChecker) (*Policy, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(io.LimitReader(f, MaxPolicySize+1)); err != nil {
		return nil, err
	}
	if buf.Len() > MaxPolicySize {
		return nil, fmt.Errorf("policy: %s exceeds %d bytes", path, MaxPolicySize)
	}
	return Parse(buf.Bytes(), cert)
}

// Parse compiles a policy document. Unknown fields are refused.
func Parse(data []byte, cert CertChecker) (*Policy, error) {
	if len(data) > MaxPolicySize {
		return nil, fmt.Errorf("policy: document exceeds %d bytes", MaxPolicySize)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var c Config
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("policy: %w", err)
	}
	if dec.More() {
		return nil, errors.New("policy: trailing data after the document")
	}
	p, err := New(c, cert)
	if err != nil {
		return nil, err
	}
	p.id = sha256.Sum256(data)
	return p, nil
}

func parseKeys(list []string) (map[[33]byte]struct{}, error) {
	m := make(map[[33]byte]struct{}, len(list))
	for _, s := range list {
		b, err := hex.DecodeString(s)
		if err != nil || len(b) != 33 {
			return nil, fmt.Errorf("policy: publisher %q is not a 33-byte hex key", s)
		}
		if _, err := secp256k1.ParsePubKey(b); err != nil {
			return nil, fmt.Errorf("policy: publisher %q is not a valid key", s)
		}
		m[[33]byte(b)] = struct{}{}
	}
	return m, nil
}

func parsePrefix(s string) (netip.Prefix, error) {
	p, err := netip.ParsePrefix(s)
	if err != nil {
		return netip.Prefix{}, fmt.Errorf("policy: prefix %q: %w", s, err)
	}
	return p.Masked(), nil
}

func parsePorts(s string) (*portRange, error) {
	if s == "" {
		return nil, nil
	}
	lo, hi, found := strings.Cut(s, "-")
	a, err := strconv.ParseUint(strings.TrimSpace(lo), 10, 16)
	if err != nil {
		return nil, fmt.Errorf("policy: port range %q", s)
	}
	b := a
	if found {
		if b, err = strconv.ParseUint(strings.TrimSpace(hi), 10, 16); err != nil || b < a {
			return nil, fmt.Errorf("policy: port range %q", s)
		}
	}
	return &portRange{uint16(a), uint16(b)}, nil
}

func parseAction(s string, empty bool) (bool, error) {
	switch s {
	case "allow":
		return true, nil
	case "deny":
		return false, nil
	case "":
		return empty, nil
	}
	return false, fmt.Errorf("policy: action %q is not allow or deny", s)
}

// New compiles c. cert may be nil when no inner_src rule is certified.
func New(c Config, cert CertChecker) (*Policy, error) {
	p := &Policy{cfg: c, cert: cert, now: time.Now, topics: map[string]struct{}{}, topicIDs: map[[32]byte]string{}}
	var err error
	if p.allow, err = parseKeys(c.Publisher.Allow); err != nil {
		return nil, err
	}
	if p.block, err = parseKeys(c.Publisher.Block); err != nil {
		return nil, err
	}
	for _, t := range c.Topic {
		if t == "" || len(t) > record.MaxTopicLen {
			return nil, fmt.Errorf("policy: topic %q", t)
		}
		p.topics[t] = struct{}{}
		p.topicIDs[objfmt.TopicID(t)] = t
	}
	for _, r := range c.InnerSrc {
		pr, err := parsePrefix(r.Prefix)
		if err != nil {
			return nil, err
		}
		if r.Certified && cert == nil {
			return nil, fmt.Errorf("policy: inner_src %s requires certification but no checker is configured", pr)
		}
		p.src = append(p.src, srcRule{pr, r.Certified})
	}
	sort.SliceStable(p.src, func(i, j int) bool { return p.src[i].prefix.Bits() > p.src[j].prefix.Bits() })
	for _, s := range c.InnerDst.Prefixes {
		pr, err := parsePrefix(s)
		if err != nil {
			return nil, err
		}
		p.dst = append(p.dst, pr)
	}
	for _, s := range c.InnerDst.Groups {
		pr, err := parsePrefix(s)
		if err != nil {
			return nil, err
		}
		if !pr.Addr().IsMulticast() {
			return nil, fmt.Errorf("policy: group %s is not multicast", pr)
		}
		p.groups = append(p.groups, pr)
	}
	if p.ppDefault, err = parseAction(c.ProtoPort.Default, true); err != nil {
		return nil, err
	}
	for i, r := range c.ProtoPort.Rules {
		var pr ppRule
		pr.proto = r.Proto
		if r.Src != "" {
			if pr.src, err = parsePrefix(r.Src); err != nil {
				return nil, err
			}
		}
		if r.Dst != "" {
			if pr.dst, err = parsePrefix(r.Dst); err != nil {
				return nil, err
			}
		}
		if pr.sp, err = parsePorts(r.SrcPorts); err != nil {
			return nil, err
		}
		if pr.dp, err = parsePorts(r.DstPorts); err != nil {
			return nil, err
		}
		if r.Action == "" {
			return nil, fmt.Errorf("policy: proto_port rule %d has no action", i)
		}
		if pr.allow, err = parseAction(r.Action, false); err != nil {
			return nil, err
		}
		p.pp = append(p.pp, pr)
	}
	for _, n := range c.Rewrite.NPTv6 {
		if n.Field != "src" && n.Field != "dst" {
			return nil, fmt.Errorf("policy: nptv6 field %q is not src or dst", n.Field)
		}
		in, err1 := parsePrefix(n.Inside)
		out, err2 := parsePrefix(n.Outside)
		if err1 != nil || err2 != nil || !in.Addr().Is6() || !out.Addr().Is6() || in.Bits() != out.Bits() || in.Bits() < 1 || in.Bits() > 48 {
			return nil, fmt.Errorf("policy: nptv6 %s to %s needs two IPv6 prefixes of one length from /1 to /48", n.Inside, n.Outside)
		}
	}
	if c.Rewrite.DSCP != nil && (*c.Rewrite.DSCP < 0 || *c.Rewrite.DSCP > 63) {
		return nil, fmt.Errorf("policy: dscp %d", *c.Rewrite.DSCP)
	}
	p.mtu = c.MTU
	if p.mtu == 0 {
		p.mtu = DefaultMTU
	}
	if p.mtu < 20 || p.mtu > record.MaxPacketSize {
		return nil, fmt.Errorf("policy: mtu %d", p.mtu)
	}
	r := c.Rate
	if r.PacketsPerSecond < 0 || r.BytesPerSecond < 0 || r.BurstPackets < 0 || r.BurstBytes < 0 || r.MaxBatchPackets < 0 {
		return nil, errors.New("policy: negative rate")
	}
	if r.PacketsPerSecond > 0 && r.BurstPackets > 0 && r.BurstPackets < 1 {
		return nil, fmt.Errorf("policy: burst_packets %g is below one packet", r.BurstPackets)
	}
	if r.BytesPerSecond > 0 && r.BurstBytes > 0 && r.BurstBytes < float64(p.mtu) {
		return nil, fmt.Errorf("policy: burst_bytes %g is below the mtu %d, so no full-size packet could pass", r.BurstBytes, p.mtu)
	}
	if r.PacketsPerSecond > 0 || r.BytesPerSecond > 0 {
		p.rate = newLimiter(r, p.mtu)
	}
	p.stripEmit = c.Mode.StripEmit == nil || *c.Mode.StripEmit
	p.maxAge = time.Duration(c.MaxAgeMs) * time.Millisecond
	if c.Funded != nil {
		if p.funded, err = newFunded(*c.Funded, p.mtu); err != nil {
			return nil, err
		}
	}
	doc, err := json.Marshal(c)
	if err != nil {
		return nil, fmt.Errorf("policy: %w", err)
	}
	p.id = sha256.Sum256(doc)
	return p, nil
}

// ID is the policy's identity in a usage leaf (bflow bgw-v1 "policy"):
// SHA-256 of the document as Parse read it, or of the configuration's JSON
// for a policy built with New.
func (p *Policy) ID() [32]byte { return p.id }

// Funded returns the funded-state rule's state, or nil when the policy has
// no funded rule. The router feeds it with Funded.Apply.
func (p *Policy) Funded() *Funded { return p.funded }

// Config returns the policy's document.
func (p *Policy) Config() Config { return p.cfg }

// SetClock replaces the clock (tests).
func (p *Policy) SetClock(now func() time.Time) { p.now = now }

// TopicName is the served topic whose TopicID is id: a version 2 record
// names its network by TopicID alone.
func (p *Policy) TopicName(id [32]byte) (string, bool) {
	t, ok := p.topicIDs[id]
	return t, ok
}

// CertifiedRules reports whether any inner_src rule asks for a certified
// source.
func (p *Policy) CertifiedRules() bool {
	for _, r := range p.src {
		if r.certified {
			return true
		}
	}
	return false
}

// AdmitPublisher is the cheap publisher rule, run before any signature
// (verify.Options.Admit): a blocked key is refused, then any funded
// publisher passes when the policy says so, else only the allow list.
func (p *Policy) AdmitPublisher(pub [33]byte) bool {
	if _, ok := p.block[pub]; ok {
		return false
	}
	if p.cfg.Publisher.AnyFunded {
		return true
	}
	_, ok := p.allow[pub]
	return ok
}

// Listed reports whether pub is on the allow list and not blocked: a claim
// the operator vouches for (verify.Options.Known). Under any_funded the
// allow list may be empty; Listed then says false.
func (p *Policy) Listed(pub [33]byte) bool {
	if _, ok := p.block[pub]; ok {
		return false
	}
	_, ok := p.allow[pub]
	return ok
}

// Dropped returns the drop count for a reason (per packet).
func (p *Policy) Dropped(r Reason) uint64 {
	if r >= numReasons {
		return 0
	}
	return p.dropped[r].Load()
}

// AllowedPackets is the count of packets allowed.
func (p *Policy) AllowedPackets() uint64 { return p.allowedCnt.Load() }

func (p *Policy) dropAll(b *verify.Batch, r Reason) Decision {
	d := Decision{Action: ActionDrop, Reason: r, Packets: make([]Verdict, len(b.Packets))}
	for i := range d.Packets {
		d.Packets[i].Reason = r
	}
	p.dropped[r].Add(uint64(len(b.Packets)))
	return d
}

// Decide applies the policy to a verified batch.
func (p *Policy) Decide(b *verify.Batch) Decision {
	if !p.AdmitPublisher(b.Publisher) {
		return p.dropAll(b, ReasonPublisher)
	}
	if _, ok := p.topics[b.Topic]; !ok {
		return p.dropAll(b, ReasonTopic)
	}
	// The funded rule reads the batch's verified publisher: a refusal is
	// counted against the key whose tree the carrier spent.
	fs := FeedFunded
	if p.funded != nil {
		if fs = p.funded.State(b.Publisher, p.now()); fs == FeedDropped {
			return p.dropAll(b, ReasonUnfunded)
		}
	}
	action := p.action(b.Mode)
	if action == ActionDrop {
		return p.dropAll(b, ReasonMode)
	}
	if p.maxAge > 0 {
		now := p.now().UnixMicro()
		if now > 0 && uint64(now) > b.Created && time.Duration(uint64(now)-b.Created)*time.Microsecond > p.maxAge {
			return p.dropAll(b, ReasonLate)
		}
	}
	if n := p.cfg.Rate.MaxBatchPackets; n > 0 && len(b.Packets) > n {
		return p.dropAll(b, ReasonBatchSize)
	}
	d := Decision{Action: action, Packets: make([]Verdict, len(b.Packets))}
	fam := uint8(0)
	for i, pkt := range b.Packets {
		v := &d.Packets[i]
		in, err := packet.Parse(pkt)
		if err != nil {
			v.Reason = ReasonMalformed
			continue
		}
		v.Info = in
		if fam == 0 {
			fam = in.Version
		} else if fam != in.Version && !p.cfg.MixedFamilies {
			return p.dropAll(b, ReasonMixedFamilies)
		}
		v.Reason = p.packet(b, pkt, in)
	}
	if action == ActionBEEFThrough {
		// BEEF-through forwards the object whole; any packet the policy
		// refuses refuses the batch, since the object cannot be split
		// without re-signing it. The buckets are spent for the whole object
		// at once, and a bucket that cannot pass it refuses the batch: the
		// router forwards on the action, so a per-packet verdict here would
		// be ignored.
		for _, v := range d.Packets {
			if v.Reason != ReasonNone {
				return p.dropAll(b, v.Reason)
			}
		}
		n := 0
		for _, pkt := range b.Packets {
			n += len(pkt)
		}
		if fs == FeedThrottled && !p.funded.takeObject(b.Publisher, len(b.Packets), n, p.now()) {
			return p.dropAll(b, ReasonUnfundedThrottle)
		}
		if p.rate != nil && !p.rate.takeObject(b.Publisher, len(b.Packets), n, p.now()) {
			return p.dropAll(b, ReasonRate)
		}
		for i := range d.Packets {
			d.Packets[i].Allow = true
		}
		p.allowedCnt.Add(uint64(len(d.Packets)))
		return d
	}
	for i := range d.Packets {
		v := &d.Packets[i]
		if v.Reason == ReasonNone && fs == FeedThrottled && !p.funded.take(b.Publisher, len(b.Packets[i]), p.now()) {
			v.Reason = ReasonUnfundedThrottle
		}
		if v.Reason == ReasonNone && p.rate != nil && !p.rate.take(b.Publisher, len(b.Packets[i]), p.now()) {
			v.Reason = ReasonRate
		}
		if v.Reason == ReasonNone {
			v.Allow = true
			p.allowedCnt.Add(1)
		} else {
			p.dropped[v.Reason].Add(1)
		}
	}
	return d
}

func (p *Policy) action(m record.Mode) Action {
	beef := len(p.cfg.Mode.BEEFThrough) > 0
	switch m {
	case record.ModeStripEmit:
		if p.stripEmit {
			return ActionStripEmit
		}
	case record.ModeBEEFThrough:
		if beef {
			return ActionBEEFThrough
		}
		if p.stripEmit {
			return ActionStripEmit
		}
	case record.ModeEither:
		if p.stripEmit {
			return ActionStripEmit
		}
		if beef {
			return ActionBEEFThrough
		}
	}
	return ActionDrop
}

func (p *Policy) packet(b *verify.Batch, pkt []byte, in packet.Info) Reason {
	if len(pkt) > p.mtu {
		return ReasonMTU
	}
	if in.SourceRouted && !p.cfg.AllowSourceRouted {
		return ReasonSourceRoute
	}
	// Source: longest matching prefix.
	matched := false
	for _, r := range p.src {
		if r.prefix.Contains(in.Src) {
			if r.certified && !p.cert.Certified(b.Publisher, b.Tree, b.Registration, in.Src) {
				return ReasonNotCertified
			}
			matched = true
			break
		}
	}
	if !matched {
		return ReasonSrc
	}
	if in.Dst.IsMulticast() {
		if !anyContains(p.groups, in.Dst) {
			return ReasonGroup
		}
	} else if !anyContains(p.dst, in.Dst) {
		return ReasonDst
	}
	for _, r := range p.pp {
		if r.proto != 0 && r.proto != in.Proto {
			continue
		}
		if r.src.IsValid() && !r.src.Contains(in.Src) || r.dst.IsValid() && !r.dst.Contains(in.Dst) {
			continue
		}
		if r.sp != nil || r.dp != nil {
			if !in.HasPorts || !r.sp.match(in.SrcPort) || !r.dp.match(in.DstPort) {
				continue
			}
		}
		if r.allow {
			return ReasonNone
		}
		return ReasonProtoPort
	}
	if !p.ppDefault {
		return ReasonProtoPort
	}
	return ReasonNone
}

func anyContains(ps []netip.Prefix, a netip.Addr) bool {
	for _, p := range ps {
		if p.Contains(a) {
			return true
		}
	}
	return false
}

// limiter is a token bucket per publisher, packets and bytes.
type limiter struct {
	mu      sync.Mutex
	r       RateRule
	buckets map[[33]byte]*bucket
}

type bucket struct {
	pk, by float64
	last   time.Time
}

// maxBuckets bounds the limiter's publishers; beyond it, idle buckets (full
// after refill) are dropped, which loses nothing, and a new publisher is
// refused while every bucket is busy.
const maxBuckets = 1 << 16

func newLimiter(r RateRule, mtu int) *limiter {
	if r.BurstPackets == 0 {
		r.BurstPackets = max(r.PacketsPerSecond, 1)
	}
	if r.BurstBytes == 0 {
		r.BurstBytes = max(r.BytesPerSecond, float64(mtu))
	}
	return &limiter{r: r, buckets: map[[33]byte]*bucket{}}
}

func (l *limiter) refill(b *bucket, now time.Time) {
	dt := now.Sub(b.last).Seconds()
	if dt > 0 {
		b.pk = min(l.r.BurstPackets, b.pk+dt*l.r.PacketsPerSecond)
		b.by = min(l.r.BurstBytes, b.by+dt*l.r.BytesPerSecond)
		b.last = now
	}
}

func (l *limiter) take(pub [33]byte, n int, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.bucketLocked(pub, now)
	if b == nil {
		return false
	}
	if l.r.PacketsPerSecond > 0 && b.pk < 1 {
		return false
	}
	if l.r.BytesPerSecond > 0 && b.by < float64(n) {
		return false
	}
	if l.r.PacketsPerSecond > 0 {
		b.pk--
	}
	if l.r.BytesPerSecond > 0 {
		b.by -= float64(n)
	}
	return true
}

// takeObject spends a whole object (packets packets, n bytes) at once. It
// passes when the bucket holds one packet and min(n, burst) bytes, then
// spends all of it, borrowing below zero: an object larger than the burst
// still passes at the configured average rate (the debt refills before the
// next one), where a per-packet check would refuse it for ever.
func (l *limiter) takeObject(pub [33]byte, packets, n int, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.bucketLocked(pub, now)
	if b == nil {
		return false
	}
	if l.r.PacketsPerSecond > 0 && b.pk < 1 {
		return false
	}
	if l.r.BytesPerSecond > 0 && b.by < min(float64(n), l.r.BurstBytes) {
		return false
	}
	if l.r.PacketsPerSecond > 0 {
		b.pk -= float64(packets)
	}
	if l.r.BytesPerSecond > 0 {
		b.by -= float64(n)
	}
	return true
}

// bucketLocked returns pub's bucket refilled to now, or nil when the bucket
// bound is reached and no idle bucket can be evicted.
func (l *limiter) bucketLocked(pub [33]byte, now time.Time) *bucket {
	b, ok := l.buckets[pub]
	if !ok {
		if len(l.buckets) >= maxBuckets {
			for k, v := range l.buckets {
				l.refill(v, now)
				if v.pk >= l.r.BurstPackets && v.by >= l.r.BurstBytes {
					delete(l.buckets, k)
				}
			}
			if len(l.buckets) >= maxBuckets {
				return nil // fail closed rather than grow without bound
			}
		}
		b = &bucket{pk: l.r.BurstPackets, by: l.r.BurstBytes, last: now}
		l.buckets[pub] = b
	}
	l.refill(b, now)
	return b
}
