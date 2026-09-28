package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"net/netip"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/emit"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/policy"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/verify"
)

// mpub is a publisher fixture usable from tests, benchmarks and fuzz
// targets (testing.TB).
type mpub struct {
	chain *lab.Chain
	id    *ec.PrivateKey
	s     *carrier.FlowSigner
	tree  *transaction.Transaction
}

func newMPub(tb testing.TB, c *lab.Chain, label string, m int) *mpub {
	tb.Helper()
	id := lab.Key(label)
	s, err := carrier.NewFlowSigner(id)
	if err != nil {
		tb.Fatal(err)
	}
	src, unlock, err := c.Fund(lab.Key(label+" funder"), 100_000)
	if err != nil {
		tb.Fatal(err)
	}
	tree, err := carrier.BuildTree(context.Background(), s, carrier.TreeParams{Outputs: m, Satoshis: 1, Change: src.Outputs[0].LockingScript},
		carrier.Funding{Source: src, Vout: 0, Unlocker: unlock})
	if err != nil {
		tb.Fatal(err)
	}
	if _, _, err := c.Mine(tree); err != nil {
		tb.Fatal(err)
	}
	return &mpub{chain: c, id: id, s: s, tree: tree}
}

func (p *mpub) key() [33]byte { return [33]byte(p.id.PubKey().Compressed()) }

func (p *mpub) label() string { return hex.EncodeToString(p.id.PubKey().Compressed())[:pubLabelLen] }

func (p *mpub) carrier(tb testing.TB, vout uint32, seq uint64, pkts ...[]byte) *transaction.Transaction {
	tb.Helper()
	r := &record.Record{Topic: topic, Seq: seq, Mode: record.ModeStripEmit, Created: uint64(time.Now().UnixMicro()), Salt: [8]byte{byte(seq), byte(vout)}}
	copy(r.Publisher[:], p.id.PubKey().Compressed())
	for _, k := range pkts {
		r.Packets = append(r.Packets, append([]byte{}, k...))
	}
	rec, err := r.Encode()
	if err != nil {
		tb.Fatal(err)
	}
	k, err := carrier.BuildCarrier(context.Background(), p.s, p.tree, vout, rec)
	if err != nil {
		tb.Fatal(err)
	}
	return k
}

func wrap(tb testing.TB, k *transaction.Transaction, atomic bool) []byte {
	tb.Helper()
	var obj []byte
	var err error
	if atomic {
		obj, err = carrier.AtomicBEEF(k)
	} else {
		obj, err = carrier.BEEFTxidOnly(k)
	}
	if err != nil {
		tb.Fatal(err)
	}
	sub, err := carrier.Submission(topic, obj, carrier.MaxObjectOpen)
	if err != nil {
		tb.Fatal(err)
	}
	return objfmt.EncodeBEEFDelivery(objfmt.TopicID(topic), sub)
}

func (p *mpub) delivery(tb testing.TB, vout uint32, seq uint64, atomic bool, pkts ...[]byte) []byte {
	tb.Helper()
	return wrap(tb, p.carrier(tb, vout, seq, pkts...), atomic)
}

// forged is p's carrier on vout carrying the signature of another of p's
// carriers: right key, wrong message.
func (p *mpub) forged(tb testing.TB, vout uint32, seq uint64, pkts ...[]byte) []byte {
	tb.Helper()
	k := p.carrier(tb, vout, seq, pkts...)
	donor := p.carrier(tb, vout+1, seq+1000, pkts...)
	c := k.ShallowClone()
	c.Inputs[0].UnlockingScript = donor.Inputs[0].UnlockingScript
	c.Inputs[0].SourceTransaction = p.tree
	return wrap(tb, c, true)
}

func meterPolicy(tb testing.TB, pubs ...*mpub) *policy.Policy {
	tb.Helper()
	var keys []string
	for _, p := range pubs {
		keys = append(keys, fmt.Sprintf("%q", hex.EncodeToString(p.id.PubKey().Compressed())))
	}
	doc := fmt.Sprintf(`{
  "publisher": {"allow": [%s]},
  "topic": [%q],
  "inner_src": [{"prefix": "2001:db8:1::/48"}],
  "inner_dst": {"prefixes": ["2001:db8:2::/48", "2001:db8:2:5::/64"], "groups": ["ff3e::/16"]},
  "proto_port": {"default": "allow", "rules": [{"proto": 17, "dst_ports": "22", "action": "deny"}]},
  "rewrite": {"nptv6": [{"inside": "2001:db8:1::/48", "outside": "2001:db8:99::/48", "field": "src"}]},
  "mtu": 1500
}`, strings.Join(keys, ", "), topic)
	pol, err := policy.Parse([]byte(doc), nil)
	if err != nil {
		tb.Fatal(err)
	}
	return pol
}

func meterRouter(tb testing.TB, c *lab.Chain, n int, pubs ...*mpub) *Router {
	tb.Helper()
	return meterRouterWith(tb, c, meterPolicy(tb, pubs...), n)
}

// meterRouterWith is a fresh router (empty caches, empty meter) over an
// existing policy, discarding what it emits.
func meterRouterWith(tb testing.TB, c *lab.Chain, pol *policy.Policy, n int) *Router {
	tb.Helper()
	rw, err := emit.NewRewriter(pol.Config().Rewrite)
	if err != nil {
		tb.Fatal(err)
	}
	v, err := verify.New(verify.Options{Tracker: c.Store, Admit: pol.AdmitPublisher})
	if err != nil {
		tb.Fatal(err)
	}
	r := NewRouter(v, pol, rw, &emit.Discard{}, nil)
	r.SetMeterPublishers(n)
	return r
}

var sampleLine = regexp.MustCompile(`^[a-z_]+(\{([a-z_]+="([^"\\\n]|\\["\\n])*",?)+\})? [0-9]+$`)

// checkExposition requires every line to be a comment or a well-formed
// sample, and no series to be written twice.
func checkExposition(t *testing.T, text string) {
	t.Helper()
	seen := map[string]bool{}
	for _, line := range strings.Split(strings.TrimSuffix(text, "\n"), "\n") {
		if strings.HasPrefix(line, "# HELP ") || strings.HasPrefix(line, "# TYPE ") {
			continue
		}
		if !sampleLine.MatchString(line) {
			t.Fatalf("malformed sample line %q", line)
		}
		series := line[:strings.LastIndexByte(line, ' ')]
		if seen[series] {
			t.Fatalf("series written twice: %s", series)
		}
		seen[series] = true
	}
}

// familySum adds up every sample of the named family, labelled or not, as a
// query summing the family would.
func familySum(t *testing.T, text, family string) uint64 {
	t.Helper()
	var sum uint64
	for _, line := range strings.Split(text, "\n") {
		name, _, _ := strings.Cut(line, "{")
		name, _, _ = strings.Cut(name, " ")
		if strings.HasPrefix(line, "#") || name != family {
			continue
		}
		v, err := strconv.ParseUint(line[strings.LastIndexByte(line, ' ')+1:], 10, 64)
		if err != nil {
			t.Fatalf("sample %q: %v", line, err)
		}
		sum += v
	}
	return sum
}

func metricsText(r *Router) string {
	var b bytes.Buffer
	r.WriteMetrics(&b)
	return b.String()
}

func wantLines(t *testing.T, text string, lines ...string) {
	t.Helper()
	for _, l := range lines {
		if !strings.Contains(text, l+"\n") {
			t.Fatalf("metrics lack %q:\n%s", l, text)
		}
	}
}

// The labelled meter attributes each outcome to the right publisher label,
// destination prefix class, stage and reason; with N=1 the second
// publisher is "other"; a refusal before any tree is "unknown"; sequence
// gaps carry the labels their HELP text promises.
func TestMeterPerPublisher(t *testing.T) {
	c := lab.NewChain(77, 12)
	c.GrindBits = 1
	a := newMPub(t, c, "meter publisher a", 8)
	b := newMPub(t, c, "meter publisher b", 8)
	r := meterRouter(t, c, 1, a, b)
	ctx := context.Background()

	big := udp6("[2001:db8:1::10]:4000", "[2001:db8:2:5::20]:5000", 64, strings.Repeat("a", 400))
	ssh := udp6("[2001:db8:1::11]:4001", "[2001:db8:2::21]:22", 64, "ssh")
	grp := udp6("[2001:db8:1::12]:4002", "[ff3e::1]:5000", 64, "group")
	off := udp6("[2001:db8:1::13]:4003", "[2001:db8:7::1]:5000", 64, "off")
	dying := udp6("[2001:db8:1::14]:4004", "[2001:db8:2::22]:5000", 1, "dying")
	small := udp6("[2001:db8:1::15]:4005", "[2001:db8:2::23]:5000", 64, "b")

	second := a.delivery(t, 1, 5, false, grp, dying)
	for _, rec := range [][]byte{
		a.delivery(t, 0, 1, true, big, ssh), // forwarded 1, proto_port 1
		second,                              // seq gap 3; forwarded 1, hop_expired 1
		second,                              // double spend
		a.forged(t, 2, 6, big),              // signature, attributed to a
		a.delivery(t, 3, 6, false, off),     // policy dst refuses the only packet
		b.delivery(t, 0, 1, true, small),    // b: other
		b.delivery(t, 1, 2, false, small),
		objfmt.EncodeBEEFDelivery(objfmt.TopicID(topic), []byte("not a BEEF object")), // unknown
	} {
		r.Handle(ctx, rec)
	}
	text := metricsText(r)
	checkExposition(t, text)
	al := a.label()
	wantLines(t, text,
		fmt.Sprintf(`bgw_router_publisher_batches_forwarded_total{publisher="%s"} 2`, al),
		`bgw_router_publisher_batches_forwarded_total{publisher="other"} 2`,
		fmt.Sprintf(`bgw_router_publisher_batches_refused_total{publisher="%s",stage="verify",reason="double_spend"} 1`, al),
		fmt.Sprintf(`bgw_router_publisher_batches_refused_total{publisher="%s",stage="verify",reason="signature"} 1`, al),
		fmt.Sprintf(`bgw_router_publisher_batches_refused_total{publisher="%s",stage="emit",reason="no_packet_forwarded"} 1`, al),
		fmt.Sprintf(`bgw_router_publisher_batch_bytes_refused_total{publisher="%s",stage="verify",reason="double_spend"} %d`, al, len(second)),
		`bgw_router_publisher_batches_refused_total{publisher="unknown",stage="verify",reason="malformed"} 1`,
		fmt.Sprintf(`bgw_router_publisher_packets_forwarded_total{publisher="%s",dst_class="2001:db8:2:5::/64"} 1`, al),
		fmt.Sprintf(`bgw_router_publisher_bytes_forwarded_total{publisher="%s",dst_class="2001:db8:2:5::/64"} %d`, al, len(big)),
		fmt.Sprintf(`bgw_router_publisher_packets_forwarded_total{publisher="%s",dst_class="ff3e::/16"} 1`, al),
		fmt.Sprintf(`bgw_router_publisher_packets_refused_total{publisher="%s",dst_class="2001:db8:2::/48",stage="policy",reason="proto_port"} 1`, al),
		fmt.Sprintf(`bgw_router_publisher_packets_refused_total{publisher="%s",dst_class="2001:db8:2::/48",stage="rewrite",reason="hop_expired"} 1`, al),
		fmt.Sprintf(`bgw_router_publisher_packets_refused_total{publisher="%s",dst_class="ipv6_unicast",stage="policy",reason="dst"} 1`, al),
		fmt.Sprintf(`bgw_router_publisher_bytes_refused_total{publisher="%s",dst_class="ipv6_unicast",stage="policy",reason="dst"} %d`, al, len(off)),
		`bgw_router_publisher_packets_forwarded_total{publisher="other",dst_class="2001:db8:2::/48"} 2`,
		fmt.Sprintf(`bgw_router_seq_gaps_total{publisher="%s",topic="%s"} 3`, al, topic),
		"bgw_router_meter_publisher_slots 1",
	)
	// Regression: the family once carried an unlabelled total beside the
	// labelled split, so a sum over it counted every gap twice.
	if strings.Contains(text, "\nbgw_router_seq_gaps_total ") {
		t.Fatal("the seq gap family carries an unlabelled total sample")
	}
	if got := familySum(t, text, "bgw_router_seq_gaps_total"); got != 3 {
		t.Fatalf("seq gap family sums to %d, want 3", got)
	}
	if strings.Contains(text, b.label()) {
		t.Fatal("publisher past N has its own label")
	}
}

// A flood of distinct publishers cannot grow the label set past N plus
// "other" and "unknown", cannot take a slot from a heavy publisher, and a
// heavy latecomer takes the lightest slot.
func TestMeterTopNBounded(t *testing.T) {
	m := newMeter(4, newDstClasses(policy.DstRule{}))
	pub := func(i int) [33]byte {
		var p [33]byte
		p[0] = 2
		p[1], p[2], p[3] = byte(i), byte(i>>8), byte(i>>16)
		return p
	}
	tally := func() *batchTally {
		t := m.newTally()
		t.forward(0, 10)
		return t
	}
	for i := 0; i < 4; i++ {
		m.accepted(pub(i), 100, tally())
	}
	heavy := pub(1 << 20)
	m.accepted(heavy, 1000, tally())
	if _, ok := m.slots[heavy]; !ok || m.promoted != 1 || len(m.slots) != 4 {
		t.Fatalf("heavy latecomer not promoted: %d slots, %d promotions", len(m.slots), m.promoted)
	}
	for i := 100; i < 20100; i++ {
		m.accepted(pub(i), 1, tally())
		m.refused(&verify.Refusal{Reason: verify.ReasonSignature, Publisher: pub(i), HasPublisher: true}, 50)
		m.seqGap(pub(i), fmt.Sprintf("tm_bgw_%d", i), 1)
	}
	if len(m.slots) != 4 || len(m.cand) > 4 || m.promoted != 1 {
		t.Fatalf("flood: %d slots, %d candidates, %d promotions", len(m.slots), len(m.cand), m.promoted)
	}
	if _, ok := m.slots[heavy]; !ok {
		t.Fatal("flood evicted the heavy publisher")
	}
	var buf bytes.Buffer
	r := &Router{meter: m}
	bw := newBufWriter(&buf)
	r.writeMeter(bw)
	bw.Flush()
	labels := map[string]bool{}
	topics := map[string]bool{}
	for _, mt := range regexp.MustCompile(`publisher="([^"]*)"`).FindAllStringSubmatch(buf.String(), -1) {
		labels[mt[1]] = true
	}
	for _, mt := range regexp.MustCompile(`topic="([^"]*)"`).FindAllStringSubmatch(buf.String(), -1) {
		topics[mt[1]] = true
	}
	if len(labels) > 4+2 || !labels[labelOther] {
		t.Fatalf("%d publisher labels: %v", len(labels), labels)
	}
	if len(topics) > maxTopicLabels+1 || !topics[labelOther] {
		t.Fatalf("%d topic labels", len(topics))
	}
	// Every other-bucket count is kept.
	if m.other.refB[refKey{stageVerify, "signature"}] != 20000 {
		t.Fatalf("other refusals %d", m.other.refB[refKey{stageVerify, "signature"}])
	}
}

// meterFamilies are the labelled counter families whose sum over their
// label sets must never go down.
var meterFamilies = []string{
	"bgw_router_publisher_batches_forwarded_total",
	"bgw_router_publisher_batches_refused_total",
	"bgw_router_publisher_batch_bytes_refused_total",
	"bgw_router_publisher_packets_forwarded_total",
	"bgw_router_publisher_bytes_forwarded_total",
	"bgw_router_publisher_packets_refused_total",
	"bgw_router_publisher_bytes_refused_total",
	"bgw_router_seq_gaps_total",
}

// Regression: a promotion once deleted the demoted publisher's counters,
// so its series stopped and every family's sum went down (the sequence gap
// family from 3 to 0). Its counts now fold into "other".
func TestMeterPromotionKeepsFamilySums(t *testing.T) {
	c := lab.NewChain(78, 12)
	c.GrindBits = 1
	a := newMPub(t, c, "promotion publisher a", 8)
	b := newMPub(t, c, "promotion publisher b", 8)
	r := meterRouter(t, c, 1, a, b)
	ctx := context.Background()

	small := udp6("[2001:db8:1::10]:4000", "[2001:db8:2::20]:5000", 64, "a")
	ssh := udp6("[2001:db8:1::11]:4001", "[2001:db8:2::21]:22", 64, "ssh")
	heavy := udp6("[2001:db8:1::12]:4002", "[2001:db8:2::22]:5000", 64, strings.Repeat("b", 900))

	r.Handle(ctx, a.delivery(t, 0, 1, true, small, ssh))
	second := a.delivery(t, 1, 5, false, small) // seq gap 3
	r.Handle(ctx, second)
	r.Handle(ctx, second) // double spend, attributed to a
	before := metricsText(r)
	checkExposition(t, before)
	if !strings.Contains(before, a.label()) {
		t.Fatal("a holds no slot before the promotion")
	}
	if got := familySum(t, before, "bgw_router_seq_gaps_total"); got != 3 {
		t.Fatalf("seq gap family sums to %d before the promotion, want 3", got)
	}

	r.Handle(ctx, b.delivery(t, 0, 1, true, heavy))
	after := metricsText(r)
	checkExposition(t, after)
	if r.meter.promoted != 1 || strings.Contains(after, a.label()) || !strings.Contains(after, b.label()) {
		t.Fatalf("b did not take a's slot: %d promotions", r.meter.promoted)
	}
	for _, f := range meterFamilies {
		if x, y := familySum(t, before, f), familySum(t, after, f); y < x {
			t.Fatalf("%s summed to %d before the promotion and %d after", f, x, y)
		}
	}
	wantLines(t, after,
		fmt.Sprintf(`bgw_router_seq_gaps_total{publisher="other",topic="%s"} 3`, topic),
		`bgw_router_publisher_batches_forwarded_total{publisher="other"} 2`,
		`bgw_router_publisher_batches_refused_total{publisher="other",stage="verify",reason="double_spend"} 1`,
		`bgw_router_publisher_packets_refused_total{publisher="other",dst_class="2001:db8:2::/48",stage="policy",reason="proto_port"} 1`,
		fmt.Sprintf(`bgw_router_publisher_batches_forwarded_total{publisher="%s"} 1`, b.label()),
	)
}

// fold carries every counter of a demoted slot into "other".
func TestMeterFoldEveryCounter(t *testing.T) {
	m := newMeter(1, newDstClasses(policy.DstRule{}))
	var p1, p2 [33]byte
	p1[0], p2[0] = 2, 3
	tl := m.newTally()
	tl.forward(1, 10)
	tl.refuse(2, pktHopExpired, 7)
	m.accepted(p1, 10, tl)
	m.refused(&verify.Refusal{Reason: verify.ReasonSignature, Publisher: p1, HasPublisher: true}, 50)
	m.seqGap(p1, "tm_x", 4)
	want := *m.slots[p1]
	tl = m.newTally()
	tl.forward(0, 100)
	m.accepted(p2, 100, tl)
	if m.promoted != 1 || m.slots[p1] != nil {
		t.Fatal("p2 did not take p1's slot")
	}
	o := m.other
	rk := refKey{stageVerify, "signature"}
	pk := pktKey{2, pktHopExpired}
	if o.fwdB != want.fwdB || o.refB[rk] != 1 || o.refBB[rk] != 50 || o.fwdP[1] != 1 || o.fwdBy[1] != 10 ||
		o.refP[pk] != 1 || o.refBy[pk] != 7 || o.seqGaps["tm_x"] != 4 {
		t.Fatalf("other after the fold: %+v", *o)
	}
}

func TestDstClasses(t *testing.T) {
	c := newDstClasses(policy.DstRule{Prefixes: []string{"2001:db8:2::/48", "2001:db8:2:5::/64", "bogus", "2001:db8:2::/48", "192.0.2.0/24"}, Groups: []string{"ff3e::/16"}})
	for dst, want := range map[string]string{
		"2001:db8:2:5::1": "2001:db8:2:5::/64",
		"2001:db8:2:6::1": "2001:db8:2::/48",
		"ff3e::1":         "ff3e::/16",
		"ff02::1":         "ipv6_multicast",
		"2001:db8:9::1":   "ipv6_unicast",
		"192.0.2.7":       "192.0.2.0/24",
		"198.51.100.1":    "ipv4_unicast",
		"224.0.0.1":       "ipv4_multicast",
	} {
		var pkt []byte
		if strings.Contains(dst, ":") {
			pkt = udp6("[2001:db8:1::1]:1", "["+dst+"]:2", 64, "x")
		} else {
			pkt = make([]byte, 28)
			pkt[0] = 0x45
			copy(pkt[16:20], netipV4(dst))
		}
		if got := c.names[c.classify(pkt)]; got != want {
			t.Fatalf("%s: class %s, want %s", dst, got, want)
		}
	}
	if got := c.names[c.classify([]byte{0x60, 0})]; got != "unparsed" {
		t.Fatalf("short packet: %s", got)
	}
	many := policy.DstRule{}
	for i := 0; i < 100; i++ {
		many.Prefixes = append(many.Prefixes, fmt.Sprintf("2001:db8:%x::/48", i))
	}
	if got := newDstClasses(many).len(); got != maxDstClassPrefixes+numCoarse {
		t.Fatalf("%d classes from 100 prefixes", got)
	}
}

func TestLabelValueEscaping(t *testing.T) {
	for in, want := range map[string]string{
		`tm_bgw_lab`:    `"tm_bgw_lab"`,
		`a"b`:           `"a\"b"`,
		`a\b`:           `"a\\b"`,
		"a\nb":          `"a\nb"`,
		"caf\u00e9 \t!": "\"caf\u00e9 \t!\"",
	} {
		if got := lv(in); got != want {
			t.Fatalf("lv(%q) = %s, want %s", in, got, want)
		}
	}
}

func newBufWriter(b *bytes.Buffer) *bufio.Writer { return bufio.NewWriter(b) }

func netipV4(s string) []byte {
	a := netip.MustParseAddr(s).As4()
	return a[:]
}
