package policy

import (
	"encoding/binary"
	"encoding/hex"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/policy/packet"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/verify"
)

var (
	pubA = key("policy publisher a")
	pubB = key("policy publisher b")
)

func key(label string) [33]byte { return [33]byte(lab.Key(label).PubKey().Compressed()) }

func hexKey(k [33]byte) string { return hex.EncodeToString(k[:]) }

type certs map[netip.Addr]bool

func (c certs) Certified(_ [33]byte, _ chainhash.Hash, _ carrier.Registration, src netip.Addr) bool {
	return c[src]
}

const baseDoc = `{
  "publisher": {"allow": ["%A%"], "block": ["%B%"]},
  "topic": ["tm_bgw_lab"],
  "inner_src": [
    {"prefix": "2001:db8:1::/48"},
    {"prefix": "2001:db8:1:c::/64", "certified": true},
    {"prefix": "192.0.2.0/24"}
  ],
  "inner_dst": {"prefixes": ["2001:db8:2::/48", "198.51.100.0/24"], "groups": ["ff3e::/16", "239.1.0.0/16"]},
  "proto_port": {"default": "deny", "rules": [
    {"proto": 17, "dst_ports": "5000-5010", "action": "allow"},
    {"proto": 6, "dst_ports": "22", "action": "deny"},
    {"proto": 6, "action": "allow"}
  ]},
  "rewrite": {"nptv6": [{"inside": "2001:db8:1::/48", "outside": "2001:db8:99::/48", "field": "src"}]},
  "mtu": 1400,
  "mode": {"strip_emit": true},
  "terms": {"channel": "example"}
}`

func doc(extra func(string) string) string {
	d := strings.NewReplacer("%A%", hexKey(pubA), "%B%", hexKey(pubB)).Replace(baseDoc)
	if extra != nil {
		d = extra(d)
	}
	return d
}

func mustParse(t *testing.T, d string, c CertChecker) *Policy {
	t.Helper()
	p, err := Parse([]byte(d), c)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func batch(pub [33]byte, pkts ...[]byte) *verify.Batch {
	return &verify.Batch{Publisher: pub, Topic: "tm_bgw_lab", Mode: record.ModeStripEmit, Packets: pkts, Created: 1}
}

func ap(s string) netip.AddrPort { return netip.MustParseAddrPort(s) }

func TestParseStrict(t *testing.T) {
	for name, bad := range map[string]string{
		"unknown field": `{"topic": [], "toppic": []}`,
		"bad key":       `{"publisher": {"allow": ["00"]}}`,
		"bad prefix":    `{"inner_src": [{"prefix": "2001:db8::/129"}]}`,
		"cert no check": `{"inner_src": [{"prefix": "2001:db8::/48", "certified": true}]}`,
		"group unicast": `{"inner_dst": {"groups": ["2001:db8::/32"]}}`,
		"bad ports":     `{"proto_port": {"rules": [{"dst_ports": "9-1", "action": "allow"}]}}`,
		"no action":     `{"proto_port": {"rules": [{"proto": 6}]}}`,
		"npt length":    `{"rewrite": {"nptv6": [{"inside": "2001:db8::/48", "outside": "2001:db9::/56", "field": "src"}]}}`,
		"npt long":      `{"rewrite": {"nptv6": [{"inside": "2001:db8::/56", "outside": "2001:db9::/56", "field": "src"}]}}`,
		"dscp":          `{"rewrite": {"dscp": 64}}`,
		"mtu":           `{"mtu": 10000}`,
		"trailing":      `{} {}`,
		"negative rate": `{"rate": {"packets_per_second": -1}}`,
		"burst < mtu":   `{"mtu": 1400, "rate": {"bytes_per_second": 1000, "burst_bytes": 1000}}`,
		"burst < 1 pkt": `{"rate": {"packets_per_second": 0.5, "burst_packets": 0.5}}`,
	} {
		if _, err := Parse([]byte(bad), nil); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
	p := mustParse(t, doc(nil), certs{})
	if p.Config().MTU != 1400 || len(p.Config().Rewrite.NPTv6) != 1 {
		t.Fatal("config not kept")
	}
	path := filepath.Join(t.TempDir(), "policy.json")
	if err := os.WriteFile(path, []byte(doc(nil)), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path, certs{}); err != nil {
		t.Fatal(err)
	}
}

func TestDecide(t *testing.T) {
	cert := netip.MustParseAddr("2001:db8:1:c::1")
	p := mustParse(t, doc(nil), certs{cert: true})
	udp := func(src, dst string) []byte { return packet.BuildUDP(ap(src), ap(dst), 64, []byte("x")) }
	tcp := func(src, dst string) []byte { return packet.BuildTCP(ap(src), ap(dst), 64, 1, nil) }
	cases := []struct {
		name string
		pkt  []byte
		want Reason
	}{
		{"udp allowed", udp("[2001:db8:1::1]:1", "[2001:db8:2::1]:5000"), ReasonNone},
		{"udp port outside", udp("[2001:db8:1::1]:1", "[2001:db8:2::1]:6000"), ReasonProtoPort},
		{"tcp 22 denied", tcp("[2001:db8:1::1]:1", "[2001:db8:2::1]:22"), ReasonProtoPort},
		{"tcp allowed", tcp("[2001:db8:1::1]:1", "[2001:db8:2::1]:443"), ReasonNone},
		{"src outside", udp("[2001:db8:5::1]:1", "[2001:db8:2::1]:5000"), ReasonSrc},
		{"dst outside", udp("[2001:db8:1::1]:1", "[2001:db8:3::1]:5000"), ReasonDst},
		{"group allowed", udp("[2001:db8:1::1]:1", "[ff3e::1234]:5000"), ReasonNone},
		{"group refused", udp("[2001:db8:1::1]:1", "[ff02::1]:5000"), ReasonGroup},
		{"certified", udp("[2001:db8:1:c::1]:1", "[2001:db8:2::1]:5000"), ReasonNone},
		{"not certified", udp("[2001:db8:1:c::2]:1", "[2001:db8:2::1]:5000"), ReasonNotCertified},
		{"too big", packet.BuildUDP(ap("[2001:db8:1::1]:1"), ap("[2001:db8:2::1]:5000"), 64, make([]byte, 1400)), ReasonMTU},
		{"malformed", []byte{0x60, 1, 2}, ReasonMalformed},
	}
	for _, c := range cases {
		d := p.Decide(batch(pubA, c.pkt))
		if d.Action != ActionStripEmit || d.Packets[0].Reason != c.want || d.Packets[0].Allow != (c.want == ReasonNone) {
			t.Fatalf("%s: %+v", c.name, d)
		}
	}
	// IPv4 in its own batch.
	d := p.Decide(batch(pubA, udp("192.0.2.1:1", "198.51.100.9:5001"), udp("192.0.2.1:1", "239.1.2.3:5001")))
	if d.Allowed() != 2 {
		t.Fatalf("ipv4 %+v", d)
	}
	// Batch-level refusals.
	mixed := batch(pubA, udp("192.0.2.1:1", "198.51.100.9:5001"), udp("[2001:db8:1::1]:1", "[2001:db8:2::1]:5000"))
	if d := p.Decide(mixed); d.Action != ActionDrop || d.Reason != ReasonMixedFamilies {
		t.Fatalf("mixed %+v", d)
	}
	if d := p.Decide(batch(pubB, udp("192.0.2.1:1", "198.51.100.9:5001"))); d.Reason != ReasonPublisher {
		t.Fatal("blocked publisher")
	}
	if d := p.Decide(batch(key("unlisted"), udp("192.0.2.1:1", "198.51.100.9:5001"))); d.Reason != ReasonPublisher {
		t.Fatal("unlisted publisher")
	}
	other := batch(pubA, udp("192.0.2.1:1", "198.51.100.9:5001"))
	other.Topic = "tm_bgw_other"
	if d := p.Decide(other); d.Reason != ReasonTopic {
		t.Fatal("topic")
	}
	if p.Dropped(ReasonTopic) != 1 || p.AllowedPackets() == 0 {
		t.Fatal("counters")
	}
	if !p.AdmitPublisher(pubA) || p.AdmitPublisher(pubB) {
		t.Fatal("admit")
	}
}

func TestModes(t *testing.T) {
	pkt := packet.BuildUDP(ap("[2001:db8:1::1]:1"), ap("[2001:db8:2::1]:5000"), 64, nil)
	strip := mustParse(t, doc(nil), certs{})
	beefOnly := mustParse(t, doc(func(d string) string {
		return strings.Replace(d, `"mode": {"strip_emit": true}`, `"mode": {"strip_emit": false, "beef_through": ["peer"]}`, 1)
	}), certs{})
	both := mustParse(t, doc(func(d string) string {
		return strings.Replace(d, `"mode": {"strip_emit": true}`, `"mode": {"beef_through": ["peer"]}`, 1)
	}), certs{})
	cases := []struct {
		p    *Policy
		mode record.Mode
		want Action
	}{
		{strip, record.ModeStripEmit, ActionStripEmit},
		{strip, record.ModeBEEFThrough, ActionStripEmit},
		{strip, record.ModeEither, ActionStripEmit},
		{beefOnly, record.ModeStripEmit, ActionDrop},
		{beefOnly, record.ModeBEEFThrough, ActionBEEFThrough},
		{beefOnly, record.ModeEither, ActionBEEFThrough},
		{both, record.ModeBEEFThrough, ActionBEEFThrough},
		{both, record.ModeEither, ActionStripEmit},
	}
	for i, c := range cases {
		b := batch(pubA, pkt)
		b.Mode = c.mode
		if d := c.p.Decide(b); d.Action != c.want {
			t.Fatalf("case %d: %v", i, d.Action)
		}
	}
	// BEEF-through cannot split a batch: one refused packet refuses all.
	b := batch(pubA, pkt, packet.BuildUDP(ap("[2001:db8:5::1]:1"), ap("[2001:db8:2::1]:5000"), 64, nil))
	b.Mode = record.ModeBEEFThrough
	if d := beefOnly.Decide(b); d.Action != ActionDrop || d.Reason != ReasonSrc {
		t.Fatalf("beef-through partial %+v", d)
	}
}

func TestRateAndAge(t *testing.T) {
	p := mustParse(t, doc(func(d string) string {
		return strings.Replace(d, `"mtu": 1400,`, `"mtu": 1400, "max_age_ms": 500, "rate": {"packets_per_second": 2, "bytes_per_second": 1000000, "max_batch_packets": 4},`, 1)
	}), certs{})
	now := time.Unix(1_800_000_000, 0)
	p.SetClock(func() time.Time { return now })
	pkt := packet.BuildUDP(ap("[2001:db8:1::1]:1"), ap("[2001:db8:2::1]:5000"), 64, nil)
	b := batch(pubA, pkt, pkt, pkt)
	b.Created = uint64(now.UnixMicro())
	d := p.Decide(b)
	if d.Allowed() != 2 || d.Packets[2].Reason != ReasonRate {
		t.Fatalf("burst of 2: %+v", d)
	}
	now = now.Add(time.Second)
	b.Created = uint64(now.UnixMicro())
	if d := p.Decide(b); d.Allowed() != 2 {
		t.Fatal("refill")
	}
	// Late by the router's own age policy.
	b.Created = uint64(now.Add(-time.Second).UnixMicro())
	if d := p.Decide(b); d.Reason != ReasonLate {
		t.Fatalf("late %+v", d)
	}
	big := batch(pubA, pkt, pkt, pkt, pkt, pkt)
	big.Created = uint64(now.UnixMicro())
	if d := p.Decide(big); d.Reason != ReasonBatchSize {
		t.Fatalf("batch size %+v", d)
	}
}

// withSRH returns pkt (IPv6, no extension headers) with a Routing header of
// one segment and the given segments left.
func withSRH(pkt []byte, left byte, seg netip.Addr) []byte {
	a := seg.As16()
	rh := append([]byte{pkt[6], 2, 4, left, 0, 0, 0, 0}, a[:]...)
	b := append(append(append([]byte{}, pkt[:40]...), rh...), pkt[40:]...)
	b[6] = packet.ProtoRouting
	binary.BigEndian.PutUint16(b[4:], uint16(len(b)-40))
	return b
}

// withLSRR returns pkt (IPv4, no options) with a Loose Source Route option
// through hop.
func withLSRR(pkt []byte, hop netip.Addr) []byte {
	h := hop.As4()
	opts := []byte{0x83, 7, 4, h[0], h[1], h[2], h[3], 0}
	b := append(append(append([]byte{}, pkt[:20]...), opts...), pkt[20:]...)
	b[0] = 0x47
	binary.BigEndian.PutUint16(b[2:], uint16(len(b)))
	b[10], b[11] = 0, 0
	binary.BigEndian.PutUint16(b[10:], ^uint16(packet.Checksum16(0, b[:28])))
	return b
}

// Regression: inner_dst checked only the header destination, so a Routing
// header or an IPv4 source route reached a final destination outside it.
func TestSourceRoutedDropped(t *testing.T) {
	v6 := withSRH(packet.BuildUDP(ap("[2001:db8:1::1]:1"), ap("[2001:db8:2::20]:5000"), 64, nil), 1, netip.MustParseAddr("2001:db8:dead::1"))
	v4 := withLSRR(packet.BuildUDP(ap("192.0.2.1:1"), ap("198.51.100.1:5000"), 64, nil), netip.MustParseAddr("203.0.113.9"))
	spent := withSRH(packet.BuildUDP(ap("[2001:db8:1::1]:1"), ap("[2001:db8:2::20]:5000"), 64, nil), 0, netip.MustParseAddr("2001:db8:dead::1"))

	p := mustParse(t, doc(func(d string) string {
		return strings.Replace(d, `"mtu": 1400,`, `"mtu": 1400, "mixed_families": true,`, 1)
	}), certs{})
	d := p.Decide(batch(pubA, v6, v4, spent))
	if d.Packets[0].Reason != ReasonSourceRoute || d.Packets[1].Reason != ReasonSourceRoute || !d.Packets[2].Allow {
		t.Fatalf("source routed allowed: %+v", d.Packets)
	}
	if p.Dropped(ReasonSourceRoute) != 2 {
		t.Fatal("source_route not counted")
	}

	opt := mustParse(t, doc(func(d string) string {
		return strings.Replace(d, `"mtu": 1400,`, `"mtu": 1400, "allow_source_routed": true, "mixed_families": true,`, 1)
	}), certs{})
	if d := opt.Decide(batch(pubA, v6, v4)); d.Allowed() != 2 {
		t.Fatalf("opt-in refused: %+v", d.Packets)
	}
}

// Regression: a byte rate with no burst defaulted the burst to one second of
// the rate, which is below one packet, so every packet was dropped.
func TestRateBurstCoversOnePacket(t *testing.T) {
	p := mustParse(t, doc(func(d string) string {
		return strings.Replace(d, `"mtu": 1400,`, `"mtu": 1400, "rate": {"bytes_per_second": 1000, "packets_per_second": 0.5},`, 1)
	}), certs{})
	now := time.Unix(1_800_000_000, 0)
	p.SetClock(func() time.Time { return now })
	pkt := packet.BuildUDP(ap("[2001:db8:1::1]:1"), ap("[2001:db8:2::1]:5000"), 64, make([]byte, 1100))
	if len(pkt) != 1148 {
		t.Fatalf("packet of %d bytes", len(pkt))
	}
	allowed := 0
	for i := 0; i < 600; i++ {
		allowed += p.Decide(batch(pubA, pkt)).Allowed()
		now = now.Add(2 * time.Second)
	}
	if allowed != 600 {
		t.Fatalf("one 1148-byte packet every 2 s under 1000 B/s: allowed %d of 600", allowed)
	}
	// Above the average it is still limited.
	if d := p.Decide(batch(pubA, pkt, pkt)); d.Allowed() != 1 || d.Packets[1].Reason != ReasonRate {
		t.Fatalf("burst: %+v", d.Packets)
	}
}
