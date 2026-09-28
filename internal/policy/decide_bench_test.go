package policy_test

import (
	"fmt"
	"net/netip"
	"strings"
	"testing"

	"github.com/lightwebinc/bgateway/internal/emit"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/policy"
	"github.com/lightwebinc/bgateway/internal/policy/packet"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/verify"
)

// Policy B per packet: Decide on a verified batch (publisher and topic once
// per batch, then per packet the header parse, source and destination
// prefixes, the 5-tuple rules and, when configured, the per-publisher token
// bucket), and the emitter's in-place rewrite.

const benchDoc = `{
  "publisher": {"any_funded": true},
  "topic": ["tm_bgw_lab"],
  "inner_src": [{"prefix": "2001:db8:1::/48"}, {"prefix": "192.0.2.0/24"}],
  "inner_dst": {"prefixes": ["2001:db8:2::/48", "198.51.100.0/24"], "groups": ["ff3e::/16"]},
  "proto_port": {"default": "deny", "rules": [
    {"proto": 6, "dst_ports": "22", "action": "deny"},
    {"proto": 17, "dst_ports": "5000-5010", "action": "allow"}
  ]},
  "rewrite": {"nptv6": [{"inside": "2001:db8:1::/48", "outside": "2001:db8:99::/48", "field": "src"}]},
  "mtu": 1500,
  "mode": {"strip_emit": true}%RATE%
}`

func benchPolicy(b *testing.B, rate bool) *policy.Policy {
	b.Helper()
	extra := ""
	if rate {
		// A bucket far above what the benchmark sends: every packet takes a
		// token under the limiter's lock and none is refused.
		extra = `, "rate": {"packets_per_second": 1e12, "bytes_per_second": 1e15}`
	}
	d := []byte(strings.Replace(benchDoc, "%RATE%", extra, 1))
	p, err := policy.Parse(d, nil)
	if err != nil {
		b.Fatal(err)
	}
	return p
}

func benchBatch(count, size int) *verify.Batch {
	var pub [33]byte
	copy(pub[:], lab.Key("policy bench").PubKey().Compressed())
	pkts := make([][]byte, count)
	for i := range pkts {
		src := netip.AddrPortFrom(netip.MustParseAddr("2001:db8:1::10"), uint16(40000+i))
		dst := netip.AddrPortFrom(netip.MustParseAddr("2001:db8:2::20"), 5000)
		pkts[i] = packet.BuildUDP(src, dst, 64, make([]byte, size-48))
	}
	return &verify.Batch{Publisher: pub, Topic: "tm_bgw_lab", Mode: record.ModeStripEmit, Packets: pkts, Created: 1}
}

func BenchmarkDecide(b *testing.B) {
	for _, rate := range []bool{false, true} {
		for _, sh := range []struct{ n, size int }{{1, 1280}, {64, 1280}, {64, 64}} {
			name := fmt.Sprintf("norate/%dx%d", sh.n, sh.size)
			if rate {
				name = fmt.Sprintf("rate/%dx%d", sh.n, sh.size)
			}
			b.Run(name, func(b *testing.B) {
				p := benchPolicy(b, rate)
				bt := benchBatch(sh.n, sh.size)
				b.ReportAllocs()
				for b.Loop() {
					if d := p.Decide(bt); d.Allowed() != sh.n {
						b.Fatalf("allowed %d of %d", d.Allowed(), sh.n)
					}
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(sh.n), "ns/pkt")
			})
		}
	}
}

// BenchmarkRewrite is the emitter's per-packet rewrite (NPTv6 source
// translation and the hop-limit decrement). The hop limit is restored each
// time outside the rewrite's own work (one byte store).
func BenchmarkRewrite(b *testing.B) {
	p := benchPolicy(b, false)
	w, err := emit.NewRewriter(p.Config().Rewrite)
	if err != nil {
		b.Fatal(err)
	}
	pkt := benchBatch(1, 1280).Packets[0]
	orig := append([]byte(nil), pkt...)
	b.ReportAllocs()
	for b.Loop() {
		copy(pkt[8:24], orig[8:24])
		pkt[7] = 64
		if err := w.Apply(pkt); err != nil {
			b.Fatal(err)
		}
	}
}
