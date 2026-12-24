package fwd

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"net/netip"
	"testing"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"

	"github.com/lightwebinc/bgateway/internal/grants"
	"github.com/lightwebinc/bgateway/internal/policy/packet"
)

func key(seed byte) [33]byte {
	k, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{seed}, 32))
	var id [33]byte
	copy(id[:], k.PubKey().Compressed())
	return id
}

var (
	gwA, gwB1, gwB2, gwC = key(1), key(2), key(3), key(4)
	t0                   = time.Unix(1_800_000_000, 0)
	end                  = uint64(1_800_001_000)
)

func gp(s string, maxLen int) grants.Prefix {
	return grants.Prefix{Prefix: netip.MustParsePrefix(s), MaxLen: maxLen}
}

func grant(m [33]byte, exp uint64, ps ...grants.Prefix) grants.Grant {
	return grants.Grant{Member: m, Prefixes: ps, Role: grants.RoleGateway, Evidence: grants.EvidenceGrant, Expiry: exp, Sequence: 1}
}

func rt(gw [33]byte, site string, pref uint32, exp uint64, loc string, ps ...string) grants.Route {
	r := grants.Route{Gateway: gw, Site: []byte(site), Preference: pref, Expiry: exp, Sequence: 1,
		Locators:  []grants.Locator{{Addr: netip.MustParseAddrPort(loc), Priority: 1, Weight: 1, Transport: grants.TransportLink}},
		Authority: []grants.Authority{{Kind: grants.EvidenceGrant}}}
	for _, p := range ps {
		r.Prefixes = append(r.Prefixes, grants.Prefix{Prefix: netip.MustParsePrefix(p)})
	}
	return r
}

func table() *grants.Table {
	return &grants.Table{Sequence: 1, Issued: 1, Expiry: end + 1000,
		Grants: []grants.Grant{
			grant(gwA, end, gp("2001:db8:a::/48", 64)),
			grant(gwB1, end, gp("2001:db8:b::/48", 64)),
			grant(gwB2, end, gp("2001:db8:b::/48", 64)),
			grant(gwC, end-500, gp("2001:db8:c::/48", 64)),
		},
		Routes: []grants.Route{
			rt(gwA, "a", 100, end, "[2001:db8:ffff::a]:8750", "2001:db8:a::/64"),
			rt(gwB1, "b", 100, end, "[2001:db8:ffff::b1]:8750", "2001:db8:b::/64"),
			rt(gwB2, "b", 100, end, "[2001:db8:ffff::b2]:8750", "2001:db8:b::/64"),
			rt(gwC, "c", 100, end, "[2001:db8:ffff::c]:8750", "2001:db8:c::/64", "2001:db8:c:0:8000::/65"),
		}}
}

func all([33]byte) bool { return true }

func udp(src, dst string, sport, dport uint16, size int) ([]byte, packet.Info) {
	b := packet.BuildUDP(netip.AddrPortFrom(netip.MustParseAddr(src), sport), netip.AddrPortFrom(netip.MustParseAddr(dst), dport), 64, make([]byte, size))
	in, err := packet.Parse(b)
	if err != nil {
		panic(err)
	}
	return b, in
}

func TestMembersAndSources(t *testing.T) {
	tab, err := New(table(), gwA, 1, t0)
	if err != nil {
		t.Fatal(err)
	}
	a := netip.MustParseAddr
	for _, tc := range []struct {
		key  [33]byte
		src  string
		at   time.Time
		want bool
	}{
		{gwA, "2001:db8:a:5::1", t0, true},
		{gwA, "2001:db8:b::1", t0, false},
		{gwB1, "2001:db8:b::1", t0, true},
		{gwB1, "2001:db8:a::1", t0, false},
		{gwB1, "fe80::1", t0, false},
		{gwC, "2001:db8:c::1", t0, true},
		{gwC, "2001:db8:c::1", t0.Add(500 * time.Second), false}, // its grant has ended
		{gwA, "2001:db8:a::1", t0.Add(1000 * time.Second), false},
		{key(9), "2001:db8:a::1", t0, false},
	} {
		if got := tab.Granted(tc.key, a(tc.src), tc.at); got != tc.want {
			t.Errorf("Granted(%x, %s, +%v) = %v", tc.key[:4], tc.src, tc.at.Sub(t0), got)
		}
	}
	if !tab.Member(gwC, t0) || tab.Member(gwC, t0.Add(500*time.Second)) || tab.Member(key(9), t0) {
		t.Fatal("Member")
	}
	if _, err := New(table(), key(9), 1, t0); !errors.Is(err, ErrNotMember) {
		t.Fatalf("a stranger's table: %v", err)
	}
	// A grant of a role or a kind this gateway does not read grants nothing.
	odd := table()
	odd.Grants[0].Role = 9
	if _, err := New(odd, gwA, 1, t0); !errors.Is(err, ErrNotMember) {
		t.Fatalf("an unknown role: %v", err)
	}
}

func TestNext(t *testing.T) {
	tab, err := New(table(), gwA, 7, t0)
	if err != nil {
		t.Fatal(err)
	}
	a := netip.MustParseAddr
	if _, v := tab.Next(a("2001:db8:a::9"), 1, t0, all); v != Local {
		t.Fatalf("own prefix: %v", v)
	}
	if _, v := tab.Next(a("2001:db8:d::9"), 1, t0, all); v != Topic {
		t.Fatalf("unknown: %v", v)
	}
	if _, v := tab.Next(a("ff15::97"), 1, t0, all); v != Topic {
		t.Fatalf("multicast: %v", v)
	}
	if g, v := tab.Next(a("2001:db8:c::9"), 1, t0, all); v != Unicast || g != gwC {
		t.Fatalf("known: %v", v)
	}
	// The route's grant has ended: it reaches nothing, and what it named is
	// not sent in the clear instead.
	if _, v := tab.Next(a("2001:db8:c::9"), 1, t0.Add(500*time.Second), all); v != NoPath {
		t.Fatalf("an ended route's destination: %v", v)
	}
	// Inside a member's grant and inside no route: no path, never the topic.
	if _, v := tab.Next(a("2001:db8:b:1::9"), 1, t0, all); v != NoPath {
		t.Fatalf("another member's grant with no route: %v", v)
	}
	if _, v := tab.Next(a("2001:db8:c:1::9"), 1, t0.Add(500*time.Second), all); v != NoPath {
		t.Fatalf("an ended grant with no route: %v", v)
	}
	// A route no grant stands under reaches nothing, and what it names is
	// still not sent in the clear.
	loose := table()
	loose.Routes = append(loose.Routes, rt(gwC, "c", 100, end, "[2001:db8:ffff::c]:8750", "2001:db8:e::/64"))
	lt, err := New(loose, gwA, 7, t0)
	if err != nil {
		t.Fatal(err)
	}
	if _, v := lt.Next(a("2001:db8:e::9"), 1, t0, all); v != NoPath {
		t.Fatalf("a route with no grant under it: %v", v)
	}
	// A prefix two gateways of one site both hold is each one's own, every
	// time it is asked.
	for _, self := range [][33]byte{gwB1, gwB2} {
		st, err := New(table(), self, 7, t0)
		if err != nil {
			t.Fatal(err)
		}
		for range 200 {
			if _, v := st.Next(a("2001:db8:b:1::9"), 1, t0, all); v != Local {
				t.Fatalf("a prefix this gateway and its site's other gateway both hold: %v", v)
			}
		}
		if st.End() != time.Unix(int64(end), 0) || !st.Expiry().After(st.End()) {
			t.Fatalf("the gateway's own end: %v, the file's %v", st.End(), st.Expiry())
		}
	}
	// IPv4 destinations are looked up among IPv4 grants only.
	if _, v := tab.Next(a("192.0.2.1"), 1, t0, all); v != Topic {
		t.Fatalf("an IPv4 destination nothing names: %v", v)
	}
	if _, v := tab.Next(a("2001:db8:a:1::9"), 1, t0, all); v != Local {
		t.Fatalf("this gateway's grant with no route: %v", v)
	}
	if _, v := tab.Next(a("2001:db8:c::9"), 1, t0, func([33]byte) bool { return false }); v != NoPath {
		t.Fatalf("down: %v", v)
	}
	// Two gateways, one site: flows are shared, and each keeps its gateway.
	n := map[[33]byte]int{}
	choice := map[uint64][33]byte{}
	for f := uint64(0); f < 2000; f++ {
		g, v := tab.Next(a("2001:db8:b::9"), mix(f), t0, all)
		if v != Unicast {
			t.Fatal(v)
		}
		if g2, _ := tab.Next(a("2001:db8:b::9"), mix(f), t0, all); g2 != g {
			t.Fatal("a flow moved")
		}
		n[g]++
		choice[f] = g
	}
	if n[gwB1] < 800 || n[gwB2] < 800 {
		t.Fatalf("shares: %d and %d", n[gwB1], n[gwB2])
	}
	// One stops: every flow goes on, and none that was on the other moves.
	b2only := func(k [33]byte) bool { return k != gwB1 }
	for f, was := range choice {
		g, v := tab.Next(a("2001:db8:b::9"), mix(f), t0, b2only)
		if v != Unicast || g != gwB2 {
			t.Fatal("traffic stopped with one gateway down")
		}
		_ = was
	}
	// Preference: the higher wins while it is up.
	pt := table()
	pt.Routes[1].Preference = 200
	ptab, err := New(pt, gwA, 7, t0)
	if err != nil {
		t.Fatal(err)
	}
	for f := uint64(0); f < 50; f++ {
		if g, _ := ptab.Next(a("2001:db8:b::9"), mix(f), t0, all); g != gwB1 {
			t.Fatal("the lower preference was chosen")
		}
		if g, _ := ptab.Next(a("2001:db8:b::9"), mix(f), t0, b2only); g != gwB2 {
			t.Fatal("no fall to the lower preference")
		}
	}
	// Seen from a gateway of site b, the other gateway's route is the
	// site's own.
	btab, err := New(table(), gwB1, 7, t0)
	if err != nil {
		t.Fatal(err)
	}
	if _, v := btab.Next(a("2001:db8:b::9"), 1, t0, all); v != Local {
		t.Fatalf("the site's own prefix: %v", v)
	}
	for _, p := range btab.Peers() {
		if p.Key == gwB2 || p.Key == gwB1 {
			t.Fatal("a gateway of this site is a peer")
		}
	}
	want := []string{"2001:db8:a::/64", "2001:db8:c:0:8000::/65", "2001:db8:c::/64"}
	got := btab.Prefixes(t0)
	if len(got) != len(want) {
		t.Fatalf("prefixes: %v", got)
	}
	for i := range want {
		if got[i].String() != want[i] {
			t.Fatalf("prefixes: %v", got)
		}
	}
	if got := btab.Prefixes(t0.Add(500 * time.Second)); len(got) != 1 {
		t.Fatalf("prefixes after a grant ended: %v", got)
	}
	// The longest prefix decides.
	if g, v := tab.Next(a("2001:db8:c:0:8000::1"), 1, t0, all); v != Unicast || g != gwC {
		t.Fatal("longest prefix")
	}
}

func TestPeersOrder(t *testing.T) {
	tb := table()
	tb.Routes[3].Locators = []grants.Locator{
		{Addr: netip.MustParseAddrPort("[2001:db8:ffff::c2]:1"), Priority: 2, Weight: 9, Transport: grants.TransportLink},
		{Addr: netip.MustParseAddrPort("[2001:db8:ffff::c1]:1"), Priority: 1, Weight: 1, Transport: grants.TransportLink},
		{Addr: netip.MustParseAddrPort("[2001:db8:ffff::c0]:1"), Priority: 1, Weight: 5, Transport: grants.TransportLink},
		{Addr: netip.MustParseAddrPort("[2001:db8:ffff::c9]:1"), Priority: 0, Weight: 5, Transport: 77},
	}
	tab, err := New(tb, gwA, 1, t0)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range tab.Peers() {
		if p.Key != gwC {
			continue
		}
		if len(p.Locators) != 3 || p.Locators[0].Addr.Addr().String() != "2001:db8:ffff::c0" || p.Locators[2].Addr.Addr().String() != "2001:db8:ffff::c2" {
			t.Fatalf("locators: %v", p.Locators)
		}
		return
	}
	t.Fatal("no peer")
}

func TestFlowHash(t *testing.T) {
	tab, _ := New(table(), gwA, 42, t0)
	_, a := udp("2001:db8:a::1", "2001:db8:b::1", 1000, 2000, 10)
	_, a2 := udp("2001:db8:a::1", "2001:db8:b::1", 1000, 2000, 900)
	_, b := udp("2001:db8:a::1", "2001:db8:b::1", 1001, 2000, 10)
	_, c := udp("2001:db8:a::2", "2001:db8:b::1", 1000, 2000, 10)
	if tab.FlowHash(a) != tab.FlowHash(a2) {
		t.Fatal("one flow, two hashes")
	}
	if tab.FlowHash(a) == tab.FlowHash(b) || tab.FlowHash(a) == tab.FlowHash(c) {
		t.Fatal("two flows, one hash")
	}
	// Fragments of one packet agree, whether or not they show ports.
	first, later := a, a
	first.Fragment = true
	later.Fragment, later.Later, later.HasPorts = true, true, false
	if tab.FlowHash(first) != tab.FlowHash(later) {
		t.Fatal("fragments of one packet hash apart")
	}
	other, _ := New(table(), gwA, 43, t0)
	if other.FlowHash(a) == tab.FlowHash(a) {
		t.Fatal("the seed does not key the hash")
	}
}

func TestTooBig(t *testing.T) {
	from := netip.MustParseAddr("2001:db8:a::2")
	pkt, in := udp("2001:db8:a::10", "2001:db8:b::10", 1, 2, 3000)
	ans, ok := TooBig(pkt, in, 1280, from)
	if !ok {
		t.Fatal("no answer")
	}
	if len(ans) != 1280 {
		t.Fatalf("answer of %d bytes", len(ans))
	}
	ai, err := packet.Parse(ans)
	if err != nil {
		t.Fatal(err)
	}
	if ai.Src != from || ai.Dst != in.Src || ai.Proto != packet.ProtoICMPv6 || ans[40] != 2 || ans[41] != 0 ||
		binary.BigEndian.Uint32(ans[44:]) != 1280 || !bytes.Equal(ans[48:], pkt[:1232]) {
		t.Fatalf("answer: % x", ans[:56])
	}
	if ok, err := packet.L4ChecksumValid(ans); err != nil || !ok {
		t.Fatalf("checksum: %v %v", ok, err)
	}
	// A short packet is quoted whole.
	small, si := udp("2001:db8:a::10", "2001:db8:b::10", 1, 2, 100)
	if ans, ok := TooBig(small, si, 1280, from); !ok || len(ans) != 48+len(small) {
		t.Fatal("short quote")
	}
	// No answer to an error, or to a source nothing can be sent to.
	if _, ok := TooBig(ans, ai, 1280, from); ok {
		t.Fatal("an error answered with an error")
	}
	// A fragment after the first is never answered, whatever it carries.
	later := in
	later.Fragment, later.Later = true, true
	if _, ok := TooBig(pkt, later, 1280, from); ok {
		t.Fatal("a later fragment was answered")
	}
	first := in
	first.Fragment = true
	if _, ok := TooBig(pkt, first, 1280, from); !ok {
		t.Fatal("a first fragment was not answered")
	}
	for _, src := range []string{"::", "ff02::1", "::1"} {
		p, pi := udp(src, "2001:db8:b::10", 1, 2, 3000)
		if _, ok := TooBig(p, pi, 1280, from); ok {
			t.Fatalf("answered %s", src)
		}
	}
	if _, ok := TooBig(pkt, in, 1280, netip.MustParseAddr("192.0.2.1")); ok {
		t.Fatal("an IPv4 source for an ICMPv6 message")
	}
}

// TestChoose: the lowest priority with a usable locator is used; within it
// the share of new streams follows the weights; weight 0 is a last resort.
func TestChoose(t *testing.T) {
	ap := func(s string) netip.AddrPort { return netip.MustParseAddrPort(s) }
	ls := []Locator{
		{Addr: ap("192.0.2.1:1"), Priority: 1, Weight: 3},
		{Addr: ap("192.0.2.2:1"), Priority: 1, Weight: 1},
		{Addr: ap("192.0.2.3:1"), Priority: 1, Weight: 0},
		{Addr: ap("192.0.2.4:1"), Priority: 2, Weight: 200},
	}
	// A fixed seed: the run is the same every time. Over 200 starts the
	// first of weights 3 and 1 is expected 150 times with a standard
	// deviation of 6.1 (200 draws at 3 in 4), so 132 to 168 is three
	// deviations either way and holds for 997 seeds in 1,000.
	r := rand.New(rand.NewChaCha8([32]byte{1}))
	draws := 0
	draw := func(n uint64) uint64 { draws++; return r.Uint64N(n) }
	all := func(netip.AddrPort) bool { return true }
	var got [4]int
	for range 200 {
		i, ok := Choose(ls, all, draw)
		if !ok {
			t.Fatal("no locator")
		}
		got[i]++
	}
	if got[0] < 132 || got[0] > 168 || got[0]+got[1] != 200 || draws != 200 {
		t.Fatalf("starts by locator %v in %d draws: want 132 to 168 on the first, none on weight 0 or priority 2", got, draws)
	}
	// Every number below the sum of the weights names its locator: 0, 1, 2
	// the first and 3 the second.
	for pick, want := range []int{0, 0, 0, 1} {
		if i, _ := Choose(ls, all, func(n uint64) uint64 {
			if n != 4 {
				t.Fatalf("drawn below %d, want 4", n)
			}
			return uint64(pick) //nolint:gosec // a test index
		}); i != want {
			t.Fatalf("pick %d chose %d, want %d", pick, i, want)
		}
	}
	// With the weighted ones out, weight 0 is used before a higher priority.
	only := func(out ...int) func(netip.AddrPort) bool {
		return func(a netip.AddrPort) bool {
			for _, i := range out {
				if ls[i].Addr == a {
					return false
				}
			}
			return true
		}
	}
	if i, ok := Choose(ls, only(0, 1), draw); !ok || i != 2 {
		t.Fatalf("weight 0 alone in its priority: chose %d", i)
	}
	if i, ok := Choose(ls, only(0, 1, 2), draw); !ok || i != 3 {
		t.Fatalf("the next priority: chose %d", i)
	}
	if _, ok := Choose(ls, only(0, 1, 2, 3), draw); ok {
		t.Fatal("chose a locator when none is usable")
	}
	// The order of the list decides nothing: with the locators in any
	// order the lowest priority is used and its weights share as before.
	mixed := []Locator{ls[3], ls[1], ls[2], ls[0]}
	got = [4]int{}
	for range 200 {
		i, ok := Choose(mixed, all, draw)
		if !ok {
			t.Fatal("no locator")
		}
		got[i]++
	}
	if got[3] < 132 || got[3] > 168 || got[1]+got[3] != 200 {
		t.Fatalf("starts by locator, out of order: %v, want 132 to 168 on the last and the rest on the second", got)
	}
	if i, ok := Choose(mixed, func(a netip.AddrPort) bool { return a != ls[0].Addr && a != ls[1].Addr }, draw); !ok || i != 2 {
		t.Fatalf("weight 0 alone in the lowest priority, out of order: chose %d", i)
	}
	// Locators of weight 0 alone share alike.
	zero := []Locator{{Addr: ap("192.0.2.1:1"), Priority: 1}, {Addr: ap("192.0.2.2:1"), Priority: 1}}
	got = [4]int{}
	for range 200 {
		i, _ := Choose(zero, all, draw)
		got[i]++
	}
	if got[0] < 79 || got[0] > 121 {
		t.Fatalf("two locators of weight 0 took %v of 200, want 79 to 121 on the first (three deviations of 7.1)", got)
	}
}

// TestPeerLocatorsOnce: an address two routes of a gateway name is one
// locator, at its lowest priority.
func TestPeerLocatorsOnce(t *testing.T) {
	tb := table()
	same := netip.MustParseAddrPort("[2001:db8:ffff::c5]:1")
	tb.Routes[3].Locators = []grants.Locator{{Addr: same, Priority: 4, Weight: 1, Transport: grants.TransportLink}}
	more := tb.Routes[3]
	more.Prefixes = []grants.Prefix{{Prefix: netip.MustParsePrefix("2001:db8:c:9::/64")}}
	more.Locators = []grants.Locator{{Addr: same, Priority: 2, Weight: 7, Transport: grants.TransportLink}}
	tb.Routes = append(tb.Routes, more)
	tab, err := New(tb, gwA, 1, t0)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range tab.Peers() {
		if p.Key == gwC && (len(p.Locators) != 1 || p.Locators[0] != Locator{Addr: same, Priority: 2, Weight: 7}) {
			t.Fatalf("locators: %v", p.Locators)
		}
	}
}
