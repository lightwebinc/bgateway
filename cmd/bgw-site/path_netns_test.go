//go:build linux

package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The path tests: two gateways whose underlay path crosses two routers.
//
//	gateway a --1500-- router r1 --narrow-- router r2 --1500-- gateway b
//
// TestNetnsPathMTU makes the link between the routers 1280 and has both
// routers drop the ICMPv6 "packet too big" they would send: a path MTU
// black hole. TestNetnsLinkDelay puts a netem delay on that link, each way.
// Everything they name starts with bgwm.
const (
	pmGA, pmR1, pmR2, pmGB = "bgwma", "bgwmr1", "bgwmr2", "bgwmb"
	pmVRF                  = "bgwmv"
)

func TestNetnsPathMTU(t *testing.T) {
	if os.Getenv(envInner) == "1" {
		pmtuInner(t)
		return
	}
	netnsOuter(t, "^TestNetnsPathMTU$", "static")
}

// TestNetnsLinkDelay measures a unicast stream through a link under added
// delay, and samples the link's TCP state while it runs. It is a
// measurement, run by hand: BGW_NETNS=1 BGW_DELAY=1.
func TestNetnsLinkDelay(t *testing.T) {
	if os.Getenv(envInner) == "1" {
		delayInner(t)
		return
	}
	if os.Getenv("BGW_DELAY") != "1" {
		t.Skip("set BGW_NETNS=1 BGW_DELAY=1 to measure a link under added delay")
	}
	netnsOuter(t, "^TestNetnsLinkDelay$", "static")
}

// pathRig is the two gateways and the routers between them.
type pathRig struct {
	l              *nslab
	x              *fixture
	bin            string
	aHome, bHome   string
	topic, proof   string
	headers, table string
	// plane gives each gateway a delivery listener and the other's as a
	// copy: the topic's batches cross the path too.
	plane bool
}

// newPathRig builds the namespaces, with the link between the routers of
// MTU narrow, and the gateways' homes (sheets of outputs stamps) and
// static file.
func newPathRig(t *testing.T, narrow string, outputs, sheets int) *pathRig {
	l := &nslab{t: t}
	l.sh("mount", "-t", "tmpfs", "tmpfs", "/run")
	l.sh("ip", "link", "set", "lo", "up")
	// Before the cleanup that stops the processes, so they are gone before
	// the fixture's directory is removed (R374).
	x := newFixture(t)
	all := []string{pmGA, pmR1, pmR2, pmGB}
	t.Cleanup(func() {
		for _, p := range l.procs {
			if p.cmd.ProcessState == nil {
				_ = p.cmd.Process.Kill()
				_, _ = p.cmd.Process.Wait()
			}
		}
		for _, n := range all {
			_, _ = l.try("ip", "netns", "del", n)
		}
	})
	for _, n := range all {
		l.sh("ip", "netns", "add", n)
		l.ns(n, "ip", "link", "set", "lo", "up")
	}
	// pair joins two namespaces with a veth pair of the given MTU, an
	// address on each end.
	pair := func(n1, d1, a1, n2, d2, a2, mtu string) {
		l.sh("ip", "link", "add", "bgwmtmp1", "netns", n1, "mtu", mtu, "type", "veth", "peer", "name", "bgwmtmp2", "netns", n2, "mtu", mtu)
		l.ns(n1, "ip", "link", "set", "bgwmtmp1", "name", d1)
		l.ns(n2, "ip", "link", "set", "bgwmtmp2", "name", d2)
		l.ns(n1, "ip", "link", "set", d1, "up")
		l.ns(n2, "ip", "link", "set", d2, "up")
		l.ns(n1, "ip", "-6", "addr", "add", a1+"/64", "dev", d1, "nodad")
		l.ns(n2, "ip", "-6", "addr", "add", a2+"/64", "dev", d2, "nodad")
	}
	pair(pmGA, "up0", "2001:db8:f1::a", pmR1, "e0", "2001:db8:f1::1", "1500")
	pair(pmR1, "e1", "2001:db8:f2::1", pmR2, "e0", "2001:db8:f2::2", narrow)
	pair(pmR2, "e1", "2001:db8:f3::1", pmGB, "up0", "2001:db8:f3::b", "1500")
	l.ns(pmGA, "ip", "-6", "route", "add", "default", "via", "2001:db8:f1::1")
	l.ns(pmGB, "ip", "-6", "route", "add", "default", "via", "2001:db8:f3::1")
	l.ns(pmR1, "ip", "-6", "route", "add", "2001:db8:f3::/64", "via", "2001:db8:f2::2")
	l.ns(pmR2, "ip", "-6", "route", "add", "2001:db8:f1::/64", "via", "2001:db8:f2::1")
	for _, r := range []string{pmR1, pmR2} {
		l.ns(r, "sysctl", "-qw", "net.ipv6.conf.all.forwarding=1")
	}
	l.until("a small packet across the path", 15*time.Second, func() bool {
		_, err := l.try("ip", "netns", "exec", pmGA, "ping", "-6", "-c", "1", "-W", "3", "-s", "1000", "2001:db8:f3::b")
		return err == nil
	})

	r := &pathRig{l: l, x: x, bin: os.Getenv(envBin)}
	var idA, idB string
	r.aHome, idA = r.x.home("a", outputs, sheets)
	r.bHome, idB = r.x.home("b", outputs, sheets)
	r.topic, r.proof = r.x.topic(r.aHome, 0)
	r.headers = r.x.headersFile()
	r.table = r.x.sign(r.aHome, r.topic, "pm.grants", table(1,
		member{idA, "a", "2001:db8:a::/48", "2001:db8:a::/64", "[2001:db8:f1::a]:8750"},
		member{idB, "b", "2001:db8:b::/48", "2001:db8:b::/64", "[2001:db8:f3::b]:8750"}))
	return r
}

// start runs both gateways, each with the "link" settings given added.
func (r *pathRig) start(lk m) (a, b *proc) {
	cfg := func(tag, home, addr, hostAddr, listen, deliver, copy string) string {
		k := m{"listen": listen, "retry": "1s"}
		for key, v := range lk {
			k[key] = v
		}
		n := m{"name": "pm", "topic": r.topic, "topic_proof": r.proof, "grants": r.table,
			"home": home, "state": filepath.Join(r.x.dir, tag+"-state"), "vrf": pmVRF, "table": 1301, "device": "bgwmt", "address": addr,
			"attachments": []m{{"kind": "tun", "addresses": []string{hostAddr}}}, "link": k}
		if r.plane {
			n["plane"] = m{"topic": "tm_bgwm", "deliver": deliver, "copies": []string{copy}}
		}
		return r.x.write(tag+".json", m{"headers": r.headers, "max_age": 0, "networks": []m{n}})
	}
	gate := func(ns, c string) *proc { return r.l.spawn(ns, nil, r.bin, "-config", c, "-stats", "300ms") }
	return gate(pmGA, cfg("a", r.aHome, "2001:db8:a::2", "2001:db8:a::10/128", "[2001:db8:f1::a]:8750", "[2001:db8:f1::a]:9171", "[2001:db8:f3::b]:9171")),
		gate(pmGB, cfg("b", r.bHome, "2001:db8:b::2", "2001:db8:b::10/128", "[2001:db8:f3::b]:8750", "[2001:db8:f3::b]:9171", "[2001:db8:f1::a]:9171"))
}

func (r *pathRig) stop(ps ...*proc) {
	r.l.t.Helper()
	for _, p := range ps {
		_ = p.cmd.Process.Signal(syscall.SIGTERM)
		if err := p.wait(20 * time.Second); err != nil {
			r.l.t.Fatalf("%v: %v\n%s", p.cmd.Args, err, p.err.String())
		}
	}
}

// sockets is the link's TCP sockets as gateway a sees them.
func (r *pathRig) sockets() string {
	out, _ := r.l.try("ip", "netns", "exec", pmGA, "ss", "-tin", "( sport = :8750 or dport = :8750 )")
	return out
}

func pmOf(p *proc) map[string]float64 { return last(p.err.String(), "pm") }

// dropTooBig makes a namespace drop every ICMPv6 "packet too big" it
// would send, with ip6tables or else nft.
func dropTooBig(l *nslab, ns string) {
	l.t.Helper()
	if _, err := exec.LookPath("ip6tables"); err == nil {
		l.ns(ns, "ip6tables", "-A", "OUTPUT", "-p", "icmpv6", "--icmpv6-type", "packet-too-big", "-j", "DROP")
		return
	}
	l.ns(ns, "nft", "add table ip6 bgwm; add chain ip6 bgwm out { type filter hook output priority 0; }; add rule ip6 bgwm out icmpv6 type packet-too-big drop")
}

func pmtuInner(t *testing.T) {
	r := newPathRig(t, "1280", 1000, 2)
	r.plane = true
	l := r.l
	for _, n := range []string{pmR1, pmR2} {
		dropTooBig(l, n)
	}
	// The black hole is there: a 1400-byte packet with "don't fragment"
	// does not cross, and nobody says why.
	if out, err := l.try("ip", "netns", "exec", pmGA, "ping", "-6", "-c", "2", "-W", "1", "-s", "1400", "-M", "do", "2001:db8:f3::b"); err == nil {
		t.Fatalf("a 1400-byte packet crossed the 1280 link:\n%s", out)
	}
	if out := l.ns(pmGA, "ip", "-6", "route", "get", "2001:db8:f3::b"); strings.Contains(out, "mtu 1280") {
		t.Fatalf("gateway a learned the path MTU; the black hole leaks:\n%s", out)
	}

	// With no clamp ("link.mss" 0) the link's opening is stuck on the
	// path: no link forms, and the gateway that opens says why.
	pA, pB := r.start(m{"mss": 0})
	began := time.Now()
	l.until("the stalled opening to be told", 40*time.Second, func() bool { return pmOf(pA)["link_opening_stalled"]+pmOf(pB)["link_opening_stalled"] >= 1 })
	if pmOf(pA)["links_up"] != 0 || pmOf(pB)["links_up"] != 0 {
		t.Fatalf("a link formed across the black hole with no clamp: the test shows nothing\n%s", r.sockets())
	}
	opener := pA
	if pmOf(pB)["link_opening_stalled"] >= 1 {
		opener = pB
	}
	if !strings.Contains(opener.err.String(), "the opening is stuck on the path") || !strings.Contains(opener.err.String(), "link.mss is 0 here") {
		t.Fatalf("no word of the stalled opening:\n%s", opener.err.String())
	}
	var said string
	for _, line := range strings.Split(opener.err.String(), "\n") {
		if strings.Contains(line, "stuck on the path") {
			said = line
		}
	}
	t.Logf("with no clamp, %s after the start: links_up 0, link_opening_stalled %v\n%s\n%s", time.Since(began).Round(10*time.Millisecond), pmOf(opener)["link_opening_stalled"], said, r.sockets())
	r.stop(pA, pB)

	// With the default clamp the link forms across the black hole, and
	// carries.
	pA, pB = r.start(m{})
	began = time.Now()
	l.until("a link across the narrow path", 40*time.Second, func() bool { return pmOf(pA)["links_up"] == 1 && pmOf(pB)["links_up"] == 1 })
	t.Logf("the link formed %s after the gateways started\n%s", time.Since(began).Round(10*time.Millisecond), r.sockets())
	l.ns(pmGA, "ping", "-6", "-c", "5", "-i", "0.2", "-W", "2", "-s", "1200", "-I", pmVRF, "2001:db8:b::10")

	// The topic's batches cross the same path, on the plane's own TCP
	// (R371): a group's datagrams of 1,100 bytes, each batch larger than
	// one segment, all delivered at b.
	rx := l.help(pmGB, "mrecv", "ff15::98", "7002", "bgwmt")
	l.until("the group's receiver", 10*time.Second, func() bool { return strings.Contains(rx.out.String(), "ready") })
	big := strings.Repeat("x", 1100)
	l.until("a datagram for the group across the topic", 30*time.Second, func() bool {
		_ = l.help(pmGA, "msend", "2001:db8:a::10", "ff15::98", "7002", "bgwmt", big).wait(5 * time.Second)
		return strings.Contains(rx.out.String(), "got "+big)
	})
	d0, e0 := pmOf(pB)["in_delivered"], pmOf(pA)["topic_write_errs"]
	for range 20 {
		if err := l.help(pmGA, "msend", "2001:db8:a::10", "ff15::98", "7002", "bgwmt", big).wait(5 * time.Second); err != nil {
			t.Fatal(err)
		}
	}
	l.until("twenty batches across the narrow path", 30*time.Second, func() bool { return pmOf(pB)["in_delivered"]-d0 >= 20 })
	if k := pmOf(pA); k["topic_write_errs"] != e0 {
		t.Fatalf("the topic's writes failed across the path: %v", k)
	}
	t.Logf("the topic: %v datagrams delivered at b, out_topic at a %v\n%s", pmOf(pB)["in_delivered"]-d0, pmOf(pA)["out_topic"], r.l.ns(pmGA, "ss", "-tin", "( sport = :9171 or dport = :9171 )"))
	r.stop(pA, pB)
}

// delayInner applies each delay to the routers' link, each way, under
// links that formed without it, as the lab's netem runs did, and runs a
// numbered stream of 10 datagrams a second (BGW_DELAY_RATE) from a to b
// for 30 s (BGW_DELAY_SECS).
func delayInner(t *testing.T) {
	// Sheets of 1,023 stamps, as the lab's; BGW_DELAY_OUTPUTS sets
	// another size.
	outputs := 1023
	if v, err := strconv.Atoi(os.Getenv("BGW_DELAY_OUTPUTS")); err == nil && v > 0 {
		outputs = v
	}
	r := newPathRig(t, "1500", outputs, 8)
	l := r.l
	lk := m{}
	if v := os.Getenv("BGW_DELAY_LINK"); v != "" {
		if err := json.Unmarshal([]byte(v), &lk); err != nil {
			t.Fatal(err)
		}
	}
	delays := strings.Fields(os.Getenv("BGW_DELAY_MS"))
	if len(delays) == 0 {
		delays = []string{"0", "20", "80", "200"}
	}
	secs, rate := 30, 10
	if v, err := strconv.Atoi(os.Getenv("BGW_DELAY_RATE")); err == nil && v > 0 {
		rate = v
	}
	if v, err := strconv.Atoi(os.Getenv("BGW_DELAY_SECS")); err == nil && v > 0 {
		secs = v
	}
	for _, d := range delays {
		pA, pB := r.start(lk)
		l.until("the link", 40*time.Second, func() bool { return pmOf(pA)["links_up"] == 1 && pmOf(pB)["links_up"] == 1 })
		time.Sleep(2 * time.Second)
		// BGW_DELAY_WARM datagrams first, at 100 a second, spend stamps so
		// that a change of sheet falls inside the stream measured.
		if w := os.Getenv("BGW_DELAY_WARM"); w != "" {
			n, _ := strconv.Atoi(w)
			if w == "auto" {
				// So many that the next sheet starts 10 s into the stream.
				used := 8*outputs - int(pmOf(pA)["stamps_left"])
				n = (outputs - used%outputs - 100 + outputs) % outputs
				n -= n % 100
			}
			if n >= 100 {
				wrx := l.help(pmGB, "useq-recv", "[2001:db8:b::10]:7400", pmVRF, strconv.Itoa(n/100+5))
				l.until("the warm-up receiver", 10*time.Second, func() bool { return strings.Contains(wrx.out.String(), "ready") })
				if err := l.help(pmGA, "useq-send", "2001:db8:a::10", "[2001:db8:b::10]:7400", pmVRF, "100", strconv.Itoa(n/100), "200").wait(time.Duration(n/100+20) * time.Second); err != nil {
					t.Fatal(err)
				}
				_ = wrx.wait(time.Duration(n/100+20) * time.Second)
			}
			t.Logf("warm-up: %d datagrams", n)
		}
		if d != "0" {
			for _, q := range [][2]string{{pmR1, "e1"}, {pmR2, "e0"}} {
				l.ns(q[0], "tc", "qdisc", "replace", "dev", q[1], "root", "netem", "delay", d+"ms")
			}
		}
		var use strings.Builder
		snap := func(when string) {
			fmt.Fprintf(&use, "== %s %s\n", when, time.Now().UTC().Format(time.RFC3339Nano))
			for _, f := range []string{"/proc/loadavg", "/proc/pressure/cpu", "/proc/pressure/memory"} {
				b, _ := os.ReadFile(f)
				fmt.Fprintf(&use, "%s: %s", f, b)
			}
			for _, p := range []*proc{pA, pB} {
				b, _ := os.ReadFile(fmt.Sprintf("/proc/%d/stat", p.cmd.Process.Pid))
				if f := strings.Fields(string(b)); len(f) > 15 {
					fmt.Fprintf(&use, "ip netns exec pid %d utime %s stime %s (ticks)\n", p.cmd.Process.Pid, f[13], f[14])
				}
			}
			for _, ns := range []string{pmGA, pmGB} {
				out, _ := l.try("ip", "netns", "exec", ns, "nstat", "-az", "TcpRetransSegs", "TcpExtTCPTimeouts", "TcpExtTCPSpuriousRTOs", "TcpExtTCPLossProbes", "TcpExtTCPSlowStartRetrans", "IpExtInNoRoutes", "Ip6InDiscards")
				fmt.Fprintf(&use, "%s nstat:\n%s", ns, out)
			}
			for _, q := range [][2]string{{pmR1, "e1"}, {pmR2, "e0"}} {
				out, _ := l.try("ip", "netns", "exec", q[0], "tc", "-s", "qdisc", "show", "dev", q[1])
				fmt.Fprintf(&use, "%s %s qdisc:\n%s", q[0], q[1], out)
			}
		}
		snap("before")
		// The link's sockets at both gateways, every 50 ms.
		sample := func(ns string) *proc {
			return l.spawn(ns, nil, "sh", "-c", fmt.Sprintf(`end=$(($(date +%%s)+%d)); while [ $(date +%%s) -lt $end ]; do echo "@ $(date +%%s.%%N)"; ss -tinH '( sport = :8750 or dport = :8750 )'; sleep 0.05; done`, secs+6))
		}
		sa, sb := sample(pmGA), sample(pmGB)
		time.Sleep(3 * time.Second)
		rx := l.help(pmGB, "useq-recv", "[2001:db8:b::10]:7401", pmVRF, strconv.Itoa(secs+5))
		l.until("the receiver", 10*time.Second, func() bool { return strings.Contains(rx.out.String(), "ready") })
		k0a, k0b := pmOf(pA), pmOf(pB)
		time.AfterFunc(time.Duration(secs)*time.Second/2, func() { snap("during") })
		tx := l.help(pmGA, "useq-send", "2001:db8:a::10", "[2001:db8:b::10]:7401", pmVRF, strconv.Itoa(rate), strconv.Itoa(secs), "1000")
		if err := tx.wait(time.Duration(secs+20) * time.Second); err != nil {
			t.Fatalf("sender: %v %s", err, tx.err.String())
		}
		if err := rx.wait(30 * time.Second); err != nil {
			t.Fatalf("receiver: %v %s", err, rx.err.String())
		}
		_ = sa.wait(time.Duration(secs+20) * time.Second)
		_ = sb.wait(time.Duration(secs+20) * time.Second)
		k1a, k1b := pmOf(pA), pmOf(pB)
		snap("after")
		t.Logf("delay %s ms each way: %s", d, useqSummary(rx.out.String(), secs*rate))
		t.Logf("a counters moved: %s", kdiff(k0a, k1a))
		t.Logf("b counters moved: %s", kdiff(k0b, k1b))
		if dir := os.Getenv("BGW_DELAY_OUT"); dir != "" {
			for name, s := range map[string]string{"rx": rx.out.String(), "ss-a": sa.out.String(), "ss-b": sb.out.String(), "a-err": pA.err.String(), "b-err": pB.err.String(), "use": use.String()} {
				_ = os.WriteFile(filepath.Join(dir, "delay"+d+"-"+name+".txt"), []byte(s), 0o600)
			}
		}
		for _, q := range [][2]string{{pmR1, "e1"}, {pmR2, "e0"}} {
			_, _ = l.try("ip", "netns", "exec", q[0], "tc", "qdisc", "del", "dev", q[1], "root")
		}
		r.stop(pA, pB)
	}
}

// kdiff is what moved between two counter lines.
func kdiff(a, b map[string]float64) string {
	var out []string
	for k, v := range b {
		if v != a[k] {
			out = append(out, fmt.Sprintf("%s +%v", k, v-a[k]))
		}
	}
	slices.Sort(out)
	return strings.Join(out, ", ")
}

// useqSummary reads the receiver's lines (seq sent_unix_ns got_unix_ns)
// and gives what was lost, the delay percentiles and the largest gap.
func useqSummary(out string, sent int) string {
	var d []float64
	var at []float64
	seen := map[int]bool{}
	var first float64
	for _, line := range strings.Split(out, "\n") {
		f := strings.Fields(line)
		if len(f) != 3 {
			continue
		}
		seq, _ := strconv.Atoi(f[0])
		s, _ := strconv.ParseFloat(f[1], 64)
		g, _ := strconv.ParseFloat(f[2], 64)
		if first == 0 {
			first = s
		}
		seen[seq] = true
		d = append(d, (g-s)/1e6)
		at = append(at, g/1e9)
	}
	if len(d) == 0 {
		return "nothing received"
	}
	gap, gapAt := 0.0, 0.0
	for i := 1; i < len(at); i++ {
		if at[i]-at[i-1] > gap {
			gap, gapAt = at[i]-at[i-1], at[i-1]-first/1e9
		}
	}
	sd := slices.Clone(d)
	slices.Sort(sd)
	p := func(q float64) float64 { return sd[min(len(sd)-1, int(q*float64(len(sd))))] }
	return fmt.Sprintf("received %d of %d; delay ms p50 %.1f p99 %.1f max %.1f; largest gap %.3f s at %.1f s", len(seen), sent, p(0.5), p(0.99), sd[len(sd)-1], gap, gapAt)
}

// useqSend sends numbered datagrams, each with its send time:
// useq-send SRC DST DEV RATE SECS SIZE.
func useqSend(a []string) error {
	rate, _ := strconv.Atoi(a[4])
	secs, _ := strconv.Atoi(a[5])
	size, _ := strconv.Atoi(a[6])
	d := net.Dialer{LocalAddr: &net.UDPAddr{IP: net.ParseIP(a[1])}, Control: bind(a[3])}
	c, err := d.Dial("udp6", a[2])
	if err != nil {
		return err
	}
	defer c.Close()
	b := make([]byte, size)
	t0 := time.Now()
	for i := range rate * secs {
		time.Sleep(time.Until(t0.Add(time.Duration(i) * time.Second / time.Duration(rate))))
		binary.BigEndian.PutUint64(b, uint64(i))                         //nolint:gosec // a count
		binary.BigEndian.PutUint64(b[8:], uint64(time.Now().UnixNano())) //nolint:gosec // after 1970
		if _, err := c.Write(b); err != nil {
			return err
		}
	}
	return nil
}

// useqRecv prints "seq sent got" for each datagram: useq-recv ADDR DEV SECS.
func useqRecv(a []string) error {
	secs, _ := strconv.Atoi(a[3])
	pc, err := (&net.ListenConfig{Control: bind(a[2])}).ListenPacket(context.Background(), "udp6", a[1])
	if err != nil {
		return err
	}
	defer pc.Close()
	fmt.Println("ready")
	b := make([]byte, 65536)
	_ = pc.SetReadDeadline(time.Now().Add(time.Duration(secs) * time.Second))
	for {
		n, _, err := pc.ReadFrom(b)
		if err != nil {
			return nil
		}
		if n >= 16 {
			fmt.Printf("%d %d %d\n", binary.BigEndian.Uint64(b), binary.BigEndian.Uint64(b[8:]), time.Now().UnixNano())
		}
	}
}
