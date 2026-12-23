//go:build linux

package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The loopback rig: two gateways of one network (blue), a host behind
// each, in network namespaces of the test's own (as TestNetns), and
// iperf3 between the hosts, run after run. It measures the gateway, it
// asserts nothing about rates, and it runs only when BGW_PERF=1. What it
// keeps goes to BGW_PERF_OUT: for each run the stream's figures, the
// gateways' counters, resident memory and CPU, the host's pressure,
// heap profiles after the run, and a CPU profile and an execution trace
// during it.
//
//	host ha --vlan 100-- gateway ga ===== 2001:db8:ffff::/64 ===== gateway gb --vlan 100-- host hb
//
// BGW_PERF_RUNS (4), BGW_PERF_SECS (20), BGW_PERF_SHEETS (sheets of 1,023
// stamps in each home, 40), BGW_PERF_BATCH (batch_packets, 8),
// BGW_PERF_STREAMS (iperf3 -P, 1).

const envPerfInner = "BGW_PERF_INNER"

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}

func TestPerf(t *testing.T) {
	if os.Getenv(envPerfInner) == "1" {
		perfInner(t)
		return
	}
	if os.Getenv("BGW_PERF") != "1" {
		t.Skip("set BGW_PERF=1 and BGW_PERF_OUT=DIR to run the loopback rig (Linux, unshare, ip, iperf3)")
	}
	if os.Getenv("BGW_PERF_OUT") == "" {
		t.Fatal("BGW_PERF_OUT names the directory the rig writes to")
	}
	bin := filepath.Join(t.TempDir(), "bgw-site")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	how := "-Urnm"
	if os.Geteuid() == 0 {
		how = "-nm"
	}
	cmd := exec.Command("unshare", how, os.Args[0], "-test.run", "^TestPerf$", "-test.v", "-test.timeout", "120m")
	cmd.Env = append(os.Environ(), envPerfInner+"=1", envBin+"="+bin)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("the rig inside the namespace: %v", err)
	}
}

// procStat is a process's CPU time in clock ticks and its resident memory.
func procStat(pid int) (ticks uint64, rssKiB uint64) {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err == nil {
		f := strings.Fields(string(b[strings.LastIndexByte(string(b), ')')+2:]))
		u, _ := strconv.ParseUint(f[11], 10, 64)
		s, _ := strconv.ParseUint(f[12], 10, 64)
		ticks = u + s
	}
	b, err = os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err == nil {
		for _, line := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(line, "VmRSS:") {
				rssKiB, _ = strconv.ParseUint(strings.Fields(line)[1], 10, 64)
			}
		}
	}
	return ticks, rssKiB
}

func perfInner(t *testing.T) {
	l := &nslab{t: t}
	bin := os.Getenv(envBin)
	out := os.Getenv("BGW_PERF_OUT")
	runs, secs := envInt("BGW_PERF_RUNS", 4), envInt("BGW_PERF_SECS", 20)
	sheets, batch, streams := envInt("BGW_PERF_SHEETS", 40), envInt("BGW_PERF_BATCH", 8), envInt("BGW_PERF_STREAMS", 1)
	if err := os.MkdirAll(out, 0o755); err != nil {
		t.Fatal(err)
	}
	keep := func(name, text string) {
		if err := os.WriteFile(filepath.Join(out, name), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	l.sh("mount", "-t", "tmpfs", "tmpfs", "/run")
	l.sh("ip", "link", "set", "lo", "up")
	const ga, gb, ha, hb = "l97pga", "l97pgb", "l97pha", "l97phb"
	all := []string{ga, gb, ha, hb}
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
		for _, br := range []string{"l97pu", "l97pla", "l97plb"} {
			_, _ = l.try("ip", "link", "del", br)
		}
	})
	for _, n := range all {
		l.sh("ip", "netns", "add", n)
		l.ns(n, "ip", "link", "set", "lo", "up")
	}
	for _, br := range []string{"l97pu", "l97pla", "l97plb"} {
		l.sh("ip", "link", "add", br, "type", "bridge")
		l.sh("ip", "link", "set", br, "up")
	}
	wire := func(bridge, port, ns, name string) {
		l.sh("ip", "link", "add", port, "type", "veth", "peer", "name", name, "netns", ns)
		l.sh("ip", "link", "set", port, "master", bridge, "up")
		l.ns(ns, "ip", "link", "set", name, "up")
	}
	for i, g := range []string{ga, gb} {
		tag := []string{"a", "b"}[i]
		wire("l97pu", "l97pu"+tag, g, "up0")
		l.ns(g, "ip", "-6", "addr", "add", "2001:db8:ffff::"+tag+"/64", "dev", "up0", "nodad")
		wire("l97pl"+tag, "l97pt"+tag, g, "trk0")
		l.ns(g, "sysctl", "-qw", "net.ipv6.conf.all.forwarding=1")
	}
	host := func(ns, bridge, port, addr, via string) {
		wire(bridge, port, ns, "eth0")
		l.ns(ns, "ip", "link", "add", "link", "eth0", "name", "eth0.100", "type", "vlan", "id", "100")
		l.ns(ns, "ip", "link", "set", "eth0.100", "up")
		l.ns(ns, "ip", "-6", "addr", "add", addr+"/64", "dev", "eth0.100", "nodad")
		l.ns(ns, "ip", "-6", "route", "add", "default", "via", via)
	}
	host(ha, "l97pla", "l97pxa", "2001:db8:a::10", "2001:db8:a::1")
	host(hb, "l97plb", "l97pxb", "2001:db8:b::10", "2001:db8:b::1")

	began := time.Now()
	x := newFixture(t)
	aBlue, idA := x.home("a-blue", 1023, sheets)
	bBlue, idB := x.home("b-blue", 1023, sheets)
	blue, blueProof := x.topic(aBlue, 0)
	headers := x.headersFile()
	t.Logf("minted %d sheets a home in %s", sheets, time.Since(began).Round(time.Second))
	const pa, pb = "2001:db8:a::/64", "2001:db8:b::/64"
	blueFile := x.sign(aBlue, blue, "blue.grants", table(1,
		member{idA, "a", "2001:db8:a::/48", pa, "[2001:db8:ffff::a]:8750"},
		member{idB, "b", "2001:db8:b::/48", pb, "[2001:db8:ffff::b]:8750"}))
	conf := func(tag, home, addr, lan string) string {
		return x.write(tag+".json", m{"headers": headers, "max_age": 0, "networks": []m{{
			"name": "blue", "topic": blue, "topic_proof": blueProof, "grants": blueFile, "home": home, "state": filepath.Join(x.dir, tag+"-state"),
			"vrf": "l97pvb", "table": 1101, "device": "l97ptb", "address": addr, "batch_packets": batch,
			"attachments": []m{{"kind": "vlan", "parent": "trk0", "vlan": 100, "addresses": []string{lan}}},
			"link":        m{"listen": "[2001:db8:ffff::" + tag + "]:8750", "retry": "1s"}}}})
	}
	gate := func(ns, cfg string) *proc {
		return l.spawn(ns, nil, bin, "-config", cfg, "-stats", "1s", "-pprof", "127.0.0.1:6060")
	}
	pA, pB := gate(ga, conf("a", aBlue, "2001:db8:a::2", "2001:db8:a::1/64")), gate(gb, conf("b", bBlue, "2001:db8:b::2", "2001:db8:b::1/64"))
	gws := map[string]*proc{"ga": pA, "gb": pB}
	nsOf := map[string]string{"ga": ga, "gb": gb}
	l.until("a ping from host a to host b", 40*time.Second, func() bool {
		_, err := l.try("ip", "netns", "exec", ha, "ping", "-6", "-c", "1", "-W", "1", "2001:db8:b::10")
		return err == nil
	})
	srv := l.spawn(hb, nil, "iperf3", "-s", "-B", "2001:db8:b::10")
	_ = srv
	time.Sleep(500 * time.Millisecond)

	fetch := func(gw, path, file string) {
		p := l.help(nsOf[gw], "get", "http://127.0.0.1:6060"+path, filepath.Join(out, file))
		if err := p.wait(60 * time.Second); err != nil {
			t.Logf("%s %s: %v %s", gw, path, err, p.err.String())
		}
	}
	readAll := func(p string) string { b, _ := os.ReadFile(p); return string(b) }
	cores := func() []uint64 { // busy and total ticks over all CPUs
		line := strings.SplitN(readAll("/proc/stat"), "\n", 2)[0]
		var busy, total uint64
		for i, f := range strings.Fields(line)[1:] {
			v, _ := strconv.ParseUint(f, 10, 64)
			total += v
			if i != 3 && i != 4 {
				busy += v
			}
		}
		return []uint64{busy, total}
	}
	var summary strings.Builder
	fmt.Fprintf(&summary, "batch_packets %d, streams %d, %d s a run, %d sheets a home\n", batch, streams, secs, sheets)
	snap := func(tag string) {
		var b strings.Builder
		for _, f := range []string{"/proc/pressure/cpu", "/proc/pressure/memory", "/proc/pressure/io", "/proc/loadavg", "/proc/net/softnet_stat", "/proc/diskstats"} {
			fmt.Fprintf(&b, "== %s\n%s", f, readAll(f))
		}
		for _, n := range all {
			o, _ := l.try("ip", "netns", "exec", n, "ip", "-s", "-s", "link")
			fmt.Fprintf(&b, "== ip -s link %s\n%s", n, o)
			o, _ = l.try("ip", "netns", "exec", n, "nstat", "-az", "TcpRetransSegs", "Ip6InDiscards", "Ip6OutDiscards", "Ip6InNoRoutes", "TcpExtListenDrops")
			fmt.Fprintf(&b, "== nstat %s\n%s", n, o)
		}
		keep(tag+"-use.txt", b.String())
	}
	for run := 1; run <= runs; run++ {
		tag := fmt.Sprintf("run%d", run)
		snap(tag + "-before")
		t0 := map[string][2]uint64{}
		for g, p := range gws {
			tk, rss := procStat(p.cmd.Process.Pid)
			t0[g] = [2]uint64{tk, rss}
		}
		c0 := cores()
		start := time.Now()
		cli := l.spawn(ha, nil, "iperf3", "-c", "2001:db8:b::10", "-t", strconv.Itoa(secs), "-P", strconv.Itoa(streams), "-J")
		// The profiles from a third of the way in: CPU for a third of the
		// run, then an execution trace of 3 s.
		time.Sleep(time.Duration(secs) * time.Second / 3)
		snap(tag + "-during")
		prof := max(secs/3, 2)
		done := make(chan struct{})
		for g := range gws {
			go func() {
				fetch(g, "/debug/pprof/profile?seconds="+strconv.Itoa(prof), tag+"-"+g+"-cpu.pb.gz")
				fetch(g, "/debug/pprof/trace?seconds=3", tag+"-"+g+"-trace.out")
				done <- struct{}{}
			}()
		}
		<-done
		<-done
		if err := cli.wait(time.Duration(secs+60) * time.Second); err != nil {
			t.Fatalf("iperf3: %v\n%s\n%s", err, cli.out.String(), cli.err.String())
		}
		wall := time.Since(start).Seconds()
		c1 := cores()
		time.Sleep(2 * time.Second)
		snap(tag + "-after")
		keep(tag+"-iperf3.json", cli.out.String())
		var ip struct {
			End struct {
				SumSent struct {
					Bytes, Retransmits float64
					BitsPerSecond      float64 `json:"bits_per_second"`
				} `json:"sum_sent"`
				SumReceived struct {
					Bytes         float64
					BitsPerSecond float64 `json:"bits_per_second"`
				} `json:"sum_received"`
			} `json:"end"`
		}
		_ = json.Unmarshal([]byte(cli.out.String()), &ip)
		fmt.Fprintf(&summary, "%s: sent %.1f Mbit/s, received %.1f Mbit/s, %.0f retransmissions; host CPU busy %.1f %% of all cores\n", tag,
			ip.End.SumSent.BitsPerSecond/1e6, ip.End.SumReceived.BitsPerSecond/1e6, ip.End.SumSent.Retransmits,
			100*float64(c1[0]-c0[0])/float64(c1[1]-c0[1]))
		for _, g := range []string{"ga", "gb"} {
			p := gws[g]
			tk, rss := procStat(p.cmd.Process.Pid)
			cpu := float64(tk-t0[g][0]) / 100 / wall
			c := last(p.err.String(), "blue")
			fmt.Fprintf(&summary, "  %s: CPU %.2f cores, RSS %d -> %d MiB, out_unicast %.0f, out_queue_full %.0f, in_delivered %.0f, stamps_left %.0f\n",
				g, cpu, t0[g][1]>>10, rss>>10, c["out_unicast"], c["out_queue_full"], c["in_delivered"], c["stamps_left"])
			fetch(g, "/debug/pprof/heap", tag+"-"+g+"-heap.pb.gz")
			fetch(g, "/debug/pprof/heap?debug=1", tag+"-"+g+"-heap.txt")
		}
		keep("summary.txt", summary.String())
		t.Logf("\n%s", summary.String())
	}
	for _, p := range []*proc{pA, pB} {
		_ = p.cmd.Process.Signal(syscall.SIGTERM)
		_ = p.wait(20 * time.Second)
	}
	keep("ga.stderr", pA.err.String())
	keep("gb.stderr", pB.err.String())
}

// get fetches a URL into a file: a helper of the rig, run in a namespace.
func perfGet(url, file string) error {
	resp, err := (&http.Client{Timeout: 5 * time.Minute}).Get(url) //nolint:noctx // a test's helper
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	f, err := os.Create(file)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = io.Copy(f, resp.Body)
	return err
}
