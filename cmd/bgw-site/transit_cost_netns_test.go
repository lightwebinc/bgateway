//go:build linux

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestNetnsTransitCost measures what a batch costs at a transit station
// against a direct link: gateways a and b on one underlay, the
// same load twice, first over a link of their own, then through the
// station t. CPU is read from /proc for each gateway's process and divided
// by the batches each carried; the USE table (utilization, saturation and
// errors of each resource, before, during and after) is written to the
// test log and to BGW_MEASURE_OUT when set. BGW_COST_RATE (pings a second,
// default 500), BGW_COST_SECONDS (default 10) and BGW_COST_SIZE (bytes,
// default 1000) set the load.
//
//	gateway a ---\                     /--- gateway b
//	              underlay bridge bgwcu
//	              station t (transit phase only)
func TestNetnsTransitCost(t *testing.T) {
	if os.Getenv(envInner) == "1" {
		transitCostInner(t)
		return
	}
	if os.Getenv("BGW_COST") != "1" {
		t.Skip("set BGW_NETNS=1 BGW_COST=1 to measure the cost of a batch at a transit station")
	}
	netnsOuter(t, "^TestNetnsTransitCost$", "static")
}

// ticks is a process's user and system CPU, in clock ticks (100 a second).
func ticks(pid int) (user, sys float64) {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0, 0
	}
	s := string(b)
	f := strings.Fields(s[strings.LastIndexByte(s, ')')+2:])
	u, _ := strconv.ParseFloat(f[11], 64)
	k, _ := strconv.ParseFloat(f[12], 64)
	return u, k
}

// status reads fields of /proc/PID/status.
func status(pid int, keys ...string) map[string]float64 {
	out := map[string]float64{}
	b, _ := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	for _, line := range strings.Split(string(b), "\n") {
		for _, k := range keys {
			if strings.HasPrefix(line, k+":") {
				v, _ := strconv.ParseFloat(strings.Fields(line[len(k)+1:])[0], 64)
				out[k] = v
			}
		}
	}
	return out
}

// cpuBusy is the host's busy and total jiffies, all cores, and per core.
func cpuBusy() (busy, total []float64) {
	b, _ := os.ReadFile("/proc/stat")
	for _, line := range strings.Split(string(b), "\n") {
		if !strings.HasPrefix(line, "cpu") {
			continue
		}
		f := strings.Fields(line)
		var tot, idle float64
		for i, x := range f[1:] {
			v, _ := strconv.ParseFloat(x, 64)
			tot += v
			if i == 3 || i == 4 { // idle, iowait
				idle += v
			}
		}
		busy, total = append(busy, tot-idle), append(total, tot)
	}
	return busy, total
}

// sample is what is read of the host and of each gateway at one moment.
type sample struct {
	at          time.Time
	busy, total []float64
	load        string
	cpu         map[string]float64 // ticks, by process
	invol, rss  map[string]float64
	nic         map[string][2]float64 // errors, drops of up0, by namespace
	retrans     map[string]float64    // TcpRetransSegs, by namespace
	listenDrops map[string]float64
}

func (l *nslab) sample(procs map[string]*proc, nss []string) sample {
	s := sample{at: time.Now(), cpu: map[string]float64{}, invol: map[string]float64{}, rss: map[string]float64{},
		nic: map[string][2]float64{}, retrans: map[string]float64{}, listenDrops: map[string]float64{}}
	s.busy, s.total = cpuBusy()
	if b, err := os.ReadFile("/proc/loadavg"); err == nil {
		s.load = strings.Join(strings.Fields(string(b))[:3], " ")
	}
	for name, p := range procs {
		if p == nil || p.cmd.Process == nil {
			continue
		}
		u, k := ticks(p.cmd.Process.Pid)
		s.cpu[name] = u + k
		st := status(p.cmd.Process.Pid, "nonvoluntary_ctxt_switches", "VmRSS")
		s.invol[name], s.rss[name] = st["nonvoluntary_ctxt_switches"], st["VmRSS"]
	}
	for _, n := range nss {
		out, _ := l.try("ip", "netns", "exec", n, "cat", "/sys/class/net/up0/statistics/rx_errors", "/sys/class/net/up0/statistics/tx_errors",
			"/sys/class/net/up0/statistics/rx_dropped", "/sys/class/net/up0/statistics/tx_dropped")
		var e, d float64
		for i, f := range strings.Fields(out) {
			v, _ := strconv.ParseFloat(f, 64)
			if i < 2 {
				e += v
			} else {
				d += v
			}
		}
		s.nic[n] = [2]float64{e, d}
		snmp, _ := l.try("ip", "netns", "exec", n, "cat", "/proc/net/snmp", "/proc/net/netstat")
		s.retrans[n] = snmpField(snmp, "Tcp:", "RetransSegs")
		s.listenDrops[n] = snmpField(snmp, "TcpExt:", "ListenDrops")
	}
	return s
}

// snmpField reads one field of /proc/net/snmp or netstat: a header line and
// a value line under one prefix.
func snmpField(text, prefix, field string) float64 {
	lines := strings.Split(text, "\n")
	for i := 0; i+1 < len(lines); i++ {
		if !strings.HasPrefix(lines[i], prefix) || !strings.HasPrefix(lines[i+1], prefix) {
			continue
		}
		h, v := strings.Fields(lines[i]), strings.Fields(lines[i+1])
		for j := range h {
			if h[j] == field && j < len(v) {
				f, _ := strconv.ParseFloat(v[j], 64)
				return f
			}
		}
	}
	return 0
}

// window is the change between two samples.
type window struct {
	secs           float64
	hostPct, maxPc float64 // host busy, all cores; the busiest core
	load           string
	cpuPct         map[string]float64 // % of one core, by process
	ticks          map[string]float64
	invol          map[string]float64
	rss            map[string]float64 // kB at the end
	nicErr, nicDrp float64
	retrans, drops float64
}

func between(a, b sample) window {
	w := window{secs: b.at.Sub(a.at).Seconds(), load: b.load, cpuPct: map[string]float64{}, ticks: map[string]float64{},
		invol: map[string]float64{}, rss: b.rss}
	if len(a.busy) > 0 && len(b.busy) == len(a.busy) {
		w.hostPct = 100 * (b.busy[0] - a.busy[0]) / max(b.total[0]-a.total[0], 1)
		for i := 1; i < len(a.busy); i++ {
			w.maxPc = max(w.maxPc, 100*(b.busy[i]-a.busy[i])/max(b.total[i]-a.total[i], 1))
		}
	}
	for k, v := range b.cpu {
		w.ticks[k] = v - a.cpu[k]
		w.cpuPct[k] = w.ticks[k] / max(w.secs, 0.001) // 100 ticks a second: ticks a second is % of one core
		w.invol[k] = b.invol[k] - a.invol[k]
	}
	for n, v := range b.nic {
		w.nicErr += v[0] - a.nic[n][0]
		w.nicDrp += v[1] - a.nic[n][1]
	}
	for n, v := range b.retrans {
		w.retrans += v - a.retrans[n]
		w.drops += b.listenDrops[n] - a.listenDrops[n]
	}
	return w
}

func transitCostInner(t *testing.T) {
	l := &nslab{t: t}
	bin := os.Getenv(envBin)
	rate, secs, size := envInt("BGW_COST_RATE", 500), envInt("BGW_COST_SECONDS", 10), envInt("BGW_COST_SIZE", 1000)
	l.sh("mount", "-t", "tmpfs", "tmpfs", "/run")
	l.sh("ip", "link", "set", "lo", "up")
	// Before the cleanup that stops the processes: cleanups run last
	// first, so the processes are gone before the fixture's directory is
	// removed (R374).
	x := newFixture(t)
	const ga, gb, gt = "bgwca", "bgwcb", "bgwct"
	all := []string{ga, gb, gt}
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
		_, _ = l.try("ip", "link", "del", "bgwcu")
	})
	l.sh("ip", "link", "add", "bgwcu", "type", "bridge")
	l.sh("ip", "link", "set", "bgwcu", "up")
	for i, n := range all {
		tag := []string{"a", "b", "c"}[i]
		l.sh("ip", "netns", "add", n)
		l.ns(n, "ip", "link", "set", "lo", "up")
		l.sh("ip", "link", "add", "bgwcu"+tag, "type", "veth", "peer", "name", "up0", "netns", n)
		l.sh("ip", "link", "set", "bgwcu"+tag, "master", "bgwcu", "up")
		l.ns(n, "ip", "link", "set", "up0", "up")
		l.ns(n, "ip", "-6", "addr", "add", "2001:db8:ffff::"+tag+"/64", "dev", "up0", "nodad")
	}
	const tAddr, aLink, bLink = "[2001:db8:ffff::c]:8770", "[2001:db8:ffff::a]:8760", "[2001:db8:ffff::b]:8760"

	// Each phase has homes of its own, so both start with the same stamps;
	// the owner's home only signs.
	oHome, _ := x.home("o", 64, 1)
	tHome, idT := x.home("t", 1023, 8)
	homes := map[string][2]string{}
	for _, ph := range []string{"direct", "transit"} {
		for _, g := range []string{"a", "b"} {
			h, id := x.home(ph+"-"+g, 1023, 16)
			homes[ph+"-"+g] = [2]string{h, id}
		}
	}
	e2e, e2eProof := x.topic(oHome, 0)
	tTopic, tProof := x.topic(tHome, 0)
	headers := x.headersFile()
	exp := time.Now().Add(24 * time.Hour).UTC().Format(time.RFC3339)

	// grants is the static file of one phase: direct locators, or via t.
	grants := func(phase string, seq int) string {
		idA, idB := homes[phase+"-a"][1], homes[phase+"-b"][1]
		gr := func(id, site, grant, route, direct string) (m, m) {
			loc := m{"address": direct, "priority": 1, "weight": 1, "transport": 1}
			if phase == "transit" {
				loc = m{"address": tAddr, "priority": 1, "weight": 1, "transport": 1, "via": idT}
			}
			return m{"member": id, "site": site, "prefixes": []m{{"prefix": grant, "max_length": 64}}, "role": 1, "evidence": 1, "expiry": exp, "sequence": seq},
				m{"gateway": id, "site": site, "prefixes": []string{route}, "expiry": exp, "sequence": seq, "locators": []m{loc}}
		}
		gA, rA := gr(idA, "a", "2001:db8:a::/48", "2001:db8:a::/64", aLink)
		gB, rB := gr(idB, "b", "2001:db8:b::/48", "2001:db8:b::/64", bLink)
		return x.sign(oHome, e2e, phase+".grants", m{"sequence": seq, "issued": time.Now().Add(-time.Minute).UTC().Format(time.RFC3339),
			"expiry": exp, "grants": []m{gA, gB}, "routes": []m{rA, rB}})
	}
	netw := func(phase, tag, home, addr, hostAddr, listen, grantsFile string) m {
		n := m{"name": "e2e", "topic": e2e, "topic_proof": e2eProof, "grants": grantsFile, "home": home,
			"state": filepath.Join(x.dir, phase+"-"+tag+"-state"),
			"vrf":   "bgwcv", "table": 1202, "device": "bgwct", "address": addr,
			"attachments": []m{{"kind": "tun", "addresses": []string{hostAddr}}},
			"link":        m{"retry": "1s", "listen": listen}}
		if phase == "transit" {
			n["transit"] = []m{{"station": idT, "topic": tTopic}}
		}
		return n
	}
	gate := func(ns, cfg string) *proc { return l.spawn(ns, nil, bin, "-config", cfg, "-stats", "1s") }
	of := func(p *proc) map[string]float64 { return last(p.err.String(), "e2e") }

	var report strings.Builder
	type result struct {
		phase                        string
		batches                      float64
		before, during, after        window
		aTicks, bTicks, tTicks, sent float64
		queues                       string
	}
	var results []result
	for i, phase := range []string{"direct", "transit"} {
		gf := grants(phase, i+1)
		cfgA := x.write(phase+"-a.json", m{"headers": headers, "max_age": 0, "networks": []m{netw(phase, "a", homes[phase+"-a"][0], "2001:db8:a::2", "2001:db8:a::10/128", aLink, gf)}})
		cfgB := x.write(phase+"-b.json", m{"headers": headers, "max_age": 0, "networks": []m{netw(phase, "b", homes[phase+"-b"][0], "2001:db8:b::2", "2001:db8:b::10/128", bLink, gf)}})
		procs := map[string]*proc{}
		if phase == "transit" {
			cfgT := x.write("t.json", m{"headers": headers, "max_age": 0, "transit": m{"topic": tTopic, "topic_proof": tProof, "home": tHome,
				"state": filepath.Join(x.dir, "t-state"), "listen": tAddr, "retry": "1s",
				"neighbors": []m{{"key": homes[phase+"-a"][1]}, {"key": homes[phase+"-b"][1]}}}})
			procs["t"] = gate(gt, cfgT)
		}
		procs["a"], procs["b"] = gate(ga, cfgA), gate(gb, cfgB)
		l.until(phase+": a ping from a to b", 60*time.Second, func() bool {
			_, err := l.try("ip", "netns", "exec", ga, "ping", "-6", "-c", "1", "-W", "1", "-I", "bgwcv", "2001:db8:b::10")
			return err == nil
		})
		station := func() map[string]float64 { return lastOf(procs["t"].err.String(), "transit", tTopic) }
		batches := func() float64 {
			if phase == "transit" {
				return station()["transit_forwarded"]
			}
			return of(procs["a"])["link_forwarded"] + of(procs["b"])["link_forwarded"]
		}
		time.Sleep(3 * time.Second) // one stats line after the warm-up
		s0 := l.sample(procs, all)
		time.Sleep(5 * time.Second)
		s1 := l.sample(procs, all)
		b0 := batches()
		n := rate * secs
		out := l.ns(ga, "ping", "-6", "-q", "-c", strconv.Itoa(n), "-i", fmt.Sprintf("%.4f", 1/float64(rate)), "-W", "2", "-s", strconv.Itoa(size), "-I", "bgwcv", "2001:db8:b::10")
		s2 := l.sample(procs, all)
		time.Sleep(2500 * time.Millisecond) // the counters' next line
		b1 := batches()
		time.Sleep(5 * time.Second)
		s3 := l.sample(procs, all)
		r := result{phase: phase, batches: b1 - b0, before: between(s0, s1), during: between(s1, s2), after: between(s2, s3), sent: float64(n)}
		r.aTicks, r.bTicks, r.tTicks = r.during.ticks["a"], r.during.ticks["b"], r.during.ticks["t"]
		// The queue counters from each gateway's last stats line: totals
		// over the whole phase, warm-up included.
		get := func(m map[string]float64, who, k string) float64 {
			v, ok := m[k]
			if !ok {
				t.Fatalf("%s: %s has no counter %s", phase, who, k)
			}
			return v
		}
		sum := func(k string) float64 { return get(of(procs["a"]), "a", k) + get(of(procs["b"]), "b", k) }
		r.queues = fmt.Sprintf("a+b out_queue_full %.0f, in_queue_full %.0f, stamp_waits %.0f, check_waits %.0f",
			sum("out_queue_full"), sum("in_queue_full"), sum("stamp_waits"), sum("check_waits"))
		if phase == "transit" {
			st := station()
			r.queues += fmt.Sprintf("; t transit_queue_full %.0f, transit_send_errors %.0f, hop_send_errs %.0f",
				get(st, "t", "transit_queue_full"), get(st, "t", "transit_send_errors"), get(st, "t", "hop_send_errs"))
		}
		results = append(results, r)
		fmt.Fprintf(&report, "%s: %.1f s of load; %s", phase, r.during.secs, lastLines(out, 2))
		if phase == "transit" {
			fmt.Fprintf(&report, "  t: %v\n", station())
		}
		fmt.Fprintf(&report, "  a: %v\n  b: %v\n", of(procs["a"]), of(procs["b"]))
		for name, p := range procs {
			if p.cmd.ProcessState != nil || r.during.rss[name] == 0 {
				t.Fatalf("%s: bgw-site %s stopped during the run:\n%s", phase, name, p.err.String())
			}
			_ = p.cmd.Process.Kill()
			_ = p.wait(10 * time.Second)
		}
	}

	// The tables.
	us := func(ticks, batches float64) string {
		if batches == 0 {
			return "-"
		}
		return fmt.Sprintf("%.1f", ticks*10000/batches) // a tick is 10 ms
	}
	fmt.Fprintf(&report, "\nLoad: %d pings of %d bytes asked at %d a second; ping sent them at %.0f and %.0f a second (direct, transit). A batch holds up to 8 packets. CPU a batch is the process's CPU over the batches carried both ways.\n\n",
		rate*secs, size, rate, float64(rate*secs)/results[0].during.secs, float64(rate*secs)/results[1].during.secs)
	report.WriteString("| Phase | Batches (both ways) | CPU a, us a batch | CPU b, us a batch | CPU t, us a batch | a+b(+t), us a batch |\n|---|---|---|---|---|---|\n")
	for _, r := range results {
		fmt.Fprintf(&report, "| %s | %.0f | %s | %s | %s | %s |\n", r.phase, r.batches, us(r.aTicks, r.batches), us(r.bTicks, r.batches),
			us(r.tTicks, r.batches), us(r.aTicks+r.bTicks+r.tTicks, r.batches))
	}
	report.WriteString("\n| Phase | Resource | Before | During | After |\n|---|---|---|---|---|\n")
	for _, r := range results {
		row := func(name string, f func(w window) string) {
			fmt.Fprintf(&report, "| %s | %s | %s | %s | %s |\n", r.phase, name, f(r.before), f(r.during), f(r.after))
		}
		for _, p := range []string{"a", "b", "t"} {
			if r.phase == "direct" && p == "t" {
				continue
			}
			row("CPU, bgw-site "+p+" (% of one core)", func(w window) string { return fmt.Sprintf("%.1f", w.cpuPct[p]) })
			row("Saturation, bgw-site "+p+" (involuntary switches)", func(w window) string { return fmt.Sprintf("%.0f", w.invol[p]) })
			row("Memory, bgw-site "+p+" (MB resident)", func(w window) string { return fmt.Sprintf("%.1f", w.rss[p]/1024) })
		}
		row("CPU, host (all cores; busiest core)", func(w window) string { return fmt.Sprintf("%.1f%%; %.1f%%", w.hostPct, w.maxPc) })
		row("CPU saturation (load average)", func(w window) string { return w.load })
		row("NIC up0, every namespace (errors; drops)", func(w window) string { return fmt.Sprintf("%.0f; %.0f", w.nicErr, w.nicDrp) })
		row("TCP (retransmitted segments; listen drops)", func(w window) string { return fmt.Sprintf("%.0f; %.0f", w.retrans, w.drops) })
		fmt.Fprintf(&report, "| %s | Queues, whole phase (last stats line) | %s | | |\n", r.phase, r.queues)
	}
	t.Log("\n" + report.String())
	if p := os.Getenv("BGW_MEASURE_OUT"); p != "" {
		if err := os.WriteFile(p, []byte(report.String()), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, r := range results {
		if r.batches == 0 {
			t.Fatalf("%s: no batch counted", r.phase)
		}
	}
}

func lastLines(s string, n int) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	return strings.Join(lines[max(len(lines)-n, 0):], "; ") + "\n"
}
