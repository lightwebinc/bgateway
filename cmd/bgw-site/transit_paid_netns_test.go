//go:build linux

package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/flowtap"
)

// envBflow names a directory holding bflow's bflow-sim, bflow-station and
// bflow-payer, built at the commit the run names.
const envBflow = "BGW_BFLOW_BIN"

// envEvidence, when set, is a directory the run writes its evidence to:
// the station's stats lines, the bflow logs, the feed at each phase and a
// USE sample at each phase.
const envEvidence = "BGW_EVIDENCE"

// TestNetnsTransitPaid is the namespace run of transit paid: gateways a, b and c reach each other only through the
// transit station t, and each pays t on a prepay channel of its own,
// settled on bflow's lab chain. t's bflow station meters every channel from
// t's link meter and serves the funded-state feed t's door reads. a's
// payer stops: a is slowed, then stopped, while b and c go on. The leaves
// of t's meter equal its counters throughout.
//
//	gateway a ---\                            /--- gateway c
//	              underlay 2001:db8:ffff::/64
//	gateway b ---/                            \--- station t, bflow-sim chain,
//	                                               bflow-station, the three payers
//
// The payers run in t's namespace: bflow's lanes and lab chain are
// loopback only. Each pays under its gateway's own identity key.
func TestNetnsTransitPaid(t *testing.T) {
	if os.Getenv(envInner) == "1" {
		transitPaidInner(t)
		return
	}
	if os.Getenv(envBflow) == "" {
		t.Skip("set " + envBflow + " to a directory with bflow-sim, bflow-station and bflow-payer (and BGW_NETNS=1)")
	}
	netnsOuter(t, "^TestNetnsTransitPaid$", "static")
}

// keyHexOf is a home's identity private key as hex, for a bflow key file.
// It is written to a file of mode 0600 and never printed.
func keyHexOf(t *testing.T, home string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(home, "identity.json"))
	if err != nil {
		t.Fatal(err)
	}
	var id struct {
		WIF string `json:"wif"`
	}
	if err := json.Unmarshal(b, &id); err != nil {
		t.Fatal(err)
	}
	k, err := ec.PrivateKeyFromWif(id.WIF)
	if err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(k.Serialize())
}

func transitPaidInner(t *testing.T) {
	l := &nslab{t: t}
	bin, bflow := os.Getenv(envBin), os.Getenv(envBflow)
	ev := os.Getenv(envEvidence)
	if ev != "" {
		if err := os.MkdirAll(ev, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	keep := func(name, text string) {
		if ev != "" {
			_ = os.WriteFile(filepath.Join(ev, name), []byte(text), 0o644)
		}
	}
	l.sh("mount", "-t", "tmpfs", "tmpfs", "/run")
	l.sh("ip", "link", "set", "lo", "up")
	// Before the cleanup that stops the processes: cleanups run last
	// first, so the processes are gone before the fixture's directory is
	// removed.
	x := newFixture(t)
	const ga, gb, gc, gt = "bgwpa", "bgwpb", "bgwpc", "bgwpt"
	all := []string{ga, gb, gc, gt}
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
		_, _ = l.try("ip", "link", "del", "bgwpu")
	})
	l.sh("ip", "link", "add", "bgwpu", "type", "bridge")
	l.sh("ip", "link", "set", "bgwpu", "up")
	for i, n := range all {
		tag := []string{"a", "b", "d", "c"}[i]
		l.sh("ip", "netns", "add", n)
		l.ns(n, "ip", "link", "set", "lo", "up")
		l.sh("ip", "link", "add", "bgwpu"+tag, "type", "veth", "peer", "name", "up0", "netns", n)
		l.sh("ip", "link", "set", "bgwpu"+tag, "master", "bgwpu", "up")
		l.ns(n, "ip", "link", "set", "up0", "up")
		l.ns(n, "ip", "-6", "addr", "add", "2001:db8:ffff::"+tag+"/64", "dev", "up0", "nodad")
	}
	const tAddr = "[2001:db8:ffff::c]:8770"

	aHome, idA := x.home("a", 1000, 12)
	bHome, idB := x.home("b", 1000, 12)
	cHome, idC := x.home("c", 1000, 12)
	tHome, idT := x.home("t", 1000, 6)
	e2e, e2eProof := x.topic(aHome, 0)
	tTopic, tProof := x.topic(tHome, 0)
	headers := x.headersFile()

	exp := time.Now().Add(24 * time.Hour).UTC().Format(time.RFC3339)
	via := func(id, site, grant, route string) (m, m) {
		return m{"member": id, "site": site, "prefixes": []m{{"prefix": grant, "max_length": 64}}, "role": 1, "evidence": 1, "expiry": exp, "sequence": 1},
			m{"gateway": id, "site": site, "prefixes": []string{route}, "expiry": exp, "sequence": 1, "locators": []m{
				{"address": tAddr, "priority": 1, "weight": 1, "transport": 1, "via": idT}}}
	}
	gA, rA := via(idA, "a", "2001:db8:a::/48", "2001:db8:a::/64")
	gB, rB := via(idB, "b", "2001:db8:b::/48", "2001:db8:b::/64")
	gC, rC := via(idC, "c", "2001:db8:d::/48", "2001:db8:d::/64")
	grantsFile := x.sign(aHome, e2e, "e2e.grants", m{"sequence": 1, "issued": time.Now().Add(-time.Minute).UTC().Format(time.RFC3339),
		"expiry": exp, "grants": []m{gA, gB, gC}, "routes": []m{rA, rB, rC}})
	netw := func(tag, home, addr, hostAddr string) m {
		return m{"name": "e2e", "topic": e2e, "topic_proof": e2eProof, "grants": grantsFile, "home": home, "state": filepath.Join(x.dir, tag+"-state"),
			"vrf": "bgwpv", "table": 1202, "device": "bgwpt", "address": addr,
			"attachments": []m{{"kind": "tun", "addresses": []string{hostAddr}}},
			"link":        m{"retry": "1s"}, "transit": []m{{"station": idT, "topic": tTopic}}}
	}

	// The channels: one prepay flow5-v1 channel from each gateway to t,
	// naming the gateway's two links with t on the network, at ids chosen
	// here so that t's configuration can name them.
	key := func(s string) (k [33]byte) { k, _ = parseKey(s); return k }
	tk := key(idT)
	netID := objfmt.TopicID(e2e)
	stationKey, err := ec.NewPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	stationPub := hex.EncodeToString(stationKey.PubKey().Compressed())
	writeKey := func(name, hexKey string) string {
		p := filepath.Join(x.dir, name)
		if err := os.WriteFile(p, []byte(hexKey), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	stationKeyFile := writeKey("station.key", hex.EncodeToString(stationKey.Serialize()))
	from := time.Now().UTC().Truncate(time.Minute)
	type payer struct {
		name, id, home, channel, contract string
		links                             []string
	}
	payers := []*payer{{name: "a", id: idA, home: aHome}, {name: "b", id: idB, home: bHome}, {name: "c", id: idC, home: cHome}}
	var neighbors, tNeighbors []m
	for _, p := range payers {
		var ch [32]byte
		_, _ = rand.Read(ch[:])
		p.channel = hex.EncodeToString(ch[:])
		in, out := flowtap.LinkID(netID, key(p.id), tk), flowtap.LinkID(netID, tk, key(p.id))
		p.links = []string{in, out}
		if out < in {
			p.links = []string{out, in}
		}
		p.contract = canonFile(t, filepath.Join(x.dir, "contract-"+p.name+".json"), m{
			"version": 4, "channel_id": p.channel, "effective_from": from.Format(time.RFC3339), "expires_at": from.Add(24 * time.Hour).Format(time.RFC3339),
			"arrangement": m{"billed_directions": []string{"egress"}, "discipline": "prepay", "leaf_schema": "flow5-v1",
				"metered_directions": []string{"egress"}, "mode": "sovereign", "subjects": p.links},
			"enforcement": m{"delinquency_action": "suspend", "dispute_window_sec": 3600, "lapse_action": "throttle", "stale_windows": 1},
			"parties":     m{"payee": m{"identity_key": stationPub, "role": "operator"}, "payer": m{"identity_key": p.id, "role": "consumer"}},
			"pricing":     m{"minimum_settlement_sat": 546, "rate_schedule_ref": "3887a916450773bc36de4460ae822a69bc5076b0bd9d15d875df7da5c7e77b6b", "rounding": "ceil"},
			"segments":    []m{},
			"settlement": m{"amount_threshold_sat": 0, "confirmation_depth": 1, "interval_jitter_pct": 0, "interval_sec": 5, "lookahead_periods": 1,
				"max_unsettled_periods": 2, "prepay_cap_sat": 5000, "reconciliation_tolerance_bp": 100, "units_threshold": 0}})
		neighbors = append(neighbors, m{"name": p.name, "key": p.id, "relation": "customer", "meter": "flow5-tap:http://127.0.0.1:18790"})
		tNeighbors = append(tNeighbors, m{"key": p.id, "channel": p.channel, "networks": []string{e2e}, "send_cap": 50 << 20})
	}
	host := x.write("station.json", m{"key_file": stationKeyFile, "chain": "127.0.0.1:18332", "listen": "127.0.0.1:9700",
		"state_dir": filepath.Join(x.dir, "bflow-state"), "step": "500ms", "lab_mine": true, "http": "127.0.0.1:9601",
		"throttle": m{"bytes_per_second": 4000, "packets_per_second": 4}, "escalations": filepath.Join(x.dir, "escalations.jsonl"),
		"neighbors": neighbors})

	cfgs := map[string]string{
		ga: x.write("pa.json", m{"headers": headers, "max_age": 0, "networks": []m{netw("a", aHome, "2001:db8:a::2", "2001:db8:a::10/128")}}),
		gb: x.write("pb.json", m{"headers": headers, "max_age": 0, "networks": []m{netw("b", bHome, "2001:db8:b::2", "2001:db8:b::10/128")}}),
		gc: x.write("pc.json", m{"headers": headers, "max_age": 0, "networks": []m{netw("c", cHome, "2001:db8:d::2", "2001:db8:d::10/128")}}),
		gt: x.write("pt.json", m{"headers": headers, "max_age": 0, "transit": m{"topic": tTopic, "topic_proof": tProof, "home": tHome,
			"state": filepath.Join(x.dir, "t-state"), "listen": tAddr, "retry": "1s", "neighbors": tNeighbors,
			"meter":  m{"listen": "127.0.0.1:18790", "period": "1s"},
			"funded": m{"feed": "http://127.0.0.1:9601/v1/funded", "poll": "500ms", "credit_window_ms": 15000}}}),
	}

	// bflow in t's namespace: the lab chain, the station, the payers.
	chain := l.spawn(gt, nil, filepath.Join(bflow, "bflow-sim"), "chain", "-listen", "127.0.0.1:18332")
	l.until("the lab chain", 20*time.Second, func() bool { return strings.Contains(chain.err.String()+chain.out.String(), "18332") })
	station := l.spawn(gt, nil, filepath.Join(bflow, "bflow-station"), "-config", host)
	l.until("the bflow station", 20*time.Second, func() bool { return strings.Contains(station.err.String(), "listening on") })
	pays := map[string]*proc{}
	for _, p := range payers {
		kf := writeKey(p.name+".key", keyHexOf(t, p.home))
		pays[p.name] = l.spawn(gt, nil, filepath.Join(bflow, "bflow-payer"), "-key-file", kf, "-contract", p.contract, "-payee", "127.0.0.1:9700",
			"-chain", "127.0.0.1:18332", "-state", filepath.Join(x.dir, "payer-"+p.name+".json"), "-tick", "500ms", "-lab-mine",
			// The station here settles with no delay; the payer's default
			// (30 s) is refused under a 5 s period since bflow v0.8.0.
			"-payee-settle-delay", "0s",
			// Each payer reads t's tap, keeping only its contract's two
			// links: it runs in t's namespace, and a gateway serves its
			// own meter of the same links on its own loopback only.
			"-meter", "flow5-tap:http://127.0.0.1:18790")
	}
	feed := func() map[string]string {
		out, _ := l.try("ip", "netns", "exec", gt, "curl", "-s", "-m", "2", "http://127.0.0.1:9601/v1/funded")
		var doc struct {
			Channels map[string]struct {
				State string `json:"state"`
			} `json:"channels"`
		}
		_ = json.Unmarshal([]byte(out), &doc)
		st := map[string]string{}
		for _, p := range payers {
			st[p.name] = doc.Channels[p.channel].State
		}
		return st
	}
	l.until("three funded channels", 120*time.Second, func() bool {
		f := feed()
		return f["a"] == "funded" && f["b"] == "funded" && f["c"] == "funded"
	})

	gate := func(ns string) *proc { return l.spawn(ns, nil, bin, "-config", cfgs[ns], "-stats", "500ms") }
	pT := gate(gt)
	pA, pB, pC := gate(ga), gate(gb), gate(gc)
	t.Cleanup(func() {
		for n, p := range map[string]*proc{"a": pA, "b": pB, "c": pC, "t": pT} {
			keep("bgw-site-"+n+".full.log", p.err.String()+p.out.String())
		}
		keep("bflow-station.full.log", station.err.String())
	})
	st := func() map[string]float64 { return lastOf(pT.err.String(), "transit", tTopic) }
	// ping sends n echo requests 50 ms apart and counts the requests among
	// them that were answered. With -c alone, once a reply has come
	// ping exits twice the largest round trip so far after its last request,
	// whatever -W says: on a loaded host the last replies through three
	// gateways come later than that, and ping counts them lost though
	// nothing was. With -w it waits for them until the deadline. It also
	// goes on sending past n while replies are missing; replies to those
	// extra requests are not counted.
	var late int // replies ping -c n alone would have missed (estimated)
	var lateLog strings.Builder
	t.Cleanup(func() { keep("late-replies.txt", lateLog.String()) })
	ping := func(from, to string, n int, size int) (int, error) {
		deadline := 5 + n/20
		out, _ := l.try("ip", "netns", "exec", from, "ping", "-6", "-c", strconv.Itoa(n), "-i", "0.05", "-w", strconv.Itoa(deadline), "-s", strconv.Itoa(size), "-I", "bgwpv", to)
		if !strings.Contains(out, " packets transmitted, ") {
			return 0, fmt.Errorf("ping %s: %s", to, out)
		}
		answered := map[int]bool{}
		var tmax float64
		for _, line := range strings.Split(out, "\n") {
			k, r := strings.Index(line, "icmp_seq="), strings.Index(line, " time=")
			if k < 0 || r < 0 {
				continue
			}
			var seq int
			var rtt float64
			if _, err := fmt.Sscanf(line[k:], "icmp_seq=%d", &seq); err != nil || seq < 1 || seq > n || answered[seq] {
				continue
			}
			if _, err := fmt.Sscanf(line[r+1:], "time=%f", &rtt); err != nil {
				continue
			}
			answered[seq] = true
			wait := 1.0 // -W 1 before any reply, twice the largest round trip after
			if tmax > 0 {
				wait = 2 * tmax / 1000
			}
			if float64(seq-1)*0.05+rtt/1000 > float64(n-1)*0.05+wait {
				late++
				fmt.Fprintf(&lateLog, "%s to %s: request %d of %d answered after %.0f ms (largest before %.0f ms)\n", from, to, seq, n, rtt, tmax)
			}
			tmax = max(tmax, rtt)
		}
		return len(answered), nil
	}
	// send is traffic only: nothing is counted, so it does not wait.
	send := func(from, to string, n int) {
		_, _ = l.try("ip", "netns", "exec", from, "ping", "-6", "-q", "-c", strconv.Itoa(n), "-i", "0.05", "-W", "1", "-s", "1000", "-I", "bgwpv", to)
	}
	const toB, toC, toA = "2001:db8:b::10", "2001:db8:d::10", "2001:db8:a::10"
	l.until("a reaches b, b reaches c", 90*time.Second, func() bool {
		n1, _ := ping(ga, toB, 1, 100)
		n2, _ := ping(gb, toC, 1, 100)
		return n1 == 1 && n2 == 1
	})
	use := func(phase string) {
		var b strings.Builder
		fmt.Fprintf(&b, "== %s %s\n", phase, time.Now().UTC().Format(time.RFC3339))
		fmt.Fprintf(&b, "loadavg %s", readFile("/proc/loadavg"))
		for name, p := range map[string]*proc{"bgw-site-t": pT, "bflow-station": station, "bgw-site-a": pA, "bgw-site-b": pB, "bgw-site-c": pC} {
			fmt.Fprintf(&b, "proc %s %s\n", name, procUse(p.cmd.Process.Pid))
		}
		for _, ns := range []string{gt, ga} {
			out, _ := l.try("ip", "netns", "exec", ns, "ip", "-s", "-s", "link", "show", "up0")
			fmt.Fprintf(&b, "link %s\n%s", ns, out)
			out, _ = l.try("ip", "netns", "exec", ns, "ss", "-tniH", "state", "established")
			fmt.Fprintf(&b, "tcp %s\n%s\n", ns, out)
		}
		out, _ := l.try("ip", "netns", "exec", gt, "nstat", "-az", "TcpRetransSegs", "TcpExtListenDrops", "TcpExtTCPBacklogDrop", "UdpRcvbufErrors")
		fmt.Fprintf(&b, "nstat t\n%s\n", out)
		js, _ := json.Marshal(st())
		fmt.Fprintf(&b, "station %s\nfeed %v\n", js, feed())
		keep("use-"+phase+".txt", b.String())
	}

	// Before: everyone funded, the same traffic as below for four periods,
	// so that each payer's spend estimate (its headroom) has seen it.
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); {
		send(ga, toB, 40)
		send(gb, toC, 5)
	}
	if f := feed(); f["a"] != "funded" || f["b"] != "funded" || f["c"] != "funded" {
		t.Fatalf("not funded under steady traffic: %v\n%v\n%s", f, st(), station.err.String())
	}
	if got, err := ping(ga, toB, 40, 1000); err != nil || got < 38 {
		t.Fatalf("a to b funded: %d of 40: %v\nt %v\nfeed %v\n%s", got, err, st(), feed(), station.err.String())
	}
	if got, err := ping(gb, toC, 40, 1000); err != nil || got < 38 {
		t.Fatalf("b to c funded: %d of 40: %v", got, err)
	}
	use("before")
	s0 := st()
	if s0["transit_refused_unfunded"] != 0 || s0["transit_refused_slow"] != 0 || s0["transit_metered_in"] == 0 {
		t.Fatalf("t before a stopped paying: %v", s0)
	}

	// a stops paying: its payer is gone while a keeps sending. Its channel
	// lapses (slow), then is escalated (stopped); b and c go on.
	_ = pays["a"].cmd.Process.Signal(syscall.SIGTERM)
	_ = pays["a"].wait(20 * time.Second)
	stopAt := time.Now()
	var slowAt, stoppedAt time.Time
	var during bool
	for time.Since(stopAt) < 4*time.Minute && stoppedAt.IsZero() {
		send(ga, toB, 40)
		if got, err := ping(gb, toC, 5, 1000); err != nil || got < 4 {
			t.Fatalf("b to c while a lapses: %d of 5: %v\n%v\nfeed %v\n%s", got, err, st(), feed(), station.err.String())
		}
		s := st()
		if slowAt.IsZero() && s["transit_refused_slow"] > 0 {
			slowAt = time.Now()
		}
		if !slowAt.IsZero() && !during {
			use("during-slow")
			during = true
		}
		if s["transit_refused_unfunded"] > 0 && feed()["a"] == "dropped" {
			stoppedAt = time.Now()
		}
	}
	if slowAt.IsZero() || stoppedAt.IsZero() || stoppedAt.Before(slowAt) {
		t.Fatalf("a was not slowed then stopped: slow %v stopped %v\n%v\nfeed %v\n%s", slowAt, stoppedAt, st(), feed(), station.err.String())
	}
	use("during-stopped")
	if got, _ := ping(ga, toB, 10, 1000); got != 0 {
		t.Fatalf("a reached b while stopped: %d", got)
	}
	if got, _ := ping(gc, toA, 10, 1000); got != 0 {
		t.Fatalf("c reached a while stopped: %d", got)
	}
	for _, pr := range [][2]string{{gb, toC}, {gc, toB}} {
		if got, err := ping(pr[0], pr[1], 40, 1000); err != nil || got < 38 {
			t.Fatalf("%s to %s with a stopped: %d of 40: %v", pr[0], pr[1], got, err)
		}
	}
	if f := feed(); f["b"] != "funded" || f["c"] != "funded" {
		t.Fatalf("b and c not funded: %v", f)
	}

	// a stays stopped while quiet: its spend estimate decays, but only a
	// new commitment lifts a stop.
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(time.Second) {
		if f := feed(); f["a"] != "dropped" {
			t.Fatalf("a's stop lifted while quiet: %v\n%s", f, station.err.String())
		}
	}
	use("during-quiet")
	stillAt := time.Now()
	// a pays again: its payer resumes from its state file, commits above
	// the best held at the stop, and a crosses again.
	pa := payers[0]
	pays["a"] = l.spawn(gt, nil, filepath.Join(bflow, "bflow-payer"), "-key-file", filepath.Join(x.dir, "a.key"), "-contract", pa.contract,
		"-payee", "127.0.0.1:9700", "-chain", "127.0.0.1:18332", "-state", filepath.Join(x.dir, "payer-a.json"), "-tick", "500ms", "-lab-mine",
		"-payee-settle-delay", "0s", "-meter", "flow5-tap:http://127.0.0.1:18790")
	l.until("a lifted by a new commitment", 90*time.Second, func() bool { return feed()["a"] == "funded" })
	liftedAt := time.Now()
	l.until("a reaches b again", 60*time.Second, func() bool { got, _ := ping(ga, toB, 5, 1000); return got >= 4 })
	time.Sleep(2 * time.Second)
	use("after")
	s := st()
	if s["leaves_in_bytes"] != s["transit_metered_in_bytes"] || s["leaves_out_bytes"] != s["transit_metered_out_bytes"] || s["leaves_in"] != s["transit_metered_in"] {
		t.Fatalf("the leaves do not sum to t's counters: %v", s)
	}
	t.Logf("t: %v", s)
	t.Logf("replies ping -c alone would have missed: %d", late)
	t.Logf("a slowed %.1fs and stopped %.1fs after its payer stopped", slowAt.Sub(stopAt).Seconds(), stoppedAt.Sub(stopAt).Seconds())
	t.Logf("a stayed stopped 20 s quiet; lifted %.1fs after its payer restarted", liftedAt.Sub(stillAt).Seconds())
	keep("summary.txt", fmt.Sprintf("slowed_after_s %.1f\nstopped_after_s %.1f\nstopped_quiet_s 20\nlifted_after_restart_s %.1f\nstation %v\n",
		slowAt.Sub(stopAt).Seconds(), stoppedAt.Sub(stopAt).Seconds(), liftedAt.Sub(stillAt).Seconds(), s))
	keep("bgw-site-t.log", pT.err.String())
	keep("bflow-station.log", station.err.String())
	for n, p := range pays {
		keep("bflow-payer-"+n+".log", p.err.String()+p.out.String())
	}
	if out, _ := l.try("ip", "netns", "exec", gt, "curl", "-s", "-m", "2", "http://127.0.0.1:18790/v1/bflow/usage?since=0&limit=256"); out != "" {
		keep("tap.json", out)
	}
	if b, err := os.ReadFile(filepath.Join(x.dir, "escalations.jsonl")); err == nil {
		keep("escalations.jsonl", string(b))
	}
	_ = exec.Command("true").Run()
}

// canonFile writes v as bflow's canonical JSON (members in key order, no
// spaces, integers only) and returns the path.
func canonFile(t *testing.T, path string, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func readFile(p string) string {
	b, _ := os.ReadFile(p)
	return string(b)
}

// procUse is a process's CPU (user and system clock ticks), threads,
// resident set and voluntary and involuntary context switches.
func procUse(pid int) string {
	stat := strings.Fields(readFile(fmt.Sprintf("/proc/%d/stat", pid)))
	var ut, stt, thr string
	if len(stat) > 19 {
		ut, stt, thr = stat[13], stat[14], stat[19]
	}
	var rss, vcs, ics string
	for _, line := range strings.Split(readFile(fmt.Sprintf("/proc/%d/status", pid)), "\n") {
		f := strings.Fields(line)
		if len(f) < 2 {
			continue
		}
		switch f[0] {
		case "VmRSS:":
			rss = f[1] + "kB"
		case "voluntary_ctxt_switches:":
			vcs = f[1]
		case "nonvoluntary_ctxt_switches:":
			ics = f[1]
		}
	}
	return fmt.Sprintf("utime %s stime %s threads %s rss %s vcsw %s ivcsw %s", ut, stt, thr, rss, vcs, ics)
}
