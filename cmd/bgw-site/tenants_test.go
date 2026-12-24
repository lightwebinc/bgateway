package main

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/records/rectest"
	"github.com/lightwebinc/bgateway/internal/site"
)

// metricOf reads one network's value of a gateway's metrics, or -1.
func metricOf(port, name, network string) float64 {
	resp, err := http.Get("http://127.0.0.1:" + port + "/metrics")
	if err != nil {
		return -1
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	for _, line := range strings.Split(string(b), "\n") {
		if rest, ok := strings.CutPrefix(line, name+`{network="`+network+`"} `); ok {
			v, _ := strconv.ParseFloat(rest, 64)
			return v
		}
	}
	return -1
}

// TestTenantsFailAlone runs four networks as the command does, in one
// process, all on the same inner prefix and the same address, each with its
// own home, and lets three of them fail, each in its own way:
//
//   - red is read from records and reads its group. No one answers for the
//     group, so red is no member and sends nothing to its topic; then its
//     grant and its route expire, and it carries nothing at all.
//   - green's home runs out of stamps: green stops.
//   - amber's home can no longer be written: amber stops.
//
// Blue, on a static file, sends to its topic before and after each of
// them, and none of its error counters moves.
func TestTenantsFailAlone(t *testing.T) {
	x := newFixture(t)
	homes, ids := map[string]string{}, map[string]string{}
	topics, proofs := map[string]string{}, map[string]string{}
	for name, outputs := range map[string]int{"blue": 128, "red": 64, "green": 4, "amber": 128, "gray": 16} {
		homes[name], ids[name] = x.home(name, outputs, 1)
		topics[name], proofs[name] = x.topic(homes[name], 0)
	}
	pr, doneR := x.signer(homes["red"])
	headers := x.headersFile()
	listen := map[string]string{}
	for name := range homes {
		listen[name] = freePort(t)
	}
	sink, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sink.Close() }()
	go func() {
		for {
			c, err := sink.Accept()
			if err != nil {
				return
			}
			go func() { _, _ = io.Copy(io.Discard, c); _ = c.Close() }()
		}
	}()
	const prefix, route, address = "2001:db8:a::/48", "2001:db8:a::/64", "2001:db8:a::2"
	static := func(name string) string {
		return x.sign(homes[name], topics[name], name+".grants", table(1, member{ids[name], "a", prefix, route, listen[name]}))
	}
	network := func(name string, table int, more m) m {
		n := m{"name": name, "topic": topics[name], "topic_proof": proofs[name], "home": homes[name], "state": filepath.Join(x.dir, name+"-state"),
			"vrf": name, "table": table, "device": "bgw" + name, "address": address,
			"attachments": []m{{"kind": "tun"}}, "link": m{"listen": listen[name], "retry": "1s"},
			"allow_clear_topic": true, "batch_packets": 1, "plane": m{"topic": "lane_" + name, "submit": sink.Addr().String()}}
		for k, v := range more {
			n[k] = v
		}
		return n
	}
	// Red's records: a network record that lasts, and a grant and a route
	// that end soon after the start.
	rid := objfmt.TopicID(topics["red"])
	soon := time.Now().Add(12 * time.Second)
	base := [][]byte{pr.Carry(t, rectest.Network(rid, 1280, 3600, true, 1, time.Now().Add(time.Hour))),
		pr.Carry(t, rectest.Grant(rid, pr.ID, prefix, 64, 1, soon)),
		pr.Carry(t, rectest.Route(rid, pr.ID, "a", route, listen["red"], 1, soon))}
	doneR()
	hs := x.hosts(2, topics["red"], proofs["red"], headers)
	hs[0].Must(base...)
	hs[1].Must(base...)
	const nobody = "http://127.0.0.1:1"
	shared := freePort(t)
	config := func(blueBounds m) string {
		return x.write("tenants.json", m{"headers": headers, "max_age": 0, "plane": m{"deliver": shared}, "networks": []m{
			network("blue", 1001, m{"grants": static("blue"), "bounds": blueBounds}),
			network("red", 1002, m{"records": m{"hosts": []string{hs[0].URL, hs[1].URL}, "every": "1s"},
				"members": m{"hosts": []string{nobody}, "allow_one_host": true, "chain": []string{"asset:" + nobody}, "allow_one_chain": true, "every": "1s"}}),
			network("green", 1003, m{"grants": static("green"), "bounds": m{"standby_bytes": 0}}),
			network("amber", 1004, m{"grants": static("amber")}),
			network("gray", 1005, m{"grants": static("gray")}),
		}})
	}
	// Bounds that cannot be run by are refused before anything is opened.
	for _, bad := range []m{{"queue": -1}, {"checks": site.MaxBatchChecks + 1}, {"deliver_queue": site.MaxInbox + 1}, {"stamps_per_second": -0.5}, {"standby_bytes": -1}, {"standby_bytes": site.MaxStandby + 1}} {
		var so, se bytes.Buffer
		if code := run(context.Background(), []string{"-config", config(bad), "-check"}, &so, &se, env{}); code != 1 || !strings.Contains(se.String(), `"bounds"`) {
			t.Fatalf("bounds %v: exit %d: %s", bad, code, se.String())
		}
	}
	cfg := config(m{"queue": 64, "stamps_per_second": 500, "standby_bytes": 65536})

	devs := map[string]*fakeDevice{}
	for name := range homes {
		devs["bgw"+name] = newFakeDevice()
	}
	g := &gateway{kernel: &fakeKernel{}, done: make(chan int, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	g.cancel = cancel
	_, port, _ := strings.Cut(freePort(t), ":")
	e := env{kernel: g.kernel, device: func(name string) (site.Device, error) { return devs[name], nil }}
	// Gray's state directory cannot be made: a file is in its place. A
	// gateway with no other network does not start.
	if err := os.WriteFile(filepath.Join(x.dir, "gray-state"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	var so, se bytes.Buffer
	alone := x.write("gray.json", m{"headers": headers, "max_age": 0, "networks": []m{network("gray", 1005, m{"grants": static("gray")})}})
	if code := run(context.Background(), []string{"-config", alone}, &so, &se, e); code != 1 ||
		!strings.Contains(se.String(), "NETWORK gray IS SKIPPED AND DOES NOT START") || !strings.Contains(se.String(), "no network can start: gray") {
		t.Fatalf("a gateway whose one network cannot be opened: exit %d: %s", code, se.String())
	}
	go func() { g.done <- run(ctx, []string{"-config", cfg, "-metrics", port}, &g.out, &g.errs, e) }()
	t.Cleanup(func() { g.stop() })
	of := func(name, network string) float64 { return metricOf(port, "bgw_site_"+name, network) }
	send := func(network string) { devs["bgw"+network].in <- udp("2001:db8:a::10", "ff15::97", 100) }
	// blueRuns sends k packets into blue and waits for them on its topic,
	// with nothing refused, delayed or lost.
	blueRuns := func(when string) {
		t.Helper()
		was := of("out_topic_total", "blue")
		for range 5 {
			send("blue")
		}
		until(t, "blue's packets on its topic "+when, 20*time.Second, func() bool { return of("out_topic_total", "blue") == was+5 })
		for _, c := range []string{"out_queue_full_total", "out_send_errors_total", "out_not_member_total", "out_source_total", "stamp_refused_total", "in_queue_full_total"} {
			if v := of(c, "blue"); v != 0 {
				t.Fatalf("blue %s: %s is %v\n%s", when, c, v, g.errs.String())
			}
		}
		if of("network_up", "blue") != 1 {
			t.Fatalf("blue is not up %s\n%s", when, g.errs.String())
		}
	}
	said := func(what string) {
		t.Helper()
		until(t, "the gateway to say "+what, 30*time.Second, func() bool { return strings.Contains(g.errs.String(), what) })
	}
	until(t, "the four networks", 30*time.Second, func() bool {
		return of("network_up", "blue") == 1 && of("network_up", "red") == 1 && of("network_up", "green") == 1 && of("network_up", "amber") == 1
	})
	// Gray could not be opened and was left out; the others started.
	if !strings.Contains(g.errs.String(), "NETWORK gray IS SKIPPED AND DOES NOT START") || of("network_up", "gray") != 0 || g.kernel.has("link add gray type vrf table 1005") {
		t.Fatalf("gray, whose state directory cannot be made:\n%s", g.errs.String())
	}
	// Each network's bounds are its own.
	if of("bound_standby_bytes", "blue") != 65536 || of("bound_standby_bytes", "red") != site.DefaultStandby || of("bound_standby_bytes", "green") != 0 || of("bound_queue", "blue") != 64 || of("bound_stamps_per_second", "blue") != 500 || of("bound_queue", "red") != site.DefaultQueue ||
		of("bound_stamps_per_second", "red") != 0 || of("bound_checks", "red") != site.MaxChecks || of("bound_deliver_queue", "green") != site.MaxChecksWaiting {
		t.Fatalf("the bounds in the metrics:\n%s", g.errs.String())
	}
	blueRuns("at the start")

	// Red's group cannot be read: red is no member, and only red.
	send("red")
	until(t, "red's packet not to be sent", 20*time.Second, func() bool { return of("out_not_member_total", "red") == 1 })
	if of("out_topic_total", "red") != 0 || !strings.Contains(g.errs.String(), "THE GROUP COULD NOT BE READ") {
		t.Fatalf("red sent to its topic with no group proven:\n%s", g.errs.String())
	}
	blueRuns("while red's group cannot be read")

	// Green's home has four stamps.
	for i := 0; i < 40 && !strings.Contains(g.errs.String(), "NETWORK green HAS STOPPED"); i++ {
		send("green")
		time.Sleep(20 * time.Millisecond)
	}
	said("NETWORK green HAS STOPPED")
	said("3 of 4 networks run on")
	if of("network_up", "green") != 0 || !g.kernel.has("link del dev green") || g.kernel.has("link del dev blue") {
		t.Fatalf("green stopped, and what was taken away:\n%s", strings.Join(g.kernel.calls, "\n"))
	}
	blueRuns("after green ran out of stamps")

	// Amber's home can no longer be written: its next reservation of
	// stamps fails.
	if os.Getuid() != 0 {
		send("amber")
		until(t, "amber's first packet", 20*time.Second, func() bool { return of("out_topic_total", "amber") == 1 })
		if err := os.Chmod(homes["amber"], 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(homes["amber"], 0o700) })
		for i := 0; i < 200 && !strings.Contains(g.errs.String(), "NETWORK amber HAS STOPPED"); i++ {
			send("amber")
			time.Sleep(10 * time.Millisecond)
		}
		said("NETWORK amber HAS STOPPED")
		said("2 of 4 networks run on")
		if of("network_up", "amber") != 0 || g.kernel.has("link del dev blue") {
			t.Fatal("amber did not stop alone")
		}
		blueRuns("after amber's home failed")
	}

	// Red's grant and route expire: red runs on with a table that names no
	// one, and takes nothing from its site.
	until(t, "red's records to expire", 40*time.Second, func() bool {
		return of("records_expired_total", "red") >= 2 && of("records_grants", "red") == 0
	})
	was := of("out_source_total", "red")
	send("red")
	until(t, "red to refuse its site's packet", 20*time.Second, func() bool { return of("out_source_total", "red") == was+1 })
	if of("network_up", "red") != 1 || of("out_topic_total", "red") != 0 {
		t.Fatalf("red after its records expired:\n%s", g.errs.String())
	}
	blueRuns("after red's records expired")

	if c, err := net.Dial("tcp", listen["blue"]); err != nil {
		t.Fatalf("blue does not listen: %v", err)
	} else {
		_ = c.Close()
	}
	select {
	case code := <-g.done:
		t.Fatalf("the gateway ended (%d) with networks left:\n%s", code, g.errs.String())
	default:
	}
	if code := g.stop(); code != 0 {
		t.Fatalf("exit %d with networks that ran to the end:\n%s", code, g.errs.String())
	}
}
