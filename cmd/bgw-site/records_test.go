package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/realtree"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/records/rectest"
	"github.com/lightwebinc/bgateway/internal/stamp"
)

// signer opens a home as a signer of records, with a sheet of record
// stamps in a block of its own that the fixture's headers file will hold.
// A home is used by one program at a time, so a test makes every carrier a
// home signs before the gateway on that home starts, and then calls done.
func (x *fixture) signer(home string) (p *rectest.Party, done func()) {
	x.t.Helper()
	h, err := realtree.Open(home)
	if err != nil {
		x.t.Fatal(err)
	}
	var id [33]byte
	copy(id[:], h.Signer().Identity.Compressed())
	x.recHeight++
	p = rectest.PartyOf(x.t, h.Wallet(), realtree.Originator, id, x.recHeight)
	x.headers = append(x.headers, fmt.Sprintf("%d %s", p.Height, p.Sheet.TxID()))
	return p, h.Close
}

// hosts are n overlay hosts that carry the network's control topic, on the
// fixture's headers. Each listens on a listener of lns, when given.
func (x *fixture) hosts(n int, topic, proofFile, headers string, lns ...net.Listener) []*rectest.Host {
	x.t.Helper()
	proof, err := readBounded(proofFile, 1<<20)
	if err != nil {
		x.t.Fatal(err)
	}
	tracker, err := lab.LoadHeaders(headers)
	if err != nil {
		x.t.Fatal(err)
	}
	var out []*rectest.Host
	for i := range n {
		var ln net.Listener
		if i < len(lns) {
			ln = lns[i]
		}
		out = append(out, rectest.NewHost(x.t, topic, proof, tracker, ln))
	}
	return out
}

// deliver writes delivery records to a gateway's delivery listener, as the
// consumer of the multicast network does.
func deliver(t *testing.T, addr string, recs ...[]byte) {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	for _, r := range recs {
		if _, err := c.Write(r); err != nil {
			t.Fatal(err)
		}
	}
}

// metric reads one value of a gateway's metrics.
func metric(port, name string) float64 {
	resp, err := http.Get("http://127.0.0.1:" + port + "/metrics")
	if err != nil {
		return -1
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	for _, line := range strings.Split(string(b), "\n") {
		if rest, ok := strings.CutPrefix(line, name+`{network="blue"} `); ok {
			v, _ := strconv.ParseFloat(rest, 64)
			return v
		}
	}
	return -1
}

func until(t *testing.T, what string, d time.Duration, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

// crosses sends a packet into one gateway's device until it comes out of
// another's, and reports whether it did within d.
func crosses(from, to *gateway, src, dst string, d time.Duration) bool {
	pkt := udp(src, dst, 100)
	// A packet of an earlier call that came late is not this call's.
	for drained := false; !drained; {
		select {
		case <-to.dev.out:
		default:
			drained = true
		}
	}
	for end := time.Now().Add(d); time.Now().Before(end); {
		// A gateway that has stopped reads nothing: the call ends at d.
		select {
		case from.dev.in <- pkt:
		default:
		}
		select {
		case got := <-to.dev.out:
			if bytes.Equal(got, pkt) {
				return true
			}
		case <-time.After(100 * time.Millisecond):
		}
	}
	return false
}

// TestRecordsGateways runs gateways as the command does, with the network
// read from records: two overlay hosts hold the owner's grants and each
// gateway's route record, both gateways check them and link, and a packet
// crosses. A third site then joins with no gateway restarted and is
// reached: one gateway learns it from the control topic, the other from
// its hosts. Its route is withdrawn and stops carrying. A gateway starts
// again with no host answering, on the records it kept.
func TestRecordsGateways(t *testing.T) {
	x := newFixture(t)
	homeA, _ := x.home("a", 64, 1)
	homeB, _ := x.home("b", 64, 1)
	homeC, _ := x.home("c", 64, 1)
	topic, proof := x.topic(homeA, 0)
	// The owner is a's home: it signs the grants, and its own route.
	pa, doneA := x.signer(homeA)
	pb, doneB := x.signer(homeB)
	pc, doneC := x.signer(homeC)
	headers := x.headersFile()
	la, lb, lc := freePort(t), freePort(t), freePort(t)
	da := freePort(t)
	later, past := time.Now().Add(time.Hour), time.Now().Add(-time.Minute)
	id := objfmt.TopicID(topic)
	grant := func(p *rectest.Party, site string, seq uint64, exp time.Time) []byte {
		return pa.Carry(t, rectest.Grant(id, p.ID, site, "2001:db8:"+site+"::/48", 64, seq, exp))
	}
	route := func(p *rectest.Party, site, loc string, seq uint64, exp time.Time) []byte {
		return p.Carry(t, rectest.Route(id, p.ID, site, "2001:db8:"+site+"::/64", loc, seq, exp))
	}
	netRec := pa.Carry(t, rectest.Network(id, 1280, 3600, false, 1, later))
	// The owner's next network record: another period, and the topic opened.
	netRec2 := pa.Carry(t, rectest.Network(id, 1280, 7200, true, 2, later))
	base := [][]byte{grant(pa, "a", 1, later), grant(pb, "b", 1, later), route(pa, "a", la, 1, later), route(pb, "b", lb, 1, later)}
	grantC, routeC := grant(pc, "c", 1, later), route(pc, "c", lc, 1, later)
	withdrawC := route(pc, "c", lc, 2, past)
	doneA()
	doneB()
	doneC()

	hs := x.hosts(2, topic, proof, headers)
	hs[0].Must(base...)
	hs[1].Must(base...)
	config := func(name, home, listen, addr, deliverAt string) string {
		n := m{"name": "blue", "topic": topic, "topic_proof": proof, "home": home, "state": filepath.Join(x.dir, name+"-state"),
			"records": m{"hosts": []string{hs[0].URL, hs[1].URL}, "every": "1s"},
			"vrf":     "blue", "table": 1001, "device": "bgwblue", "address": addr,
			"attachments": []m{{"kind": "tun"}}, "link": m{"listen": listen, "retry": "1s"}}
		if name == "b" {
			// What b's configuration says of the size limit and the period
			// is not what the network record says: the record's is used.
			n["mtu"], n["link"] = 1400, m{"listen": listen, "retry": "1s", "period": "10m"}
		}
		if deliverAt != "" {
			n["plane"] = m{"deliver": deliverAt}
		}
		return x.write(name+".json", m{"headers": headers, "max_age": 0, "networks": []m{n}})
	}
	cfgA, cfgB, cfgC := config("a", homeA, la, "2001:db8:a::2", da), config("b", homeB, lb, "2001:db8:b::2", ""), config("c", homeC, lc, "2001:db8:c::2", "")

	var so, se bytes.Buffer
	// With no network record in force a network on records does not start.
	if code := run(context.Background(), []string{"-config", cfgB, "-check"}, &so, &se, env{}); code == 0 || !strings.Contains(se.String(), "no network record is in force") {
		t.Fatalf("a check with no network record: %s %s", so.String(), se.String())
	}
	hs[0].Must(netRec)
	hs[1].Must(netRec)
	so.Reset()
	se.Reset()
	if code := run(context.Background(), []string{"-config", cfgB, "-check"}, &so, &se, env{}); code != 0 ||
		!strings.Contains(so.String(), "route 2001:db8:a::/64") || !strings.Contains(so.String(), "records from 2 hosts, 2 grants and 2 routes in force") {
		t.Fatalf("check: %s %s", so.String(), se.String())
	}
	if !strings.Contains(so.String(), "inner size limit 1280") || !strings.Contains(so.String(), "network record 1: period 1h0m0s, packets in the clear on the topic not allowed by the owner and not allowed here") ||
		strings.Count(se.String(), `"mtu" 1400 is not the network record's size limit 1280: the record's is used`) != 1 ||
		strings.Count(se.String(), `"link.period" 10m0s is not the network record's period 1h0m0s: the record's is used`) != 1 {
		t.Fatalf("the network record's settings: %s %s", so.String(), se.String())
	}
	if m, _ := filepath.Glob(filepath.Join(x.dir, "b-state", "*")); len(m) != 0 {
		t.Fatalf("a check wrote %v", m)
	}
	// A gateway the records grant nothing does not start.
	se.Reset()
	if code := run(context.Background(), []string{"-config", cfgC, "-check"}, &so, &se, env{}); code == 0 || !strings.Contains(se.String(), "no grant to this gateway is in force") {
		t.Fatalf("a gateway with no grant: %s", se.String())
	}

	mport := freePort(t)
	_, mport, _ = strings.Cut(mport, ":")
	a, b := start(t, cfgA, "-metrics", mport), start(t, cfgB)
	if !crosses(a, b, "2001:db8:a::10", "2001:db8:b::10", 20*time.Second) {
		t.Fatalf("the packet did not cross: a: %s\nb: %s", a.errs.String(), b.errs.String())
	}
	if !a.kernel.has("-6 route replace 2001:db8:b::/64 dev bgwblue table 1001 proto 201") {
		t.Fatalf("no route to site b:\n%s", strings.Join(a.kernel.calls, "\n"))
	}
	if v := metric(mport, "bgw_site_records_generation"); v != 1 {
		t.Fatalf("the table's generation is %v, want 1", v)
	}

	// A third site joins. Its gateway starts on records its hosts hold; a
	// hears of it on the control topic, b from the hosts it asks again.
	hs[0].Must(grantC, routeC)
	hs[1].Must(grantC, routeC)
	c := start(t, cfgC)
	joined := time.Now()
	deliver(t, da, rectest.Delivery(t, id, grantC), rectest.Delivery(t, id, routeC))
	if !crosses(a, c, "2001:db8:a::10", "2001:db8:c::10", 20*time.Second) {
		t.Fatalf("the third site was not reached from a: a: %s\nc: %s", a.errs.String(), c.errs.String())
	}
	t.Logf("a reached the third site %s after its records were published", time.Since(joined).Round(10*time.Millisecond))
	if !crosses(b, c, "2001:db8:b::10", "2001:db8:c::10", 20*time.Second) || !crosses(c, a, "2001:db8:c::10", "2001:db8:a::10", 20*time.Second) {
		t.Fatalf("the third site and b, or the way back to a: b: %s\nc: %s", b.errs.String(), c.errs.String())
	}
	// The first link went on: a packet still crosses it, and no gateway
	// was started again.
	if !crosses(a, b, "2001:db8:a::10", "2001:db8:b::10", 5*time.Second) {
		t.Fatal("the link with b did not go on")
	}
	for name, v := range map[string]float64{"bgw_site_control_records_total": 2, "bgw_site_links_added_total": 1,
		"bgw_site_links_removed_total": 0, "bgw_site_records_grants": 3, "bgw_site_records_routes": 3, "bgw_site_links": 2} {
		if got := metric(mport, name); got != v {
			t.Errorf("%s is %v, want %v", name, got, v)
		}
	}
	// Each of the two came on the topic; a host asked in between may have
	// brought one first, and the topic's copy is then the same record.
	if got := metric(mport, "bgw_site_records_taken_topic_total") + metric(mport, "bgw_site_records_same_topic_total"); got != 2 {
		t.Errorf("%v records taken or known from the topic, want 2", got)
	}
	if metric(mport, "bgw_site_records_last_answer") < float64(joined.Unix()-5) || metric(mport, "bgw_site_records_refused_topic_lower_sequence_total") != 0 {
		t.Error("no time of a host's answer, or no counter for a refusal from the topic")
	}

	// The third site's route is withdrawn at the hosts: every gateway stops
	// carrying to it when it next asks.
	hs[0].Must(withdrawC)
	hs[1].Must(withdrawC)
	withdrawn := time.Now()
	until(t, "a and b to drop the withdrawn route", 20*time.Second, func() bool {
		return a.kernel.has("-6 route del 2001:db8:c::/64 dev bgwblue table 1001 proto 201") && b.kernel.has("-6 route del 2001:db8:c::/64 dev bgwblue table 1001 proto 201")
	})
	t.Logf("the withdrawn route stopped carrying %s after it was withdrawn at the hosts (asked every 1s)", time.Since(withdrawn).Round(10*time.Millisecond))
	if crosses(a, c, "2001:db8:a::10", "2001:db8:c::10", time.Second) {
		t.Fatal("a withdrawn route still carries")
	}
	if got := metric(mport, "bgw_site_links_removed_total"); got != 1 {
		t.Errorf("a removed %v links, want 1", got)
	}
	// A rolled-back record on the topic is refused and counted.
	deliver(t, da, rectest.Delivery(t, id, routeC))
	until(t, "the rolled-back record to be refused", 10*time.Second, func() bool {
		return metric(mport, "bgw_site_records_refused_topic_lower_sequence_total") == 1
	})
	if !crosses(a, b, "2001:db8:a::10", "2001:db8:b::10", 5*time.Second) {
		t.Fatal("the link with b did not go on after the withdrawal")
	}

	// The owner's next network record comes to a on the topic and to b
	// from its hosts: its settings are put in force and no link ends.
	hs[0].Must(netRec2)
	hs[1].Must(netRec2)
	deliver(t, da, rectest.Delivery(t, id, netRec2))
	const applied = "network record 2: size limit 1280, period 2h0m0s, packets in the clear on the topic allowed by the owner"
	until(t, "a and b to take the next network record", 20*time.Second, func() bool {
		return strings.Contains(a.errs.String(), applied) && strings.Contains(b.errs.String(), applied)
	})
	if !crosses(a, b, "2001:db8:a::10", "2001:db8:b::10", 5*time.Second) {
		t.Fatal("the link with b did not go on after the next network record")
	}
	if got := metric(mport, "bgw_site_links_removed_total"); got != 1 {
		t.Errorf("a removed %v links, want 1: a network record ended a link", got)
	}

	for name, g := range map[string]*gateway{"a": a, "b": b, "c": c} {
		if code := g.stop(); code != 0 {
			t.Fatalf("%s: exit %d: %s", name, code, g.errs.String())
		}
	}
	ca := a.counters(t)
	if ca["link_streams"].(float64) != 2 {
		t.Fatalf("a opened %v streams, want 2 (b and c, once each): %v", ca["link_streams"], ca)
	}
	if ca["records_generation"].(float64) < 3 || ca["table_swaps"].(float64) < 2 || ca["records_withdrawn"].(float64) != 1 {
		t.Fatalf("a's counters: %v", ca)
	}
	// What the records and the table swap say names a key by its start.
	for _, line := range strings.Split(a.errs.String()+b.errs.String()+c.errs.String(), "\n") {
		if !strings.Contains(line, "records:") && !strings.Contains(line, "link with") {
			continue
		}
		for _, p := range []*rectest.Party{pa, pb, pc} {
			if strings.Contains(line, fmt.Sprintf("%x", p.ID)) {
				t.Errorf("a whole key in a log line: %s", line)
			}
		}
	}

	// No host answers: a gateway starts on what it kept, and a rolled-back
	// record stays refused.
	hs[0].Stop()
	hs[1].Stop()
	so.Reset()
	se.Reset()
	if code := run(context.Background(), []string{"-config", cfgA, "-check"}, &so, &se, env{}); code != 0 ||
		!strings.Contains(se.String(), "NO HOST ANSWERED") || !strings.Contains(so.String(), "route 2001:db8:b::/64") || strings.Contains(so.String(), "route 2001:db8:c::/64") {
		t.Fatalf("a start with no host: %s\n%s", so.String(), se.String())
	}
}

// suites are the sealing suites of the batches in a stream of delivery
// records, in order.
func suites(t *testing.T, b []byte) (out []uint8) {
	t.Helper()
	for len(b) > 0 {
		k, err := objfmt.BEEFDeliverySize(b)
		if err != nil || k > len(b) {
			break
		}
		_, payload, _, err := objfmt.DecodeBEEFDelivery(b[:k])
		if err != nil {
			t.Fatal(err)
		}
		obj, _, err := objfmt.SplitBEEFPayload(payload)
		if err != nil {
			t.Fatal(err)
		}
		tx, _, _, err := carrier.DecodeBEEFWithID(obj, stamp.MaxProof)
		if err != nil {
			t.Fatal(err)
		}
		pk, err := postage.PeekCarrier(tx.Bytes(), stamp.MaxProof, stamp.Profile())
		if err != nil {
			t.Fatal(err)
		}
		r, err := record.DecodeBatch(pk.Payload)
		if err != nil {
			t.Fatal(err)
		}
		out, b = append(out, r.Suite), b[k:]
	}
	return out
}

// TestRecordsOwnerBarsTopic runs one gateway as the command does, with the
// operator allowing packets in the clear on the topic: they travel in the
// clear only while the network record in force allows it too, and sealed
// otherwise. A newer record this gateway cannot run by (a size limit above
// its device's MTU) still closes the topic when the owner closes it there,
// and does not open it.
func TestRecordsOwnerBarsTopic(t *testing.T) {
	x := newFixture(t)
	homeA, _ := x.home("a", 64, 1)
	topic, proof := x.topic(homeA, 0)
	pa, doneA := x.signer(homeA)
	headers := x.headersFile()
	la, da := freePort(t), freePort(t)
	later := time.Now().Add(time.Hour)
	id := objfmt.TopicID(topic)
	record := func(size uint16, clearTopic bool, seq uint64) []byte {
		return pa.Carry(t, rectest.Network(id, size, 3600, clearTopic, seq, later))
	}
	closed, opened, tooBigClosed, tooBigOpen := record(1280, false, 1), record(1280, true, 2), record(1400, false, 3), record(1400, true, 4)
	base := [][]byte{closed, pa.Carry(t, rectest.Grant(id, pa.ID, "a", "2001:db8:a::/48", 64, 1, later)),
		pa.Carry(t, rectest.Route(id, pa.ID, "a", "2001:db8:a::/64", la, 1, later))}
	// Signed now, while the home is free: it ends half a minute from here.
	brief := pa.Carry(t, rectest.Network(id, 1280, 3600, true, 5, time.Now().Add(30*time.Second)))
	doneA()
	hs := x.hosts(2, topic, proof, headers)
	hs[0].Must(base...)
	hs[1].Must(base...)
	// Where the topic's batches are written: read and dropped, and a copy
	// of each that is kept.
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
	copies, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = copies.Close() }()
	var copyMu sync.Mutex
	var copied bytes.Buffer
	go func() {
		c, err := copies.Accept()
		if err != nil {
			return
		}
		b := make([]byte, 64<<10)
		for {
			k, err := c.Read(b)
			copyMu.Lock()
			copied.Write(b[:k])
			copyMu.Unlock()
			if err != nil {
				return
			}
		}
	}()
	cfg := x.write("bars.json", m{"headers": headers, "max_age": 0, "networks": []m{{
		"name": "blue", "topic": topic, "topic_proof": proof, "home": homeA, "state": filepath.Join(x.dir, "bars-state"),
		"records": m{"hosts": []string{hs[0].URL, hs[1].URL}, "every": "1h"},
		"vrf":     "blue", "table": 1001, "device": "bgwblue", "address": "2001:db8:a::2",
		"attachments": []m{{"kind": "tun"}}, "link": m{"listen": la, "retry": "1s"},
		"allow_clear_topic": true, "plane": m{"topic": "lane_bars", "submit": sink.Addr().String(), "deliver": da, "copies": []string{copies.Addr().String()}}}}})
	mport := freePort(t)
	_, mport, _ = strings.Cut(mport, ":")
	a := start(t, cfg, "-metrics", mport)
	// One packet for a group, which only the topic carries, and how it went:
	// sealed to the topic (suite 2) or in the clear (suite 0).
	sent := 0
	group := func(what string, suite uint8) {
		t.Helper()
		sent++
		a.dev.in <- udp("2001:db8:a::10", "ff15::97", 100)
		var got []uint8
		until(t, what, 20*time.Second, func() bool {
			copyMu.Lock()
			got = suites(t, copied.Bytes())
			copyMu.Unlock()
			return len(got) == sent && metric(mport, "bgw_site_out_topic_total") == float64(sent)
		})
		if got[sent-1] != suite || metric(mport, "bgw_site_out_no_route_total") != 0 {
			t.Fatalf("%s: suite %d, want %d", what, got[sent-1], suite)
		}
	}
	said := func(what, line string, times int) {
		t.Helper()
		until(t, what, 20*time.Second, func() bool { return strings.Count(a.errs.String(), line) == times })
	}
	until(t, "the gateway to start", 20*time.Second, func() bool { return metric(mport, "bgw_site_out_packets_total") == 0 })
	if !strings.Contains(a.errs.String(), "packets in the clear on the topic not allowed by the owner and allowed here") {
		t.Fatalf("the start: %s", a.errs.String())
	}
	group("a packet while the owner does not allow the clear topic", 2)

	deliver(t, da, rectest.Delivery(t, id, opened))
	said("the record that opens the topic", "network record 2: size limit 1280, period 1h0m0s, packets in the clear on the topic allowed by the owner", 1)
	group("a packet on the topic the owner opened", 0)

	const refused = "THE NETWORK RECORD OF SEQUENCE %d CANNOT BE RUN BY HERE, AND THE EARLIER ONE'S SIZE LIMIT AND PERIOD STAY; %s"
	deliver(t, da, rectest.Delivery(t, id, tooBigClosed))
	said("the record that cannot be run by and closes the topic", fmt.Sprintf(refused, 3, "packets in the clear on the topic are not allowed by the owner from now on"), 1)
	group("a packet after the owner closed the topic in a record that is refused", 2)

	deliver(t, da, rectest.Delivery(t, id, tooBigOpen))
	said("the record that cannot be run by and opens the topic", fmt.Sprintf(refused, 4, "the topic stays as it was"), 1)
	group("a packet after a refused record that would open the topic", 2)

	// A record that opens the topic and soon ends, with none after it: the
	// table names no one then, and nothing may go out on the topic.
	deliver(t, da, rectest.Delivery(t, id, brief))
	said("the brief record that opens the topic", "network record 5: size limit 1280, period 1h0m0s, packets in the clear on the topic allowed by the owner", 1)
	group("a packet on the topic the brief record opened", 0)
	until(t, "the end of the network record", 45*time.Second, func() bool { return strings.Contains(a.errs.String(), "NO NETWORK RECORD IS IN FORCE") })
	// The packet is refused before the topic is even asked: with no table
	// the gateway holds no grant to sign under. The bar is the second lock.
	before := metric(mport, "bgw_site_out_source_total")
	a.dev.in <- udp("2001:db8:a::10", "ff15::97", 100)
	until(t, "a packet with no network record in force", 20*time.Second, func() bool {
		return metric(mport, "bgw_site_out_source_total") == before+1 && metric(mport, "bgw_site_out_topic_total") == 5
	})
	if code := a.stop(); code != 0 {
		t.Fatalf("exit %d: %s", code, a.errs.String())
	}
}
