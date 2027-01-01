package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bvpc/vrec"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/records"
	"github.com/lightwebinc/bgateway/internal/records/rectest"
	"github.com/lightwebinc/bgateway/internal/site"
)

// hops is crosses for a packet that crosses a border on its way: it comes
// out with its hop limit one lower.
func hops(from, to *gateway, src, dst string, d time.Duration) bool {
	pkt := udp(src, dst, 100)
	want := bytes.Clone(pkt)
	want[7]--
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
			if bytes.Equal(got, want) {
				return true
			}
		case <-time.After(100 * time.Millisecond):
		}
	}
	return false
}

// noPeering is how many tables a gateway's network has built with no
// peering in force, by what it logged.
func noPeering(g *gateway, network string) int {
	k := 0
	for _, line := range strings.Split(g.errs.String(), "\n") {
		if strings.HasPrefix(line, "bgw-site: "+network+": records: table ") && strings.HasSuffix(line, " 0 peerings in force") {
			k++
		}
	}
	return k
}

// TestPeeringGateways runs three gateways as the command does, on two
// networks whose owners peer. One gateway is a member of X and one of Y,
// each told of the other network under "records.peers". The third is the
// border: one process with a network block for X and one for Y, a home for
// each. A packet from X's site comes out at Y's and the answer comes back.
// Y's owner then withdraws its peering record, and the traffic stops.
func TestPeeringGateways(t *testing.T) {
	x := newFixture(t)
	homeM, _ := x.home("m", 400, 1)
	homeN, _ := x.home("n", 400, 1)
	homeBX, _ := x.home("bx", 400, 1)
	homeBY, _ := x.home("by", 400, 1)
	tx, proofX := x.topic(homeM, 0) // X's owner is m's home
	ty, proofY := x.topic(homeN, 0) // Y's owner is n's home
	pm, doneM := x.signer(homeM)
	pn, doneN := x.signer(homeN)
	pbx, doneBX := x.signer(homeBX)
	pby, doneBY := x.signer(homeBY)
	headers := x.headersFile()
	lm, ln, lbx, lby := freePort(t), freePort(t), freePort(t), freePort(t)
	later, past := time.Now().Add(time.Hour), time.Now().Add(-time.Minute)
	idX, idY := objfmt.TopicID(tx), objfmt.TopicID(ty)
	border := func(owner *rectest.Party, net [32]byte, p *rectest.Party, site, prefix string) []byte {
		g := rectest.Grant(net, p.ID, site, prefix, 64, 1, later)
		g.Role = vrec.RoleBorder
		return owner.Carry(t, g)
	}
	borders := [][33]byte{pbx.ID, pby.ID}
	recsX := [][]byte{
		pm.Carry(t, rectest.Network(idX, 1280, 3600, false, 1, later)),
		pm.Carry(t, rectest.Grant(idX, pm.ID, "xm", "2001:db8:a::/48", 64, 1, later)),
		border(pm, idX, pbx, "xb", "2001:db8:b0::/48"),
		pm.Carry(t, rectest.Peering(idX, idY, []string{"2001:db8:c::/48"}, []string{"2001:db8:a::/48", "2001:db8:b0::/48"}, borders, 1, later)),
		pm.Carry(t, rectest.Route(idX, pm.ID, "xm", "2001:db8:a::/64", lm, 1, later)),
		pbx.Carry(t, rectest.Route(idX, pbx.ID, "xb", "2001:db8:b0::/64", lbx, 1, later)),
		pbx.Carry(t, rectest.RouteBy(idX, idY, pbx.ID, "xb", "2001:db8:c::/64", lbx, 1, later)),
	}
	recsY := [][]byte{
		pn.Carry(t, rectest.Network(idY, 1280, 3600, false, 1, later)),
		pn.Carry(t, rectest.Grant(idY, pn.ID, "yn", "2001:db8:c::/48", 64, 1, later)),
		border(pn, idY, pby, "yb", "2001:db8:b1::/48"),
		pn.Carry(t, rectest.Peering(idY, idX, []string{"2001:db8:a::/48"}, []string{"2001:db8:b1::/48", "2001:db8:c::/48"}, borders, 1, later)),
		pn.Carry(t, rectest.Route(idY, pn.ID, "yn", "2001:db8:c::/64", ln, 1, later)),
		pby.Carry(t, rectest.Route(idY, pby.ID, "yb", "2001:db8:b1::/64", lby, 1, later)),
		pby.Carry(t, rectest.RouteBy(idY, idX, pby.ID, "yb", "2001:db8:a::/64", lby, 1, later)),
	}
	withdrawY := pn.Carry(t, rectest.Peering(idY, idX, []string{"2001:db8:a::/48"}, []string{"2001:db8:b1::/48", "2001:db8:c::/48"}, borders, 2, past))
	doneM()
	doneN()
	doneBX()
	doneBY()

	hx := x.hosts(2, tx, proofX, headers)
	hy := x.hosts(2, ty, proofY, headers)
	for _, h := range hx {
		h.Must(recsX...)
	}
	for _, h := range hy {
		h.Must(recsY...)
	}
	urls := func(hs []*rectest.Host) []string { return []string{hs[0].URL, hs[1].URL} }
	block := func(name, topic, proof, home, listen, addr string, table int, hosts []string, peers ...m) m {
		rec := m{"hosts": hosts, "every": "1s"}
		if len(peers) > 0 {
			rec["peers"] = peers
		}
		return m{"name": name, "topic": topic, "topic_proof": proof, "home": home, "state": filepath.Join(x.dir, name+"-state"),
			"records": rec, "vrf": name, "table": table, "device": "bgw" + name, "address": addr,
			"attachments": []m{{"kind": "tun"}}, "link": m{"listen": listen, "retry": "1s"}}
	}
	file := func(name string, blocks ...m) string {
		return x.write(name+".json", m{"headers": headers, "max_age": 0, "networks": blocks})
	}
	// One of the hosts m asks for Y's record answers what is no record.
	junk := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"type":"output-list","outputs":[{"beef":[1,2,3],"outputIndex":0}]}`)
	}))
	defer junk.Close()
	cfgM := file("m", block("mx", tx, proofX, homeM, lm, "2001:db8:a::2", 1001, urls(hx), m{"topic": ty, "topic_proof": proofY, "hosts": append(urls(hy), junk.URL)}))
	cfgN := file("n", block("ny", ty, proofY, homeN, ln, "2001:db8:c::2", 1002, urls(hy), m{"topic": tx, "topic_proof": proofX, "hosts": urls(hx)}))
	cfgB := file("b", block("bx", tx, proofX, homeBX, lbx, "2001:db8:b0::2", 1003, urls(hx)),
		block("by", ty, proofY, homeBY, lby, "2001:db8:b1::2", 1004, urls(hy)))

	// A network that names itself, or one of the gateway's own, as a peer
	// does not load.
	bad := file("bad", block("bx", tx, proofX, homeBX, lbx, "2001:db8:b0::2", 1003, urls(hx), m{"topic": ty, "topic_proof": proofY}),
		block("by", ty, proofY, homeBY, lby, "2001:db8:b1::2", 1004, urls(hy)))
	if _, err := loadConfig(bad); err == nil || !strings.Contains(err.Error(), "of this gateway") {
		t.Fatalf("a peer that is a network of the gateway: %v", err)
	}

	// The border: one process, a device for each of its two networks.
	b := &gateway{kernel: &fakeKernel{}, done: make(chan int, 1)}
	var devMu sync.Mutex
	devs := map[string]*fakeDevice{}
	ctx, cancel := context.WithCancel(context.Background())
	b.cancel = cancel
	e := env{kernel: b.kernel, device: func(name string) (site.Device, error) {
		devMu.Lock()
		defer devMu.Unlock()
		devs[name] = newFakeDevice()
		return devs[name], nil
	}}
	go func() { b.done <- run(ctx, []string{"-config", cfgB}, &b.out, &b.errs, e) }()
	t.Cleanup(func() { b.stop() })
	_, mport, _ := strings.Cut(freePort(t), ":")
	gm, gn := start(t, cfgM, "-metrics", mport), start(t, cfgN)

	if !hops(gm, gn, "2001:db8:a::10", "2001:db8:c::10", 30*time.Second) {
		t.Fatalf("no packet crossed from X to Y\nm: %s\nb: %s\nn: %s", gm.errs.String(), b.errs.String(), gn.errs.String())
	}
	if !hops(gn, gm, "2001:db8:c::10", "2001:db8:a::10", 10*time.Second) {
		t.Fatalf("no answer crossed from Y to X\nb: %s", b.errs.String())
	}
	// The member installs the peer's prefix in its network's table, and so
	// does the border, for its own site.
	if !gm.kernel.has("-6 route replace 2001:db8:c::/64 dev bgwmx table 1001 proto 201") || !b.kernel.has("-6 route replace 2001:db8:c::/64 dev bgwbx table 1003 proto 201") {
		t.Fatalf("no route for Y's imported prefix: %v\n%v", gm.kernel.calls, b.kernel.calls)
	}

	// The crossing is steady: nothing but a record stops it.
	for range 3 {
		time.Sleep(700 * time.Millisecond)
		if !hops(gm, gn, "2001:db8:a::10", "2001:db8:c::10", 2*time.Second) {
			t.Fatalf("the crossing stopped with no record changed\nb: %s", b.errs.String())
		}
	}

	// Y's owner withdraws its record. The border hears it from its hosts,
	// and says so: its block for Y builds a table with no peering in force.
	// Its records gave up the peering just before, and from then on the
	// border passes nothing either way. A probe that goes unanswered is not
	// that event: on a slow host one is late while every gateway still
	// holds both records, and the answer then crosses as it should.
	mBefore, bBefore := noPeering(gm, "mx"), noPeering(b, "by")
	at := time.Now()
	for _, h := range hy {
		h.Must(withdrawY)
	}
	until(t, "the border to apply the withdrawal", 30*time.Second, func() bool { return noPeering(b, "by") > bBefore })
	t.Logf("the border applied the withdrawal %s after it reached the hosts (the hosts are asked every second)", time.Since(at))
	// From sources not used before: a packet that crossed while the peering
	// was in force may still be on its way, and is not one of these.
	if hops(gm, gn, "2001:db8:a::11", "2001:db8:c::10", time.Second) {
		t.Fatalf("a packet still crosses from X to Y\nb: %s", b.errs.String())
	}
	if hops(gn, gm, "2001:db8:c::11", "2001:db8:a::10", time.Second) {
		t.Fatalf("the answer still crosses\nb: %s", b.errs.String())
	}
	// The routes by peering fall out at the member too, once it has asked.
	until(t, "X's member to lose the route", 30*time.Second, func() bool { return noPeering(gm, "mx") > mBefore })
	if hops(gm, gn, "2001:db8:a::11", "2001:db8:c::10", 200*time.Millisecond) {
		t.Fatal("a packet crosses with the route gone")
	}

	// What came of the peer's records is in both forms of the counters.
	resp, err := http.Get("http://127.0.0.1:" + mport + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	text, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if s := string(text); !strings.Contains(s, `bgw_site_peer_records_skipped_total{network="mx"} `) || strings.Contains(s, `bgw_site_peer_records_skipped_total{network="mx"} 0`+"\n") ||
		!strings.Contains(s, `bgw_site_peer_records_refused_host_wrong_signer_total{network="mx"} `) {
		t.Fatalf("the metrics lack what came of the peer's records:\n%s", s)
	}
	gm.stop()
	line := gm.counters(t)
	if n, _ := line["peer_records_skipped"].(float64); n == 0 || line["peer_records_refused_host_wrong_signer"] == nil {
		t.Fatalf("the counters lack what came of the peer's records: %v", line)
	}
}

// TestPeerRecordsCounted: what is refused of a peer network's records is in
// the network's own counters, named apart from its own records'.
func TestPeerRecordsCounted(t *testing.T) {
	owner, other, self := rectest.NewParty(t, 0x71, 100), rectest.NewParty(t, 0x72, 101), rectest.NewParty(t, 0x73, 102)
	x, y := rectest.NewNet(t, self, 0, 103), rectest.NewNet(t, owner, 1, 104)
	tr := rectest.Tracker(owner, other, self, x, y)
	w, err := records.New(records.Config{Network: y.ID, OwnerProof: y.Proof, PeerOf: &x.ID, Hosts: []string{"http://[::1]:1"}, AllowOneHost: true,
		Headers: tr, MinValue: 1, Dir: t.TempDir(), Self: self.ID, Every: time.Hour, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	w.Take(context.Background(), other.Carry(t, rectest.Peering(y.ID, x.ID, []string{"2001:db8:a::/48"}, []string{"2001:db8:c::/48"},
		[][33]byte{self.ID}, 1, time.Now().Add(time.Hour)))) // not by y's owner
	got := (&running{ready: &ready{watch: []*records.Source{w, w}}}).peerRecords()
	if got["peer_records_refused_topic_"+vrec.ReasonSigner] != 2 || got["peer_records_host_errors"] == 0 {
		t.Fatalf("the peer's refusals: %v", got)
	}
	if got := (&running{ready: &ready{}}).peerRecords(); len(got) != 0 {
		t.Fatalf("a network with no peers counts %v", got)
	}
}
