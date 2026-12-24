package main

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bvpc/vrec"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/announce"
	"github.com/lightwebinc/bgateway/internal/announce/hoptest"
	"github.com/lightwebinc/bgateway/internal/records/rectest"
	"github.com/lightwebinc/bgateway/internal/site"
)

// TestRecordsMembers runs one gateway as the command does, on records,
// with "members" and "interest" set, and no borg host or node answering:
// the group is never proven. The gateway goes on reading it, is no member
// itself and so sends nothing on the topic, follows a period the owner
// shortens, and tells the hop above which topics it wants.
func TestRecordsMembers(t *testing.T) {
	x := newFixture(t)
	homeA, _ := x.home("a", 64, 1)
	topic, proof := x.topic(homeA, 0)
	pa, doneA := x.signer(homeA)
	headers := x.headersFile()
	la, da := freePort(t), freePort(t)
	later := time.Now().Add(time.Hour)
	id := objfmt.TopicID(topic)
	record := func(period uint32, seq uint64) []byte {
		return pa.Carry(t, rectest.Network(id, 1280, period, true, seq, later))
	}
	tooShort, hour, shorter := record(120, 1), record(3600, 2), record(120, 3)
	base := [][]byte{tooShort, pa.Carry(t, rectest.Grant(id, pa.ID, "a", "2001:db8:a::/48", 64, 1, later)),
		pa.Carry(t, rectest.Route(id, pa.ID, "a", "2001:db8:a::/64", la, 1, later))}
	doneA()
	hs := x.hosts(2, topic, proof, headers)
	hs[0].Must(base...)
	hs[1].Must(base...)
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
	// The interest key is made first, so the hop can list it.
	keyFile := filepath.Join(x.dir, "interest.key")
	mk, err := announce.New(announce.Config{Upstreams: []netip.AddrPort{netip.MustParseAddrPort("127.0.0.1:9")}, KeyFile: keyFile})
	if err != nil {
		t.Fatal(err)
	}
	hop := hoptest.New(t, mk.Key())
	// Nothing listens at port 1: no borg host and no node answers.
	const nobody = "http://127.0.0.1:1"
	config := func(name, every string) string {
		return x.write(name+".json", m{"headers": headers, "max_age": 0,
			"interest": m{"upstreams": []string{hop.Addr().String()}, "key_file": keyFile, "bind": "127.0.0.1:0"},
			"networks": []m{{
				"name": "blue", "topic": topic, "topic_proof": proof, "home": homeA, "state": filepath.Join(x.dir, "members-state"),
				"records": m{"hosts": []string{hs[0].URL, hs[1].URL}, "every": "1h"},
				"members": m{"hosts": []string{nobody}, "allow_one_host": true, "chain": []string{"asset:" + nobody}, "allow_one_chain": true, "every": every},
				"vrf":     "blue", "table": 1001, "device": "bgwblue", "address": "2001:db8:a::2",
				"attachments": []m{{"kind": "tun"}}, "link": m{"listen": la, "retry": "1s"},
				"allow_clear_topic": true, "plane": m{"topic": "lane_members", "submit": sink.Addr().String(), "deliver": da}}}})
	}
	cfg, slow := config("members", "1s"), config("members-slow", "1m")

	// A period that reading the group does not fit is refused at the check.
	var so, se bytes.Buffer
	if code := run(context.Background(), []string{"-config", slow, "-check"}, &so, &se, env{}); code == 0 || !strings.Contains(se.String(), `"members.every"`) {
		t.Fatalf("a check of a read every minute under a period of 2 minutes: %s %s", so.String(), se.String())
	}
	hs[0].Must(hour)
	hs[1].Must(hour)
	so.Reset()
	se.Reset()
	// The check reads the group once, and says when it cannot.
	if code := run(context.Background(), []string{"-config", slow, "-check"}, &so, &se, env{}); code != 0 || !strings.Contains(se.String(), "THE GROUP COULD NOT BE READ") {
		t.Fatalf("a check under a period of an hour: %s %s", so.String(), se.String())
	}

	mport := freePort(t)
	_, mport, _ = strings.Cut(mport, ":")
	a := start(t, cfg, "-metrics", mport)
	// The group is read at start and then again and again.
	until(t, "the group to be read again", 30*time.Second, func() bool { return metric(mport, "bgw_site_members_reads_total") >= 3 })
	if !strings.Contains(a.errs.String(), "THE GROUP COULD NOT BE READ") || metric(mport, "bgw_site_members_in_use") != 0 {
		t.Fatalf("a group no one answers for: %s", a.errs.String())
	}
	// The hop holds the network's data topic, under the name the plane
	// carries it by, and its control topic.
	until(t, "the gateway's interest at the hop", 20*time.Second, func() bool { return hop.Holds("lane_members", vrec.CarryName(id)) })
	if signed, unsigned := hop.SignedBy(mk.Key()); !signed || unsigned != 0 {
		t.Fatalf("the interest was signed by the gateway's key: %v; unsigned messages: %d", signed, unsigned)
	}

	// The gateway is no member while the group is not proven: a packet for
	// the topic is not sent, though the owner and the operator allow it.
	a.dev.in <- udp("2001:db8:a::10", "ff15::97", 100)
	until(t, "the packet not to be sent", 20*time.Second, func() bool { return metric(mport, "bgw_site_out_not_member_total") == 1 })
	if got := metric(mport, "bgw_site_out_topic_total"); got != 0 {
		t.Fatalf("%v packets went to the topic from a gateway that is no member", got)
	}

	if code := a.stop(); code != 0 {
		t.Fatalf("exit %d: %s", code, a.errs.String())
	}
	until(t, "the interest to be withdrawn", 10*time.Second, func() bool { return hop.Holds() })

	// The same gateway reading every minute. The owner's next record
	// shortens the period to one that does not fit: the gateway runs on
	// and reads as often as the period needs.
	a = start(t, slow)
	until(t, "the gateway to start again", 20*time.Second, func() bool { return hop.Holds("lane_members", vrec.CarryName(id)) })
	deliver(t, da, rectest.Delivery(t, id, shorter))
	until(t, "the shorter period to be taken", 20*time.Second, func() bool {
		return strings.Contains(a.errs.String(), "THE NETWORK'S PERIOD 2m0s IS TOO SHORT FOR READING THE GROUP EVERY 1m0s (a read may take 1m0s): it is read every 30s instead")
	})
	if code := a.stop(); code != 0 {
		t.Fatalf("exit %d: %s", code, a.errs.String())
	}
}

// TestInterestFollowsNetworks runs two networks as the command does, each
// taking its topic from the plane: the hop holds both topics, and when one
// network stops (its static file ends) that network's topic is withdrawn
// and the other's stays.
func TestInterestFollowsNetworks(t *testing.T) {
	x := newFixture(t)
	homeA, idA := x.home("a", 64, 1)
	homeC, idC := x.home("c", 64, 1)
	_, idB := x.home("b", 64, 1)
	blue, blueProof := x.topic(homeA, 0)
	red, redProof := x.topic(homeC, 0)
	headers := x.headersFile()
	la, lc, lb, shared := freePort(t), freePort(t), freePort(t), freePort(t)
	blueFile := x.sign(homeA, blue, "blue.grants", table(1,
		member{idA, "a", "2001:db8:a::/48", "2001:db8:a::/64", la}, member{idB, "b", "2001:db8:b::/48", "2001:db8:b::/64", lb}))
	tab := table(1, member{idC, "c", "2001:db8:c::/48", "2001:db8:c::/64", lc}, member{idB, "b", "2001:db8:b::/48", "2001:db8:b::/64", lb})
	soon := time.Now().Add(8 * time.Second).UTC().Format(time.RFC3339)
	tab["expiry"] = soon
	for _, k := range []string{"grants", "routes"} {
		for _, e := range tab[k].([]m) {
			e["expiry"] = soon
		}
	}
	redFile := x.sign(homeC, red, "red.grants", tab)
	keyFile := filepath.Join(x.dir, "interest.key")
	mk, err := announce.New(announce.Config{Upstreams: []netip.AddrPort{netip.MustParseAddrPort("127.0.0.1:9")}, KeyFile: keyFile})
	if err != nil {
		t.Fatal(err)
	}
	hop := hoptest.New(t, mk.Key())
	network := func(name, topic, proof, grants, home, address, listen string, table int) m {
		return m{"name": name, "topic": topic, "topic_proof": proof, "grants": grants, "home": home, "state": filepath.Join(x.dir, name+"-state"),
			"vrf": name, "table": table, "device": "bgw" + name, "address": address,
			"attachments": []m{{"kind": "tun"}}, "link": m{"listen": listen, "retry": "1s"},
			"allow_clear_topic": true, "plane": m{"topic": "lane_" + name}}
	}
	cfg := x.write("both.json", m{"headers": headers, "max_age": 0, "plane": m{"deliver": shared},
		"interest": m{"upstreams": []string{hop.Addr().String()}, "key_file": keyFile, "bind": "127.0.0.1:0"},
		"networks": []m{
			network("blue", blue, blueProof, blueFile, homeA, "2001:db8:a::2", la, 1001),
			network("red", red, redProof, redFile, homeC, "2001:db8:c::2", lc, 1002),
		}})
	// A check reads the interest key file as the start would, and fails
	// on one it would not take.
	var so, se bytes.Buffer
	if err := os.Chmod(keyFile, 0o644); err != nil {
		t.Fatal(err)
	}
	if code := run(context.Background(), []string{"-config", cfg, "-check"}, &so, &se, env{}); code == 0 || !strings.Contains(se.String(), "interest.key_file") {
		t.Fatalf("a check with a key file others can read: exit %d: %s", code, se.String())
	}
	if err := os.Chmod(keyFile, 0o600); err != nil {
		t.Fatal(err)
	}
	se.Reset()
	if code := run(context.Background(), []string{"-config", cfg, "-check"}, &so, &se, env{}); code != 0 {
		t.Fatalf("a check with the key file: exit %d: %s", code, se.String())
	}
	g := &gateway{kernel: &fakeKernel{}, done: make(chan int, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	g.cancel = cancel
	e := env{kernel: g.kernel, device: func(string) (site.Device, error) { return newFakeDevice(), nil }}
	go func() { g.done <- run(ctx, []string{"-config", cfg}, &g.out, &g.errs, e) }()
	t.Cleanup(func() { g.stop() })
	until(t, "both networks' topics at the hop", 20*time.Second, func() bool { return hop.Holds("lane_blue", "lane_red") })
	until(t, "red to stop", 40*time.Second, func() bool { return strings.Contains(g.errs.String(), "NETWORK red HAS STOPPED") })
	until(t, "the stopped network's topic to be withdrawn", 20*time.Second, func() bool { return hop.Holds("lane_blue") })
	if code := g.stop(); code != 0 {
		t.Fatalf("exit %d: %s", code, g.errs.String())
	}
	until(t, "everything to be withdrawn", 10*time.Second, func() bool { return hop.Holds() })
}
