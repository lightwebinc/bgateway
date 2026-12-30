//go:build linux

package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	bcarrier "github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/fwd"
	"github.com/lightwebinc/bgateway/internal/realtree"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/seal"
	"github.com/lightwebinc/bgateway/internal/stamp"
	"github.com/lightwebinc/bgateway/internal/transit"
)

// TestNetnsTransit is the namespace test of transit: gateways a and b,
// whose routes name only via locators, reach each other through the
// transit station t and no other way; a neighbor x of t's, which b also
// takes as a station, forges.
//
//	gateway a ---\                          /--- gateway b
//	              underlay 2001:db8:ffff::/64
//	station t ---/                          \--- x (forges)
//
// It shows: a reaches b only through t; t cannot read the packets it
// carries; a carrier forged as a's is refused at t and at b; a hop limit
// of 1 is refused past one hop; and a frame that passed t before is
// refused there as a loop. Everything it names starts with bgwt.
func TestNetnsTransit(t *testing.T) {
	if os.Getenv(envInner) == "1" {
		transitInner(t)
		return
	}
	netnsOuter(t, "^TestNetnsTransit$", "static")
}

// lastOf is the newest JSON line in text whose key is value.
func lastOf(text, key, value string) map[string]float64 {
	var out map[string]float64
	for _, line := range strings.Split(text, "\n") {
		var mm map[string]any
		if json.Unmarshal([]byte(line), &mm) != nil || mm[key] != value {
			continue
		}
		out = map[string]float64{}
		for k, v := range mm {
			if f, ok := v.(float64); ok {
				out[k] = f
			}
		}
	}
	return out
}

func transitInner(t *testing.T) {
	l := &nslab{t: t}
	bin := os.Getenv(envBin)
	l.sh("mount", "-t", "tmpfs", "tmpfs", "/run")
	l.sh("ip", "link", "set", "lo", "up")
	// Before the cleanup that stops the processes: cleanups run last
	// first, so the processes are gone before the fixture's directory is
	// removed (R374).
	x := newFixture(t)
	const ga, gb, gt, gx = "bgwta", "bgwtb", "bgwtt", "bgwtx"
	all := []string{ga, gb, gt, gx}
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
		_, _ = l.try("ip", "link", "del", "bgwtu")
	})
	l.sh("ip", "link", "add", "bgwtu", "type", "bridge")
	l.sh("ip", "link", "set", "bgwtu", "up")
	for i, n := range all {
		tag := []string{"a", "b", "c", "9"}[i]
		l.sh("ip", "netns", "add", n)
		l.ns(n, "ip", "link", "set", "lo", "up")
		l.sh("ip", "link", "add", "bgwtu"+tag, "type", "veth", "peer", "name", "up0", "netns", n)
		l.sh("ip", "link", "set", "bgwtu"+tag, "master", "bgwtu", "up")
		l.ns(n, "ip", "link", "set", "up0", "up")
		l.ns(n, "ip", "-6", "addr", "add", "2001:db8:ffff::"+tag+"/64", "dev", "up0", "nodad")
	}
	const tAddr, xAddr = "[2001:db8:ffff::c]:8770", "[2001:db8:ffff::9]:8770"

	aHome, idA := x.home("a", 1000, 2)
	bHome, idB := x.home("b", 1000, 2)
	tHome, idT := x.home("t", 1000, 2)
	xHome, idX := x.home("x", 1000, 2)
	e2e, e2eProof := x.topic(aHome, 0)
	tTopic, tProof := x.topic(tHome, 0)
	headers := x.headersFile()

	exp := time.Now().Add(24 * time.Hour).UTC().Format(time.RFC3339)
	via := func(id, site, grant, route string) (m, m) {
		return m{"member": id, "site": site, "prefixes": []m{{"prefix": grant, "max_length": 64}}, "role": 1, "evidence": 1, "expiry": exp, "sequence": 1},
			m{"gateway": id, "site": site, "prefixes": []string{route}, "expiry": exp, "sequence": 1, "locators": []m{
				{"address": tAddr, "priority": 1, "weight": 1, "transport": 1, "via": idT},
				{"address": xAddr, "priority": 2, "weight": 1, "transport": 1, "via": idX}}}
	}
	gA, rA := via(idA, "a", "2001:db8:a::/48", "2001:db8:a::/64")
	gB, rB := via(idB, "b", "2001:db8:b::/48", "2001:db8:b::/64")
	grantsFile := x.sign(aHome, e2e, "e2e.grants", m{"sequence": 1, "issued": time.Now().Add(-time.Minute).UTC().Format(time.RFC3339),
		"expiry": exp, "grants": []m{gA, gB}, "routes": []m{rA, rB}})

	netw := func(tag, home, addr, hostAddr string, stations ...string) m {
		var tr []m
		for _, s := range stations {
			tr = append(tr, m{"station": s, "topic": tTopic})
		}
		return m{"name": "e2e", "topic": e2e, "topic_proof": e2eProof, "grants": grantsFile, "home": home, "state": filepath.Join(x.dir, tag+"-state"),
			"vrf": "bgwtv", "table": 1201, "device": "bgwtt", "address": addr,
			"attachments": []m{{"kind": "tun", "addresses": []string{hostAddr}}},
			"link":        m{"retry": "1s"}, "transit": tr}
	}
	cfgA := x.write("ta.json", m{"headers": headers, "max_age": 0, "networks": []m{netw("a", aHome, "2001:db8:a::2", "2001:db8:a::10/128", idT)}})
	cfgB := x.write("tb.json", m{"headers": headers, "max_age": 0, "networks": []m{netw("b", bHome, "2001:db8:b::2", "2001:db8:b::10/128", idT, idX)}})
	cfgT := x.write("tt.json", m{"headers": headers, "max_age": 0, "transit": m{"topic": tTopic, "topic_proof": tProof, "home": tHome,
		"state": filepath.Join(x.dir, "t-state"), "listen": tAddr, "retry": "1s",
		"neighbors": []m{{"key": idA}, {"key": idB}, {"key": idX}}}})
	gate := func(ns, cfg string) *proc { return l.spawn(ns, nil, bin, "-config", cfg, "-stats", "300ms") }
	pT := gate(gt, cfgT)
	pA, pB := gate(ga, cfgA), gate(gb, cfgB)
	station := func() map[string]float64 { return lastOf(pT.err.String(), "transit", tTopic) }
	of := func(p *proc) map[string]float64 { return last(p.err.String(), "e2e") }

	// t's wire is watched for the packets' pattern from here on.
	const pattern = "6c39377472616e73697473"
	sniff := l.help(gt, "sniff", "up0", pattern, "40s")
	l.until("the sniffer", 10*time.Second, func() bool { return strings.Contains(sniff.out.String(), "ready") })

	// a reaches b, through t.
	l.until("a ping from a to b through t", 60*time.Second, func() bool {
		_, err := l.try("ip", "netns", "exec", ga, "ping", "-6", "-c", "1", "-W", "1", "-I", "bgwtv", "2001:db8:b::10")
		return err == nil
	})
	l.ns(ga, "ping", "-6", "-c", "5", "-i", "0.2", "-W", "2", "-s", "600", "-p", pattern, "-I", "bgwtv", "2001:db8:b::10")
	l.until("the counters", 10*time.Second, func() bool {
		return station()["transit_forwarded"] > 0 && of(pA)["transit_streams"]+of(pB)["transit_streams"] > 0
	})
	if s := station(); s["transit_refused_origin"] != 0 || s["transit_refused_hops"] != 0 || s["transit_refused_loop"] != 0 {
		t.Fatalf("refusals at t before anything forged: %v", s)
	}

	// x forges: a carrier of its own as a's to t and to b, a hop limit of
	// 1, and a frame that passed t before.
	forge := l.help(gx, "forge", xHome, headers, tAddr, idT, xAddr, idB, idA, e2e, tTopic)
	if err := forge.wait(60 * time.Second); err != nil {
		t.Fatalf("the forger: %v\n%s\n%s", err, forge.out.String(), forge.err.String())
	}
	l.until("t's and b's refusals", 10*time.Second, func() bool {
		s := station()
		return s["transit_refused_origin"] >= 1 && s["transit_refused_hops"] >= 1 && s["transit_refused_loop"] >= 1 && of(pB)["transit_origin"] >= 1
	})

	// t never read the pattern: its wire carried only sealed bytes.
	if err := sniff.wait(60 * time.Second); err != nil {
		t.Fatalf("the sniffer: %v\n%s", err, sniff.err.String())
	}
	var seen, clear int
	if _, err := fmt.Sscanf(strings.TrimSpace(sniff.out.String()[strings.Index(sniff.out.String(), "bytes"):]), "bytes %d clear %d", &seen, &clear); err != nil {
		t.Fatalf("the sniffer: %q", sniff.out.String())
	}
	if seen == 0 || clear != 0 {
		t.Fatalf("t's wire: %d bytes, %d frames with the pattern in the clear", seen, clear)
	}

	// With t gone, nothing reaches b: no route names another way.
	_ = pT.cmd.Process.Signal(syscall.SIGTERM)
	_ = pT.wait(20 * time.Second)
	time.Sleep(3 * time.Second)
	if _, err := l.try("ip", "netns", "exec", ga, "ping", "-6", "-c", "3", "-i", "0.3", "-W", "1", "-I", "bgwtv", "2001:db8:b::10"); err == nil {
		t.Fatalf("a reached b with t stopped\na: %s", pA.err.String())
	}
	t.Logf("t: %v", station())
	t.Logf("a: transit_streams %v out_unicast %v; b: transit_origin %v", of(pA)["transit_streams"], of(pA)["out_unicast"], of(pB)["transit_origin"])
}

// sniffHelper counts what crosses an interface for a while: bytes, and
// frames that hold the pattern (hex) in the clear.
func sniffHelper(dev, pattern, span string) error {
	want, err := hex.DecodeString(pattern)
	if err != nil {
		return err
	}
	d, err := time.ParseDuration(span)
	if err != nil {
		return err
	}
	const ethAll = 0x0300 // htons(ETH_P_ALL)
	fd, err := syscall.Socket(syscall.AF_PACKET, syscall.SOCK_RAW, ethAll)
	if err != nil {
		return err
	}
	defer func() { _ = syscall.Close(fd) }()
	ifi, err := net.InterfaceByName(dev)
	if err != nil {
		return err
	}
	if err := syscall.Bind(fd, &syscall.SockaddrLinklayer{Protocol: ethAll, Ifindex: ifi.Index}); err != nil {
		return err
	}
	tv := syscall.Timeval{Usec: 200000}
	if err := syscall.SetsockoptTimeval(fd, syscall.SOL_SOCKET, syscall.SO_RCVTIMEO, &tv); err != nil {
		return err
	}
	fmt.Println("ready")
	b := make([]byte, 65536)
	var seen, clear int
	for end := time.Now().Add(d); time.Now().Before(end); {
		n, _, err := syscall.Recvfrom(fd, b, 0)
		if err != nil || n <= 0 {
			continue
		}
		seen += n
		if bytes.Contains(b[:n], want) {
			clear++
		}
	}
	fmt.Printf("bytes %d clear %d\n", seen, clear)
	return nil
}

// forgeHelper is x: a neighbor of t's that b also takes as a station. It
// opens a hop link to t and answers b's, then sends t a carrier of its own
// as a's, a hop carrier of hop limit 1, and one that names t as the
// station before; and sends b the forged carrier as if t had passed it on.
func forgeHelper(a []string) error {
	home, headers, tAddr, tKey, listen, bKey, aKey, e2e, tTopic := a[1], a[2], a[3], a[4], a[5], a[6], a[7], a[8], a[9]
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
	defer cancel()
	tk, err := parseKey(tKey)
	if err != nil {
		return err
	}
	bk, err := parseKey(bKey)
	if err != nil {
		return err
	}
	ak, err := parseKey(aKey)
	if err != nil {
		return err
	}
	tracker, _, err := openHeaders(ctx, &config{Headers: headers})
	if err != nil {
		return err
	}
	h, err := realtree.Open(home)
	if err != nil {
		return err
	}
	defer h.Close()
	var id [33]byte
	copy(id[:], h.Signer().Identity.Compressed())
	seen, err := postage.OpenLog(filepath.Join(filepath.Dir(home), "x-seen.log"))
	if err != nil {
		return err
	}
	defer func() { _ = seen.Close() }()
	stamps := h.Stamps()
	defer stamps.Settle()
	ls, err := transit.New(transit.Config{Wallet: h.Wallet(), Originator: realtree.Originator, Identity: id, Stamps: stamps,
		Verifier: &postage.Verifier{Headers: tracker, MaxBytes: stamp.MaxProof, Policy: postage.Policy{MinValue: 1, MinConf: 1, Seen: seen}},
		Hop:      func([33]byte, []byte) {}})
	if err != nil {
		return err
	}
	defer ls.Close()
	tl, err := netip.ParseAddrPort(tAddr)
	if err != nil {
		return err
	}
	tid := objfmt.TopicID(tTopic)
	if err := ls.Set([]transit.Neighbor{{Key: tk, Network: tid, Locators: []fwd.Locator{{Addr: tl, Priority: 1, Weight: 1}}}, {Key: bk, Network: tid}}); err != nil {
		return err
	}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", listen)
	if err != nil {
		return err
	}
	go ls.Run(ctx, ln)
	for !ls.Up(tk) || !ls.Up(bk) {
		select {
		case <-ctx.Done():
			return fmt.Errorf("hop links: t %v, b %v", ls.Up(tk), ls.Up(bk))
		case <-time.After(100 * time.Millisecond):
		}
	}
	fmt.Println("up")
	// A carrier of x's, minted as a link mints one.
	st, err := stamps.Next(ctx)
	if err != nil {
		return err
	}
	_, pub, _ := seal.OneTime()
	r := &record.Batch{Network: objfmt.TopicID(e2e), Seq: 1, Type: record.TypeOffer, Publisher: id, SheetKey: st.Key,
		Created: uint64(time.Now().UnixMicro()),                                                                       //nolint:gosec // a time
		Body:    record.Offer{OneTime: pub, Receiver: bk, NotAfter: uint32(time.Now().Add(time.Hour).Unix())}.Bytes()} //nolint:gosec // a time
	payload, err := r.Encode()
	if err != nil {
		return err
	}
	c, err := bcarrier.Mint(ctx, h.Wallet(), realtree.Originator, stamp.Params(st.Key), payload, st.Sheet, st.Vout)
	if err != nil {
		return err
	}
	sheet, err := st.Sheet.AtomicBEEF(false)
	if err != nil {
		return err
	}
	send := func(to [33]byte, what string, hp record.Hop) error {
		body, err := hp.Bytes()
		if err != nil {
			return err
		}
		if err := ls.Send(ctx, to, body); err != nil {
			return fmt.Errorf("%s: %w", what, err)
		}
		fmt.Println("sent", what)
		return nil
	}
	forged := record.Hop{Limit: 4, Origin: ak, Destination: bk, Previous: ak, Stream: 1, Kind: record.HopCarrier, Object: c.Bytes()}
	for _, s := range []struct {
		to   [33]byte
		what string
		hp   record.Hop
	}{
		{tk, "forged to t", forged},
		{bk, "forged to b", forged},
		{tk, "limit 1", record.Hop{Limit: 1, Origin: id, Destination: bk, Previous: id, Stream: 2, Kind: record.HopSheet, Object: sheet}},
		{tk, "loop", record.Hop{Limit: 4, Origin: id, Destination: bk, Previous: tk, Stream: 3, Kind: record.HopSheet, Object: sheet}},
	} {
		if err := send(s.to, s.what, s.hp); err != nil {
			return err
		}
	}
	time.Sleep(time.Second)
	return nil
}
