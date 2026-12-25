//go:build linux

package main

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bvpc/evidence"
	"github.com/lightwebinc/bvpc/vrec"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/records/rectest"
)

// TestNetnsInternet is the namespace test of the Internet border (S7 item
// 7): a host on the Internet reaches a member host of a network, and the
// member host reaches it back, through the network's Internet border.
//
//	host H ── upstream (FRR, AS 64496) ── eBGP ── border (FRR, AS 65536)
//	2001:db8:f00:1::2                              bgw-site b, marked Internet border,
//	                                               default route record ::/0
//	                                                 │ link (underlay 2001:db8:ffff::/64)
//	                                               bgw-site m, member
//	                                               member host 2001:db8:200::10
//
// Both grants are by evidence kind 2, AS 65536, made under a lab trust
// anchor by bvpc's test/rsc/holder.sh; the border's FRR announces only
// what `bvpc export bgp` writes. Every gateway checks the evidence with
// Routinator and rpki-client. When the border's evidence is revoked, the
// export stops announcing its prefix and every gateway drops the border's
// grant, its Internet mark with it: data stops both ways within the
// evidence TTL and grace.
//
// It runs with BGW_NETNS=1 and BGW_INTERNET=1, BGW_BVPC_DIR naming a bvpc
// checkout (v0.7.0 or later), FRR (/usr/lib/frr), Routinator and
// rpki-client on PATH, python3 with cryptography, rsync, and subordinate
// IDs (unshare --map-auto: rpki-client drops privileges).
func TestNetnsInternet(t *testing.T) {
	if os.Getenv(envInner) == "1" {
		internetInner(t)
		return
	}
	if os.Getenv("BGW_NETNS") != "1" || os.Getenv("BGW_INTERNET") != "1" {
		t.Skip("set BGW_NETNS=1 BGW_INTERNET=1 and BGW_BVPC_DIR to run the Internet border test")
	}
	bvpcDir := os.Getenv("BGW_BVPC_DIR")
	if bvpcDir == "" {
		t.Fatal("BGW_BVPC_DIR names a bvpc checkout")
	}
	dir := t.TempDir()
	bin, bvpc := filepath.Join(dir, "bgw-site"), filepath.Join(dir, "bvpc")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	b := exec.Command("go", "build", "-o", bvpc, "./cmd/bvpc")
	b.Dir, b.Env = bvpcDir, append(os.Environ(), "GOWORK=off", "GOFLAGS=")
	if out, err := b.CombinedOutput(); err != nil {
		t.Fatalf("go build bvpc: %v\n%s", err, out)
	}
	how := []string{"-Ur", "--map-auto", "-nm"}
	if os.Geteuid() == 0 {
		how = []string{"-nm"}
	}
	cmd := exec.Command("unshare", append(how, os.Args[0], "-test.run", "^TestNetnsInternet$", "-test.v", "-test.timeout", "15m")...) //nolint:gosec // the test's own binary
	cmd.Env = append(os.Environ(), envInner+"=1", envBin+"="+bin, "BGW_BVPC_BIN="+bvpc)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("the test inside the namespace: %v", err)
	}
}

func internetInner(t *testing.T) {
	l := &nslab{t: t}
	bin, bvpc, bvpcDir := os.Getenv(envBin), os.Getenv("BGW_BVPC_BIN"), os.Getenv("BGW_BVPC_DIR")
	frr := os.Getenv("FRR_LIB")
	if frr == "" {
		frr = "/usr/lib/frr"
	}
	x := newFixture(t)
	w := x.dir

	// Private places for FRR and rpki-client, as in bvpc's border rig.
	l.sh("mount", "-t", "tmpfs", "tmpfs", "/run")
	l.sh("mkdir", "-p", "/run/netns", "/run/frr")
	for _, d := range []string{"/etc/frr", "/var/lib/frr", "/var/tmp/frr"} {
		l.sh("mount", "-t", "tmpfs", "tmpfs", d)
	}
	group := strings.ReplaceAll(mustRead(t, "/etc/group"), "\nfrrvty:", "\nfrrvty-was:") + "frrvty:x:0:root\n"
	var pw []string
	for _, line := range strings.Split(mustRead(t, "/etc/passwd"), "\n") {
		if line != "" && !strings.HasPrefix(line, "_rpki-client:") {
			pw = append(pw, line)
		}
	}
	pw = append(pw, "_rpki-client:x:0:0::/nonexistent:/usr/sbin/nologin")
	writeFile(t, "/run/group", group)
	writeFile(t, "/run/passwd", strings.Join(pw, "\n")+"\n")
	l.sh("mount", "--bind", "/run/group", "/etc/group")
	l.sh("mount", "--bind", "/run/passwd", "/etc/passwd")
	l.sh("mkdir", "-p", w+"/frrbin")
	l.sh("cp", frr+"/bgpd", frr+"/zebra", w+"/frrbin/")
	l.sh("ip", "link", "set", "lo", "up")

	const hh, up, bdr, mem = "l97ih", "l97iu", "l97ib", "l97im"
	all := []string{hh, up, bdr, mem}
	t.Cleanup(func() {
		for _, p := range l.procs {
			if p.cmd.ProcessState == nil {
				_ = p.cmd.Process.Kill()
				_, _ = p.cmd.Process.Wait()
			}
		}
		for _, n := range []string{up, bdr} {
			for _, d := range []string{"bgpd", "zebra"} {
				if b, err := os.ReadFile("/run/frr/" + n + "/" + d + ".pid"); err == nil {
					_, _ = l.try("kill", strings.TrimSpace(string(b)))
				}
			}
		}
		for _, n := range all {
			_, _ = l.try("ip", "netns", "del", n)
		}
		_, _ = l.try("ip", "link", "del", "l97ix")
	})
	for _, n := range all {
		l.sh("ip", "netns", "add", n)
		l.ns(n, "ip", "link", "set", "lo", "up")
		l.ns(n, "sysctl", "-qw", "net.ipv6.conf.all.forwarding=1")
	}
	for _, n := range []string{up, bdr} {
		l.sh("mkdir", "-p", "/run/frr/"+n, "/etc/frr/"+n, w+"/"+n)
		writeFile(t, "/etc/frr/"+n+"/vtysh.conf", "")
	}
	// The underlay of the gateways and the overlay hosts.
	l.sh("ip", "link", "add", "l97ix", "type", "bridge")
	l.sh("ip", "link", "set", "l97ix", "up")
	l.sh("ip", "-6", "addr", "add", "2001:db8:ffff::f1/64", "dev", "l97ix", "nodad")
	l.sh("ip", "-6", "addr", "add", "2001:db8:ffff::f2/64", "dev", "l97ix", "nodad")
	for n, tag := range map[string]string{bdr: "b", mem: "c"} {
		l.sh("ip", "link", "add", "l97ix"+tag, "type", "veth", "peer", "name", "up0", "netns", n)
		l.sh("ip", "link", "set", "l97ix"+tag, "master", "l97ix", "up")
		l.ns(n, "ip", "link", "set", "up0", "up")
		l.ns(n, "ip", "-6", "addr", "add", "2001:db8:ffff::"+tag+"/64", "dev", "up0", "nodad")
	}
	// The border's link to the upstream, and H behind the upstream.
	const bd, upA, hAddr = "2001:db8:ffff:1::1", "2001:db8:ffff:1::2", "2001:db8:f00:1::2"
	l.sh("ip", "link", "add", "eth1", "netns", bdr, "type", "veth", "peer", "name", "eth0", "netns", up)
	l.ns(bdr, "ip", "link", "set", "eth1", "up")
	l.ns(up, "ip", "link", "set", "eth0", "up")
	l.ns(bdr, "ip", "-6", "addr", "add", bd+"/64", "dev", "eth1", "nodad")
	l.ns(up, "ip", "-6", "addr", "add", upA+"/64", "dev", "eth0", "nodad")
	l.sh("ip", "link", "add", "eth1", "netns", up, "type", "veth", "peer", "name", "eth0", "netns", hh)
	l.ns(up, "ip", "link", "set", "eth1", "up")
	l.ns(hh, "ip", "link", "set", "eth0", "up")
	l.ns(up, "ip", "-6", "addr", "add", "2001:db8:f00:1::1/64", "dev", "eth1", "nodad")
	l.ns(hh, "ip", "-6", "addr", "add", hAddr+"/64", "dev", "eth0", "nodad")
	l.ns(hh, "ip", "-6", "route", "add", "default", "via", "2001:db8:f00:1::1")

	// The homes, and the lab evidence for both grants.
	bHome, bID := x.home("b", 1000, 2)
	mHome, mID := x.home("m", 1000, 2)
	topic, proofFile := x.topic(bHome, 0)
	const pB, pM, as = "2001:db8:100::/48", "2001:db8:200::/48", 65536
	ev := filepath.Join(w, "ev")
	holder := filepath.Join(bvpcDir, "test", "rsc", "holder.sh")
	mk := func(args ...string) {
		c := exec.Command("python3", append([]string{"-I", filepath.Join(bvpcDir, "test", "rsc", "mkrsc.py")}, args...)...)
		c.Env = append(os.Environ(), "RSC_REPO="+filepath.Join(ev, "out", "repo"))
		if out, err := c.CombinedOutput(); err != nil {
			t.Fatalf("mkrsc %v: %v\n%s", args, err, out)
		}
	}
	l.sh(holder, ev, bID, fmt.Sprint(as), pB) // the border's, named "member"
	evB := mustRead(t, filepath.Join(ev, "evidence.bin"))
	mk("binding", filepath.Join(ev, "out", "m.cbor"), "--key", mID, "--as", fmt.Sprint(as), "--prefix", pM)
	mk("rsc", filepath.Join(ev, "out"), "m", filepath.Join(ev, "out", "m.cbor"), "--as", fmt.Sprint(as), "--prefix", pM)
	evM := frame(mustRead(t, filepath.Join(ev, "out", "m.cbor")), mustRead(t, filepath.Join(ev, "out", "m.sig")))
	l.sh(holder, ev) // both caches synced with both RSCs
	var settings struct {
		Evidence map[string]any `json:"evidence"`
	}
	if err := json.Unmarshal([]byte(mustRead(t, filepath.Join(ev, "evidence.json"))), &settings); err != nil {
		t.Fatal(err)
	}
	evConf := settings.Evidence
	evConf["ttl"], evConf["grace"], evConf["timeout"] = "15s", "5s", "20s"

	// The records: the border's grant is marked as the Internet border and
	// its route record holds ::/0 beside its own prefix.
	id := objfmt.TopicID(topic)
	later := time.Now().Add(2 * time.Hour)
	owner, doneB := x.signer(bHome)
	pm, doneM := x.signer(mHome)
	gB := rectest.Grant(id, owner.ID, "b", pB, 64, 1, later)
	gB.Evidence, gB.EvidenceData, gB.AS, gB.HasAS, gB.Internet = vrec.EvidenceAttestation, []byte(evB), as, true, true
	gM := rectest.Grant(id, pm.ID, "m", pM, 64, 1, later)
	gM.Evidence, gM.EvidenceData, gM.AS, gM.HasAS = vrec.EvidenceAttestation, evM, as, true
	rB := rectest.Route(id, owner.ID, "b", "2001:db8:100::/64", "[2001:db8:ffff::b]:8750", 1, later)
	rB.Prefixes = append(rB.Prefixes, vrec.Prefix{Prefix: netip.MustParsePrefix("::/0")})
	// The network record declares the network's space: the two grants.
	nr := rectest.Network(id, 1280, 3600, false, 1, later)
	nr.Space = []vrec.Prefix{{Prefix: netip.MustParsePrefix(pB)}, {Prefix: netip.MustParsePrefix(pM)}}
	recs := [][]byte{owner.Carry(t, nr), owner.Carry(t, gB), owner.Carry(t, gM),
		owner.Carry(t, rB), pm.Carry(t, rectest.Route(id, pm.ID, "m", "2001:db8:200::/64", "[2001:db8:ffff::c]:8750", 1, later))}
	doneB()
	doneM()
	headers := x.headersFile()
	tracker, err := lab.LoadHeaders(headers)
	if err != nil {
		t.Fatal(err)
	}
	proof := []byte(mustRead(t, proofFile))
	accept := &evidence.Checker{Validators: []evidence.Validator{&evidence.Fake{}}}
	var urls []string
	for _, a := range []string{"[2001:db8:ffff::f1]:8801", "[2001:db8:ffff::f2]:8801"} {
		ln, err := net.Listen("tcp", a)
		if err != nil {
			t.Fatal(err)
		}
		h := rectest.NewHostEvidence(t, topic, proof, tracker, ln, accept)
		h.Must(recs...)
		urls = append(urls, h.URL)
	}

	// FRR: the upstream announces its own space and takes what the border
	// announces; the border announces only what the export permits.
	vtysh := func(n string, args ...string) (string, error) {
		return l.try(append([]string{"vtysh", "-N", n, "-d", "bgpd"}, args...)...)
	}
	writeFile(t, w+"/"+bdr+"/bgpd.conf", strings.Join([]string{"log file " + w + "/" + bdr + "/bgpd.log",
		"route-map BVPC-OUT permit 10", " match ipv6 address prefix-list bvpc-export",
		"router bgp 65536", " bgp router-id 192.0.2.1", " no bgp default ipv4-unicast", " no bgp network import-check",
		" neighbor " + upA + " remote-as 64496", " neighbor " + upA + " timers connect 1", " neighbor " + upA + " advertisement-interval 0",
		" address-family ipv6 unicast", "  neighbor " + upA + " activate", "  neighbor " + upA + " route-map BVPC-OUT out", " exit-address-family"}, "\n")+"\n")
	writeFile(t, w+"/"+up+"/bgpd.conf", strings.Join([]string{"log file " + w + "/" + up + "/bgpd.log",
		"route-map ANY permit 10",
		"router bgp 64496", " bgp router-id 192.0.2.2", " no bgp default ipv4-unicast", " no bgp network import-check",
		" neighbor " + bd + " remote-as 65536", " neighbor " + bd + " timers connect 1", " neighbor " + bd + " advertisement-interval 0",
		" address-family ipv6 unicast", "  network 2001:db8:f00::/40", "  neighbor " + bd + " activate",
		"  neighbor " + bd + " route-map ANY in", "  neighbor " + bd + " route-map ANY out", " exit-address-family"}, "\n")+"\n")
	for _, n := range []string{bdr, up} {
		writeFile(t, w+"/"+n+"/zebra.conf", "log file "+w+"/"+n+"/zebra.log\n")
		for _, d := range []string{"zebra", "bgpd"} {
			// A daemon keeps what it was given open: no pipe to wait on.
			c := exec.Command("ip", "netns", "exec", n, w+"/frrbin/"+d, "-d", "-N", n, "-u", "root", "-g", "root", "-f", w+"/"+n+"/"+d+".conf") //nolint:gosec // the test's own copy
			if err := c.Run(); err != nil {
				t.Fatalf("%s in %s: %v", d, n, err)
			}
		}
	}
	validators := []string{"-routinator", str(evConf["routinator"]), "-routinator-tals", str(evConf["routinator_tals"]),
		"-routinator-cache", str(evConf["routinator_cache"]), "-rpki-client", str(evConf["rpki_client"]),
		"-rpki-client-tal", str(evConf["rpki_client_tals"].([]any)[0]), "-rpki-client-cache", str(evConf["rpki_client_cache"])}
	export := func() string {
		args := []string{bvpc, "export", "bgp", "-topic", topic, "-topic-proof", proofFile, "-headers", headers,
			"-host", urls[0], "-host", urls[1], "-as", fmt.Sprint(as), "-out", w + "/" + bdr + "/export.conf"}
		out, err := l.try(append(args, validators...)...)
		if err != nil {
			t.Fatalf("bvpc export bgp: %v\n%s", err, out)
		}
		if out, err := vtysh(bdr, "-f", w+"/"+bdr+"/export.conf"); err != nil {
			t.Fatalf("apply the export: %v\n%s", err, out)
		}
		_, _ = vtysh(bdr, "-c", "clear bgp ipv6 unicast * soft out")
		return out
	}
	received := func(p string) bool {
		out, err := l.try("ip", "netns", "exec", up, "ip", "-6", "route", "show", p)
		return err == nil && strings.Contains(out, "proto bgp")
	}
	export()
	l.until("the upstream installs both exported prefixes", 60*time.Second, func() bool { return received(pB) && received(pM) })

	// The gateways.
	netw := func(tag, home, addr, host string) m {
		return m{"name": "inet", "topic": topic, "topic_proof": proofFile, "records": m{"hosts": urls, "every": "1s"}, "home": home,
			"state": filepath.Join(w, tag+"-state"), "vrf": "l97iv", "table": 1301, "device": "l97it", "address": addr,
			"attachments": []m{{"kind": "tun", "addresses": []string{host}}},
			"link":        m{"listen": "[2001:db8:ffff::" + tag + "]:8750", "retry": "1s"}}
	}
	cfg := func(tag, home, addr, host string) string {
		return x.write(tag+".json", m{"headers": headers, "max_age": 0, "evidence": evConf, "networks": []m{netw(tag, home, addr, host)}})
	}
	pBdr := l.spawn(bdr, nil, bin, "-config", cfg("b", bHome, "2001:db8:100::2", "2001:db8:100::10/128"), "-stats", "500ms")
	pMem := l.spawn(mem, nil, bin, "-config", cfg("c", mHome, "2001:db8:200::2", "2001:db8:200::10/128"), "-stats", "500ms")
	of := func(p *proc) map[string]float64 { return last(p.err.String(), "inet") }
	l.until("both gateways' VRFs", 60*time.Second, func() bool {
		_, e1 := l.try("ip", "netns", "exec", bdr, "ip", "link", "show", "l97iv")
		_, e2 := l.try("ip", "netns", "exec", mem, "ip", "link", "show", "l97iv")
		return e1 == nil && e2 == nil
	})
	// At the border's host: the network's VRF leaves for the upstream, and
	// what the upstream sends for the network's space enters the VRF.
	l.ns(bdr, "ip", "-6", "route", "add", "default", "via", upA, "dev", "eth1", "table", "1301")
	l.ns(bdr, "ip", "-6", "route", "add", pM, "dev", "l97iv")
	l.ns(bdr, "ip", "-6", "route", "add", pB, "dev", "l97iv")
	l.until("the member's default route through the border", 60*time.Second, func() bool {
		out, err := l.try("ip", "netns", "exec", mem, "ip", "-6", "route", "show", "table", "1301", "default")
		return err == nil && strings.Contains(out, "l97it")
	})

	ping := func(ns string, args ...string) error {
		_, err := l.try(append([]string{"ip", "netns", "exec", ns, "ping", "-6", "-c", "2", "-i", "0.3", "-W", "1"}, args...)...)
		return err
	}
	l.until("the member host reaches H through the border", 60*time.Second, func() bool {
		return ping(mem, "-I", "l97iv", hAddr) == nil
	})
	if err := ping(hh, "2001:db8:200::10"); err != nil {
		t.Fatalf("H does not reach the member host: %v", err)
	}
	l.until("the border's Internet counters", 10*time.Second, func() bool {
		return of(pBdr)["in_internet"] > 0 && of(pBdr)["out_internet"] > 0
	})
	t.Logf("border: in_internet %v out_internet %v; member: out_source %v in_source %v",
		of(pBdr)["in_internet"], of(pBdr)["out_internet"], of(pMem)["out_source"], of(pMem)["in_source"])

	// The border's evidence is revoked: the export stops announcing its
	// prefix, and every gateway drops its grant, and the Internet mark.
	mk("repo", filepath.Join(ev, "out"), "--revoke", "member")
	l.sh(holder, ev)
	revoked := time.Now()
	if out := export(); !strings.Contains(out, "revoked") {
		t.Logf("export after the revocation: %s", out)
	}
	l.until("the upstream drops the border's prefix", 60*time.Second, func() bool { return !received(pB) })
	l.until("data stops both ways", 60*time.Second, func() bool {
		return ping(mem, "-I", "l97iv", hAddr) != nil && ping(hh, "2001:db8:200::10") != nil
	})
	t.Logf("revoked: data stopped %.1f s after the revocation was synced", time.Since(revoked).Seconds())
	if out, err := l.try("ip", "netns", "exec", mem, "ip", "-6", "route", "show", "table", "1301", "default"); err == nil && strings.Contains(out, "l97it") {
		t.Fatalf("the member still holds a default route: %s", out)
	}
}

func mustRead(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p) //nolint:gosec // a test's file
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func writeFile(t *testing.T, p, s string) {
	t.Helper()
	if err := os.WriteFile(p, []byte(s), 0o600); err != nil {
		t.Fatal(err)
	}
}

// frame is kind 2 evidence: the binding and the RSC, each with its length.
func frame(binding, rsc string) []byte {
	out := binary.BigEndian.AppendUint16(nil, uint16(len(binding))) //nolint:gosec // small
	out = append(out, binding...)
	out = binary.BigEndian.AppendUint16(out, uint16(len(rsc))) //nolint:gosec // small
	return append(out, rsc...)
}

func str(v any) string { s, _ := v.(string); return s }
