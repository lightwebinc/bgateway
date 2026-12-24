//go:build linux

package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/records/rectest"
)

// The namespace test: real kernels' routing tables, TUN devices and 802.1Q
// sub-interfaces, in network namespaces of the test's own. It runs only
// when BGW_NETNS=1, and inside a user namespace (unshare -Urnm) unless it
// is root already, so it needs no privilege and leaves nothing on the
// host: every namespace, interface and table it makes lives in the
// namespaces that end with it. Everything it names starts with l97s3.
//
//	site a                      underlay                        site b
//	host ha --vlan 100-- gateway ga ===== 2001:db8:ffff::/64 ===== gateway gb1 --vlan 100-- host hb
//	                                                        \==== gateway gb2 --vlan 100--/
//
// Network blue: both sites, VLAN attachments, hosts behind the gateways;
// site b has two gateways. Network red: the same inner prefixes, TUN
// attachments, the gateway hosts themselves as its hosts, on ga and gb1
// beside blue.

const (
	envInner  = "BGW_NETNS_INNER"
	envBin    = "BGW_SITE_BIN"
	envHelper = "BGW_L97S3_HELPER"
	// envSource chooses where the networks' grants and routes come from in
	// the namespaces: "records" is overlay hosts, anything else the static
	// file.
	envSource = "BGW_NETNS_SOURCE"
)

// TestNetnsRecords is the namespace test with both networks built from
// records: two overlay hosts a network, on the underlay, hold the owner's
// grants and each gateway's route record, and every gateway reads them. It
// then adds what only records can do: a third site joins with no gateway
// restarted and is reached, and its route is withdrawn and stops carrying.
func TestNetnsRecords(t *testing.T) {
	if os.Getenv(envInner) == "1" {
		netnsInner(t)
		return
	}
	netnsOuter(t, "^TestNetnsRecords$", "records")
}

func TestNetns(t *testing.T) {
	if os.Getenv(envInner) == "1" {
		netnsInner(t)
		return
	}
	netnsOuter(t, "^TestNetns$", "static")
}

func netnsOuter(t *testing.T, name, source string) {
	if os.Getenv("BGW_NETNS") != "1" {
		t.Skip("set BGW_NETNS=1 to run the network namespace test (Linux, unshare and ip; no root needed where user namespaces are allowed)")
	}
	bin := filepath.Join(t.TempDir(), "bgw-site")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	how := "-Urnm"
	if os.Geteuid() == 0 {
		how = "-nm"
	}
	cmd := exec.Command("unshare", how, os.Args[0], "-test.run", name, "-test.v", "-test.timeout", "8m")
	cmd.Env = append(os.Environ(), envInner+"=1", envBin+"="+bin, envSource+"="+source)
	out, err := cmd.CombinedOutput()
	t.Logf("%s", out)
	if err != nil {
		t.Fatalf("the test inside the namespace: %v", err)
	}
}

// TestNetnsHelper is the small programs the namespace test runs inside its
// namespaces. It does nothing unless asked.
func TestNetnsHelper(t *testing.T) {
	a := strings.Split(os.Getenv(envHelper), " ")
	if a[0] == "" {
		t.Skip("a helper of TestNetns")
	}
	if err := helper(a); err != nil {
		fmt.Fprintln(os.Stderr, "helper:", err)
		os.Exit(1)
	}
	os.Exit(0)
}

// bind ties a socket to a device, when one is named.
func bind(dev string) func(string, string, syscall.RawConn) error {
	return func(_, _ string, c syscall.RawConn) error {
		if dev == "-" {
			return nil
		}
		var err error
		if e := c.Control(func(fd uintptr) {
			err = syscall.SetsockoptString(int(fd), syscall.SOL_SOCKET, syscall.SO_BINDTODEVICE, dev)
		}); e != nil {
			return e
		}
		return err
	}
}

func helper(a []string) error {
	switch a[0] {
	case "echo": // echo ADDR DEV LABEL: say LABEL, then echo
		ln, err := (&net.ListenConfig{Control: bind(a[2])}).Listen(context.Background(), "tcp", a[1])
		if err != nil {
			return err
		}
		fmt.Println("ready")
		for {
			c, err := ln.Accept()
			if err != nil {
				return err
			}
			go func() {
				defer c.Close()
				_, _ = io.WriteString(c, a[3]+"\n")
				_, _ = io.Copy(c, c)
			}()
		}
	case "tcp": // tcp ADDR DEV SRC CHUNKS SIZE GAP: print the label, then send and read back
		d := net.Dialer{Timeout: 20 * time.Second, Control: bind(a[2])}
		if a[3] != "-" {
			d.LocalAddr = &net.TCPAddr{IP: net.ParseIP(a[3])}
		}
		c, err := d.Dial("tcp", a[1])
		if err != nil {
			return err
		}
		defer c.Close()
		br := bufio.NewReader(c)
		label, err := br.ReadString('\n')
		if err != nil {
			return err
		}
		fmt.Print("label ", label)
		chunks, _ := strconv.Atoi(a[4])
		size, _ := strconv.Atoi(a[5])
		gap, _ := time.ParseDuration(a[6])
		for i := range chunks {
			out := make([]byte, size)
			_, _ = rand.Read(out)
			_ = c.SetDeadline(time.Now().Add(60 * time.Second))
			if _, err := c.Write(out); err != nil {
				return fmt.Errorf("chunk %d: %w", i, err)
			}
			in := make([]byte, size)
			if _, err := io.ReadFull(br, in); err != nil {
				return fmt.Errorf("chunk %d: %w", i, err)
			}
			if !bytes.Equal(in, out) {
				return fmt.Errorf("chunk %d came back changed", i)
			}
			time.Sleep(gap)
		}
		fmt.Println("done", chunks)
		return nil
	case "mrecv": // mrecv GROUP PORT DEV: join the group on DEV and print one datagram
		ifi, err := net.InterfaceByName(a[3])
		if err != nil {
			return err
		}
		pc, err := (&net.ListenConfig{Control: func(_, _ string, c syscall.RawConn) error {
			var err error
			if e := c.Control(func(fd uintptr) {
				if err = syscall.SetsockoptString(int(fd), syscall.SOL_SOCKET, syscall.SO_BINDTODEVICE, a[3]); err != nil {
					return
				}
				mreq := &syscall.IPv6Mreq{Interface: uint32(ifi.Index)}
				copy(mreq.Multiaddr[:], net.ParseIP(a[1]).To16())
				err = syscall.SetsockoptIPv6Mreq(int(fd), syscall.IPPROTO_IPV6, syscall.IPV6_JOIN_GROUP, mreq)
			}); e != nil {
				return e
			}
			return err
		}}).ListenPacket(context.Background(), "udp6", "[::]:"+a[2])
		if err != nil {
			return err
		}
		fmt.Println("ready")
		b := make([]byte, 2000)
		_ = pc.SetReadDeadline(time.Now().Add(60 * time.Second))
		n, from, err := pc.ReadFrom(b)
		if err != nil {
			return err
		}
		fmt.Printf("got %s from %s\n", b[:n], from.(*net.UDPAddr).IP)
		return nil
	case "get": // get URL FILE: fetch a URL into a file (TestPerf)
		return perfGet(a[1], a[2])
	case "connect": // connect ADDR: say whether a TCP connection opens
		c, err := net.DialTimeout("tcp", a[1], 2*time.Second)
		if err != nil {
			fmt.Printf("refused %v\n", err)
			return nil
		}
		c.Close()
		fmt.Println("connected")
		return nil
	case "msend": // msend SRC GROUP PORT DEV TEXT
		ifi, err := net.InterfaceByName(a[4])
		if err != nil {
			return err
		}
		d := net.Dialer{LocalAddr: &net.UDPAddr{IP: net.ParseIP(a[1])}, Control: func(_, _ string, c syscall.RawConn) error {
			var err error
			if e := c.Control(func(fd uintptr) {
				if err = syscall.SetsockoptString(int(fd), syscall.SOL_SOCKET, syscall.SO_BINDTODEVICE, a[4]); err != nil {
					return
				}
				err = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_IPV6, syscall.IPV6_MULTICAST_IF, ifi.Index)
			}); e != nil {
				return e
			}
			return err
		}}
		c, err := d.Dial("udp6", "["+a[2]+"]:"+a[3])
		if err != nil {
			return err
		}
		defer c.Close()
		_, err = c.Write([]byte(a[5]))
		return err
	}
	return fmt.Errorf("unknown helper %q", a[0])
}

// proc is a program running in a namespace.
type proc struct {
	cmd      *exec.Cmd
	out, err syncBuf
}

func (p *proc) wait(d time.Duration) error {
	done := make(chan error, 1)
	go func() { done <- p.cmd.Wait() }()
	select {
	case err := <-done:
		return err
	case <-time.After(d):
		_ = p.cmd.Process.Kill()
		return fmt.Errorf("still running after %s", d)
	}
}

type nslab struct {
	t     *testing.T
	procs []*proc
}

func (l *nslab) sh(args ...string) string {
	l.t.Helper()
	out, err := exec.Command(args[0], args[1:]...).CombinedOutput()
	if err != nil {
		l.t.Fatalf("%s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return string(out)
}

// try runs a command that may fail.
func (l *nslab) try(args ...string) (string, error) {
	out, err := exec.Command(args[0], args[1:]...).CombinedOutput()
	return string(out), err
}

func (l *nslab) ns(name string, args ...string) string {
	l.t.Helper()
	return l.sh(append([]string{"ip", "netns", "exec", name}, args...)...)
}

// spawn starts a program in a namespace.
func (l *nslab) spawn(ns string, env []string, args ...string) *proc {
	l.t.Helper()
	p := &proc{cmd: exec.Command("ip", append([]string{"netns", "exec", ns}, args...)...)}
	p.cmd.Stdout, p.cmd.Stderr = &p.out, &p.err
	p.cmd.Env = append(os.Environ(), env...)
	if err := p.cmd.Start(); err != nil {
		l.t.Fatal(err)
	}
	l.procs = append(l.procs, p)
	return p
}

func (l *nslab) help(ns string, args ...string) *proc {
	l.t.Helper()
	return l.spawn(ns, []string{envHelper + "=" + strings.Join(args, " ")}, os.Args[0], "-test.run", "^TestNetnsHelper$")
}

func (l *nslab) until(what string, d time.Duration, ok func() bool) {
	l.t.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
		if ok() {
			return
		}
	}
	for _, p := range l.procs {
		out := p.out.String()
		if len(out) > 2000 {
			out = out[len(out)-2000:]
		}
		l.t.Logf("%v:\n%s\n%s", p.cmd.Args, out, p.err.String())
	}
	l.t.Fatalf("timed out waiting for %s", what)
}

// last is the newest counters line a gateway wrote for a network.
func last(text, network string) map[string]float64 {
	var out map[string]float64
	for _, line := range strings.Split(text, "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) != nil || m["network"] != network {
			continue
		}
		out = map[string]float64{}
		for k, v := range m {
			if f, ok := v.(float64); ok {
				out[k] = f
			}
		}
	}
	return out
}

func netnsInner(t *testing.T) {
	l := &nslab{t: t}
	bin := os.Getenv(envBin)
	l.sh("mount", "-t", "tmpfs", "tmpfs", "/run")
	l.sh("ip", "link", "set", "lo", "up")
	fromRecords := os.Getenv(envSource) == "records"
	const ga, gb1, gb2, gc, ha, hb = "l97s3ga", "l97s3gb1", "l97s3gb2", "l97s3gc", "l97s3ha", "l97s3hb"
	all := []string{ga, gb1, gb2, gc, ha, hb}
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
		for _, br := range []string{"l97s3u", "l97s3la", "l97s3lb"} {
			_, _ = l.try("ip", "link", "del", br)
		}
	})
	for _, n := range all {
		l.sh("ip", "netns", "add", n)
		l.ns(n, "ip", "link", "set", "lo", "up")
	}
	for _, br := range []string{"l97s3u", "l97s3la", "l97s3lb"} {
		l.sh("ip", "link", "add", br, "type", "bridge")
		l.sh("ip", "link", "set", br, "up")
	}
	// wire joins a namespace's interface to a bridge.
	wire := func(bridge, port, ns, name string) {
		l.sh("ip", "link", "add", port, "type", "veth", "peer", "name", name, "netns", ns)
		l.sh("ip", "link", "set", port, "master", bridge, "up")
		l.ns(ns, "ip", "link", "set", name, "up")
	}
	for i, g := range []string{ga, gb1, gb2, gc} {
		tag := []string{"a", "b1", "b2", "c"}[i]
		wire("l97s3u", "l97s3u"+tag, g, "up0")
		l.ns(g, "ip", "-6", "addr", "add", "2001:db8:ffff::"+tag+"/64", "dev", "up0", "nodad")
		if g != gc { // the third site's host is its gateway host: no trunk
			wire(map[string]string{ga: "l97s3la", gb1: "l97s3lb", gb2: "l97s3lb"}[g], "l97s3t"+tag, g, "trk0")
		}
		l.ns(g, "sysctl", "-qw", "net.ipv6.conf.all.forwarding=1")
	}
	// The overlay hosts are on the underlay, at two addresses of its bridge.
	for _, h := range []string{"f1", "f2"} {
		l.sh("ip", "-6", "addr", "add", "2001:db8:ffff::"+h+"/64", "dev", "l97s3u", "nodad")
	}
	host := func(ns, bridge, port, addr, via string) {
		wire(bridge, port, ns, "eth0")
		l.ns(ns, "ip", "link", "add", "link", "eth0", "name", "eth0.100", "type", "vlan", "id", "100")
		l.ns(ns, "ip", "link", "set", "eth0.100", "up")
		l.ns(ns, "ip", "-6", "addr", "add", addr+"/64", "dev", "eth0.100", "nodad")
		l.ns(ns, "ip", "-6", "route", "add", "default", "via", via)
	}
	host(ha, "l97s3la", "l97s3xa", "2001:db8:a::10", "2001:db8:a::1")
	host(hb, "l97s3lb", "l97s3xb", "2001:db8:b::10", "2001:db8:b::1")

	// Standing back is off unless a network is given bytes to keep: the
	// run on records gives red some, the run on static files gives none.
	standing := os.Getenv(envSource) == "records"

	// The chain, the homes, the two networks and their static files.
	x := newFixture(t)
	aBlue, idABlue := x.home("a-blue", 1000, 2)
	b1Blue, idB1Blue := x.home("b1-blue", 1000, 2)
	b2Blue, idB2Blue := x.home("b2-blue", 1000, 2)
	aRed, idARed := x.home("a-red", 200, 1)
	b1Red, idB1Red := x.home("b1-red", 200, 1)
	b2Red, idB2Red := x.home("b2-red", 200, 1)
	blue, blueProof := x.topic(aBlue, 0)
	red, redProof := x.topic(aRed, 0)
	const pa, pb = "2001:db8:a::/64", "2001:db8:b::/64"
	// On red, site b's second gateway routes a prefix of its own inside the
	// site's grant: the two gateways are of one site, and red's unicast
	// tests keep to the first.
	const pb2 = "2001:db8:b:1::/64"
	// Where a network's grants and routes come from: the key and value a
	// network's configuration names its source by.
	blueKey, redKey := "grants", "grants"
	var blueSource, redSource any
	var blueHosts []*rectest.Host
	var blueID [32]byte
	var grantC, routeC, withdrawC []byte
	var cBlue string
	var headers string
	if fromRecords {
		cBlue, _ = x.home("c-blue", 1000, 2)
		// Every carrier is made before the gateways start: a home is used
		// by one program at a time. The owner of each network is site a's
		// gateway there.
		later := time.Now().Add(time.Hour)
		type signed struct {
			home, site, locator string
			route               string // the prefix it routes; empty is the site's /64
			p                   *rectest.Party
			done                func()
		}
		var opened []*signed
		carriers := func(network [32]byte, port string, clearTopic bool, gws ...*signed) [][]byte {
			var out [][]byte
			for _, g := range gws {
				g.p, g.done = x.signer(g.home)
				opened = append(opened, g)
			}
			owner := gws[0].p
			// The network record: red's owner allows packets on the topic,
			// blue's does not.
			out = append(out, owner.Carry(t, rectest.Network(network, 1280, 3600, clearTopic, 1, later)))
			for _, g := range gws {
				route := g.route
				if route == "" {
					route = "2001:db8:" + g.site + "::/64"
				}
				out = append(out, owner.Carry(t, rectest.Grant(network, g.p.ID, "2001:db8:"+g.site+"::/48", 64, 1, later)),
					g.p.Carry(t, rectest.Route(network, g.p.ID, g.site, route, "[2001:db8:ffff::"+g.locator+"]:"+port, 1, later)))
			}
			return out
		}
		blueID = objfmt.TopicID(blue)
		c := &signed{home: cBlue, site: "c", locator: "c"}
		blueRecs := carriers(blueID, "8750", false, &signed{home: aBlue, site: "a", locator: "a"}, &signed{home: b1Blue, site: "b", locator: "b1"},
			&signed{home: b2Blue, site: "b", locator: "b2"}, c)
		// The third site's records are published later, and its route then
		// withdrawn: a higher sequence that has already expired.
		grantC, routeC = blueRecs[7], blueRecs[8]
		blueRecs = blueRecs[:7]
		withdrawC = c.p.Carry(t, rectest.Route(blueID, c.p.ID, "c", "2001:db8:c::/64", "[2001:db8:ffff::c]:8750", 2, time.Now().Add(-time.Minute)))
		redRecs := carriers(objfmt.TopicID(red), "8751", true, &signed{home: aRed, site: "a", locator: "a"}, &signed{home: b1Red, site: "b", locator: "b1"},
			&signed{home: b2Red, site: "b", locator: "b2", route: pb2})
		for _, g := range opened {
			g.done()
		}
		headers = x.headersFile()
		listen := func(addr string) net.Listener {
			ln, err := net.Listen("tcp", addr)
			if err != nil {
				t.Fatal(err)
			}
			return ln
		}
		blueHosts = x.hosts(2, blue, blueProof, headers, listen("[2001:db8:ffff::f1]:8801"), listen("[2001:db8:ffff::f2]:8801"))
		redHosts := x.hosts(2, red, redProof, headers, listen("[2001:db8:ffff::f1]:8802"), listen("[2001:db8:ffff::f2]:8802"))
		for i := range 2 {
			blueHosts[i].Must(blueRecs...)
			redHosts[i].Must(redRecs...)
		}
		blueKey, blueSource = "records", m{"hosts": []string{blueHosts[0].URL, blueHosts[1].URL}, "every": "1s"}
		redKey, redSource = "records", m{"hosts": []string{redHosts[0].URL, redHosts[1].URL}, "every": "1s"}
	} else {
		headers = x.headersFile()
		blueSource = x.sign(aBlue, blue, "blue.grants", table(1,
			member{idABlue, "a", "2001:db8:a::/48", pa, "[2001:db8:ffff::a]:8750"},
			member{idB1Blue, "b", "2001:db8:b::/48", pb, "[2001:db8:ffff::b1]:8750"},
			member{idB2Blue, "b", "2001:db8:b::/48", pb, "[2001:db8:ffff::b2]:8750"}))
		redSource = x.sign(aRed, red, "red.grants", table(1,
			member{idARed, "a", "2001:db8:a::/48", pa, "[2001:db8:ffff::a]:8751"},
			member{idB1Red, "b", "2001:db8:b::/48", pb, "[2001:db8:ffff::b1]:8751"},
			member{idB2Red, "b", "2001:db8:b::/48", pb2, "[2001:db8:ffff::b2]:8751"}))
	}
	blueNet := func(tag, home, addr, lan string, deviceMTU int) m {
		n := m{"name": "blue", "topic": blue, "topic_proof": blueProof, blueKey: blueSource, "home": home, "state": filepath.Join(x.dir, tag+"-blue-state"),
			"vrf": "l97s3vb", "table": 1101, "device": "l97s3tb", "address": addr, "device_mtu": deviceMTU,
			"attachments": []m{{"kind": "vlan", "parent": "trk0", "vlan": 100, "addresses": []string{lan}}},
			"link":        m{"listen": "[2001:db8:ffff::" + tag + "]:8750", "retry": "1s"}}
		if fromRecords {
			// The control topic's records are brought here.
			n["plane"] = m{"deliver": "[2001:db8:ffff::" + tag + "]:8760"}
		}
		return n
	}
	redNet := func(tag string, others []string, home, addr, hostAddr string) m {
		copies := make([]string, len(others))
		for i, o := range others {
			copies[i] = "[2001:db8:ffff::" + o + "]:8761"
		}
		n := m{"name": "red", "topic": red, "topic_proof": redProof, redKey: redSource, "home": home, "state": filepath.Join(x.dir, tag+"-red-state"),
			"vrf": "l97s3vr", "table": 1102, "device": "l97s3tr", "address": addr,
			"attachments": []m{{"kind": "tun", "addresses": []string{hostAddr}}},
			"link":        m{"listen": "[2001:db8:ffff::" + tag + "]:8751", "retry": "1s"},
			"plane":       m{"topic": "tm_l97s3_red", "deliver": "[2001:db8:ffff::" + tag + "]:8761", "copies": copies}}
		if standing {
			n["bounds"] = m{"standby_bytes": 3932160}
		}
		return n
	}
	conf := func(name string, nets ...m) string {
		return x.write(name+".json", m{"headers": headers, "max_age": 0, "networks": nets, "meter": m{"listen": "127.0.0.1:9751", "period": "1s"}})
	}
	// At ga the blue device is larger than the network's limit, so an
	// oversize packet reaches the gateway and the gateway answers it.
	cfgA := conf("ga", blueNet("a", aBlue, "2001:db8:a::2", "2001:db8:a::1/64", 9000), redNet("a", []string{"b1", "b2"}, aRed, "2001:db8:a::2", "2001:db8:a::10/128"))
	cfgB1 := conf("gb1", blueNet("b1", b1Blue, "2001:db8:b::2", "2001:db8:b::1/64", 1280), redNet("b1", []string{"a"}, b1Red, "2001:db8:b::2", "2001:db8:b::10/128"))
	cfgB2 := conf("gb2", blueNet("b2", b2Blue, "2001:db8:b::4", "2001:db8:b::3/64", 1280), redNet("b2", []string{"a"}, b2Red, "2001:db8:b:1::2", "2001:db8:b:1::10/128"))
	gate := func(ns, cfg string) *proc { return l.spawn(ns, nil, bin, "-config", cfg, "-stats", "300ms") }
	pA, pB1, pB2 := gate(ga, cfgA), gate(gb1, cfgB1), gate(gb2, cfgB2)

	// Ping across blue, host to host, through the VLAN attachments.
	l.until("a ping from host a to host b on blue", 40*time.Second, func() bool {
		_, err := l.try("ip", "netns", "exec", ha, "ping", "-6", "-c", "1", "-W", "1", "2001:db8:b::10")
		return err == nil
	})
	l.until("links from ga to both gateways of site b", 20*time.Second, func() bool { return last(pA.err.String(), "blue")["links_up"] == 2 })
	l.ns(ha, "ping", "-6", "-c", "3", "-i", "0.2", "-W", "2", "2001:db8:b::10")

	// Each gateway holds one table per network, and the other site's
	// prefix in each, through that network's own device.
	for vrf, dev := range map[string]string{"l97s3vb": "l97s3tb", "l97s3vr": "l97s3tr"} {
		routes := l.ns(ga, "ip", "-6", "route", "show", "vrf", vrf)
		if !strings.Contains(routes, "2001:db8:b::/64 dev "+dev+" proto 201") {
			t.Fatalf("table of %s:\n%s", vrf, routes)
		}
	}

	// A TCP stream on blue between the hosts, and one on red between the
	// gateway hosts, to the same address: each network answers as itself.
	l.help(hb, "echo", "[2001:db8:b::10]:7000", "-", "blue")
	l.help(gb1, "echo", "[2001:db8:b::10]:7000", "l97s3vr", "red")
	ready := func() bool {
		n := 0
		for _, p := range l.procs {
			if strings.Contains(p.out.String(), "ready") {
				n++
			}
		}
		return n >= 2
	}
	l.until("the echo servers", 10*time.Second, ready)
	stream := func(ns, dev, src, want string, chunks, size int, gap string) *proc {
		return l.help(ns, "tcp", "[2001:db8:b::10]:7000", dev, src, strconv.Itoa(chunks), strconv.Itoa(size), gap)
	}
	sb, sr := stream(ha, "-", "-", "blue", 20, 3000, "0s"), stream(ga, "l97s3vr", "2001:db8:a::10", "red", 20, 3000, "0s")
	for want, p := range map[string]*proc{"blue": sb, "red": sr} {
		if err := p.wait(60 * time.Second); err != nil || !strings.Contains(p.out.String(), "label "+want+"\n") || !strings.Contains(p.out.String(), "done 20") {
			t.Fatalf("the %s stream: %v\n%s\n%s\nga: %s", want, err, p.out.String(), p.err.String(), pA.err.String())
		}
	}
	l.ns(ga, "ping", "-6", "-c", "2", "-i", "0.2", "-W", "2", "-I", "l97s3vr", "2001:db8:b::10")

	// A UDP group on red, across the topic, sealed to the members. Site b
	// has two gateways on red. With standing back on they hold a link that
	// carries nothing, and one of them, and one only, delivers the group to
	// the site. With it off there is no such link and both deliver.
	redOf := func(p *proc) map[string]float64 { return last(p.err.String(), "red") }
	if standing {
		l.until("the link between site b's two gateways on red", 30*time.Second, func() bool {
			return redOf(pB1)["site_links_up"] == 1 && redOf(pB2)["site_links_up"] == 1
		})
		if f1, f2 := redOf(pB1)["forwarder"], redOf(pB2)["forwarder"]; f1+f2 != 1 || redOf(pA)["site_links"] != 0 || redOf(pA)["forwarder"] != 1 {
			t.Fatalf("red's forwarder at site b: gb1 %v, gb2 %v; ga: %v", f1, f2, redOf(pA))
		}
	} else if s1, s2 := redOf(pB1), redOf(pB2); s1["site_links"] != 0 || s2["site_links"] != 0 || s1["forwarder"] != 1 || s2["forwarder"] != 1 {
		t.Fatalf("red at site b with standing back off: gb1 %v, gb2 %v", s1, s2)
	}
	fwdP, idleP, fwdNS := pB1, pB2, gb1
	if redOf(pB2)["forwarder"] == 1 {
		fwdP, idleP, fwdNS = pB2, pB1, gb2
	}
	rx := l.help(fwdNS, "mrecv", "ff15::97", "7001", "l97s3tr")
	l.until("the group's receiver", 10*time.Second, func() bool { return strings.Contains(rx.out.String(), "ready") })
	l.until("a datagram for the group", 20*time.Second, func() bool {
		_ = l.help(ga, "msend", "2001:db8:a::10", "ff15::97", "7001", "l97s3tr", "hello-group").wait(5 * time.Second)
		return strings.Contains(rx.out.String(), "got hello-group from 2001:db8:a::10")
	})
	// Forty datagrams more: each is checked at both gateways, delivered by
	// the forwarder and left to it by the other.
	settled := func() (float64, float64, float64, float64) {
		var was [4]float64
		for {
			time.Sleep(700 * time.Millisecond)
			f, i := redOf(fwdP), redOf(idleP)
			now := [4]float64{f["in_delivered"], f["topic_not_forwarder"], i["in_delivered"], i["topic_not_forwarder"]}
			if now == was {
				return now[0], now[1], now[2], now[3]
			}
			was = now
		}
	}
	fd0, fn0, id0, in0 := settled()
	for i := range 40 {
		if err := l.help(ga, "msend", "2001:db8:a::10", "ff15::97", "7001", "l97s3tr", "group-"+strconv.Itoa(i)).wait(5 * time.Second); err != nil {
			t.Fatal(err)
		}
	}
	l.until("forty datagrams at both gateways of site b", 20*time.Second, func() bool {
		f, i := redOf(fwdP), redOf(idleP)
		return f["in_delivered"]+f["topic_not_forwarder"]-fd0-fn0 == 40 && i["in_delivered"]+i["topic_not_forwarder"]-id0-in0 == 40
	})
	fd1, fn1, id1, in1 := settled()
	if !standing {
		// Both deliver every datagram: the site sees each twice, and
		// neither spends a stamp on the other.
		if fd1-fd0 != 40 || id1-id0 != 40 || fn1 != fn0 || in1 != in0 || redOf(fwdP)["site_states_sent"] != 0 || redOf(idleP)["site_states_sent"] != 0 {
			t.Fatalf("40 datagrams for a group at a site with two gateways that do not stand back: one delivered %v and left %v, the other delivered %v and left %v",
				fd1-fd0, fn1-fn0, id1-id0, in1-in0)
		}
	} else if fd1-fd0 != 40 || fn1 != fn0 || id1 != id0 || in1-in0 != 40 {
		t.Fatalf("40 datagrams for a group at a site with two gateways: the forwarder delivered %v and left %v, the other delivered %v and left %v",
			fd1-fd0, fn1-fn0, id1-id0, in1-in0)
	}
	if f, i := redOf(fwdP), redOf(idleP); f["topic_own_site"] != 0 || i["topic_own_site"] != 0 || f["site_link_packets"] != 0 || i["site_link_packets"] != 0 {
		t.Fatalf("site b on red: %v\n%v", f, i)
	}

	// A tenant does not reach the gateway host outside its network: an
	// address of the host's own routing domain (where the gateway's link
	// listener is) answers no echo and takes no connection.
	if out, err := l.try("ip", "netns", "exec", ha, "ping", "-6", "-c", "1", "-W", "1", "2001:db8:ffff::a"); err == nil {
		t.Fatalf("a tenant host reached the gateway host's own address:\n%s", out)
	}
	cp := l.help(ha, "connect", "[2001:db8:ffff::a]:8750")
	if err := cp.wait(10 * time.Second); err != nil || !strings.Contains(cp.out.String(), "refused") {
		t.Fatalf("a tenant host and the gateway's link listener: %v %s %s", err, cp.out.String(), cp.err.String())
	}
	if out := l.ns(ga, "sysctl", "-n", "net.ipv4.tcp_l3mdev_accept"); strings.TrimSpace(out) != "0" {
		t.Fatalf("tcp_l3mdev_accept is %s here: the check above says nothing", out)
	}

	// A source outside the gateway's grant does not cross.
	l.ns(ha, "ip", "-6", "addr", "add", "2001:db8:f::10/128", "dev", "eth0.100", "nodad")
	if out, err := l.try("ip", "netns", "exec", ha, "ping", "-6", "-c", "2", "-i", "0.2", "-W", "1", "-I", "2001:db8:f::10", "2001:db8:b::10"); err == nil {
		t.Fatalf("a source outside the grant was answered:\n%s", out)
	}
	l.until("the refused source to be counted", 5*time.Second, func() bool { return last(pA.err.String(), "blue")["out_source"] >= 2 })

	// An oversize packet gets the standard answer from the gateway, and
	// the host then fits its packets to the network's limit. The stream
	// above has already drawn the answer (its segments were cut for the
	// host's 1500), so the host holds the limit for this destination.
	_, _ = l.try("ip", "netns", "exec", ha, "ping", "-6", "-c", "1", "-W", "2", "-s", "1400", "-M", "do", "2001:db8:b::10")
	if out := l.ns(ha, "ip", "-6", "route", "get", "2001:db8:b::10"); !strings.Contains(out, "mtu 1280") {
		t.Fatalf("host a did not learn the network's limit from the gateway:\n%s", out)
	}
	l.until("the answer to be counted", 5*time.Second, func() bool { return last(pA.err.String(), "blue")["out_too_big"] >= 1 })
	l.ns(ha, "ping", "-6", "-c", "2", "-i", "0.2", "-W", "2", "-s", "1400", "2001:db8:b::10")

	if fromRecords {
		// A third site joins, with no gateway restarted. Nothing reaches it
		// before its records are published.
		target := "2001:db8:c::10"
		ping := func() bool {
			// From host a's address inside its site's grant: it holds
			// another since the refused-source check above.
			_, err := l.try("ip", "netns", "exec", ha, "ping", "-6", "-c", "1", "-W", "1", "-I", "2001:db8:a::10", target)
			return err == nil
		}
		if ping() {
			t.Fatal("the third site was reached before it joined")
		}
		blueHosts[0].Must(grantC, routeC)
		blueHosts[1].Must(grantC, routeC)
		joined := time.Now()
		cNet := blueNet("c", cBlue, "2001:db8:c::2", "", 1280)
		cNet["attachments"] = []m{{"kind": "tun", "addresses": []string{target + "/128"}}}
		pC := gate(gc, conf("gc", cNet))
		// ga hears of it on the control topic; the others ask their hosts.
		deliver(t, "[2001:db8:ffff::a]:8760", rectest.Delivery(t, blueID, grantC), rectest.Delivery(t, blueID, routeC))
		l.until("a ping from host a to the third site", 40*time.Second, ping)
		t.Logf("host a reached the third site %s after its records were published", time.Since(joined).Round(10*time.Millisecond))
		l.until("a ping from host b to the third site", 40*time.Second, func() bool {
			_, err := l.try("ip", "netns", "exec", hb, "ping", "-6", "-c", "1", "-W", "1", target)
			return err == nil
		})
		// The same gateways, never started again: each made one link more.
		l.until("ga to count the new link", 10*time.Second, func() bool { return last(pA.err.String(), "blue")["links_up"] == 3 })
		if ab := last(pA.err.String(), "blue"); ab["links_added"] != 1 || ab["links_removed"] != 0 || ab["records_taken_topic"] != 2 || ab["records_generation"] < 2 {
			t.Fatalf("ga after the third site joined: %v", ab)
		}
		// Its route is withdrawn at the hosts and stops carrying.
		blueHosts[0].Must(withdrawC)
		blueHosts[1].Must(withdrawC)
		withdrawn := time.Now()
		l.until("the withdrawn route to stop carrying", 30*time.Second, func() bool { return !ping() })
		t.Logf("the withdrawn route stopped carrying %s after it was withdrawn at the hosts (asked every 1s; a ping waits 1s)", time.Since(withdrawn).Round(10*time.Millisecond))
		l.until("ga to end the link", 10*time.Second, func() bool { return last(pA.err.String(), "blue")["links_removed"] == 1 })
		if routes := l.ns(ga, "ip", "-6", "route", "show", "vrf", "l97s3vb"); strings.Contains(routes, "2001:db8:c::/64") || !strings.Contains(routes, "2001:db8:b::/64 dev l97s3tb") {
			t.Fatalf("ga's table after the withdrawal:\n%s", routes)
		}
		l.ns(ha, "ping", "-6", "-c", "2", "-i", "0.2", "-W", "2", "2001:db8:b::10")
		_ = pC.cmd.Process.Signal(syscall.SIGTERM)
		if err := pC.wait(20 * time.Second); err != nil {
			t.Fatalf("%v: %v\n%s", pC.cmd.Args, err, pC.err.String())
		}
	}

	// Two gateways, one site. Ten flows from host a: both gateways of site
	// b carry some. Then one is killed, the site sends its traffic by the
	// other (as its routing would), and every flow goes on.
	var flows []*proc
	for range 10 {
		flows = append(flows, stream(ha, "-", "-", "blue", 15, 200, "300ms"))
	}
	l.until("both gateways of site b to carry flows", 20*time.Second, func() bool {
		return last(pB1.err.String(), "blue")["in_delivered"] > 0 && last(pB2.err.String(), "blue")["in_delivered"] > 0
	})
	time.Sleep(time.Second)
	b1Before, b2Before := last(pB1.err.String(), "blue")["in_delivered"], last(pB2.err.String(), "blue")["in_delivered"]
	if err := pB1.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_, _ = pB1.cmd.Process.Wait()
	l.ns(hb, "ip", "-6", "route", "replace", "default", "via", "2001:db8:b::3")
	for i, p := range flows {
		if err := p.wait(90 * time.Second); err != nil || !strings.Contains(p.out.String(), "done 15") {
			t.Fatalf("flow %d did not survive the gateway's end: %v\n%s\n%s\nga: %s", i, err, p.out.String(), p.err.String(), pA.err.String())
		}
	}
	t.Logf("before one gateway of site b was killed it had delivered %v packets and the other %v", b1Before, b2Before)
	// On red the gateway left is the site's forwarder at once, whichever
	// of the two it was before: the link with the killed one is down.
	l.until("gb2 to deliver red's group after gb1 was killed", 30*time.Second, func() bool {
		before := redOf(pB2)["in_delivered"]
		_ = l.help(ga, "msend", "2001:db8:a::10", "ff15::97", "7001", "l97s3tr", "after-the-kill").wait(5 * time.Second)
		time.Sleep(700 * time.Millisecond)
		s := redOf(pB2)
		return s["forwarder"] == 1 && s["site_links_up"] == 0 && s["in_delivered"] > before
	})

	// The killed gateway starts again over what it left: its marked VLAN
	// sub-interface is taken over, its VRFs are used as found.
	if left := l.ns(gb1, "ip", "-d", "link", "show", "dev", "trk0.100"); !strings.Contains(left, "alias bgw-site:trk0.100") {
		t.Fatalf("the killed gateway's sub-interface carries no mark:\n%s", left)
	}
	pB1 = gate(gb1, cfgB1)
	l.until("the killed gateway to come back", 30*time.Second, func() bool { return last(pB1.err.String(), "blue")["links_up"] >= 1 })
	_ = pB1.cmd.Process.Signal(syscall.SIGTERM)
	if err := pB1.wait(20 * time.Second); err != nil {
		t.Fatalf("%v: %v\n%s", pB1.cmd.Args, err, pB1.err.String())
	}
	after := l.ns(gb1, "ip", "-o", "link", "show")
	if strings.Contains(after, "trk0.100") || !strings.Contains(after, "l97s3vb") {
		t.Fatalf("after the restarted gateway stopped (its sub-interface goes, the VRF it found stays):\n%s", after)
	}

	// A clean stop takes back everything the gateway made.
	for _, p := range []*proc{pA, pB2} {
		_ = p.cmd.Process.Signal(syscall.SIGTERM)
		if err := p.wait(20 * time.Second); err != nil {
			t.Fatalf("%v: %v\n%s", p.cmd.Args, err, p.err.String())
		}
	}
	ab, ar, b2 := last(pA.out.String(), "blue"), last(pA.out.String(), "red"), last(pB2.out.String(), "blue")
	t.Logf("ga blue: %v\nga red: %v\ngb2 blue: %v", ab, ar, b2)
	switch {
	case ab == nil || ar == nil || b2 == nil:
		t.Fatalf("no counters on exit:\n%s\n%s", pA.out.String(), pB2.out.String())
	case ab["out_source"] < 2 || ab["out_too_big"] < 1 || ab["out_unicast"] == 0 || ab["in_delivered"] == 0:
		t.Fatalf("ga blue: %v", ab)
	case ab["out_topic"] != 0 || ab["in_source"] != 0 || ab["link_double_use"] != 0:
		t.Fatalf("ga blue: %v", ab)
	case ar["handovers_sent"] == 0 || ar["link_handovers"] == 0 || ar["topic_closed"] != 0 || ar["topic_refused_unopened"] != 0:
		t.Fatalf("red's topic was not sealed: %v", ar)
	case ar["out_topic"] == 0 || ar["out_unicast"] == 0 || ar["in_delivered"] == 0 || ar["in_source"] != 0:
		t.Fatalf("ga red: %v", ar)
	case b2["in_delivered"] <= b2Before:
		t.Fatalf("gb2 delivered nothing after gb1 was killed: %v", b2)
	}
	// The two meters of each direction of the blue link between ga and
	// gb2 agree: what one sent is what the other received.
	meters := func(out string) map[string][2]float64 {
		got := map[string][2]float64{}
		for _, line := range strings.Split(out, "\n") {
			var v map[string]any
			if json.Unmarshal([]byte(line), &v) != nil || v["meter_link"] == nil || v["on"] != "blue" {
				continue
			}
			got[v["meter_link"].(string)] = [2]float64{v["bytes"].(float64), v["packets"].(float64)}
		}
		return got
	}
	ma, mb2 := meters(pA.out.String()), meters(pB2.out.String())
	shared := 0
	for id, at := range mb2 {
		if _, both := ma[id]; !both && fromRecords {
			continue // gb2's link with the third site, which came and went
		}
		if ma[id] != at || at[1] == 0 {
			t.Errorf("link %s: ga metered %v, gb2 %v", id, ma[id], at)
		}
		shared++
	}
	if shared != 2 {
		t.Errorf("gb2 meters %d links on blue, want 2: %v", shared, mb2)
	}
	t.Logf("blue link meters at ga: %v; at gb2: %v", ma, mb2)

	links := l.ns(ga, "ip", "-o", "link", "show")
	for _, gone := range []string{"l97s3vb", "l97s3vr", "l97s3tb", "l97s3tr", "trk0.100"} {
		if strings.Contains(links, gone) {
			t.Errorf("%s is still there after the gateway stopped:\n%s", gone, links)
		}
	}
	for _, table := range []string{"1101", "1102"} {
		if out, _ := l.try("ip", "netns", "exec", ga, "ip", "-6", "route", "show", "table", table); strings.TrimSpace(out) != "" && !strings.Contains(out, "does not exist") {
			t.Errorf("table %s is not empty after the gateway stopped:\n%s", table, out)
		}
	}
}
