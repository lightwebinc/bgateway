//go:build linux

package main

import (
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
)

// ipsecAcross has two hosts protect every packet between them, and checks
// that the packets cross both sites' gateways unchanged: sealed (ESP), signed
// and readable (ESP with no encryption), and signed with the packet's
// addresses under the signature too (AH). Each host refuses a packet that is
// not protected, or that was changed on the way. A control stream between the
// same two hosts, which the hosts exempt, crosses beside them.
func ipsecAcross(t *testing.T, l *nslab, ha, hb, a, b string) {
	t.Helper()
	const aead, auth, control = "0x000102030405060708090a0b0c0d0e0f10111213", "0x000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f", "7100"
	xfrm := func(ns string, args ...string) { t.Helper(); l.ns(ns, append([]string{"ip", "xfrm"}, args...)...) }
	clearAll := func() {
		for _, ns := range []string{ha, hb} {
			xfrm(ns, "policy", "flush")
			xfrm(ns, "state", "flush")
		}
	}
	// protect sets both directions at a host; spi keeps the cases apart.
	protect := func(ns, src, dst, proto string, spi int, algo ...string) {
		t.Helper()
		for i, d := range [][3]string{{src, dst, "out"}, {dst, src, "in"}} {
			n := spi
			if d[0] == b {
				n++
			}
			xfrm(ns, append([]string{"state", "add", "src", d[0], "dst", d[1], "proto", proto, "spi", strconv.Itoa(n), "mode", "transport", "replay-window", "32"}, algo...)...)
			xfrm(ns, "policy", "add", "src", d[0]+"/128", "dst", d[1]+"/128", "dir", d[2], "priority", "100",
				"tmpl", "proto", proto, "mode", "transport", "level", "required")
			for _, port := range [][]string{{"sport", control}, {"dport", control}} {
				xfrm(ns, append([]string{"policy", "add", "src", d[0] + "/128", "dst", d[1] + "/128", "proto", "tcp"}, append(port, "dir", d[2], "priority", strconv.Itoa(10+i))...)...)
			}
		}
	}
	// used is the packets each of a host's two associations has protected.
	lifetime := regexp.MustCompile(`lifetime current:\s+\d+\(bytes\), (\d+)\(packets\)`)
	used := func(ns string) (n []int) {
		for _, m := range lifetime.FindAllStringSubmatch(l.ns(ns, "ip", "-s", "xfrm", "state"), -1) {
			v, _ := strconv.Atoi(m[1])
			n = append(n, v)
		}
		return n
	}
	ping := func() error {
		_, err := l.try("ip", "netns", "exec", ha, "ping", "-6", "-c", "2", "-i", "0.2", "-W", "1", "-I", a, b)
		return err
	}
	echo := func(port, label string) {
		p := l.help(hb, "echo", "["+b+"]:"+port, "-", label)
		l.until("the "+label+" echo server", 10*time.Second, func() bool { return strings.Contains(p.out.String(), "ready") })
	}
	echo(control, "control")
	echo("7101", "protected")

	for i, c := range []struct {
		name, proto string
		algo, wrong []string
	}{
		{"ESP, sealed", "esp", []string{"aead", "rfc4106(gcm(aes))", aead, "128"}, []string{"aead", "rfc4106(gcm(aes))", aead[:41] + "f", "128"}},
		{"ESP, signed and readable", "esp", []string{"enc", "cipher_null", "", "auth-trunc", "hmac(sha256)", auth, "128"}, []string{"enc", "cipher_null", "", "auth-trunc", "hmac(sha256)", auth[:65] + "e", "128"}},
		{"AH", "ah", []string{"auth-trunc", "hmac(sha256)", auth, "128"}, []string{"auth-trunc", "hmac(sha256)", auth[:65] + "e", "128"}},
	} {
		spi := 0x1000 + 0x100*i
		protect(ha, a, b, c.proto, spi, c.algo...)
		if ping() == nil {
			t.Fatalf("%s: host b answered packets it holds no association for", c.name)
		}
		// Another key at host b: what arrives does not pass its check.
		protect(hb, b, a, c.proto, spi, c.wrong...)
		if ping() == nil {
			t.Fatalf("%s: packets under one key passed the check of another", c.name)
		}
		clearAll()

		protect(ha, a, b, c.proto, spi, c.algo...)
		protect(hb, b, a, c.proto, spi, c.algo...)
		if err := ping(); err != nil {
			t.Fatalf("%s: no answer across the two gateways: %v\n%s", c.name, err, l.ns(hb, "ip", "-s", "xfrm", "state"))
		}
		inside := l.help(ha, "tcp", "["+b+"]:7101", "-", a, "20", "3000", "0s")
		beside := l.help(ha, "tcp", "["+b+"]:"+control, "-", a, "20", "200", "10ms")
		for label, p := range map[string]*proc{"protected": inside, "control": beside} {
			if err := p.wait(60 * time.Second); err != nil || !strings.Contains(p.out.String(), "label "+label+"\n") || !strings.Contains(p.out.String(), "done 20") {
				t.Fatalf("%s: the %s stream: %v\n%s\n%s", c.name, label, err, p.out.String(), p.err.String())
			}
		}
		// 60,000 bytes each way in packets of 1,280 at most.
		ua, ub := used(ha), used(hb)
		for _, u := range [][]int{ua, ub} {
			if len(u) != 2 || u[0] < 45 || u[1] < 45 {
				t.Fatalf("%s: packets protected at a %v, at b %v: the stream did not go inside", c.name, ua, ub)
			}
		}
		t.Logf("%s: packets protected, per direction, at host a %v, at host b %v", c.name, ua, ub)
		clearAll()
	}
	if err := ping(); err != nil {
		t.Fatalf("after the protection was removed: %v", err)
	}
}
