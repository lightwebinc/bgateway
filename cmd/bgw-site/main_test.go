package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bcommon/publish"

	"github.com/lightwebinc/bgateway/internal/fakenode"
	"github.com/lightwebinc/bgateway/internal/policy/packet"
	"github.com/lightwebinc/bgateway/internal/realtree"
	"github.com/lightwebinc/bgateway/internal/site"
	"github.com/lightwebinc/shard-common/objfmt"
)

// fixture is a lab chain and the homes and files made on it.
type fixture struct {
	t       *testing.T
	f       *fakenode.Node
	node    realtree.Node
	dir     string
	headers []string
	key     byte
	// recHeight is the height of the last block made for a sheet of record
	// stamps: blocks of the test's own, below the lab chain's.
	recHeight uint32
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := fakenode.New(t, 1000, 3)
	f.Auth = "lab:secret"
	f.AutoMine = true
	return &fixture{t: t, f: f, dir: t.TempDir(), node: realtree.Node{
		RPC:     &nodeapi.RPC{URL: f.RPCURL(), User: "lab", Pass: "secret", ID: "bgateway"},
		Asset:   &nodeapi.Asset{Base: f.AssetURL()},
		Settler: &publish.Arcade{Base: f.ArcadeURL(), Poll: 10 * time.Millisecond, Verdict: 200 * time.Millisecond},
	}}
}

// home makes a lab home with sheets of outputs stamps each and returns its
// directory and identity.
func (x *fixture) home(name string, outputs, sheets int) (dir, identity string) {
	x.t.Helper()
	ctx := context.Background()
	dir = filepath.Join(x.dir, name)
	h, err := realtree.Init(dir)
	if err != nil {
		x.t.Fatal(err)
	}
	defer h.Close()
	if _, err := h.Fund(ctx, x.node, 1+sheets, 0); err != nil {
		x.t.Fatal(err)
	}
	x.f.Mine(100)
	for range sheets {
		x.key++
		rec, err := h.Mint(ctx, x.node, realtree.MintParams{Outputs: outputs, Satoshis: 1, Topic: "tm_bgw_link",
			SheetKey: &[16]byte{x.key}, Timeout: 5 * time.Second, Poll: 10 * time.Millisecond})
		if err != nil {
			x.t.Fatal(err)
		}
		tx, err := rec.Transaction()
		if err != nil {
			x.t.Fatal(err)
		}
		root, err := tx.MerklePath.ComputeRoot(tx.TxID())
		if err != nil {
			x.t.Fatal(err)
		}
		x.headers = append(x.headers, fmt.Sprintf("%d %s", rec.Height, root))
	}
	return dir, hex.EncodeToString(h.Signer().Identity.Compressed())
}

// topic mints a topic sheet in the home and proves its topic n: the
// topic's name and the file its proof is in.
func (x *fixture) topic(home string, n uint32) (name, proofFile string) {
	x.t.Helper()
	ctx := context.Background()
	h, err := realtree.Open(home)
	if err != nil {
		x.t.Fatal(err)
	}
	defer h.Close()
	x.key++
	sheet, err := h.Mint(ctx, x.node, realtree.MintParams{Outputs: 2, Satoshis: 1, Topic: "tm_bgw_link", LabBits: 1,
		SheetKey: &[16]byte{x.key}, Interest: true, Timeout: 5 * time.Second, Poll: 10 * time.Millisecond})
	if err != nil {
		x.t.Fatal(err)
	}
	name, proof, err := h.TopicProof(ctx, n)
	if err != nil {
		x.t.Fatal(err)
	}
	proofFile = filepath.Join(x.dir, name+".proof")
	if err := os.WriteFile(proofFile, proof, 0o600); err != nil {
		x.t.Fatal(err)
	}
	x.headers = append(x.headers, fmt.Sprintf("%d %s", sheet.Height, sheet.Header))
	return name, proofFile
}

func (x *fixture) headersFile() string {
	x.t.Helper()
	p := filepath.Join(x.dir, "headers.txt")
	if err := os.WriteFile(p, []byte(strings.Join(x.headers, "\n")+"\n"), 0o600); err != nil {
		x.t.Fatal(err)
	}
	return p
}

func (x *fixture) write(name string, v any) string {
	x.t.Helper()
	b, err := json.MarshalIndent(v, "", " ")
	if err != nil {
		x.t.Fatal(err)
	}
	p := filepath.Join(x.dir, name)
	if err := os.WriteFile(p, b, 0o600); err != nil {
		x.t.Fatal(err)
	}
	return p
}

type m = map[string]any

// member is one gateway of a network, as the static file names it.
type member struct {
	id, site, grant, route, locator string
}

// table is the JSON form of a network's static file.
func table(seq uint64, members ...member) m {
	exp := time.Now().Add(24 * time.Hour).UTC().Format(time.RFC3339)
	var gs, rs []m
	for _, mb := range members {
		gs = append(gs, m{"member": mb.id, "site": mb.site, "prefixes": []m{{"prefix": mb.grant, "max_length": 64}}, "role": 1, "evidence": 1, "expiry": exp, "sequence": 1})
		rs = append(rs, m{"gateway": mb.id, "site": mb.site, "prefixes": []string{mb.route}, "expiry": exp, "sequence": 1,
			"locators": []m{{"address": mb.locator, "priority": 1, "weight": 1, "transport": 1}}})
	}
	return m{"sequence": seq, "issued": time.Now().Add(-time.Minute).UTC().Format(time.RFC3339), "expiry": exp, "grants": gs, "routes": rs}
}

// sign signs a table as the owner's command does.
func (x *fixture) sign(ownerHome, topic, out string, tab m) string {
	x.t.Helper()
	in := x.write(out+".json", tab)
	file := filepath.Join(x.dir, out)
	var so, se bytes.Buffer
	if code := run(context.Background(), []string{"grants", "sign", "-home", ownerHome, "-topic", topic, "-in", in, "-out", file}, &so, &se, env{}); code != 0 {
		x.t.Fatalf("grants sign: %s", se.String())
	}
	return file
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

// fakeDevice is a TUN made of two channels.
type fakeDevice struct {
	in, out chan []byte
	closed  chan struct{}
	once    sync.Once
	onClose func()
}

func newFakeDevice() *fakeDevice {
	return &fakeDevice{in: make(chan []byte, 256), out: make(chan []byte, 256), closed: make(chan struct{})}
}
func (d *fakeDevice) Read(b []byte) (int, error) {
	select {
	case p := <-d.in:
		return copy(b, p), nil
	case <-d.closed:
		return 0, io.EOF
	}
}
func (d *fakeDevice) Emit(p []byte) error { d.out <- bytes.Clone(p); return nil }
func (d *fakeDevice) Close() error {
	d.once.Do(func() {
		if d.onClose != nil {
			d.onClose()
		}
		close(d.closed)
	})
	return nil
}

// fakeKernel remembers the ip commands it was given.
type fakeKernel struct {
	mu    sync.Mutex
	calls []string
}

func (k *fakeKernel) Run(_ context.Context, args ...string) ([]byte, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	c := strings.Join(args, " ")
	if strings.Contains(c, "link show") {
		return nil, errors.New("does not exist")
	}
	k.calls = append(k.calls, c)
	return nil, nil
}

// index is where the kernel was first given s, or -1.
func (k *fakeKernel) index(s string) int {
	k.mu.Lock()
	defer k.mu.Unlock()
	for i, c := range k.calls {
		if c == s {
			return i
		}
	}
	return -1
}

func (k *fakeKernel) note(s string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.calls = append(k.calls, s)
}

func (k *fakeKernel) has(s string) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	for _, c := range k.calls {
		if c == s {
			return true
		}
	}
	return false
}

// Ports for the command's listeners come from below the kernel's ephemeral
// range: a port the kernel handed out on 127.0.0.1:0 and that was closed
// again could be handed to any other test that binds port 0 before the
// command binds it. Below that range the kernel hands out nothing, and only
// this package (one process at a time) takes from it; a port some other
// program holds is skipped.
const (
	portLow  = 20000
	portHigh = 32000 // the ephemeral range starts above this everywhere this runs
)

var nextPort atomic.Uint32

func init() { nextPort.Store(uint32(os.Getpid() % (portHigh - portLow))) } //nolint:gosec // a small number

func freePort(t *testing.T) string {
	t.Helper()
	for range portHigh - portLow {
		port := portLow + int(nextPort.Add(1)%(portHigh-portLow))
		addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			continue
		}
		_ = ln.Close()
		return addr
	}
	t.Fatal("no free port below the ephemeral range")
	return ""
}

// gateway runs the command with a device and a kernel of the test's.
type gateway struct {
	dev    *fakeDevice
	kernel *fakeKernel
	out    syncBuf
	errs   syncBuf
	cancel context.CancelFunc
	done   chan int
}

func start(t *testing.T, cfg string, more ...string) *gateway {
	t.Helper()
	g := &gateway{dev: newFakeDevice(), kernel: &fakeKernel{}, done: make(chan int, 1)}
	g.dev.onClose = func() { g.kernel.note("device closed") }
	ctx, cancel := context.WithCancel(context.Background())
	g.cancel = cancel
	e := env{kernel: g.kernel, device: func(string) (site.Device, error) { return g.dev, nil }}
	go func() { g.done <- run(ctx, append([]string{"-config", cfg}, more...), &g.out, &g.errs, e) }()
	t.Cleanup(func() { g.stop() })
	return g
}

func (g *gateway) stop() int {
	g.cancel()
	code := <-g.done
	g.done <- code
	return code
}

func (g *gateway) counters(t *testing.T) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(g.out.String())), &out); err != nil {
		t.Fatalf("counters: %v in %q (stderr %s)", err, g.out.String(), g.errs.String())
	}
	return out
}

func udp(src, dst string, size int) []byte {
	return packet.BuildUDP(netip.AddrPortFrom(netip.MustParseAddr(src), 1000), netip.AddrPortFrom(netip.MustParseAddr(dst), 2000), 64, make([]byte, size))
}

// TestGateways runs two gateways as the command does, with the kernel and
// the device replaced: the owner signs a static file, both gateways check
// the topic's proof and the file, install the other's route, open a link,
// and a packet from one site's prefix comes out at the other. A packet from
// a source outside the grant is refused. A second run takes no older file.
func TestGateways(t *testing.T) {
	x := newFixture(t)
	homeA, idA := x.home("a", 64, 1)
	homeB, idB := x.home("b", 64, 1)
	topic, proof := x.topic(homeA, 0)
	headers := x.headersFile()
	la, lb := freePort(t), freePort(t)
	members := []member{{idA, "a", "2001:db8:a::/48", "2001:db8:a::/64", la}, {idB, "b", "2001:db8:b::/48", "2001:db8:b::/64", lb}}
	file := x.sign(homeA, topic, "blue.grants", table(5, members...))
	config := func(name, home, listen, addr string, grants string) string {
		return x.write(name+".json", m{"headers": headers, "max_age": 0, "networks": []m{{
			"name": "blue", "topic": topic, "topic_proof": proof, "grants": grants, "home": home, "state": filepath.Join(x.dir, name+"-state"),
			"vrf": "blue", "table": 1001, "device": "bgwblue", "address": addr,
			"attachments": []m{{"kind": "tun"}, {"kind": "vlan", "parent": "eth1", "vlan": 100, "addresses": []string{addr[:len(addr)-1] + "1/64"}}},
			"link":        m{"listen": listen, "retry": "1s"},
		}}})
	}
	cfgA, cfgB := config("a", homeA, la, "2001:db8:a::2", file), config("b", homeB, lb, "2001:db8:b::2", file)

	// The owner's commands.
	var so, se bytes.Buffer
	if code := run(context.Background(), []string{"grants", "verify", "-in", file, "-topic", topic, "-topic-proof", proof, "-headers", headers}, &so, &se, env{}); code != 0 || !strings.Contains(so.String(), "good: signed by the owner "+idA) {
		t.Fatalf("grants verify: %s %s", so.String(), se.String())
	}
	so.Reset()
	if code := run(context.Background(), []string{"grants", "show", "-in", file}, &so, &se, env{}); code != 0 || !strings.Contains(so.String(), `"prefix": "2001:db8:b::/48"`) {
		t.Fatalf("grants show: %s %s", so.String(), se.String())
	}
	so.Reset()
	if code := run(context.Background(), []string{"-config", cfgB, "-check"}, &so, &se, env{}); code != 0 ||
		!strings.Contains(so.String(), "route 2001:db8:a::/64") || !strings.Contains(so.String(), "attachment vlan 100 of eth1") {
		t.Fatalf("check: %s %s", so.String(), se.String())
	}

	a, b := start(t, cfgA), start(t, cfgB)
	deadline := time.Now().Add(20 * time.Second)
	var got []byte
	for got == nil && time.Now().Before(deadline) {
		a.dev.in <- udp("2001:db8:a::10", "2001:db8:b::10", 100)
		select {
		case got = <-b.dev.out:
		case <-time.After(100 * time.Millisecond):
		}
	}
	if !bytes.Equal(got, udp("2001:db8:a::10", "2001:db8:b::10", 100)) {
		t.Fatalf("the packet did not cross: a: %s\nb: %s", a.errs.String(), b.errs.String())
	}
	a.dev.in <- udp("2001:db8:f::10", "2001:db8:b::10", 100)
	a.dev.in <- udp("2001:db8:a::10", "2001:db8:b::10", 3000)
	select {
	case ans := <-a.dev.out:
		if ans[40] != 2 {
			t.Fatalf("not a packet too big: % x", ans[:48])
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no answer to an oversize packet")
	}
	for _, want := range []string{
		"link add blue type vrf table 1001",
		"link set dev bgwblue master blue",
		"link add link eth1 name eth1.100 type vlan id 100",
		"-6 addr add 2001:db8:a::1/64 dev eth1.100 nodad",
		"-6 route replace 2001:db8:b::/64 dev bgwblue table 1001 proto 201",
	} {
		if !a.kernel.has(want) {
			t.Errorf("the kernel was not asked: %s\n%s", want, strings.Join(a.kernel.calls, "\n"))
		}
	}
	if a.kernel.has("-6 route replace 2001:db8:a::/64 dev bgwblue table 1001 proto 201") {
		t.Error("a gateway installed a route to its own site through the network")
	}
	if code := a.stop(); code != 0 {
		t.Fatalf("a: exit %d: %s", code, a.errs.String())
	}
	if code := b.stop(); code != 0 {
		t.Fatalf("b: exit %d: %s", code, b.errs.String())
	}
	ca, cb := a.counters(t), b.counters(t)
	if ca["out_source"].(float64) != 1 || ca["out_too_big"].(float64) != 1 || ca["out_unicast"].(float64) < 1 || cb["in_delivered"].(float64) < 1 || cb["in_source"].(float64) != 0 {
		t.Fatalf("counters:\n%v\n%v", ca, cb)
	}
	for _, want := range []string{"-6 route del 2001:db8:b::/64 dev bgwblue table 1001 proto 201", "link del dev eth1.100", "link del dev blue"} {
		if !a.kernel.has(want) {
			t.Errorf("not taken back on exit: %s", want)
		}
	}

	// The routes point at the device, so they go while it is there: a clean
	// stop asks the kernel for nothing it must refuse.
	if del, gone := a.kernel.index("-6 route del 2001:db8:b::/64 dev bgwblue table 1001 proto 201"), a.kernel.index("device closed"); del < 0 || gone < 0 || del > gone {
		t.Errorf("the route was removed at %d and the device closed at %d:\n%s", del, gone, strings.Join(a.kernel.calls, "\n"))
	}

	// An older static file is not taken after a newer one; the same one is.
	older := x.sign(homeA, topic, "older.grants", table(4, members...))
	var eo, ee bytes.Buffer
	if code := run(context.Background(), []string{"-config", config("a2", homeA, la, "2001:db8:a::2", older), "-check"}, &eo, &ee, env{}); code != 0 {
		t.Fatalf("a first file at a new gateway: %s", ee.String())
	}
	if err := os.Rename(filepath.Join(x.dir, "a-state"), filepath.Join(x.dir, "a3-state")); err != nil {
		t.Fatal(err)
	}
	ee.Reset()
	if code := run(context.Background(), []string{"-config", config("a3", homeA, la, "2001:db8:a::2", older), "-check"}, &eo, &ee, env{}); code == 0 || !strings.Contains(ee.String(), "lower sequence") {
		t.Fatalf("an older file was taken: %s", ee.String())
	}
	// A file signed by a key that is not the topic's owner.
	forged := x.sign(homeB, topic, "forged.grants", table(9, members...))
	ee.Reset()
	if code := run(context.Background(), []string{"-config", config("a4", homeA, la, "2001:db8:a::2", forged), "-check"}, &eo, &ee, env{}); code == 0 || !strings.Contains(ee.String(), "not signed by the network's owner") {
		t.Fatalf("a file signed by another key was taken: %s", ee.String())
	}
	// A gateway the file grants nothing.
	alone := x.sign(homeA, topic, "alone.grants", table(9, members[0]))
	ee.Reset()
	if code := run(context.Background(), []string{"-config", config("b5", homeB, lb, "2001:db8:b::2", alone), "-check"}, &eo, &ee, env{}); code == 0 || !strings.Contains(ee.String(), "grants this gateway nothing") {
		t.Fatalf("a gateway with no grant started: %s", ee.String())
	}
}

func TestConfigRefused(t *testing.T) {
	dir := t.TempDir()
	base := func() m {
		return m{"name": "blue", "topic": "tm_pt_" + strings.Repeat("ab", 32) + "_0", "topic_proof": "p", "grants": "g", "home": "h", "state": "s",
			"vrf": "blue", "table": 1001, "device": "bgwblue", "address": "2001:db8:a::2", "attachments": []m{{"kind": "tun"}}}
	}
	second := func() m {
		n := base()
		n["name"], n["topic"], n["home"], n["state"] = "red", "tm_pt_"+strings.Repeat("cd", 32)+"_0", "h2", "s2"
		n["vrf"], n["table"], n["device"] = "red", 1002, "bgwred"
		return n
	}
	load := func(nets ...m) error {
		p := filepath.Join(dir, "c.json")
		b, _ := json.Marshal(m{"headers": "headers.txt", "networks": nets})
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := loadConfig(p)
		return err
	}
	if err := load(base(), second()); err != nil {
		t.Fatalf("two networks: %v", err)
	}
	with := func(n m, k string, v any) m { n[k] = v; return n }
	for name, nets := range map[string][]m{
		"a name that proves nothing":                {with(base(), "topic", "tm_bgw_link")},
		"a name that is not provable, with a plane": {with(with(base(), "topic", "tm_pt_short"), "plane", m{"topic": "lane"})},
		"a name that is not provable, in the clear": {with(with(base(), "topic", "tm_pt_short"), "allow_clear_topic", true)},
		"a period over a day":                       {with(base(), "link", m{"period": "24h0m1s"})},
		"two networks under one plane name": {with(with(base(), "allow_clear_topic", true), "plane", m{"topic": "lane"}),
			with(with(second(), "allow_clear_topic", true), "plane", m{"topic": "lane"})},
		"a carry name over 64 bytes":       {with(with(base(), "allow_clear_topic", true), "plane", m{"topic": strings.Repeat("c", 65)})},
		"the topic with no carry name":     {with(base(), "allow_clear_topic", true)},
		"no attachment":                    {with(base(), "attachments", []m{})},
		"an attachment kind not built":     {with(base(), "attachments", []m{{"kind": "vxlan"}})},
		"a limit under IPv6's":             {with(base(), "mtu", 1000)},
		"a device smaller than the limit":  {with(with(base(), "mtu", 1500), "device_mtu", 1400)},
		"the plane with no carry name":     {with(base(), "plane", m{"deliver": "127.0.0.1:1"})},
		"an unknown field":                 {with(base(), "tunnel", true)},
		"two networks, one table":          {base(), with(second(), "table", 1001)},
		"two networks, one device":         {base(), with(second(), "device", "bgwblue")},
		"two networks, one home":           {base(), with(second(), "home", "h")},
		"two networks, one state":          {base(), with(second(), "state", "s")},
		"two networks, one topic":          {base(), with(second(), "topic", base()["topic"])},
		"two networks, one tag of a trunk": {with(base(), "attachments", []m{{"kind": "vlan", "parent": "eth1", "vlan": 7}}), with(second(), "attachments", []m{{"kind": "vlan", "parent": "eth1", "vlan": 7, "interface": "x"}})},
		"a retry that spends stamps":       {with(base(), "link", m{"retry": "10ms"})},
		"a probe that spends stamps":       {with(base(), "link", m{"probe": "1s"})},
		"a probe too seldom to tell":       {with(base(), "link", m{"probe": "2h"})},
		"a segment size too small":         {with(base(), "link", m{"mss": 100})},
		"a segment size too large":         {with(base(), "link", m{"mss": 70000})},
		"a negative segment size":          {with(base(), "link", m{"mss": -1})},
		"no networks":                      {},
	} {
		if err := load(nets...); err == nil {
			t.Errorf("%s: loaded", name)
		}
	}
	var so, se bytes.Buffer
	if code := run(context.Background(), nil, &so, &se, env{}); code != 2 {
		t.Fatalf("no -config: exit %d", code)
	}
	if code := run(context.Background(), []string{"grants", "frobnicate"}, &so, &se, env{}); code != 1 {
		t.Fatalf("an unknown grants command: exit %d", code)
	}
}

// TestFloorAndMetrics: the counters are served as Prometheus text; the
// sequence floor is kept with the hash of the table taken, so that another
// table under the same sequence is refused; and the owner is told of grants
// that overlap.
func TestFloorAndMetrics(t *testing.T) {
	x := newFixture(t)
	homeA, idA := x.home("a", 64, 1)
	_, idB := x.home("b", 64, 1)
	topic, proof := x.topic(homeA, 0)
	headers := x.headersFile()
	la, lb := freePort(t), freePort(t)
	members := []member{{idA, "a", "2001:db8:a::/48", "2001:db8:a::/64", la}, {idB, "b", "2001:db8:b::/48", "2001:db8:b::/64", lb}}
	file := x.sign(homeA, topic, "blue.grants", table(5, members...))
	state := filepath.Join(x.dir, "a-state")
	config := func(name, grants string) string {
		return x.write(name+".json", m{"headers": headers, "max_age": 0, "networks": []m{{
			"name": "blue", "topic": topic, "topic_proof": proof, "grants": grants, "home": homeA, "state": state,
			"vrf": "blue", "table": 1001, "device": "bgwblue", "address": "2001:db8:a::2",
			"attachments": []m{{"kind": "tun"}}, "link": m{"listen": la, "retry": "1s"},
		}}})
	}
	port := freePort(t)
	_, port, _ = strings.Cut(port, ":")
	g := start(t, config("a", file), "-metrics", port)
	var body string
	for range 500 {
		if strings.Contains(g.errs.String(), "metrics at http://127.0.0.1:"+port) {
			resp, err := http.Get("http://127.0.0.1:" + port + "/metrics")
			if err == nil {
				b, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				body = string(b)
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, want := range []string{
		"# TYPE bgw_site_stamps_left gauge\nbgw_site_stamps_left{network=\"blue\"} 6",
		"# TYPE bgw_site_links gauge\nbgw_site_links{network=\"blue\"} 1\n",
		"bgw_site_links_up{network=\"blue\"} 0\n",
		// Levels are gauges: they go down as well as up.
		"# TYPE bgw_site_site_unbound gauge\nbgw_site_site_unbound{network=\"blue\"} 0\n",
		"# TYPE bgw_site_routes_two_sites gauge\nbgw_site_routes_two_sites{network=\"blue\"} 0\n",
		"# TYPE bgw_site_out_packets_total counter\nbgw_site_out_packets_total{network=\"blue\"} 0\n",
		"bgw_site_in_source_total{network=\"blue\"} 0\n",
		"bgw_site_link_other_offer_total{network=\"blue\"} 0\n",
		"bgw_site_table_sequence{network=\"blue\"} 5\n",
		"# TYPE bgw_site_table_expiry_seconds gauge\nbgw_site_table_expiry_seconds{network=\"blue\"} 86",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics lack %q", want)
		}
	}
	if t.Failed() {
		t.Fatalf("metrics:\n%s\nstderr: %s", body, g.errs.String())
	}
	if code := g.stop(); code != 0 {
		t.Fatalf("exit %d: %s", code, g.errs.String())
	}

	floor, err := os.ReadFile(filepath.Join(state, "grants.seq"))
	if err != nil {
		t.Fatal(err)
	}
	if f := strings.Fields(string(floor)); len(f) != 2 || f[0] != "5" || len(f[1]) != 64 {
		t.Fatalf("the floor: %q", floor)
	}
	var so, se bytes.Buffer
	if code := run(context.Background(), []string{"-config", config("a2", file), "-check"}, &so, &se, env{}); code != 0 {
		t.Fatalf("the file taken before was refused: %s", se.String())
	}
	members[1].route = "2001:db8:b:1::/64"
	other := x.sign(homeA, topic, "other.grants", table(5, members...))
	se.Reset()
	if code := run(context.Background(), []string{"-config", config("a3", other), "-check"}, &so, &se, env{}); code == 0 ||
		!strings.Contains(se.String(), "sequence 5 was taken before with another table") {
		t.Fatalf("another table under the sequence taken: %s", se.String())
	}
	if err := os.WriteFile(filepath.Join(state, "grants.seq"), []byte("5 zz\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if code := run(context.Background(), []string{"-config", config("a4", file), "-check"}, &so, &se, env{}); code == 0 {
		t.Fatal("a floor that does not read was passed over")
	}

	// Two members that hold one prefix.
	members[1].grant = "2001:db8:a::/56"
	members[1].route = "2001:db8:a:1::/64"
	both := x.sign(homeA, topic, "both.grants", table(6, members...))
	so.Reset()
	se.Reset()
	if code := run(context.Background(), []string{"grants", "verify", "-in", both, "-topic", topic, "-topic-proof", proof, "-headers", headers}, &so, &se, env{}); code != 0 ||
		!strings.Contains(so.String(), "note: ") || !strings.Contains(so.String(), "overlaps") {
		t.Fatalf("overlapping grants: exit %d\n%s%s", code, so.String(), se.String())
	}
	so.Reset()
	if code := run(context.Background(), []string{"grants", "verify", "-in", file, "-topic", topic, "-topic-proof", proof, "-headers", headers}, &so, &se, env{}); code != 0 ||
		strings.Contains(so.String(), "note: ") {
		t.Fatalf("grants that do not overlap: exit %d\n%s%s", code, so.String(), se.String())
	}
}

// Each network of a gateway stands alone. One whose files do not check is
// skipped, loudly, and the others start; one whose static file ends stops,
// with its attachments and routes taken away, and the others run on; and
// the gateway ends, with an error, only when no network is left.
func TestNetworksStandAlone(t *testing.T) {
	x := newFixture(t)
	homeA, idA := x.home("a", 64, 1)
	homeC, idC := x.home("c", 64, 1)
	_, idB := x.home("b", 64, 1)
	blue, blueProof := x.topic(homeA, 0)
	red, redProof := x.topic(homeC, 0)
	headers := x.headersFile()
	la, lc, lg, lb := freePort(t), freePort(t), freePort(t), freePort(t)
	blueFile := x.sign(homeA, blue, "blue.grants", table(1,
		member{idA, "a", "2001:db8:a::/48", "2001:db8:a::/64", la}, member{idB, "b", "2001:db8:b::/48", "2001:db8:b::/64", lb}))
	// ending signs red's static file to end in a few seconds.
	ending := func(seq uint64, in time.Duration) string {
		tab := table(seq, member{idC, "c", "2001:db8:c::/48", "2001:db8:c::/64", lc}, member{idB, "b", "2001:db8:b::/48", "2001:db8:b::/64", lb})
		soon := time.Now().Add(in).UTC().Format(time.RFC3339)
		tab["expiry"] = soon
		for _, k := range []string{"grants", "routes"} {
			for _, e := range tab[k].([]m) {
				e["expiry"] = soon
			}
		}
		return x.sign(homeC, red, fmt.Sprintf("red%d.grants", seq), tab)
	}
	junk := filepath.Join(x.dir, "green.grants")
	if err := os.WriteFile(junk, []byte("not a static file"), 0o600); err != nil {
		t.Fatal(err)
	}
	network := func(name, topic, proof, grants, home, address, listen string, table int) m {
		return m{"name": name, "topic": topic, "topic_proof": proof, "grants": grants, "home": home, "state": filepath.Join(x.dir, name+"-state"),
			"vrf": name, "table": table, "device": "bgw" + name, "address": address,
			"attachments": []m{{"kind": "tun"}}, "link": m{"listen": listen, "retry": "1s"}}
	}
	// run starts the command with a device for each network.
	run1 := func(cfg string, more ...string) *gateway {
		g := &gateway{kernel: &fakeKernel{}, done: make(chan int, 1)}
		ctx, cancel := context.WithCancel(context.Background())
		g.cancel = cancel
		e := env{kernel: g.kernel, device: func(string) (site.Device, error) { return newFakeDevice(), nil }}
		go func() { g.done <- run(ctx, append([]string{"-config", cfg}, more...), &g.out, &g.errs, e) }()
		t.Cleanup(func() { g.stop() })
		return g
	}
	said := func(g *gateway, what string) {
		t.Helper()
		for range 1500 {
			if strings.Contains(g.errs.String(), what) {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("not said: %q in\n%s", what, g.errs.String())
	}
	_, port, _ := strings.Cut(freePort(t), ":")
	metrics := func() string {
		t.Helper()
		resp, err := http.Get("http://127.0.0.1:" + port + "/metrics")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return string(b)
	}
	has := func(body string, wants ...string) {
		t.Helper()
		for _, w := range wants {
			if !strings.Contains(body, w) {
				t.Errorf("metrics lack %q", w)
			}
		}
	}

	redFile := ending(1, 6*time.Second)
	all := x.write("all.json", m{"headers": headers, "max_age": 0, "networks": []m{
		network("blue", blue, blueProof, blueFile, homeA, "2001:db8:a::2", la, 1001),
		network("red", red, redProof, redFile, homeC, "2001:db8:c::2", lc, 1002),
		network("green", blue+"x", blueProof, junk, filepath.Join(x.dir, "none"), "2001:db8:d::2", lg, 1003),
	}})
	// A check says which network does not check, and fails.
	var so, se bytes.Buffer
	if code := run(context.Background(), []string{"-config", all, "-check"}, &so, &se, env{}); code != 1 ||
		!strings.Contains(se.String(), "NETWORK green IS SKIPPED") || !strings.Contains(so.String(), "network blue:") || !strings.Contains(so.String(), "network red:") ||
		!strings.Contains(so.String(), " at "+lb+"\n") || strings.Contains(so.String(), "at [") {
		t.Fatalf("check: exit %d\n%s\n%s", code, so.String(), se.String())
	}
	g := run1(all, "-metrics", port)
	said(g, "NETWORK green IS SKIPPED AND DOES NOT START")
	said(g, "metrics at http://127.0.0.1:"+port)
	if strings.Contains(g.errs.String(), "NETWORK red") {
		t.Fatalf("red did not start:\n%s", g.errs.String())
	}
	has(metrics(), "bgw_site_network_up{network=\"blue\"} 1\n", "bgw_site_network_up{network=\"red\"} 1\n", "bgw_site_network_up{network=\"green\"} 0\n",
		"bgw_site_links{network=\"red\"} 1\n")
	if g.kernel.has("link add green type vrf table 1003") {
		t.Fatal("a skipped network was attached")
	}
	said(g, "NETWORK red HAS STOPPED")
	said(g, "1 of 2 networks run on")
	body := metrics()
	has(body, "bgw_site_network_up{network=\"blue\"} 1\n", "bgw_site_network_up{network=\"red\"} 0\n", "bgw_site_links{network=\"blue\"} 1\n",
		"bgw_site_stamps_left{network=\"blue\"} ")
	if strings.Contains(body, "bgw_site_links{network=\"red\"}") {
		t.Error("a stopped network still has counters")
	}
	for _, want := range []string{"link del dev red", "-6 route del 2001:db8:b::/64 dev bgwred table 1002 proto 201"} {
		if !g.kernel.has(want) {
			t.Errorf("not taken back when red stopped: %s\n%s", want, strings.Join(g.kernel.calls, "\n"))
		}
	}
	if g.kernel.has("link del dev blue") {
		t.Fatal("blue was taken away with red")
	}
	if c, err := net.Dial("tcp", lc); err == nil {
		_ = c.Close()
		t.Fatal("a stopped network still listens")
	}
	c, err := net.Dial("tcp", la)
	if err != nil {
		t.Fatalf("blue does not listen after red stopped: %v", err)
	}
	_ = c.Close()
	select {
	case code := <-g.done:
		t.Fatalf("the gateway ended (%d) with a network left:\n%s", code, g.errs.String())
	case <-time.After(300 * time.Millisecond):
	}
	if code := g.stop(); code != 0 {
		t.Fatalf("exit %d with a network that ran to the end:\n%s", code, g.errs.String())
	}
	if !g.kernel.has("link del dev blue") {
		t.Error("blue was not taken back on exit")
	}
	var lines []m
	for _, l := range strings.Split(strings.TrimSpace(g.out.String()), "\n") {
		var line m
		if err := json.Unmarshal([]byte(l), &line); err != nil {
			t.Fatalf("%v in %q", err, l)
		}
		lines = append(lines, line)
	}
	if len(lines) != 2 || lines[0]["network"] != "blue" || lines[1]["network"] != "red" || lines[1]["links"] == nil {
		t.Fatalf("the counters on exit: %v", lines)
	}

	// Started again: red's file has ended, so red is skipped and blue runs.
	g = run1(all)
	said(g, "NETWORK red IS SKIPPED AND DOES NOT START")
	said(g, "network blue: gateway")
	if code := g.stop(); code != 0 {
		t.Fatalf("exit %d:\n%s", code, g.errs.String())
	}
	if g.kernel.has("link add red type vrf table 1002") || !g.kernel.has("link add blue type vrf table 1001") {
		t.Fatal("the wrong networks were attached")
	}

	// No network left: at the start, and when the last one stops.
	only := func(file string) string {
		return x.write("only.json", m{"headers": headers, "max_age": 0, "networks": []m{
			network("red", red, redProof, file, homeC, "2001:db8:c::2", lc, 1002)}})
	}
	g = run1(only(redFile))
	if code := <-g.done; code != 1 || !strings.Contains(g.errs.String(), "no network can start: red") {
		t.Fatalf("exit %d:\n%s", code, g.errs.String())
	} else {
		g.done <- code
	}
	g = run1(only(ending(2, 4*time.Second)))
	select {
	case code := <-g.done:
		g.done <- code
		if code != 1 || !strings.Contains(g.errs.String(), "NETWORK red HAS STOPPED") || !strings.Contains(g.errs.String(), "0 of 1 networks run on") {
			t.Fatalf("exit %d:\n%s", code, g.errs.String())
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("the gateway ran on with no network left:\n%s", g.errs.String())
	}
}

func TestMetricsAddr(t *testing.T) {
	for in, want := range map[string]string{"9": "127.0.0.1:9", ":9": "127.0.0.1:9", "0.0.0.0:9": "0.0.0.0:9", "[::]:9": "[::]:9",
		"192.0.2.1:9": "192.0.2.1:9", "[2001:db8::1]:9": "[2001:db8::1]:9", "localhost:9": "localhost:9"} {
		if got := metricsAddr(in); got != want {
			t.Errorf("-metrics %s listens at %s, want %s", in, got, want)
		}
	}
	// And as the command binds it.
	ln, err := net.Listen("tcp", metricsAddr(":0"))
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if a := ln.Addr().(*net.TCPAddr); !a.IP.IsLoopback() {
		t.Fatalf(":port listens at %s", a)
	}
}

// One delivery listener for the gateway: a record goes to the network it
// names, and one that names none is counted once, at the gateway.
func TestSharedDeliver(t *testing.T) {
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
	redFile := x.sign(homeC, red, "red.grants", table(1,
		member{idC, "c", "2001:db8:c::/48", "2001:db8:c::/64", lc}, member{idB, "b", "2001:db8:b::/48", "2001:db8:b::/64", lb}))
	network := func(name, topic, proof, grants, home, address, listen string, table int, clear bool) m {
		n := m{"name": name, "topic": topic, "topic_proof": proof, "grants": grants, "home": home, "state": filepath.Join(x.dir, name+"-state"),
			"vrf": name, "table": table, "device": "bgw" + name, "address": address,
			"attachments": []m{{"kind": "tun"}}, "link": m{"listen": listen, "retry": "1s"}}
		if clear {
			n["allow_clear_topic"], n["plane"] = true, m{"topic": "lane_" + name}
		}
		return n
	}
	config := func(clear, redToo bool, plane m) string {
		return x.write("shared.json", m{"headers": headers, "max_age": 0, "plane": plane, "networks": []m{
			network("blue", blue, blueProof, blueFile, homeA, "2001:db8:a::2", la, 1001, clear),
			network("red", red, redProof, redFile, homeC, "2001:db8:c::2", lc, 1002, clear && redToo)}})
	}
	for name, cfg := range map[string]string{
		"no network takes from its topic": config(false, false, m{"deliver": shared}),
		"a limit and no listener":         config(true, true, m{"max_connections": 8}),
		"a limit out of range":            config(true, true, m{"deliver": shared, "max_connections": 5000}),
	} {
		var so, se bytes.Buffer
		if code := run(context.Background(), []string{"-config", cfg, "-check"}, &so, &se, env{}); code != 1 || !strings.Contains(se.String(), "plane.") {
			t.Fatalf("%s: exit %d: %s", name, code, se.String())
		}
	}
	_, port, _ := strings.Cut(freePort(t), ":")
	g := &gateway{kernel: &fakeKernel{}, done: make(chan int, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	g.cancel = cancel
	e := env{kernel: g.kernel, device: func(string) (site.Device, error) { return newFakeDevice(), nil }}
	go func() {
		g.done <- run(ctx, []string{"-config", config(true, false, m{"deliver": shared, "max_connections": 8}), "-metrics", port}, &g.out, &g.errs, e)
	}()
	t.Cleanup(func() { g.stop() })
	var c net.Conn
	for range 500 {
		var err error
		if c, err = net.Dial("tcp", shared); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if c == nil {
		t.Fatalf("the shared listener did not open:\n%s", g.errs.String())
	}
	defer c.Close()
	// Red does not take from its topic, so it is not on the listener (were
	// it, the gateway would not have started). One record under a name no
	// network is carried under, one under a name red would have, and one
	// under blue's that is no batch: blue alone looks at it.
	for _, name := range []string{"lane_green", "lane_red", "lane_blue"} {
		if _, err := c.Write(objfmt.EncodeBEEFDelivery(objfmt.TopicID(name), []byte("x"))); err != nil {
			t.Fatal(err)
		}
	}
	var body string
	for range 500 {
		if resp, err := http.Get("http://127.0.0.1:" + port + "/metrics"); err == nil {
			b, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if body = string(b); strings.Contains(body, "bgw_site_topic_records_total{network=\"blue\"} 1\n") {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, want := range []string{
		"# TYPE bgw_site_deliver_records_total counter\nbgw_site_deliver_records_total 3\n",
		"bgw_site_deliver_unknown_topic_total 2\n",
		"bgw_site_topic_records_total{network=\"blue\"} 1\n",
		"bgw_site_topic_records_total{network=\"red\"} 0\n",
		"bgw_site_topic_wrong_net_total{network=\"blue\"} 0\n",
		"bgw_site_topic_wrong_net_total{network=\"red\"} 0\n",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics lack %q", want)
		}
	}
	if t.Failed() {
		t.Log(body)
	}
	if code := g.stop(); code != 0 {
		t.Fatalf("exit %d:\n%s", code, g.errs.String())
	}
	lines := strings.Split(strings.TrimSpace(g.out.String()), "\n")
	var last m
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &last); err != nil || len(lines) != 3 || last["plane"] != shared || last["deliver_unknown_topic"].(float64) != 2 {
		t.Fatalf("the counters on exit: %v\n%s", err, g.out.String())
	}
}

type tipAt uint32

func (t tipAt) CurrentHeight(context.Context) (uint32, error) {
	if t == 0 {
		return 0, errors.New("no tip")
	}
	return uint32(t), nil
}

// TestForget: at start the record of stamps used forgets the stamps on
// sheets older than max_age, and keeps everything with no limit or no tip.
func TestForget(t *testing.T) {
	ctx := context.Background()
	l, err := postage.OpenLog(filepath.Join(t.TempDir(), "stamps-used.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	for i, h := range []uint32{10, 100, 149, 150, 200} {
		if err := l.Add(postage.NewOutpoint([32]byte{byte(i + 1)}, 0), [32]byte{1}, h); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		tip  tipAt
		age  uint32
		gone int
	}{{250, 0, 0}, {0, 100, 0}, {90, 100, 0}, {250, 100, 3}, {250, 100, 0}} {
		if k, err := forget(ctx, l, c.tip, c.age); err != nil || k != c.gone {
			t.Fatalf("tip %d, max_age %d: forgot %d (%v), want %d", c.tip, c.age, k, err, c.gone)
		}
	}
	if l.Len() != 2 || l.Floor() != 150 {
		t.Fatalf("kept %d, floor %d", l.Len(), l.Floor())
	}
}

// TestProfiles: -pprof takes a loopback address only, and serves there.
func TestProfiles(t *testing.T) {
	ctx := context.Background()
	for _, bad := range []string{"0.0.0.0:0", "[::]:0", "192.0.2.1:6060", "localhost:6060"} {
		if _, _, err := profiles(ctx, bad); err == nil {
			t.Fatalf("%s was taken", bad)
		}
	}
	at, stop, err := profiles(ctx, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	resp, err := http.Get("http://" + at + "/debug/pprof/heap?debug=1") //nolint:noctx // a test
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(b), "heap profile") {
		t.Fatalf("%d %.200s", resp.StatusCode, b)
	}
}

// TestSharedMSS: the shared delivery listener is clamped to the smallest
// "link.mss" of the networks it serves, and unclamped only when none is.
func TestSharedMSS(t *testing.T) {
	v := func(i int) *int { return &i }
	for _, c := range []struct {
		in   []*int
		want int
	}{
		{[]*int{nil}, 1220},
		{[]*int{v(0)}, 0},
		{[]*int{v(0), v(0)}, 0},
		{[]*int{v(0), nil}, 1220},
		{[]*int{v(1400), v(600)}, 600},
		{[]*int{v(1400), v(0)}, 1400},
	} {
		if got := sharedMSS(c.in); got != c.want {
			t.Errorf("sharedMSS(%v) = %d, want %d", c.in, got, c.want)
		}
	}
}
