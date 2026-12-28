package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lightwebinc/bgateway/internal/chain"
	"github.com/lightwebinc/bgateway/internal/lab"
)

// The "members" block: what loads and what is refused.
func TestMembersConfig(t *testing.T) {
	dir := t.TempDir()
	base := func() m {
		return m{"name": "blue", "topic": "tm_pt_" + strings.Repeat("ab", 32) + "_0", "topic_proof": "p", "home": "h", "state": "s",
			"records": m{"hosts": []string{"https://a.example", "https://b.example"}},
			"vrf":     "blue", "table": 1001, "device": "bgwblue", "address": "2001:db8:a::2", "attachments": []m{{"kind": "tun"}}}
	}
	load := func(n m) (*config, error) {
		p := filepath.Join(dir, "c.json")
		b, _ := json.Marshal(m{"headers": "headers.txt", "networks": []m{n}})
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return loadConfig(p)
	}
	with := func(n m, v m) m { n["members"] = v; return n }
	two := []string{"https://borg-a.example", "https://borg-b.example"}
	node := []string{"asset:http://node-a.example:8090", "asset:http://node-b.example:8090"}
	c, err := load(with(base(), m{"hosts": two, "chain": node, "every": "10s"}))
	if err != nil {
		t.Fatalf("a members block: %v", err)
	}
	if !c.Networks[0].readsGroup() {
		t.Fatal("the group is not read")
	}
	if c, err := load(base()); err != nil || c.Networks[0].readsGroup() {
		t.Fatalf("no members block: %v", err)
	}
	if _, err := load(with(base(), m{"hosts": two[:1], "allow_one_host": true, "chain": node})); err != nil {
		t.Fatalf("one host, allowed: %v", err)
	}
	if _, err := load(with(base(), m{"hosts": two, "chain": node[:1], "allow_one_chain": true})); err != nil {
		t.Fatalf("one node, allowed: %v", err)
	}
	static := base()
	delete(static, "records")
	static["grants"] = "g"
	for name, n := range map[string]m{
		"one host":                    with(base(), m{"hosts": two[:1], "chain": node}),
		"one host named twice":        with(base(), m{"hosts": []string{two[0], two[0] + "/"}, "chain": node}),
		"a host that is no URL":       with(base(), m{"hosts": []string{"borg-a", two[1]}, "chain": node}),
		"no chain view":               with(base(), m{"hosts": two}),
		"one node":                    with(base(), m{"hosts": two, "chain": node[:1]}),
		"one node named twice":        with(base(), m{"hosts": two, "chain": []string{node[0], node[0] + "/"}}),
		"allow_one_chain and no host": with(base(), m{"allow_one_chain": true}),
		"a chain view of no node":     with(base(), m{"hosts": two, "chain": []string{"woc:main", node[1]}}),
		"two backends in one view":    with(base(), m{"hosts": two, "chain": []string{node[0] + ",woc:main", node[1]}}),
		"a chain view and no host":    with(base(), m{"chain": node}),
		"read too often":              with(base(), m{"hosts": two, "chain": node, "every": "10ms"}),
		"on a static file":            with(static, m{"hosts": two, "chain": node}),
		"an unknown field":            with(base(), m{"hosts": two, "chain": node, "group": "x"}),
		"more hosts than are asked":   with(base(), m{"hosts": strings.Fields(strings.Repeat("https://h.example ", 17)), "chain": node}),
		"allow_one_host and no host":  with(base(), m{"allow_one_host": true}),
		"reset_floor and no host":     with(base(), m{"reset_floor": true}),
	} {
		if _, err := load(n); err == nil {
			t.Errorf("%s: loaded", name)
		}
	}
}

// openGroup builds the group's reader from the block and asks nothing.
func TestOpenGroup(t *testing.T) {
	n := &network{Name: "blue", State: t.TempDir()}
	n.Members.Hosts = []string{"https://borg-a.example", "https://borg-b.example"}
	n.Members.Chain = []string{"asset:http://node-a.example:8090", "asset:http://node-b.example:8090"}
	tracker := chain.File(lab.NewHeaderStore())
	g, err := openGroup(n, tracker, true, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	if g.Snapshot()["members_in_use"] != 0 {
		t.Fatal("a group in use before any read")
	}
	n.Members.Chain = []string{"asset:not a url"}
	if _, err := openGroup(n, tracker, true, t.Logf); err == nil {
		t.Fatal("a chain view that does not parse opened")
	}
	// A group is read against block hashes, which bare routes do not
	// give.
	n.Members.Chain = []string{"asset:http://node-a.example:8090", "asset:http://node-b.example:8090"}
	bare, err := chain.Open("http://127.0.0.1:8090", "regtest")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := openGroup(n, bare, true, t.Logf); err == nil || !strings.Contains(err.Error(), "block hashes") {
		t.Fatalf("a group opened on bare header routes: %v", err)
	}
	own, err := chain.Open("chaintracks:http://127.0.0.1:8090/v2", "regtest")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := openGroup(n, own, true, t.Logf); err != nil {
		t.Fatal(err)
	}
}

// The headers come from a file or from sources that follow, never both.
func TestHeadersConfig(t *testing.T) {
	dir := t.TempDir()
	net := m{"name": "blue", "topic": "tm_pt_" + strings.Repeat("ab", 32) + "_0", "topic_proof": "p", "grants": "g", "home": "h", "state": "s",
		"vrf": "blue", "table": 1001, "device": "bgwblue", "address": "2001:db8:a::2", "attachments": []m{{"kind": "tun"}}}
	load := func(top m) (*config, error) {
		top["networks"] = []m{net}
		p := filepath.Join(dir, "c.json")
		b, _ := json.Marshal(top)
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return loadConfig(p)
	}
	const own, remote = "chaintracks:http://127.0.0.1:8090/chaintracks/v2", "chaintracks:https://headers.example/v2"
	if _, err := load(m{"header_source": own, "header_network": "regtest"}); err != nil {
		t.Fatal(err)
	}
	for name, top := range map[string]m{
		"neither":                     {},
		"both":                        {"headers": "h.txt", "header_source": own},
		"a network and a file":        {"headers": "h.txt", "header_network": "regtest"},
		"a source that is none":       {"header_source": "ftp://x"},
		"a network that is none":      {"header_source": own, "header_network": "dev"},
		"bare routes on another host": {"header_source": "http://headers.example:8090"},
		"a source on another host":    {"header_source": remote},
		"a list of sources":           {"header_source": []string{own}},
		"the name there was before":   {"header_sources": []string{own}},
	} {
		if _, err := load(top); err == nil {
			t.Errorf("%s: loaded", name)
		}
	}
	if _, err := load(m{"header_source": remote}); err == nil || !strings.Contains(err.Error(), "Run the header daemon on this host") {
		t.Fatalf("what a source on another host is told: %v", err)
	}
	// A source that does not answer fails the start.
	c := &config{HeaderSource: "chaintracks:http://127.0.0.1:1/v2", HeaderNetwork: "regtest"}
	if _, _, err := openHeaders(context.Background(), c); err == nil {
		t.Fatal("headers opened with no source answering")
	}
}

// "certified" runs only with a view of spends: "members.chain", held to
// the group read's rule of two nodes unless one is allowed, and allowed
// without "members.hosts".
func TestCertifiedNeedsChain(t *testing.T) {
	dir := t.TempDir()
	load := func(members m) (*config, error) {
		net := m{"name": "blue", "topic": "tm_pt_" + strings.Repeat("ab", 32) + "_0", "topic_proof": "p", "grants": "g", "home": "h", "state": "s",
			"vrf": "blue", "table": 1001, "device": "bgwblue", "address": "2001:db8:a::2", "attachments": []m{{"kind": "tun"}},
			"certified": true}
		if members != nil {
			net["members"] = members
		}
		p := filepath.Join(dir, "c.json")
		b, _ := json.Marshal(m{"headers": "h.txt", "networks": []m{net}})
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return loadConfig(p)
	}
	const a, b = "asset:http://node-a.example:8090", "asset:http://node-b.example:8090"
	for _, ok := range []m{{"chain": []string{a, b}}, {"chain": []string{a}, "allow_one_chain": true}} {
		if _, err := load(ok); err != nil {
			t.Errorf("%v: %v", ok, err)
		}
	}
	for name, bad := range map[string]m{
		"no members":       nil,
		"no chain":         {"allow_one_chain": true},
		"one, not allowed": {"chain": []string{a}},
	} {
		if _, err := load(bad); err == nil || !strings.Contains(err.Error(), "members.chain") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// "lab_bits" lowers the work rule, so it is taken only on a lab chain: a
// header daemon held to regtest. Elsewhere the start refuses it.
func TestLabBitsLabOnly(t *testing.T) {
	dir := t.TempDir()
	load := func(top m) (*config, error) {
		net := m{"name": "blue", "topic": "tm_pt_" + strings.Repeat("ab", 32) + "_0", "topic_proof": "p", "grants": "g", "home": "h", "state": "s",
			"vrf": "blue", "table": 1001, "device": "bgwblue", "address": "2001:db8:a::2", "attachments": []m{{"kind": "tun"}},
			"certified": true, "lab_bits": 1, "members": m{"chain": []string{"asset:http://node-a.example:8090"}, "allow_one_chain": true}}
		top["networks"] = []m{net}
		p := filepath.Join(dir, "c.json")
		b, _ := json.Marshal(top)
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return loadConfig(p)
	}
	const own = "chaintracks:http://127.0.0.1:8090/chaintracks/v2"
	if _, err := load(m{"header_source": own, "header_network": "regtest"}); err != nil {
		t.Fatal(err)
	}
	for name, top := range map[string]m{
		"a headers file": {"headers": "h.txt"},
		"main":           {"header_source": own},
		"main, named":    {"header_source": own, "header_network": "main"},
		"the test chain": {"header_source": own, "header_network": "test"},
	} {
		if _, err := load(top); err == nil || !strings.Contains(err.Error(), `"lab_bits"`) {
			t.Errorf("%s: %v, want lab_bits refused", name, err)
		}
	}
}

// The "interest" block, and the topics a network wants.
func TestInterestConfig(t *testing.T) {
	dir := t.TempDir()
	net := m{"name": "blue", "topic": "tm_pt_" + strings.Repeat("ab", 32) + "_0", "topic_proof": "p", "grants": "g", "home": "h", "state": "s",
		"vrf": "blue", "table": 1001, "device": "bgwblue", "address": "2001:db8:a::2", "attachments": []m{{"kind": "tun"}}}
	load := func(in m) (*config, error) {
		p := filepath.Join(dir, "c.json")
		b, _ := json.Marshal(m{"headers": "h.txt", "networks": []m{net}, "interest": in})
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return loadConfig(p)
	}
	c, err := load(m{"upstreams": []string{"192.0.2.1:9300", "[2001:db8::1]:9300"}, "bind": "192.0.2.9:9301", "key_file": "interest.key",
		"deliver_to": "192.0.2.9:9171", "lifetime": "5m"})
	if err != nil {
		t.Fatal(err)
	}
	if c.Interest.KeyFile != filepath.Join(dir, "interest.key") {
		t.Fatalf("the key file is not beside the configuration: %s", c.Interest.KeyFile)
	}
	for name, in := range map[string]m{
		"no key file":           {"upstreams": []string{"192.0.2.1:9300"}},
		"a name for an address": {"upstreams": []string{"relay.example:9300"}, "key_file": "k"},
		"a bind that is none":   {"upstreams": []string{"192.0.2.1:9300"}, "key_file": "k", "bind": "x"},
		"a key and no upstream": {"key_file": "k"},
		"a lifetime of days":    {"upstreams": []string{"192.0.2.1:9300"}, "key_file": "k", "lifetime": "48h"},
		"an unknown field":      {"upstreams": []string{"192.0.2.1:9300"}, "key_file": "k", "relay": "x"},
	} {
		if _, err := load(in); err == nil {
			t.Errorf("%s: loaded", name)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "interest.key")); err == nil {
		t.Fatal("reading the configuration made a key")
	}

	// -check reads the key file as the start would, and makes none.
	var said bytes.Buffer
	if err := checkInterest(c, &said); err != nil || !strings.Contains(said.String(), "no key file") {
		t.Fatalf("a check with no key file yet: %v %q", err, said.String())
	}
	if _, err := os.Stat(c.Interest.KeyFile); err == nil {
		t.Fatal("a check made a key")
	}
	good := strings.Repeat("11", 32)
	for name, f := range map[string]struct {
		body string
		mode os.FileMode
		ok   bool
	}{
		"a key":                   {good, 0o600, true},
		"a key others can read":   {good, 0o644, false},
		"a key of the wrong size": {good[:60], 0o600, false},
	} {
		if err := os.WriteFile(c.Interest.KeyFile, []byte(f.body), f.mode); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(c.Interest.KeyFile, f.mode); err != nil {
			t.Fatal(err)
		}
		said.Reset()
		err := checkInterest(c, &said)
		if (err == nil) != f.ok || said.Len() != 0 {
			t.Errorf("%s: %v %q", name, err, said.String())
		}
		if err != nil && strings.Contains(err.Error(), f.body) {
			t.Errorf("%s: the error names the key", name)
		}
	}
	if err := os.Remove(c.Interest.KeyFile); err != nil {
		t.Fatal(err)
	}
	if err := checkInterest(&config{}, &said); err != nil || said.Len() != 0 {
		t.Fatal("a check of no interest")
	}

	// Where the hop is told to deliver against where the gateway listens.
	for name, k := range map[string]struct {
		to, shared, own string
		warns           bool
	}{
		"not set":                        {"", "", "", false},
		"the shared listener":            {"192.0.2.9:9171", "192.0.2.9:9171", "", false},
		"a network's listener":           {"192.0.2.9:9171", "", "192.0.2.9:9171", false},
		"a listener on every address":    {"192.0.2.9:9171", "0.0.0.0:9171", "", false},
		"a listener with no address":     {"192.0.2.9:9171", ":9171", "", false},
		"another port":                   {"192.0.2.9:9172", "192.0.2.9:9171", "", true},
		"another address":                {"192.0.2.8:9171", "192.0.2.9:9171", "", true},
		"no listener":                    {"192.0.2.9:9171", "", "", true},
		"another port, on every address": {"192.0.2.9:9172", "[::]:9171", "", true},
	} {
		w := &config{Networks: []network{{}}}
		w.Interest.DeliverTo, w.Plane.Deliver, w.Networks[0].Plane.Deliver = k.to, k.shared, k.own
		if got := deliverWarning(w); (got != "") != k.warns {
			t.Errorf("%s: %q", name, got)
		}
	}

	var id [32]byte
	id[0] = 0xab
	name := "tm_pt_" + strings.Repeat("ab", 32) + "_0"
	static := &ready{cfg: &network{Topic: name, AllowClearTopic: true}, network: id}
	if got := wanted(static); len(got) != 0 {
		t.Fatalf("a network with no carry name wants %v", got)
	}
	static.cfg.Plane.Topic = "lane"
	if got := wanted(static); len(got) != 1 || got[0] != "lane" {
		t.Fatalf("under a carry name: %v", got)
	}
	static.cfg.AllowClearTopic = false
	if got := wanted(static); len(got) != 1 || got[0] != "lane" {
		t.Fatalf("a sealed topic under a carry name: %v", got)
	}
	// A name that only starts like a provable one: its topic is not used,
	// whatever the plane says, and the start says so.
	static.cfg.Topic = "tm_pt_short"
	if got := wanted(static); len(got) != 0 {
		t.Fatalf("a network whose name is not provable wants %v", got)
	}
	if got := topicWarnings(&config{Networks: []network{*static.cfg, {Name: "red", Topic: name}}}); len(got) != 1 || !strings.Contains(got[0], "tm_pt_short") || !strings.Contains(got[0], "not used") {
		t.Fatalf("the warnings: %q", got)
	}
}
