package main

import (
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
	node := []string{"asset:http://node.example:8090"}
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
	static := base()
	delete(static, "records")
	static["grants"] = "g"
	for name, n := range map[string]m{
		"one host":                   with(base(), m{"hosts": two[:1], "chain": node}),
		"one host named twice":       with(base(), m{"hosts": []string{two[0], two[0] + "/"}, "chain": node}),
		"a host that is no URL":      with(base(), m{"hosts": []string{"borg-a", two[1]}, "chain": node}),
		"no chain view":              with(base(), m{"hosts": two}),
		"a chain view of no node":    with(base(), m{"hosts": two, "chain": []string{"woc:main"}}),
		"two backends in one view":   with(base(), m{"hosts": two, "chain": []string{node[0] + ",woc:main"}}),
		"a chain view and no host":   with(base(), m{"chain": node}),
		"read too often":             with(base(), m{"hosts": two, "chain": node, "every": "10ms"}),
		"on a static file":           with(static, m{"hosts": two, "chain": node}),
		"an unknown field":           with(base(), m{"hosts": two, "chain": node, "group": "x"}),
		"more hosts than are asked":  with(base(), m{"hosts": strings.Fields(strings.Repeat("https://h.example ", 17)), "chain": node}),
		"allow_one_host and no host": with(base(), m{"allow_one_host": true}),
		"reset_floor and no host":    with(base(), m{"reset_floor": true}),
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
	n.Members.Chain = []string{"asset:http://node.example:8090"}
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
	two := []string{"chaintracks:http://127.0.0.1:8090/chaintracks/v2", "chaintracks:https://headers.example/v2"}
	if _, err := load(m{"header_sources": two, "header_network": "regtest"}); err != nil {
		t.Fatal(err)
	}
	for name, top := range map[string]m{
		"neither":                     {},
		"both":                        {"headers": "h.txt", "header_sources": two},
		"a network and a file":        {"headers": "h.txt", "header_network": "regtest"},
		"a source that is none":       {"header_sources": []string{"ftp://x"}},
		"a network that is none":      {"header_sources": two, "header_network": "dev"},
		"bare routes on another host": {"header_sources": []string{"http://headers.example:8090"}},
	} {
		if _, err := load(top); err == nil {
			t.Errorf("%s: loaded", name)
		}
	}
	// Sources that do not answer fail the start.
	c := &config{HeaderSources: []string{"chaintracks:http://127.0.0.1:1/v2"}, HeaderNetwork: "regtest"}
	if _, _, err := openHeaders(context.Background(), c); err == nil {
		t.Fatal("headers opened with no source answering")
	}
}
