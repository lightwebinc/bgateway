package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Every path in the configuration is taken from the file's own directory,
// wherever the gateway is started from: a network's certificates and a
// station's funded-state feed file among them. An absolute path and a
// feed URL are left as they are written.
func TestConfigPathsFromItsDirectory(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(t.TempDir()) // the working directory is not the file's
	net := m{"name": "blue", "topic": "tm_pt_" + strings.Repeat("ab", 32) + "_0", "topic_proof": "p", "grants": "g", "home": "h", "state": "s",
		"vrf": "blue", "table": 1001, "device": "bgwblue", "address": "2001:db8:a::2", "attachments": []m{{"kind": "tun"}},
		"certs": []string{"one.cert", "sub/two.cert", "/etc/bgw/three.cert"}}
	p := filepath.Join(dir, "c.json")
	b, _ := json.Marshal(m{"headers": "headers.txt", "networks": []m{net}})
	if err := os.WriteFile(p, b, 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := loadConfig(p)
	if err != nil {
		t.Fatal(err)
	}
	n := c.Networks[0]
	want := []string{filepath.Join(dir, "one.cert"), filepath.Join(dir, "sub/two.cert"), "/etc/bgw/three.cert"}
	if len(n.Certs) != 3 || n.Certs[0] != want[0] || n.Certs[1] != want[1] || n.Certs[2] != want[2] {
		t.Fatalf("certs %q, want %q", n.Certs, want)
	}
	if n.Grants != filepath.Join(dir, "g") || n.Home != filepath.Join(dir, "h") {
		t.Fatalf("grants %q, home %q", n.Grants, n.Home)
	}

	abs := func(s *string) {
		if *s != "" && !filepath.IsAbs(*s) {
			*s = filepath.Join(dir, *s)
		}
	}
	const feedURL = "http://127.0.0.1:9601/v1/funded"
	for feed, want := range map[string]string{
		"feed.json":      filepath.Join(dir, "feed.json"),
		"run/feed.json":  filepath.Join(dir, "run/feed.json"),
		"/run/feed.json": "/run/feed.json",
		feedURL:          feedURL,
	} {
		s := &stationConfig{Topic: "tm_pt_" + strings.Repeat("ab", 32) + "_0", TopicProof: "p", Home: "h", State: "s", Listen: "[::1]:8770",
			Neighbors: []stationNeighbor{{Key: stationKey(1), Channel: strings.Repeat("1", 64), Networks: []string{"tm_x"}, SendCap: &sendCap{unlimited: true}}, {Key: stationKey(2), Channel: strings.Repeat("2", 64), Networks: []string{"tm_x"}, SendCap: &sendCap{unlimited: true}}},
			Meter:     &stationMeter{Listen: "127.0.0.1:0"},
			Funded:    &stationFunded{Feed: feed}}
		if err := s.check(abs); err != nil {
			t.Fatalf("feed %q: %v", feed, err)
		}
		if s.Funded.Feed != want {
			t.Errorf("feed %q is read at %q, want %q", feed, s.Funded.Feed, want)
		}
	}
}

// What a snapshot holds now, and not a count of events, is exported as a
// gauge: a series named _total that goes down reads as a counter reset.
func TestLevelsAreGauges(t *testing.T) {
	for _, name := range []string{"topic_keys", "site_unbound", "routes_two_sites", "hop_links", "hop_links_up", "links", "links_up"} {
		if !gauges[name] {
			t.Errorf("%s is exported as a counter", name)
		}
	}
	for _, name := range []string{"topic_keys_dropped", "runs_started", "handovers_sent"} {
		if gauges[name] {
			t.Errorf("%s is exported as a gauge", name)
		}
	}
}
