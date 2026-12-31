package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"

	"github.com/lightwebinc/bgateway/internal/transit"
)

func stationKey(seed byte) string {
	k, _ := ec.PrivateKeyFromBytes([]byte(strings.Repeat(string(rune(seed)), 32)))
	return hex.EncodeToString(k.PubKey().Compressed())
}

// A paid station's configuration: what is refused, and what is taken.
func TestStationPayConfig(t *testing.T) {
	a, b := stationKey(1), stationKey(2)
	ch := func(c byte) string { return strings.Repeat(string("0123456789abcdef"[c]), 64) }
	base := func() *stationConfig {
		return &stationConfig{Topic: "tm_pt_" + strings.Repeat("ab", 32) + "_0", TopicProof: "p", Home: "h", State: "s", Listen: "[::1]:8770",
			Neighbors: []stationNeighbor{{Key: a, Channel: ch(1), Networks: []string{"tm_x"}, SendCap: &sendCap{bytes: 1 << 20}}, {Key: b, Channel: ch(2), Networks: []string{"tm_x"}, SendCap: &sendCap{unlimited: true}}},
			Meter:     &stationMeter{Listen: "127.0.0.1:0"},
			Funded:    &stationFunded{Feed: "http://127.0.0.1:9601/v1/funded"}}
	}
	if err := base().check(func(*string) {}); err != nil {
		t.Fatalf("a paid station: %v", err)
	}
	unpaid := base()
	unpaid.Funded, unpaid.Meter = nil, nil
	unpaid.Neighbors = []stationNeighbor{{Key: a}, {Key: b}}
	if err := unpaid.check(func(*string) {}); err != nil {
		t.Fatalf("an unpaid station: %v", err)
	}
	for name, tc := range map[string]struct {
		mut  func(*stationConfig)
		want string
	}{
		"funded without meter": {func(c *stationConfig) { c.Meter = nil }, `needs "meter"`},
		"meter not loopback":   {func(c *stationConfig) { c.Meter.Listen = "192.0.2.1:1" }, "loopback"},
		"meter period":         {func(c *stationConfig) { c.Meter.Period = dur(1500 * time.Millisecond) }, "meter"},
		"feed not loopback":    {func(c *stationConfig) { c.Funded.Feed = "http://192.0.2.1:9601/v1/funded" }, "loopback"},
		"feed https":           {func(c *stationConfig) { c.Funded.Feed = "https://127.0.0.1:9601/v1/funded" }, "plain http"},
		"feed empty":           {func(c *stationConfig) { c.Funded.Feed = "" }, "empty"},
		"poll":                 {func(c *stationConfig) { c.Funded.Poll = dur(2 * time.Minute) }, "poll"},
		"credit window":        {func(c *stationConfig) { c.Funded.CreditWindowMs = 1 << 40 }, "credit_window_ms"},
		"a neighbor unpaid":    {func(c *stationConfig) { c.Neighbors[1].Channel = "" }, `each neighbor's "channel"`},
		"a channel twice":      {func(c *stationConfig) { c.Neighbors[1].Channel = ch(1) }, "named twice"},
		"a channel not hex":    {func(c *stationConfig) { c.Neighbors[1].Channel = strings.Repeat("A", 64) }, "channel"},
		"channel without door": {func(c *stationConfig) { c.Funded = nil }, `"channel" without "funded"`},
		"no networks":          {func(c *stationConfig) { c.Neighbors[1].Networks = nil }, `each neighbor's "networks"`},
		"a network twice":      {func(c *stationConfig) { c.Neighbors[1].Networks = []string{"tm_x", "tm_x"} }, "named twice"},
		"a network empty":      {func(c *stationConfig) { c.Neighbors[1].Networks = []string{""} }, "empty"},
		"no send cap":          {func(c *stationConfig) { c.Neighbors[1].SendCap = nil }, `needs each neighbor's "send_cap"`},
		"a share uncapped":     {func(c *stationConfig) { c.Neighbors[1].SenderShare = 10 }, `"sender_share" without`},
		"a share over 100":     {func(c *stationConfig) { c.Neighbors[0].SenderShare = 101 }, "1 to 100 percent"},
		"a cap too small":      {func(c *stationConfig) { c.Neighbors[0].SendCap.bytes = 200 << 10 }, "less than 131072"},
		"a cap without meter": {func(c *stationConfig) {
			c.Funded, c.Meter = nil, nil
			c.Neighbors[0].Channel, c.Neighbors[1].Channel = "", ""
		}, `"send_cap" needs "meter"`},
		"a segment size": {func(c *stationConfig) { v := 100; c.MSS = &v }, `"mss"`},
		"too many links": {func(c *stationConfig) {
			for i := range 1023 {
				c.Neighbors[1].Networks = append(c.Neighbors[1].Networks, fmt.Sprintf("tm_n%d", i))
			}
		}, "more than 2048"},
	} {
		c := base()
		tc.mut(c)
		if err := c.check(func(*string) {}); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: %v, want %q", name, err, tc.want)
		}
	}
}

// A send cap is a whole number of bytes, or "unlimited", and nothing else.
func TestSendCapJSON(t *testing.T) {
	var n stationNeighbor
	for _, bad := range []string{`0`, `-1`, `1.5`, `1e6`, `"1000"`, `"none"`, `true`, `9007199254740992`, `99999999999999999999`} {
		if err := json.Unmarshal([]byte(`{"send_cap":`+bad+`}`), &n); err == nil {
			t.Fatalf("send_cap %s taken", bad)
		}
	}
	if err := json.Unmarshal([]byte(`{"send_cap":300000,"sender_share":60}`), &n); err != nil || n.SendCap.bytes != 300000 || n.SenderShare != 60 {
		t.Fatalf("%+v %v", n, err)
	}
	if err := json.Unmarshal([]byte(`{"send_cap":"unlimited"}`), &n); err != nil || !n.SendCap.unlimited {
		t.Fatalf("%+v %v", n, err)
	}
	// The share's default, as the station gets it.
	s := &stationConfig{Meter: &stationMeter{}}
	var sn transit.StationNeighbor
	if err := s.capOf(&stationNeighbor{SendCap: &sendCap{bytes: 1 << 20}}, &sn); err != nil || sn.Cap == nil || *sn.Cap != (transit.Cap{Bytes: 1 << 20, Share: 50}) {
		t.Fatalf("%+v %v", sn.Cap, err)
	}
}

// The feed is read from a loopback URL or a file, bounded, and applied;
// one that does not parse is refused and the last one held.
func TestStationPayFeed(t *testing.T) {
	a := stationKey(1)
	key, _ := parseKey(a)
	ch := strings.Repeat("a", 64)
	doc := func(state string) string {
		return `{"v":1,"generated_at":"` + time.Now().UTC().Format("2006-01-02T15:04:05Z") + `","credit_window_ms":60000,"publishers":{},` +
			`"throttle":{"bytes_per_second":1,"packets_per_second":1},"channels":{"` + ch + `":{"payer":"` + a + `","schema":"flow5-v1","state":"` + state + `"}}}`
	}
	body := doc("funded")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(body)) }))
	defer srv.Close()
	file := filepath.Join(t.TempDir(), "feed.json")
	if err := os.WriteFile(file, []byte(doc("dropped")), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, src := range []string{srv.URL + "/v1/funded", file} {
		c := &stationConfig{Neighbors: []stationNeighbor{{Key: a, Channel: ch}}, Meter: &stationMeter{Listen: "127.0.0.1:0"},
			Funded: &stationFunded{Feed: src}}
		var logs []string
		p, err := c.pay(func(f string, _ ...any) { logs = append(logs, f) })
		if err != nil {
			t.Fatal(err)
		}
		p.poll(context.Background())
		want := map[bool]string{true: "pass", false: "stop"}[src != file]
		if got := p.door.Judge(key); got.String() != want {
			t.Fatalf("%s: %s, want %s", src, got, want)
		}
		if src != file {
			body = "{"
			p.poll(context.Background())
			if p.polls["refused"] != 1 || len(logs) != 1 || p.door.Judge(key).String() != "pass" {
				t.Fatalf("a bad feed: polls %v, logs %v", p.polls, logs)
			}
		}
		line := map[string]any{}
		p.report(line)
		if _, ok := line["door_funded"]; !ok || line["leaves_in_bytes"] != uint64(0) {
			t.Fatalf("report: %v", line)
		}
	}
}
