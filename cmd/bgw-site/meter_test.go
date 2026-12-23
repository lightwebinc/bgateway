package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/flowtap"
)

// TestMeter runs two gateways as the command does, each with its link
// meter on, and reads both meters as bflow's tap reader would: every link
// has one id at both ends (the ids -check names), and what one gateway
// sent on it is what the other received.
func TestMeter(t *testing.T) {
	x := newFixture(t)
	homeA, idA := x.home("a", 64, 1)
	homeB, idB := x.home("b", 64, 1)
	topic, proof := x.topic(homeA, 0)
	headers := x.headersFile()
	la, lb := freePort(t), freePort(t)
	file := x.sign(homeA, topic, "blue.grants", table(1,
		member{idA, "a", "2001:db8:a::/48", "2001:db8:a::/64", la}, member{idB, "b", "2001:db8:b::/48", "2001:db8:b::/64", lb}))
	config := func(name, home, listen, addr, meter string) string {
		return x.write(name+".json", m{"headers": headers, "max_age": 0, "meter": m{"listen": meter, "period": "1s"}, "networks": []m{{
			"name": "blue", "topic": topic, "topic_proof": proof, "grants": file, "home": home, "state": filepath.Join(x.dir, name+"-state"),
			"vrf": "blue", "table": 1001, "device": "bgwblue", "address": addr, "attachments": []m{{"kind": "tun"}},
			"link": m{"listen": listen, "retry": "1s"},
		}}})
	}
	ma, mb := freePort(t), freePort(t)
	cfgA, cfgB := config("a", homeA, la, "2001:db8:a::2", ma), config("b", homeB, lb, "2001:db8:b::2", mb)

	// -check names the two ids of each link.
	var so, se bytes.Buffer
	if code := run(context.Background(), []string{"-config", cfgA, "-check"}, &so, &se, env{}); code != 0 || !strings.Contains(so.String(), "    meter: out bgw-") {
		t.Fatalf("check: %s %s", so.String(), se.String())
	}
	a, b := start(t, cfgA), start(t, cfgB)
	deadline := time.Now().Add(20 * time.Second)
	crossed := false
	for !crossed && time.Now().Before(deadline) {
		a.dev.in <- udp("2001:db8:a::10", "2001:db8:b::10", 100)
		select {
		case <-b.dev.out:
			crossed = true
		case <-time.After(100 * time.Millisecond):
		}
	}
	if !crossed {
		t.Fatalf("nothing crossed: a: %s\nb: %s", a.errs.String(), b.errs.String())
	}
	for range 50 {
		a.dev.in <- udp("2001:db8:a::10", "2001:db8:b::10", 400)
		b.dev.in <- udp("2001:db8:b::10", "2001:db8:a::10", 200)
	}
	// Wait for the gateways to deliver every packet, then for the
	// periods that hold them to close at both.
	drained := 0
	for drained < 50+50 && time.Now().Before(deadline) {
		select {
		case <-a.dev.out:
			drained++
		case <-b.dev.out:
			drained++
		case <-time.After(5 * time.Second):
			t.Fatalf("delivered %d of 100", drained)
		}
	}
	network := objfmt.TopicID(topic)
	ab, ba := flowtap.LinkID(network, key(t, idA), key(t, idB)), flowtap.LinkID(network, key(t, idB), key(t, idA))
	if !strings.Contains(so.String(), "meter: out "+ab+", in "+ba) {
		t.Fatalf("check names other ids: %s (want out %s, in %s)", so.String(), ab, ba)
	}
	var atA, atB map[string]map[string]uint64
	for time.Now().Before(deadline) {
		time.Sleep(300 * time.Millisecond)
		atA, atB = tapLeaves(t, ma), tapLeaves(t, mb)
		if atA[ab]["packets_ab_cumulative"] >= 51 && atB[ab]["packets_ab_cumulative"] == atA[ab]["packets_ab_cumulative"] &&
			atA[ba]["packets_ab_cumulative"] == 50 && atB[ba]["packets_ab_cumulative"] == 50 {
			break
		}
	}
	for _, id := range []string{ab, ba} {
		if atA[id]["bytes_ab_cumulative"] == 0 || atA[id]["bytes_ab_cumulative"] != atB[id]["bytes_ab_cumulative"] ||
			atA[id]["packets_ab_cumulative"] != atB[id]["packets_ab_cumulative"] {
			t.Fatalf("link %s: a %v, b %v", id, atA[id], atB[id])
		}
	}
	if atB[ba]["bytes_ab_cumulative"] != 50*uint64(len(udp("2001:db8:b::10", "2001:db8:a::10", 200))) {
		t.Fatalf("bytes from b: %v", atB[ba])
	}
	if code := a.stop(); code != 0 {
		t.Fatalf("a: exit %d: %s", code, a.errs.String())
	}
	// On exit a line for each link gives what it carried.
	var line map[string]any
	for _, l := range strings.Split(a.out.String(), "\n") {
		if strings.Contains(l, `"meter_link"`) && strings.Contains(l, ab) {
			if err := json.Unmarshal([]byte(l), &line); err != nil {
				t.Fatal(err)
			}
		}
	}
	if line == nil || line["on"] != "blue" || uint64(line["packets"].(float64)) != atA[ab]["packets_ab_cumulative"] {
		t.Fatalf("exit lines: %s", a.out.String())
	}
}

func key(t *testing.T, s string) [33]byte {
	t.Helper()
	var k [33]byte
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != 33 {
		t.Fatalf("key %q", s)
	}
	copy(k[:], b)
	return k
}

// tapLeaves reads a meter's whole ring over HTTP and returns each link's
// latest leaf.
func tapLeaves(t *testing.T, addr string) map[string]map[string]uint64 {
	t.Helper()
	resp, err := http.Get("http://" + addr + flowtap.TapPath + "?since=0&limit=256")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	var doc struct {
		Records []struct {
			Leaves []json.RawMessage `json:"leaves"`
		} `json:"records"`
		V int `json:"v"`
	}
	if err := json.Unmarshal(body, &doc); err != nil || doc.V != 1 {
		t.Fatalf("tap: %v %s", err, body)
	}
	out := map[string]map[string]uint64{}
	for _, r := range doc.Records {
		for _, raw := range r.Leaves {
			var l map[string]any
			if err := json.Unmarshal(raw, &l); err != nil {
				t.Fatal(err)
			}
			n := map[string]uint64{}
			for k, v := range l {
				if f, ok := v.(float64); ok {
					n[k] = uint64(f)
				}
			}
			out[l["link"].(string)] = n
		}
	}
	return out
}

func TestMeterConfigRefused(t *testing.T) {
	dir := t.TempDir()
	net := m{"name": "blue", "topic": "tm_pt_" + strings.Repeat("ab", 32) + "_0", "topic_proof": "p", "grants": "g", "home": "h", "state": "s",
		"vrf": "blue", "table": 1001, "device": "bgwblue", "address": "2001:db8:a::2", "attachments": []m{{"kind": "tun"}}}
	load := func(meter m) error {
		p := filepath.Join(dir, "c.json")
		b, _ := json.Marshal(m{"headers": "headers.txt", "networks": []m{net}, "meter": meter})
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := loadConfig(p)
		return err
	}
	if err := load(m{"listen": "127.0.0.1:9751", "period": "60s", "ring": 16}); err != nil {
		t.Fatalf("a good meter: %v", err)
	}
	for name, meter := range map[string]m{
		"a meter off the host":     {"listen": "192.0.2.1:9751"},
		"a host name":              {"listen": "localhost:9751"},
		"every address":            {"listen": "[::]:9751"},
		"a period under a second":  {"listen": "127.0.0.1:9751", "period": "500ms"},
		"a period of a fraction":   {"listen": "127.0.0.1:9751", "period": "1500ms"},
		"a period over a day":      {"listen": "127.0.0.1:9751", "period": "25h"},
		"a ring too long":          {"listen": "127.0.0.1:9751", "ring": flowtap.MaxRing + 1},
		"a period with no listen":  {"period": "60s"},
		"an unknown meter setting": {"listen": "127.0.0.1:9751", "file": "x"},
	} {
		if err := load(meter); err == nil {
			t.Errorf("%s: loaded", name)
		}
	}
}

// -check refuses networks whose links would pass the meter's bound: each
// link is two directed links, and the meter holds at most 2,048. Two
// networks of 513 peers each are 2,052.
func TestMeterLinkCap(t *testing.T) {
	x := newFixture(t)
	homeA, idA := x.home("a", 64, 1)
	homeC, idC := x.home("c", 64, 1)
	blue, blueProof := x.topic(homeA, 0)
	red, redProof := x.topic(homeC, 0)
	headers := x.headersFile()
	var peers []member
	for i := range 513 {
		k, err := ec.NewPrivateKey()
		if err != nil {
			t.Fatal(err)
		}
		pre := fmt.Sprintf("2001:db8:%x::", 0x100+i)
		peers = append(peers, member{hex.EncodeToString(k.PubKey().Compressed()), fmt.Sprintf("p%d", i), pre + "/48", pre + "/64",
			fmt.Sprintf("127.0.0.1:%d", 20000+i)})
	}
	file := func(owner, topic, out, id string, peers []member) string {
		return x.sign(owner, topic, out, table(1, append([]member{{id, "a", "2001:db8:a::/48", "2001:db8:a::/64", "127.0.0.1:19999"}}, peers...)...))
	}
	network := func(name, topic, proof, grants, home string, tab int) m {
		return m{"name": name, "topic": topic, "topic_proof": proof, "grants": grants, "home": home, "state": filepath.Join(x.dir, name+"-state"),
			"vrf": name, "table": tab, "device": "bgw" + name, "address": "2001:db8:a::2",
			"attachments": []m{{"kind": "tun"}}, "link": m{"listen": "127.0.0.1:19999", "retry": "1s"}}
	}
	blueFile, redFile := file(homeA, blue, "blue.grants", idA, peers), file(homeC, red, "red.grants", idC, peers)
	check := func(nets ...m) (int, string) {
		cfg := x.write("cap.json", m{"headers": headers, "max_age": 0, "meter": m{"listen": "127.0.0.1:9751"}, "networks": nets})
		var so, se bytes.Buffer
		code := run(context.Background(), []string{"-config", cfg, "-check"}, &so, &se, env{})
		return code, se.String()
	}
	if code, out := check(network("blue", blue, blueProof, blueFile, homeA, 1001)); code != 0 {
		t.Fatalf("one network of 1,026 directed links: exit %d: %s", code, out)
	}
	if code, out := check(network("blue", blue, blueProof, blueFile, homeA, 1001), network("red", red, redProof, redFile, homeC, 1002)); code == 0 ||
		!strings.Contains(out, "2052 directed links") {
		t.Fatalf("two networks of 2,052 directed links: exit %d: %s", code, out)
	}
}
