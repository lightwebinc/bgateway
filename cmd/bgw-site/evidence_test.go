package main

import (
	"context"
	"encoding/json"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bvpc/evidence"
	"github.com/lightwebinc/bvpc/evidence/evtest"
	"github.com/lightwebinc/bvpc/vrec"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/records"
	"github.com/lightwebinc/bgateway/internal/records/rectest"
)

// The "evidence" block names the validators every network on records
// asks; with none, or one, the start warns; a mistake stops it.
func TestEvidenceConfig(t *testing.T) {
	dir := t.TempDir()
	net := m{"name": "blue", "topic": "tm_pt_" + strings.Repeat("ab", 32) + "_0", "topic_proof": "p", "home": "h", "state": "s",
		"records": m{"hosts": []string{"https://a.example", "https://b.example"}},
		"vrf":     "blue", "table": 1001, "device": "bgwblue", "address": "2001:db8:a::2", "attachments": []m{{"kind": "tun"}}}
	load := func(ev m) (*config, error) {
		top := m{"headers": "h.txt", "networks": []m{net}}
		if ev != nil {
			top["evidence"] = ev
		}
		p := filepath.Join(dir, "c.json")
		b, _ := json.Marshal(top)
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return loadConfig(p)
	}
	c, err := load(nil)
	if err != nil {
		t.Fatal(err)
	}
	if w := evidenceWarnings(c); len(w) != 1 || !strings.Contains(w[0], evidence.WarnNone) || len(c.evidenceChecker().Validators) != 0 {
		t.Fatalf("no validator: %v", w)
	}
	c, err = load(m{"routinator": "bin/routinator", "routinator_tals": "tals", "routinator_cache": "rt",
		"rpki_client": "/usr/sbin/rpki-client", "rpki_client_tals": []string{"tals/lab.tal"}, "rpki_client_cache": "rc", "timeout": "5s", "ttl": "30s"})
	if err != nil {
		t.Fatal(err)
	}
	ck := c.evidenceChecker()
	if w := evidenceWarnings(c); len(w) != 0 || len(ck.Validators) != 2 || ck.Timeout != 5*time.Second || ck.TTL != 30*time.Second {
		t.Fatalf("two validators: %v %+v", w, ck)
	}
	if rt := ck.Validators[0].(*evidence.Routinator); rt.Path != filepath.Join(dir, "bin/routinator") || rt.TALDir != filepath.Join(dir, "tals") {
		t.Fatalf("paths are not taken from the configuration's directory: %+v", rt)
	}
	if rc := ck.Validators[1].(*evidence.RPKIClient); rc.TALs[0] != filepath.Join(dir, "tals/lab.tal") {
		t.Fatalf("rpki-client TALs: %v", rc.TALs)
	}
	if c, err = load(m{"routinator": "/r", "routinator_tals": "/t"}); err != nil || len(evidenceWarnings(c)) != 1 ||
		!strings.Contains(evidenceWarnings(c)[0], evidence.WarnOne) {
		t.Fatalf("one validator: %v", err)
	}
	for name, ev := range map[string]m{
		"routinator without TALs":  {"routinator": "/r"},
		"rpki-client without TALs": {"rpki_client": "/c"},
		"TALs without a validator": {"rpki_client_tals": []string{"/t"}},
		"a negative timeout":       {"routinator": "/r", "routinator_tals": "/t", "timeout": "-1s"},
		"a negative grace":         {"routinator": "/r", "routinator_tals": "/t", "grace": "-1s"},
		"a negative ttl":           {"routinator": "/r", "routinator_tals": "/t", "ttl": "-1s"},
		"an unknown key":           {"validators": []string{"/r"}},
	} {
		if _, err := load(ev); err == nil {
			t.Errorf("%s: loaded", name)
		}
	}
}

// TestRecordsEvidence runs gateways as the command does on records where
// b's grant is by evidence kind 2. The validator the "evidence" block
// names is a stand-in that accepts (a script that answers as Routinator
// does); the overlay hosts accept with a fake. With no "evidence" block a
// refuses b's route and nothing crosses; with it a packet crosses.
func TestRecordsEvidence(t *testing.T) {
	x := newFixture(t)
	homeA, _ := x.home("a", 64, 1)
	homeB, _ := x.home("b", 64, 1)
	topic, proof := x.topic(homeA, 0)
	pa, doneA := x.signer(homeA)
	pb, doneB := x.signer(homeB)
	headers := x.headersFile()
	la, lb := freePort(t), freePort(t)
	later := time.Now().Add(time.Hour)
	id := objfmt.TopicID(topic)
	gb := rectest.Grant(id, pb.ID, "b", "2001:db8:b::/48", 64, 1, later)
	ev, err := evtest.Kind2(pb.ID, 64500, []vrec.Prefix{{Prefix: netip.MustParsePrefix("2001:db8:b::/48")}}, time.Now().Add(-time.Hour), later)
	if err != nil {
		t.Fatal(err)
	}
	gb.Evidence, gb.EvidenceData, gb.AS, gb.HasAS = vrec.EvidenceAttestation, ev, 64500, true
	recs := [][]byte{pa.Carry(t, rectest.Network(id, 1280, 3600, false, 1, later)),
		pa.Carry(t, rectest.Grant(id, pa.ID, "a", "2001:db8:a::/48", 64, 1, later)), pa.Carry(t, gb),
		pa.Carry(t, rectest.Route(id, pa.ID, "a", "2001:db8:a::/64", la, 1, later)), pb.Carry(t, rectest.Route(id, pb.ID, "b", "2001:db8:b::/64", lb, 1, later))}
	doneA()
	doneB()
	pf, err := readBounded(proof, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	tracker, err := lab.LoadHeaders(headers)
	if err != nil {
		t.Fatal(err)
	}
	accept := &evidence.Checker{Validators: []evidence.Validator{&evidence.Fake{}}}
	var urls []string
	for range 2 {
		h := rectest.NewHostEvidence(t, topic, pf, tracker, nil, accept)
		h.Must(recs...)
		urls = append(urls, h.URL)
	}
	// A validator that accepts: it answers as Routinator does.
	tals := filepath.Join(x.dir, "tals")
	script := filepath.Join(x.dir, "routinator")
	if err := os.MkdirAll(tals, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(script, []byte("#!/bin/sh\necho 'Validation of these documents succeeded.'\n"), 0o700); err != nil { //nolint:gosec // a test's script
		t.Fatal(err)
	}
	config := func(name, home, listen, addr string, withEvidence bool) string {
		n := m{"name": "blue", "topic": topic, "topic_proof": proof, "home": home, "state": filepath.Join(x.dir, name+"-state"),
			"records": m{"hosts": urls, "every": "1s"}, "vrf": "blue", "table": 1001, "device": "bgwblue", "address": addr,
			"attachments": []m{{"kind": "tun"}}, "link": m{"listen": listen, "retry": "1s"}}
		top := m{"headers": headers, "max_age": 0, "networks": []m{n}}
		if withEvidence {
			top["evidence"] = m{"routinator": script, "routinator_tals": tals}
		}
		return x.write(name+".json", top)
	}
	// The grace the "evidence" block names reaches the records.
	gpath := config("g", homeB, lb, "2001:db8:b::2", true)
	gc, err := loadConfig(gpath)
	if err != nil {
		t.Fatal(err)
	}
	for _, grace := range []time.Duration{0, 90 * time.Second} {
		gc.Evidence.Grace, gc.Evidence.TTL = dur(grace), dur(grace/3)
		hdr, stopHeaders, err := openHeaders(context.Background(), gc)
		if err != nil {
			t.Fatal(err)
		}
		if stopHeaders != nil {
			defer stopHeaders(context.Background())
		}
		rd, err := prepare(context.Background(), gc, &gc.Networks[0], hdr, time.Now(), true, io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		want := grace
		if want == 0 {
			want = records.DefaultEvidenceGrace
		}
		if got := rd.src.EvidenceGrace(); got != want {
			t.Fatalf("grace %v reached the records as %v", grace, got)
		}
		wantTTL := grace / 3
		if wantTTL == 0 {
			wantTTL = records.DefaultEvidenceTTL
		}
		if got := rd.src.EvidenceTTL(); got != wantTTL {
			t.Fatalf("ttl %v reached the records as %v", grace/3, got)
		}
		rd.home.Close()
		gc.book.remove(rd.network)
	}
	b := start(t, config("b", homeB, lb, "2001:db8:b::2", true))
	a := start(t, config("a", homeA, la, "2001:db8:a::2", false))
	if crosses(a, b, "2001:db8:a::10", "2001:db8:b::10", 3*time.Second) {
		t.Fatal("a packet crossed to b, whose kind 2 grant a cannot check")
	}
	if !strings.Contains(a.errs.String(), evidence.WarnNone) {
		t.Fatalf("a does not warn that it names no validator: %s", a.errs.String())
	}
	a.stop()
	a = start(t, config("a", homeA, la, "2001:db8:a::2", true))
	if !crosses(a, b, "2001:db8:a::10", "2001:db8:b::10", 20*time.Second) {
		t.Fatalf("the packet did not cross with a validator that accepts: a: %s\nb: %s", a.errs.String(), b.errs.String())
	}
	if !strings.Contains(a.errs.String(), evidence.WarnOne) {
		t.Fatalf("a does not warn that it names one validator: %s", a.errs.String())
	}
}
