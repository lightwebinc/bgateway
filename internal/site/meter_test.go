package site

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bgateway/internal/flowtap"
)

type fixedClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fixedClock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *fixedClock) set(t time.Time) {
	c.mu.Lock()
	c.t = t
	c.mu.Unlock()
}

type meterLeaf struct {
	BytesAB             uint64 `json:"bytes_ab"`
	BytesABCumulative   uint64 `json:"bytes_ab_cumulative"`
	BytesBACumulative   uint64 `json:"bytes_ba_cumulative"`
	Link                string `json:"link"`
	PacketsABCumulative uint64 `json:"packets_ab_cumulative"`
	Schema              string `json:"schema"`
}

// leaves reads a gateway's tap as bflow does, and returns its last record's
// leaves by link id.
func leaves(t *testing.T, tap *flowtap.Tap) map[string]meterLeaf {
	t.Helper()
	rr := httptest.NewRecorder()
	tap.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, flowtap.TapPath+"?since=0", nil))
	b, _ := io.ReadAll(rr.Body)
	var doc struct {
		Records []struct {
			Leaves []json.RawMessage `json:"leaves"`
		} `json:"records"`
	}
	if err := json.Unmarshal(b, &doc); err != nil || len(doc.Records) == 0 {
		t.Fatalf("tap: %v %s", err, b)
	}
	out := map[string]meterLeaf{}
	for _, raw := range doc.Records[len(doc.Records)-1].Leaves {
		var l meterLeaf
		if err := json.NewDecoder(bytes.NewReader(raw)).Decode(&l); err != nil || l.Schema != flowtap.Schema {
			t.Fatalf("leaf %s: %v", raw, err)
		}
		out[l.Link] = l
	}
	return out
}

// Two stations meter one link, each with its own tap: what one sent on
// each direction is what the other received, leaf by leaf under the same
// link id, and both agree with the gateways' own counters. Site b has two
// gateways, so gateway a meters four directed links and each of b's two.
func TestMetersAgree(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_meter", false, 0x60)
	t0 := time.Date(2026, 12, 23, 0, 0, 0, 0, time.UTC)
	clocks := map[*gw]*fixedClock{}
	for _, g := range []*gw{a, b1, b2} {
		c := &fixedClock{t: t0}
		tap, err := flowtap.New(flowtap.Config{Period: time.Minute, Now: c.now})
		if err != nil {
			t.Fatal(err)
		}
		clocks[g], g.tap = c, tap
		w.start(g, tab, false)
	}
	linked(t, a, b1, b2)
	const flows, each = 16, 6
	for i := range flows * each {
		a.n.Out(udp("2001:db8:a::10", "2001:db8:b::10", uint16(1000+i%flows), 100+i))
	}
	for i := range 20 {
		b1.n.Out(udp("2001:db8:b::10", "2001:db8:a::10", uint16(2000+i), 300))
		b2.n.Out(udp("2001:db8:b::10", "2001:db8:a::10", uint16(3000+i), 50))
	}
	wait(t, "delivery", func() bool {
		return b1.n.Counters.InDelivered.Load()+b2.n.Counters.InDelivered.Load() == flows*each && a.n.Counters.InDelivered.Load() == 40
	})
	for _, c := range clocks {
		c.set(t0.Add(time.Minute))
	}
	net := a.n.network
	got := map[*gw]map[string]meterLeaf{a: leaves(t, a.tap), b1: leaves(t, b1.tap), b2: leaves(t, b2.tap)}
	var aSent, aRecv uint64
	for _, b := range []*gw{b1, b2} {
		for _, dir := range [][2]*gw{{a, b}, {b, a}} {
			from, to := dir[0], dir[1]
			id := flowtap.LinkID(net, from.id, to.id)
			sent, recv := got[from][id], got[to][id]
			if sent.Link == "" || recv.Link == "" || sent.BytesABCumulative == 0 {
				t.Fatalf("link %s: a side has no leaf: sent %+v, received %+v", id, sent, recv)
			}
			if sent != recv {
				t.Fatalf("link %s: the two meters disagree: sent %+v, received %+v", id, sent, recv)
			}
			if sent.BytesBACumulative != 0 {
				t.Fatalf("link %s: the other direction is a link of its own: %+v", id, sent)
			}
			if from == a {
				aSent += sent.PacketsABCumulative
			} else {
				aRecv += recv.PacketsABCumulative
			}
		}
		// b's own two links, and nothing between b1 and b2: gateways of
		// one site do not link.
		if len(got[b]) != 2 {
			t.Fatalf("gateway of site b meters %d links", len(got[b]))
		}
	}
	if aSent != a.n.Counters.OutUnicast.Load() || aRecv != a.n.Counters.InPackets.Load() || len(got[a]) != 4 {
		t.Fatalf("meter and counters: sent %d of %d, received %d of %d, %d links",
			aSent, a.n.Counters.OutUnicast.Load(), aRecv, a.n.Counters.InPackets.Load(), len(got[a]))
	}
	// The bytes are the inner packets as the sender sent them.
	var want uint64
	for i := range flows * each {
		want += uint64(len(udp("2001:db8:a::10", "2001:db8:b::10", 1, 100+i)))
	}
	ab1, ab2 := got[a][flowtap.LinkID(net, a.id, b1.id)], got[a][flowtap.LinkID(net, a.id, b2.id)]
	if ab1.BytesABCumulative+ab2.BytesABCumulative != want {
		t.Fatalf("bytes from a: %d, want %d", ab1.BytesABCumulative+ab2.BytesABCumulative, want)
	}
}

// A packet the link did not take is counted by neither meter: once the
// receiver has stopped, the sender has no path for what follows and counts
// none of it, so the two meters still agree on what crossed.
func TestMeterCountsOnlyWhatCrossed(t *testing.T) {
	w, a, b1, _, tab := three(t, "tm_site_meter_loss", false, 0x70)
	for _, g := range []*gw{a, b1} {
		tap, err := flowtap.New(flowtap.Config{Period: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		g.tap = tap
		w.start(g, tab, false)
	}
	wait(t, "the link", func() bool { return a.n.peers[b1.id].up() && b1.n.peers[a.id].up() })
	for i := range 10 {
		a.n.Out(udp("2001:db8:a::10", "2001:db8:b::10", uint16(i), 200))
	}
	wait(t, "delivery", func() bool { return b1.n.Counters.InDelivered.Load() == 10 })
	b1.stop()
	wait(t, "the sender to see the link down", func() bool { return !a.n.peers[b1.id].up() })
	for i := range 10 {
		a.n.Out(udp("2001:db8:a::10", "2001:db8:b::10", uint16(i), 200))
	}
	id := flowtap.LinkID(a.n.network, a.id, b1.id)
	var sent, recv flowtap.Totals
	for _, l := range a.tap.Links() {
		if l.ID == id {
			sent = a.tap.Totals(&l)
		}
	}
	for _, l := range b1.tap.Links() {
		if l.ID == id {
			recv = b1.tap.Totals(&l)
		}
	}
	if sent.Packets != 10 || sent != recv {
		t.Fatalf("sent %+v, received %+v", sent, recv)
	}
	if a.n.Counters.OutNoPath.Load() != 10 {
		t.Fatalf("the packets after the stop: %d with no path", a.n.Counters.OutNoPath.Load())
	}
}
