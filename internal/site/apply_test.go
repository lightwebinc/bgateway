package site

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/bgateway/internal/grants"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/shard-common/objfmt"
)

// The network's settings change while it runs and no link ends: the size
// limit holds from the next packet, the period from each link's next
// offer, and settings a gateway cannot run by change nothing.
func TestApply(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_apply", false, 0x60)
	for _, g := range []*gw{a, b1, b2} {
		w.start(g, tab, false)
	}
	linked(t, a, b1, b2)
	type was struct {
		p *peer
		s *session
	}
	var links []was
	for _, p := range a.n.view.Load().peers {
		links = append(links, was{p, p.cur.Load()})
	}
	streams := a.n.Counters.LinkStreams.Load()
	big := udp("2001:db8:a::10", "2001:db8:b::10", 1, 1300)
	a.n.Out(big)
	wait(t, "the packet above the limit", func() bool { return a.n.Counters.OutTooBig.Load() == 1 })

	if err := a.n.Apply(Settings{SizeLimit: 1400, Period: time.Second}); !errors.Is(err, ErrConfig) {
		t.Fatalf("a period under the least: %v", err)
	}
	if err := (Settings{SizeLimit: 1400, Period: time.Hour}).Check(1300); !errors.Is(err, ErrConfig) {
		t.Fatalf("a size limit above the device's MTU: %v", err)
	}
	if a.n.mtu.Load() != 1280 || time.Duration(a.n.period.Load()) != defaultPeriod(a.n) {
		t.Fatal("settings that were refused changed something")
	}
	st := Settings{SizeLimit: 1400, Period: 3 * time.Hour}
	for _, g := range []*gw{a, b1, b2} {
		if err := g.n.Apply(st); err != nil {
			t.Fatal(err)
		}
	}
	a.n.Out(big)
	wait(t, "the packet under the new limit", func() bool {
		return b1.n.Counters.InDelivered.Load()+b2.n.Counters.InDelivered.Load() == 1
	})
	if a.n.Counters.OutTooBig.Load() != 1 || a.n.Counters.LinkStreams.Load() != streams {
		t.Fatalf("too big %d, streams %d (were %d)", a.n.Counters.OutTooBig.Load(), a.n.Counters.LinkStreams.Load(), streams)
	}
	for _, l := range links {
		if a.n.view.Load().peers[l.p.key] != l.p || l.p.cur.Load() != l.s {
			t.Fatal("a change of settings ended a link or its stream")
		}
	}
	if time.Duration(a.n.period.Load()) != 3*time.Hour {
		t.Fatal("the period was not taken")
	}
}

func defaultPeriod(n *Network) time.Duration { return n.cfg.Period }

// Packets travel on the topic only when the operator and the network's
// owner both allow it: all four combinations, out and in, and the owner's
// word changing while the network runs.
func TestClearTopicBoth(t *testing.T) {
	const topic = "tm_site_both"
	w := &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 960}
	net := objfmt.TopicID(topic)
	a := w.gateway(0x71, topic)
	tab := &grants.Table{Network: net, Sequence: 1, Issued: 1, Expiry: 1 << 40,
		Grants: []grants.Grant{grantOf(net, a, "2001:db8:a::/48")}, Routes: []grants.Route{routeOf(net, a, "a", "2001:db8:a::/64")}}
	type combo struct {
		operator, owner bool
		g               *gw
		cap             *capture
	}
	var cs []*combo
	for i, c := range []combo{{false, false, nil, nil}, {false, true, nil, nil}, {true, false, nil, nil}, {true, true, nil, nil}} {
		c.g, c.cap = w.gateway(0x72+byte(i), topic), newCapture(t)
		tab.Grants = append(tab.Grants, grantOf(net, c.g, "2001:db8:b::/48"))
		tab.Routes = append(tab.Routes, routeOf(net, c.g, "b", "2001:db8:b::/64"))
		cs = append(cs, &c)
	}
	acap := newCapture(t)
	w.start(a, tab, true, acap.ln.Addr().String())
	for _, c := range cs {
		w.bars = !c.owner
		w.start(c.g, tab, c.operator, c.cap.ln.Addr().String())
	}
	w.bars = false
	all := []*gw{a}
	for _, c := range cs {
		all = append(all, c.g)
	}
	linked(t, all...)

	// In: one batch a sent on the topic, shown to each.
	a.n.Out(udp("2001:db8:a::10", "ff15::97", 1, 10))
	wait(t, "a's batch", func() bool { return len(acap.records(t)) == 1 })
	rec := acap.records(t)[0]
	for _, c := range cs {
		who := fmt.Sprintf("operator %v, owner %v", c.operator, c.owner)
		c.g.n.Delivery(context.Background(), rec)
		in, closed := c.g.n.Counters.InDelivered.Load(), c.g.n.Counters.TopicClosed.Load()
		switch {
		case c.operator && c.owner && (in != 1 || closed != 0):
			t.Fatalf("%s: delivered %d, closed %d: both allow it", who, in, closed)
		case c.operator && !c.owner && (in != 0 || closed != 1):
			t.Fatalf("%s: delivered %d, closed %d: the owner does not allow it", who, in, closed)
		case !c.operator && (in != 0 || closed != 1):
			t.Fatalf("%s: delivered %d, closed %d: the operator does not allow it", who, in, closed)
		}
		// Out: a packet for a group, which only the topic carries.
		c.g.n.Out(udp("2001:db8:b::10", "ff15::97", 1, 10))
		if c.operator && c.owner {
			wait(t, who+": the batch on the topic", func() bool { return len(c.cap.records(t)) == 1 })
			continue
		}
		// Without both, the packet goes out sealed, never in the clear.
		wait(t, who+": the sealed batch on the topic", func() bool { return len(c.cap.records(t)) == 1 })
		if r, _ := batchOf(t, c.cap.records(t)[0]); r.Suite != record.SuiteTopic || c.g.n.Counters.OutNoRoute.Load() != 0 {
			t.Fatalf("%s: a packet went out on the topic under suite %d", who, r.Suite)
		}
	}

	// The owner's word changes while the networks run. Where the operator
	// does not allow the topic, the owner's yes opens nothing.
	// The same batch is shown again: where it was refused for the owner's
	// word it was never checked, so it is new there.
	for _, c := range cs {
		who := fmt.Sprintf("operator %v, owner %v turned", c.operator, c.owner)
		in := c.g.n.Counters.InDelivered.Load()
		if err := c.g.n.Apply(Settings{SizeLimit: 1280, Period: time.Hour, ClearTopic: !c.owner}); err != nil {
			t.Fatal(err)
		}
		c.g.n.Delivery(context.Background(), rec)
		if got, want := c.g.n.Counters.InDelivered.Load()-in, c.operator && !c.owner; (got == 1) != want {
			t.Fatalf("%s: delivered %d more", who, got)
		}
	}
}
