package site

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/flowtap"
	"github.com/lightwebinc/bgateway/internal/link"
)

// tenant is one network at a gateway that several share: the shared
// gateway's own end of it (g, at site a) and the tenant's own site (far, at
// site b, with a second gateway far2 when asked for).
type tenant struct {
	name      string
	w         *world
	g         *gw
	far, far2 *gw
	network   [32]byte
}

// house is one gateway process that three tenants share: three networks
// with the same inner prefixes, one link meter and one delivery listener.
type house struct {
	tap  *flowtap.Tap
	lane *Lane
	ln   net.Listener
	ts   map[string]*tenant
}

// shared starts three tenants on one gateway. set gives each tenant's
// bounds at the shared gateway, two says whether its own site has two
// gateways. A tenant's site writes its topic batches to the shared
// listener, or to its capture in caps when one is given: a test then
// writes them to the listener itself.
func shared(t *testing.T, clearTopic, two bool, caps map[string]*capture, set func(name string, w *world)) *house {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tap, err := flowtap.New(flowtap.Config{})
	if err != nil {
		t.Fatal(err)
	}
	h := &house{tap: tap, ln: ln, ts: map[string]*tenant{}}
	var nets []*Network
	var all []*gw
	for i, name := range []string{"blue", "red", "green"} {
		topic := "tm_ten_" + name
		w, a, b1, b2, tab := three(t, topic, clearTopic, byte(0x20+0x10*i))
		if !two {
			tab.Grants, tab.Routes = tab.Grants[:2], tab.Routes[:2]
			b2 = nil
		}
		x := &tenant{name: name, w: w, g: a, far: b1, far2: b2, network: objfmt.TopicID(topic)}
		a.tap = tap
		w.shared = true
		if set != nil {
			set(name, w)
		}
		w.start(a, tab, clearTopic, b1.dl.Addr().String())
		w.shared, w.bounds, w.take = false, Bounds{}, nil
		to := ln.Addr().String()
		if c := caps[name]; c != nil {
			to = c.ln.Addr().String()
		}
		w.start(b1, tab, clearTopic, to)
		all = append(all, a, b1)
		if b2 != nil {
			w.start(b2, tab, clearTopic)
			all = append(all, b2)
		}
		nets = append(nets, a.n)
		h.ts[name] = x
	}
	if h.lane, err = NewLane(0, nets...); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan struct{})
	go func() { h.lane.Serve(ctx, ln); close(served) }()
	t.Cleanup(func() { cancel(); <-served })
	linked(t, all...)
	return h
}

// flow sends k packets from g's site to the other site, one every gap.
func flow(g *gw, src, dst string, k int, gap time.Duration) {
	for i := range k {
		g.n.Out(udp(src, dst, uint16(i), 100))
		if gap > 0 {
			time.Sleep(gap)
		}
	}
}

const (
	atA = "2001:db8:a::10"
	atB = "2001:db8:b::10"
)

// Three tenants with the same inner prefixes share one gateway: each
// tenant's packets reach only its own sites, both ways and on the topic,
// and each tenant's usage leaves sum to its own counters.
func TestTenantsApart(t *testing.T) {
	h := shared(t, true, true, nil, nil)
	out := map[string]int{"blue": 5, "red": 9, "green": 13}
	in := map[string]int{"blue": 3, "red": 4, "green": 6}
	size := uint64(len(udp(atA, atB, 1, 100)))
	for name, x := range h.ts {
		flow(x.g, atA, atB, out[name], 0)
		flow(x.far, atB, atA, in[name], 0)
		x.far.n.Out(udp(atB, "ff15::97", 1, 100)) // the same group in every tenant
	}
	for name, x := range h.ts {
		wait(t, name+"'s packets", func() bool {
			return x.far.n.Counters.InDelivered.Load()+x.far2.n.Counters.InDelivered.Load() == uint64(out[name]) &&
				x.g.n.Counters.InDelivered.Load() == uint64(in[name]+1)
		})
	}
	h.tap.Flush()
	ls := leaves(t, h.tap)
	metered := 0
	for name, x := range h.ts {
		c := &x.g.n.Counters
		if got := len(drain(x.g.dev)); got != in[name]+1 {
			t.Fatalf("%s: %d packets at the shared gateway's device, want %d", name, got, in[name]+1)
		}
		if got := len(drain(x.far.dev)) + len(drain(x.far2.dev)); got != out[name] {
			t.Fatalf("%s: %d packets at its own site, want %d", name, got, out[name])
		}
		if c.TopicWrongNet.Load() != 0 || c.LinkScreened.Load() != 0 || c.TopicRecords.Load() != 1 {
			t.Fatalf("%s was shown another tenant's traffic", name)
		}
		// The leaves of the tenant's links, both ways, against its counters.
		var sent, took, sentBytes, tookBytes uint64
		for _, far := range []*gw{x.far, x.far2} {
			o, i := ls[flowtap.LinkID(x.network, x.g.id, far.id)], ls[flowtap.LinkID(x.network, far.id, x.g.id)]
			sent, sentBytes = sent+o.PacketsABCumulative, sentBytes+o.BytesABCumulative
			took, tookBytes = took+i.PacketsABCumulative, tookBytes+i.BytesABCumulative
			for _, l := range []meterLeaf{o, i} {
				if l.PacketsABCumulative > 0 {
					metered++
				}
			}
		}
		// The one packet from the topic is delivered and not metered: a
		// link's leaf counts what the link carried.
		if sent != c.OutUnicast.Load() || sent != uint64(out[name]) || sentBytes != sent*size ||
			took != c.InDelivered.Load()-1 || took != uint64(in[name]) || tookBytes != took*size {
			t.Fatalf("%s: leaves out %d (%d bytes), in %d (%d bytes); counters out_unicast %d, in_delivered %d",
				name, sent, sentBytes, took, tookBytes, c.OutUnicast.Load(), c.InDelivered.Load())
		}
	}
	// Every leaf with a count is one of those: no tenant's packets were
	// counted under a link of another's.
	if with := func() (k int) {
		for _, l := range ls {
			if l.PacketsABCumulative > 0 {
				k++
			}
		}
		return
	}(); with != metered {
		t.Fatalf("%d leaves hold a count, %d of them the tenants' own", with, metered)
	}
}

// A tenant that sends faster than its path loses packets at its own queue
// bound and nowhere else: another tenant's steady stream on the same
// gateway arrives whole, and the drops are counted under the first's name.
func TestTenantQueueBound(t *testing.T) {
	h := shared(t, true, false, nil, func(name string, w *world) {
		if name == "red" {
			w.bounds = Bounds{Queue: 8}
		}
	})
	blue, red, green := h.ts["blue"], h.ts["red"], h.ts["green"]
	if red.g.n.Bounds().Queue != 8 || blue.g.n.Bounds().Queue != DefaultQueue {
		t.Fatalf("bounds: red %+v, blue %+v", red.g.n.Bounds(), blue.g.n.Bounds())
	}
	done := make(chan struct{})
	go func() { defer close(done); flow(blue.g, atA, atB, 200, time.Millisecond) }()
	// Fewer packets than the default queue holds: only red's own bound
	// can drop one.
	const flood = 600
	flow(red.g, atA, atB, flood, 0)
	<-done
	rc, bc := &red.g.n.Counters, &blue.g.n.Counters
	wait(t, "blue's stream", func() bool { return blue.far.n.Counters.InDelivered.Load() == 200 })
	wait(t, "red's queue to empty", func() bool {
		return rc.OutUnicast.Load()+rc.OutQueueFull.Load() == flood && red.far.n.Counters.InDelivered.Load() == rc.OutUnicast.Load()
	})
	if rc.OutQueueFull.Load() == 0 {
		t.Fatal("red sent past its queue bound and lost nothing")
	}
	if bc.OutQueueFull.Load() != 0 || bc.OutUnicast.Load() != 200 || bc.OutSendErrors.Load() != 0 || bc.OutNoOffer.Load() != 0 {
		t.Fatalf("blue lost packets while red flooded: %v", blue.g.n.Snapshot())
	}
	if s := green.g.n.Snapshot(); s["out_queue_full"] != 0 || s["out_packets"] != 0 {
		t.Fatalf("green counted another tenant's packets: %v", s)
	}
	if s := red.g.n.Snapshot(); s["out_queued"] != 0 || s["out_queued_max"] != 0 {
		t.Fatalf("red's queues after they emptied: %v", s)
	}
}

// A tenant's checks at once are its own. While every one of red's is in
// use, what arrives for red waits, on its links and from the topic, and is
// counted as waiting under red's name; blue's packets on the same gateway
// and the same delivery listener are checked and delivered meanwhile.
func TestTenantCheckBound(t *testing.T) {
	h := shared(t, true, false, nil, func(name string, w *world) {
		if name == "red" {
			w.bounds = Bounds{Checks: 1}
		}
	})
	blue, red := h.ts["blue"], h.ts["red"]
	rc, bc := &red.g.n.Counters, &blue.g.n.Counters
	red.g.n.slots <- struct{}{} // red's one check is in use
	if red.g.n.Snapshot()["checks_busy"] != 1 {
		t.Fatal("the check in use is not shown")
	}
	flow(red.far, atB, atA, 5, 0)
	red.far.n.Out(udp(atB, "ff15::97", 1, 100))
	wait(t, "red's batches to wait", func() bool { return rc.CheckWaits.Load() == 2 }) // the link's, and the topic's
	flow(blue.far, atB, atA, 50, 0)
	blue.far.n.Out(udp(atB, "ff15::97", 1, 100))
	wait(t, "blue's packets", func() bool { return bc.InDelivered.Load() == 51 })
	if bc.CheckWaits.Load() != 0 || bc.InQueueFull.Load() != 0 {
		t.Fatalf("blue waited for red's checks: %v", blue.g.n.Snapshot())
	}
	if rc.InPackets.Load() != 0 || rc.CheckWaits.Load() != 2 {
		t.Fatalf("red checked a batch with no check free: in_packets %d, check_waits %d", rc.InPackets.Load(), rc.CheckWaits.Load())
	}
	<-red.g.n.slots
	wait(t, "red's packets once a check is free", func() bool { return rc.InDelivered.Load() == 6 })
}

// The checks at once bound what a network's own delivery listener has in
// flight too, however many connections bring records.
func TestTenantChecksAtOnce(t *testing.T) {
	var cur, most, took atomic.Int64
	h := shared(t, true, false, nil, func(name string, w *world) {
		if name == "red" {
			w.bounds = Bounds{Checks: 2}
			w.take = func(context.Context, []byte) {
				k := cur.Add(1)
				for m := most.Load(); k > m && !most.CompareAndSwap(m, k); m = most.Load() {
				}
				time.Sleep(20 * time.Millisecond)
				cur.Add(-1)
				took.Add(1)
			}
		}
	})
	red := h.ts["red"]
	carry := "ctl_" + red.g.network
	sub, err := objfmt.EncodeBEEFRecord([]string{carry}, []byte("a record"))
	if err != nil {
		t.Fatal(err)
	}
	rec := objfmt.EncodeBEEFDelivery(objfmt.TopicID(carry), sub)
	for i := range 6 {
		c := from(t, red.g.dl, "127.0.0.1")
		defer func() { _ = c.Close() }()
		go func() {
			for range 4 {
				if _, err := c.Write(rec); err != nil {
					t.Errorf("connection %d: %v", i, err)
				}
			}
		}()
	}
	wait(t, "the records", func() bool { return took.Load() == 24 })
	if most.Load() != 2 {
		t.Fatalf("%d records were checked at once under a bound of 2", most.Load())
	}
	if red.g.n.Counters.CheckWaits.Load() == 0 || red.g.n.Counters.ControlRecords.Load() != 24 {
		t.Fatalf("waits %d, records %d", red.g.n.Counters.CheckWaits.Load(), red.g.n.Counters.ControlRecords.Load())
	}
	if h.ts["blue"].g.n.Counters.CheckWaits.Load() != 0 {
		t.Fatal("blue waited for red's checks")
	}
}

// One connection of the shared delivery listener brings every tenant's
// records. A tenant whose checks are stuck loses records of its own, at
// its own bound and under its own name; the records of another tenant that
// come after them on the same connection are checked and delivered.
func TestTenantLaneNoHeadOfLine(t *testing.T) {
	capR, capB := newCapture(t), newCapture(t)
	h := shared(t, true, false, map[string]*capture{"red": capR, "blue": capB}, func(name string, w *world) {
		if name == "red" {
			w.bounds = Bounds{Checks: 1, Inbox: 4}
		}
	})
	blue, red := h.ts["blue"], h.ts["red"]
	// The tenants' own sites send to a group; what they would write to the
	// plane is kept, and then written down one connection.
	for _, x := range []struct {
		t   *tenant
		c   *capture
		k   int
		and string
	}{{red, capR, 12, "red"}, {blue, capB, 5, "blue"}} {
		for i := range x.k {
			x.t.far.n.Out(udp(atB, "ff15::97", uint16(i), 100))
			wait(t, x.and+"'s record", func() bool { return len(x.c.records(t)) == i+1 })
		}
	}
	rc, bc := &red.g.n.Counters, &blue.g.n.Counters
	red.g.n.slots <- struct{}{} // red's one check is in use
	c := from(t, h.ln, "127.0.0.1")
	defer func() { _ = c.Close() }()
	for _, recs := range [][][]byte{capR.records(t), capB.records(t)} {
		for _, r := range recs {
			if _, err := c.Write(r); err != nil {
				t.Fatal(err)
			}
		}
	}
	wait(t, "blue's packets, behind red's on the connection", func() bool { return bc.InDelivered.Load() == 5 })
	// One of red's waits for the check, four wait in line, seven did not fit.
	wait(t, "red's records to be counted", func() bool { return rc.TopicRecords.Load() == 12 })
	if rc.InQueueFull.Load() != 7 || rc.InPackets.Load() != 0 || red.g.n.Snapshot()["in_queued"] != 4 {
		t.Fatalf("red: in_queue_full %d, in_packets %d, in_queued %d", rc.InQueueFull.Load(), rc.InPackets.Load(), red.g.n.Snapshot()["in_queued"])
	}
	if bc.InQueueFull.Load() != 0 || bc.CheckWaits.Load() != 0 || bc.TopicRecords.Load() != 5 {
		t.Fatalf("blue: %v", blue.g.n.Snapshot())
	}
	<-red.g.n.slots
	wait(t, "red's records that fit", func() bool { return rc.InDelivered.Load() == 5 })
	if h.lane.Counters.Records.Load() != 17 {
		t.Fatalf("the listener read %d records", h.lane.Counters.Records.Load())
	}
}

// A tenant spends no more stamps a second than its bound, whatever its
// site sends: the packets wait in its queue and are dropped there, under
// its own name. An offer, a probe or a handover is still sent while the
// batches wait, up to a second's worth ahead, and no further. Another
// tenant's steady stream on the same gateway arrives whole.
func TestTenantStampBound(t *testing.T) {
	const rate = 20
	h := shared(t, true, false, nil, func(name string, w *world) {
		if name == "red" {
			w.bounds = Bounds{StampsPerSecond: rate}
		}
	})
	blue, red := h.ts["blue"], h.ts["red"]
	rc, bc := &red.g.n.Counters, &blue.g.n.Counters
	if uint64(red.g.st.used()) != rc.StampsSpent.Load() || bc.StampsSpent.Load() != uint64(blue.g.st.used()) || rc.StampsSpent.Load() == 0 {
		t.Fatalf("stamps_spent %d, taken from the home %d", rc.StampsSpent.Load(), red.g.st.used())
	}
	before, began := red.g.st.used(), time.Now()
	// Red's bucket is emptied first, so its next batch waits however
	// slowly this host sends: a full bucket holds a second's worth, and a
	// host that sends fewer than rate batches a second never empties it.
	drain := func() {
		for red.g.n.budget.data() == 0 {
			continue
		}
	}
	drain()
	done := make(chan struct{})
	go func() { defer close(done); flow(blue.g, atA, atB, 200, time.Millisecond) }()
	// Red floods until its batches have waited and it has spent its
	// bound's worth: the bucket gives rate a second, however long this
	// host takes to send them.
	flood := 0
	for deadline := time.Now().Add(time.Minute); flood == 0 || rc.StampWaits.Load() == 0 || red.g.st.used()-before < rate; flood += 500 {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for red to spend its bound: stamp_waits %d, spent %d", rc.StampWaits.Load(), red.g.st.used()-before)
		}
		flow(red.g, atA, atB, 500, 0)
		time.Sleep(10 * time.Millisecond)
	}
	<-done
	wait(t, "blue's stream", func() bool { return blue.far.n.Counters.InDelivered.Load() == 200 })
	// While the batches wait, the link's upkeep is still paid for.
	if _, err := red.g.n.stamps.Next(context.Background()); err != nil {
		t.Fatalf("an offer could not be paid for while batches waited: %v", err)
	}
	// A second's worth at once, the rate since, a second's worth ahead for
	// what is not a batch (one such stamp was taken above), and a batch
	// that was being minted as the time was read.
	spent, most := float64(red.g.st.used()-before), rate+rate*time.Since(began).Seconds()+2
	if spent > most {
		t.Fatalf("red spent %v stamps in %v under a bound of %d a second: at most %v", spent, time.Since(began), rate, most)
	}
	if spent < rate {
		t.Fatalf("red spent %v stamps: its bound of %d a second was not used", spent, rate)
	}
	if rc.OutQueueFull.Load() == 0 || rc.OutQueueFull.Load()+rc.OutUnicast.Load() > uint64(flood) { //nolint:gosec // a test count
		t.Fatalf("red: out_queue_full %d, out_unicast %d", rc.OutQueueFull.Load(), rc.OutUnicast.Load())
	}
	if !red.g.n.view.Load().peers[red.far.id].up() || rc.OutSendErrors.Load() != 0 {
		t.Fatal("red's link did not stay up under its own flood")
	}
	if bc.StampWaits.Load() != 0 || bc.StampRefused.Load() != 0 || bc.OutQueueFull.Load() != 0 || bc.OutUnicast.Load() != 200 {
		t.Fatalf("blue was held by red's bound: %v", blue.g.n.Snapshot())
	}
	// What is not a batch is bounded too: a second's worth ahead of an
	// empty bucket. It is emptied again: the host may have been idle long
	// enough since for it to fill.
	drain()
	ahead := 0
	for ; ahead < 10*rate; ahead++ {
		if _, err := red.g.n.stamps.Next(context.Background()); err != nil {
			if !errors.Is(err, ErrStampBound) {
				t.Fatal(err)
			}
			break
		}
	}
	if ahead > rate+2 || rc.StampRefused.Load() != 1 {
		t.Fatalf("%d stamps ahead of a bound of %d a second; stamp_refused %d", ahead, rate, rc.StampRefused.Load())
	}
	if uint64(red.g.st.used()) != rc.StampsSpent.Load() {
		t.Fatalf("stamps_spent %d, taken from the home %d", rc.StampsSpent.Load(), red.g.st.used())
	}
}

// The budget's rules, apart from any network.
func TestBudget(t *testing.T) {
	if newBudget(0) != nil {
		t.Fatal("no bound is a budget")
	}
	b := newBudget(0.001) // nothing comes back while the test runs
	if b.room != 1 || b.data() != 0 || b.data() == 0 {
		t.Fatal("a slow budget holds one stamp, once")
	}
	if !b.control() || b.control() || b.data() == 0 {
		t.Fatal("one stamp may be spent ahead, by what is not a batch, and no more")
	}
	b.back()
	if !b.control() || b.control() {
		t.Fatal("a stamp given back can be spent again")
	}
	b = newBudget(1000)
	for range 1000 {
		if b.data() != 0 {
			t.Fatal("a second's worth is held at the start")
		}
	}
	if d := b.data(); d > 2*time.Millisecond {
		t.Fatalf("the next stamp is %v away at 1000 a second", d)
	}
	for _, bad := range []Bounds{{Queue: -1}, {Queue: MaxQueue + 1}, {Checks: MaxBatchChecks + 1}, {Inbox: -1}, {StampsPerSecond: -1}} {
		if bad.Check() == nil {
			t.Fatalf("bounds %+v were taken", bad)
		}
	}
	if f, err := (Bounds{}).filled(); err != nil || f != (Bounds{Queue: DefaultQueue, Checks: MaxChecks, Inbox: MaxChecksWaiting}) {
		t.Fatalf("the defaults: %+v %v", f, err)
	}
}

// One tenant stops alone. Red runs out of stamps: its network ends, its
// keys are destroyed, and the shared listener hands it nothing more. Blue
// and green, on the same gateway, the same listener and the same meter,
// go on both ways, on their links and on their sealed topics.
func TestTenantFailsAlone(t *testing.T) {
	h := shared(t, false, false, nil, nil)
	blue, red, green := h.ts["blue"], h.ts["red"], h.ts["green"]
	for _, x := range h.ts {
		wait(t, x.name+"'s topic key", func() bool { return holds(x.g.n, x.far.id, 1) != nil })
	}
	crosses := func(x *tenant, k uint64) {
		t.Helper()
		was, wasFar := x.g.n.Counters.InDelivered.Load(), x.far.n.Counters.InDelivered.Load()
		for i := range k {
			x.g.n.Out(udp(atA, atB, uint16(i), 100))
			x.far.n.Out(udp(atB, atA, uint16(i), 100))
		}
		x.far.n.Out(udp(atB, "ff15::97", 1, 100)) // sealed to the topic, by the shared listener
		wait(t, x.name+"'s packets", func() bool {
			return x.g.n.Counters.InDelivered.Load() == was+k+1 && x.far.n.Counters.InDelivered.Load() == wasFar+k
		})
	}
	for _, x := range h.ts {
		crosses(x, 4)
	}
	// Red's home has two stamps left, and its site sends on.
	red.g.st.mu.Lock()
	red.g.st.n = red.g.st.next + 2
	red.g.st.mu.Unlock()
	for i := 0; ; i++ {
		red.g.n.Out(udp(atA, atB, uint16(i), 100))
		select {
		case err := <-red.g.done:
			red.g.done <- err
			if !errors.Is(err, link.ErrStamps) {
				t.Fatalf("red ended with %v", err)
			}
		case <-time.After(5 * time.Millisecond):
			if i > 2000 {
				t.Fatal("red ran on with no stamp")
			}
			continue
		}
		break
	}
	if red.g.n.keys.len() != 0 {
		t.Fatal("a network that stopped still holds topic keys")
	}
	records := red.g.n.Counters.TopicRecords.Load()
	red.far.n.Out(udp(atB, "ff15::97", 2, 100))
	wait(t, "the record for the tenant that stopped", func() bool { return h.lane.Counters.Stopped.Load() == 1 })
	for _, x := range []*tenant{blue, green} {
		crosses(x, 6)
		if s := x.g.n.Snapshot(); s["links_up"] != 1 || s["out_send_errors"] != 0 || s["stamp_refused"] != 0 || s["in_queue_full"] != 0 {
			t.Fatalf("%s after red stopped: %v", x.name, s)
		}
	}
	if red.g.n.Counters.TopicRecords.Load() != records {
		t.Fatal("a tenant that stopped was handed a record")
	}
	h.tap.Flush()
	ls := leaves(t, h.tap)
	for _, x := range []*tenant{blue, green} {
		if got := ls[flowtap.LinkID(x.network, x.g.id, x.far.id)].PacketsABCumulative; got != 10 || got != x.g.n.Counters.OutUnicast.Load() {
			t.Fatalf("%s: %d packets in its leaf, %d sent", x.name, got, x.g.n.Counters.OutUnicast.Load())
		}
	}
}
