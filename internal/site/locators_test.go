package site

import (
	"context"
	"io"
	"math/rand/v2"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/fwd"
	"github.com/lightwebinc/bgateway/internal/grants"
)

// path is one way to a gateway's link listener: a locator of its own that
// passes bytes on, until it is cut. A cut path still takes connections and
// carries nothing either way, as a path that lost its far end does.
type path struct {
	ln      net.Listener
	cut     atomic.Bool
	accepts atomic.Int64
	last    atomic.Int64 // when the last connection came, unix nanoseconds
	heard   atomic.Int64 // when it last passed anything back to the end that dialed
}

func newPath(t *testing.T, to string) *path {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return pathOn(t, ln, func() (net.Conn, error) { return net.Dial("tcp", to) })
}

// path is newPath in memory.
func (m *memNet) path(t *testing.T, to string) *path {
	t.Helper()
	return pathOn(t, m.listen(), func() (net.Conn, error) { return m.dial(context.Background(), to) })
}

func pathOn(t *testing.T, ln net.Listener, dial func() (net.Conn, error)) *path {
	t.Helper()
	p := &path{ln: ln}
	var mu sync.Mutex
	var open []net.Conn
	t.Cleanup(func() {
		_ = ln.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range open {
			_ = c.Close()
		}
	})
	pass := func(dst, src net.Conn, back bool) {
		defer func() { _ = dst.Close() }()
		buf := make([]byte, 64<<10)
		for {
			n, err := src.Read(buf)
			if err != nil {
				return
			}
			if p.cut.Load() {
				continue
			}
			if back {
				p.heard.Store(time.Now().UnixNano())
			}
			if _, err := dst.Write(buf[:n]); err != nil {
				return
			}
		}
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			p.last.Store(time.Now().UnixNano())
			p.accepts.Add(1)
			mu.Lock()
			open = append(open, c)
			mu.Unlock()
			if p.cut.Load() {
				go func() { _, _ = io.Copy(io.Discard, c) }()
				continue
			}
			far, err := dial()
			if err != nil {
				_ = c.Close()
				continue
			}
			mu.Lock()
			open = append(open, far)
			mu.Unlock()
			go pass(far, c, false)
			go pass(c, far, true)
		}
	}()
	return p
}

func (p *path) locator(priority, weight uint8) grants.Locator {
	return grants.Locator{Addr: netip.MustParseAddrPort(p.ln.Addr().String()), Priority: priority, Weight: weight, Transport: grants.TransportLink}
}

// reached is a network of two gateways in which the one that answers is
// reached at the locators given and nowhere else.
func reached(t *testing.T, topic string, seed byte, w *world, locators func(to string) []grants.Locator) (dial, ans *gw, tab *grants.Table) {
	t.Helper()
	a, b := w.gateway(seed+1, topic), w.gateway(seed+2, topic)
	dial, ans, _ = ends(a, b, nil)
	id := objfmt.TopicID(topic)
	tab = &grants.Table{Network: id, Sequence: 1, Issued: 1, Expiry: 1 << 40,
		Grants: []grants.Grant{grantOf(id, dial, "2001:db8:a::/48"), grantOf(id, ans, "2001:db8:b::/48")},
		Routes: []grants.Route{routeOf(id, dial, "a", "2001:db8:a::/64"), routeOf(id, ans, "b", "2001:db8:b::/64")}}
	tab.Routes[1].Locators = locators(ans.ll.Addr().String())
	return dial, ans, tab
}

func (g *gw) peer(t *testing.T) *peer {
	t.Helper()
	for _, p := range g.n.view.Load().peers {
		return p
	}
	t.Fatal("no peer")
	return nil
}

// Two locators of one priority at weights 3 and 1 take new streams three to
// one. The draw is seeded, so the run is the same every time; the bound
// would hold for 997 seeds in 1,000: over 100 starts the first is expected
// 75 times with a standard deviation of 4.3, and 62 to 88 is three
// deviations either way.
func TestLocatorWeights(t *testing.T) {
	const starts = 100
	// Each stream is ended as soon as it is up: here that is not held
	// against its locator.
	was := soundIntervals
	soundIntervals = 0
	t.Cleanup(func() { soundIntervals = was })
	r := rand.New(rand.NewChaCha8([32]byte{6}))
	var mu sync.Mutex
	w := &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 900, perSheet: 50,
		draw: func(n uint64) uint64 { mu.Lock(); defer mu.Unlock(); return r.Uint64N(n) }}
	var heavy, light *path
	dial, ans, tab := reached(t, "tm_site_weights", 0x20, w, func(to string) []grants.Locator {
		heavy, light = newPath(t, to), newPath(t, to)
		return []grants.Locator{light.locator(1, 1), heavy.locator(1, 3)}
	})
	for _, g := range []*gw{ans, dial} {
		g.n = w.network(g, tab, false)
		// Streams follow each other at once here: the wait between them,
		// and the answering end's guard against a link that changes
		// streams too often, are not what is measured.
		g.n.cfg.Retry = time.Millisecond
		w.run(g)
	}
	p := dial.peer(t)
	for i := 1; i <= starts; i++ {
		var s *session
		wait(t, "the link", func() bool {
			s = p.cur.Load()
			return s != nil && p.up() && dial.n.Counters.LinkStreams.Load() == uint64(i) //nolint:gosec // a test count
		})
		_ = s.conn.Close()
		wait(t, "the stream to end", func() bool { return p.cur.Load() != s })
	}
	h, l := heavy.accepts.Load(), light.accepts.Load()
	t.Logf("weight 3 took %d streams, weight 1 took %d", h, l)
	if h+l < starts || h+l > starts+1 {
		t.Fatalf("%d and %d streams, want %d in all", h, l, starts)
	}
	if h < 62 || h > 88 {
		t.Fatalf("the locator of weight 3 took %d of %d streams, the one of weight 1 %d: want 62 to 88", h, h+l, l)
	}
	if n := dial.n.Counters.Failovers.Load() + dial.n.Counters.LinksDead.Load(); n != 0 {
		t.Fatalf("%d streams ended dead", n)
	}
}

// lowProbe lets a test run a probe interval under the least an operator
// may set.
func lowProbe(t *testing.T) {
	was := probeFloor
	probeFloor = 50 * time.Millisecond
	t.Cleanup(func() { probeFloor = was })
}

// deadIn fails unless the link went from one path to the other no sooner
// than two probe intervals after the first last brought anything, and no
// later than one turn of the housekeeping past them.
func deadIn(t *testing.T, was, now *path, probe time.Duration) {
	t.Helper()
	if d := time.Duration(now.last.Load() - was.heard.Load()); d < 2*probe || d > 2*probe+probe/4 {
		t.Fatalf("the link moved %s after its path last brought anything: want %s to %s", d, 2*probe, 2*probe+probe/4)
	}
}

// A link whose path is cut moves to the next locator within two probe
// intervals and one turn of the housekeeping (a quarter interval here),
// with no wait: the table did not end the link, so nothing holds the next
// one back. A second death straight after is not followed at once: the
// link waits its retry, as after a stream left unanswered. Probes cross
// the quiet link meanwhile and none reaches the device.
func TestLocatorFailover(t *testing.T) { onClock(t, testLocatorFailover) }

func testLocatorFailover(t *testing.T, m *memNet) {
	lowProbe(t)
	const probe = 1500 * time.Millisecond
	w := &world{t: t, mem: m, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 900, retry: 2 * time.Second, probe: probe}
	var first, second, third *path
	dial, ans, tab := reached(t, "tm_site_failover", 0x30, w, func(to string) []grants.Locator {
		first, second, third = m.path(t, to), m.path(t, to), m.path(t, to)
		return []grants.Locator{third.locator(3, 1), second.locator(2, 1), first.locator(1, 1)}
	})
	w.start(ans, tab, false)
	w.start(dial, tab, false)
	linked(t, dial, ans)
	if first.accepts.Load() != 1 || second.accepts.Load()+third.accepts.Load() != 0 {
		t.Fatal("the link did not open at the lowest priority")
	}
	// The stream lives longer than the retry before its path is cut.
	time.Sleep(w.retry)
	snap := dial.n.Snapshot()
	for _, k := range []string{"link_no_probe", "link_probe_bad", "link_late", "link_probes_sent", "link_probes_answered", "link_probes_taken", "link_answers_sent", "links_dead", "failovers"} {
		if _, ok := snap[k]; !ok {
			t.Fatalf("the network's counters lack %q", k)
		}
	}
	if snap["link_probes_sent"]+snap["link_answers_sent"] == 0 || snap["link_probes_taken"]+snap["link_probes_answered"] == 0 {
		t.Fatalf("a quiet link carried no probe: %v", snap)
	}
	if n := len(drain(dial.dev)) + len(drain(ans.dev)); n != 0 || snap["in_packets"] != 0 || snap["link_forwarded"] != 0 {
		t.Fatalf("%d packets reached a device from a link that carried probes only", n)
	}

	cut := time.Now()
	first.cut.Store(true)
	wait(t, "the link at the second locator", func() bool { return second.accepts.Load() == 1 && dial.peer(t).up() })
	bound := 2*probe + probe/4
	if took := time.Unix(0, second.last.Load()).Sub(cut); took > bound {
		t.Fatalf("the link moved after %s: the bound is %s", took, bound)
	}
	deadIn(t, first, second, probe)
	snap = dial.n.Snapshot()
	if snap["links_dead"] != 1 || snap["failovers"] != 1 || snap["links_held"] != 0 || snap["links_removed"] != 0 || first.accepts.Load() != 1 {
		t.Fatalf("after the move: dead %d, failovers %d, held %d, removed %d, tries at the cut locator %d",
			snap["links_dead"], snap["failovers"], snap["links_held"], snap["links_removed"], first.accepts.Load())
	}
	dial.n.Out(udp("2001:db8:a::10", "2001:db8:b::10", 1000, 100))
	wait(t, "a packet over the second locator", func() bool { return ans.n.Counters.InDelivered.Load() == 1 })

	// The second death, at once after the first: no move without a wait.
	second.cut.Store(true)
	wait(t, "the second death", func() bool { return dial.n.Counters.LinksDead.Load() == 2 })
	died := time.Now()
	tries := func() int64 { return first.accepts.Load() + second.accepts.Load() + third.accepts.Load() }
	had := tries()
	wait(t, "the next try", func() bool { return tries() > had })
	next := time.Unix(0, max(first.last.Load(), second.last.Load(), third.last.Load()))
	if took := next.Sub(died); took < w.retry-10*time.Millisecond { // wait looks every 10 ms
		t.Fatalf("the link was opened again %s after its second death in a row: it waits its retry of %s", took, w.retry)
	}
	// The move after the wait is a failover too: the stream opened at
	// another locator than the dead one.
	wait(t, "the second move counted", func() bool { return dial.n.Counters.Failovers.Load() == 2 })
}

// A link that had streams fail before it (answered and closed early, as a
// peer that restarts leaves them) and then lived sound is moved at once
// when its path is cut, and the move is counted: the failures before it
// do not hold the move back.
func TestLocatorFailoverAfterEarlyFailures(t *testing.T) {
	onClock(t, testLocatorFailoverAfterEarlyFailures)
}

func testLocatorFailoverAfterEarlyFailures(t *testing.T, m *memNet) {
	lowProbe(t)
	const probe = 1500 * time.Millisecond
	w := &world{t: t, mem: m, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 900, retry: time.Second, probe: probe}
	var first, second *path
	dial, ans, tab := reached(t, "tm_site_early_dead", 0x80, w, func(to string) []grants.Locator {
		first, second = m.path(t, to), m.path(t, to)
		return []grants.Locator{first.locator(1, 1), second.locator(2, 1)}
	})
	w.start(ans, tab, false)
	w.start(dial, tab, false)
	p := dial.peer(t)
	tries := func() int64 { return first.accepts.Load() + second.accepts.Load() }
	// Two streams answered and closed at once: each fails.
	for i := range 2 {
		var s *session
		wait(t, "the link", func() bool {
			s = p.cur.Load()
			return s != nil && p.up() && tries() == int64(i+1)
		})
		_ = s.conn.Close()
	}
	wait(t, "the third stream", func() bool { return p.cur.Load() != nil && p.up() && tries() == 3 })
	// It lives sound, and its path is then cut.
	time.Sleep(5 * time.Second)
	used, other := first, second
	if second.last.Load() > first.last.Load() {
		used, other = second, first
	}
	had := other.accepts.Load()
	cut := time.Now()
	used.cut.Store(true)
	wait(t, "the link at the other locator", func() bool { return other.accepts.Load() > had && dial.peer(t).up() })
	if took, bound := time.Unix(0, other.last.Load()).Sub(cut), 2*probe+probe/4; took > bound {
		t.Fatalf("the link moved %s after the cut: the bound is %s", took, bound)
	}
	deadIn(t, used, other, probe)
	if d, f := dial.n.Counters.LinksDead.Load(), dial.n.Counters.Failovers.Load(); d != 1 || f != 1 {
		t.Fatalf("after the move: links_dead %d, failovers %d, want 1 and 1", d, f)
	}
}

// A stream that dies sooner than the retry after it opened is not followed
// sooner than the retry: a move costs a stamp, and a peer that goes silent
// cannot make this gateway spend them faster than its retry allows.
func TestLocatorFailoverFloor(t *testing.T) { onClock(t, testLocatorFailoverFloor) }

func testLocatorFailoverFloor(t *testing.T, m *memNet) {
	lowProbe(t)
	const probe = 1500 * time.Millisecond
	w := &world{t: t, mem: m, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 900, retry: 5 * time.Second, probe: probe}
	var first, second *path
	dial, ans, tab := reached(t, "tm_site_floor", 0x40, w, func(to string) []grants.Locator {
		first, second = m.path(t, to), m.path(t, to)
		return []grants.Locator{first.locator(1, 1), second.locator(2, 1)}
	})
	w.start(ans, tab, false)
	w.start(dial, tab, false)
	linked(t, dial, ans)
	// Measured from the dead stream's own opening.
	opened := time.Unix(0, first.last.Load())
	cut := time.Now()
	first.cut.Store(true) // dead two intervals later, well inside the retry
	wait(t, "the link at the second locator", func() bool { return second.accepts.Load() == 1 && dial.peer(t).up() })
	at := time.Unix(0, second.last.Load())
	took := at.Sub(opened)
	// Not sooner than the retry; not later than the retry or the death
	// (two probes and a quarter after the cut), whichever comes last.
	due := opened.Add(w.retry)
	if dead := cut.Add(2*probe + probe/4); dead.After(due) {
		due = dead
	}
	if took < w.retry || at.After(due) {
		t.Fatalf("the next locator was tried %s after the stream that died opened, %s past due: want the retry of %s, and no more", took, at.Sub(due), w.retry)
	}
	if n := dial.n.Counters.Failovers.Load(); n != 1 {
		t.Fatalf("%d moves, want 1", n)
	}
}

// A locator whose streams end dead, or unanswered, waits twice the retry,
// then twice that, up to five minutes; a stream that ends well, or one that
// lived five minutes, starts the count again. The wait before the link's
// next try is the one streams left unanswered have always had.
func TestLocatorWaitDoubles(t *testing.T) {
	const retry = 5 * time.Second
	a, b := fwd.Place{Addr: netip.MustParseAddrPort("192.0.2.1:8750")}, fwd.Place{Addr: netip.MustParseAddrPort("192.0.2.2:8750")}
	now := time.Unix(1_800_000_000, 0)
	for name, answered := range map[string]bool{"dead": true, "unanswered": false} {
		tr := &tries{retry: retry, at: map[fwd.Place]*tried{}}
		for i, want := range []time.Duration{10 * time.Second, 20 * time.Second, 40 * time.Second, 80 * time.Second, 160 * time.Second, 5 * time.Minute, 5 * time.Minute} {
			tr.ended(a, now, answered, answered, time.Minute, time.Minute, time.Minute)
			if got := tr.at[a].until.Sub(now); got != want {
				t.Fatalf("%s: wait %d of the locator is %s, want %s", name, i+1, got, want)
			}
			if tr.usable(a, now.Add(want-1)) || !tr.usable(a, now.Add(want)) || !tr.usable(b, now) {
				t.Fatalf("%s: the locator is not passed over for exactly its wait, or another is", name)
			}
			if tr.failed != i+1 {
				t.Fatalf("%s: %d streams failed in a row, want %d", name, tr.failed, i+1)
			}
			now = now.Add(want)
		}
		if i, ok := tr.soonest([]fwd.Locator{{Addr: b.Addr}, {Addr: a.Addr}}, map[fwd.Place]bool{b: true}); !ok || i != 1 {
			t.Fatalf("%s: the locator whose wait ends first: %d", name, i)
		}
		// A stream that lived five minutes and then died: the count starts
		// again, at one.
		tr.ended(a, now, true, true, unansweredWait, time.Minute, time.Minute)
		if got := tr.at[a].until.Sub(now); got != 2*retry || tr.failed != 1 {
			t.Fatalf("%s: after a stream that lived: wait %s, %d failed", name, got, tr.failed)
		}
		// One that died after it had lived sound before its silence: the
		// count starts again, at one, after failures before it.
		tr.ended(a, now, false, false, 0, time.Minute, time.Minute)
		tr.ended(a, now, true, true, 2*time.Minute, time.Minute, time.Minute)
		if got := tr.at[a].until.Sub(now); got != 2*retry || tr.failed != 1 {
			t.Fatalf("%s: after a stream that died sound: wait %s, %d failed", name, got, tr.failed)
		}
		// A stream that was answered and ended for another reason.
		tr.ended(a, now, true, false, time.Minute, time.Minute, time.Minute)
		if tr.failed != 0 || tr.at[a].fails != 0 {
			t.Fatalf("%s: a stream that ended well left %d and %d", name, tr.failed, tr.at[a].fails)
		}
		// Streams that are answered and closed before they lived two probe
		// intervals count like unanswered ones: the wait doubles.
		for i, want := range []time.Duration{10 * time.Second, 20 * time.Second, 40 * time.Second} {
			tr.ended(a, now, true, false, time.Minute-1, time.Minute, time.Minute)
			if got := tr.at[a].until.Sub(now); got != want || tr.failed != i+1 {
				t.Fatalf("%s: answered and closed early, time %d: wait %s and %d failed, want %s and %d", name, i+1, got, tr.failed, want, i+1)
			}
		}
	}
}

// A move goes to a locator that is not waiting, or to none: when the only
// other locator does not connect, the dead one is not opened again at once,
// which would cost a stamp at the locator that has just failed.
func TestLocatorMoveNotBackAtOnce(t *testing.T) { onClock(t, testLocatorMoveNotBackAtOnce) }

func testLocatorMoveNotBackAtOnce(t *testing.T, m *memNet) {
	lowProbe(t)
	const probe = 1500 * time.Millisecond
	w := &world{t: t, mem: m, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 900, retry: 2 * time.Second, probe: probe}
	gone := m.listen()
	away := netip.MustParseAddrPort(gone.Addr().String())
	_ = gone.Close() // nothing answers there
	var first *path
	dial, ans, tab := reached(t, "tm_site_noback", 0x50, w, func(to string) []grants.Locator {
		first = m.path(t, to)
		return []grants.Locator{first.locator(1, 1), {Addr: away, Priority: 2, Weight: 1, Transport: grants.TransportLink}}
	})
	w.start(ans, tab, false)
	w.start(dial, tab, false)
	linked(t, dial, ans)
	time.Sleep(w.retry) // past the retry, so a move would wait for nothing
	dead, had := dial.n.Counters.LinksDead.Load(), first.accepts.Load()
	first.cut.Store(true)
	wait(t, "the death", func() bool { return dial.n.Counters.LinksDead.Load() > dead })
	time.Sleep(w.retry - 500*time.Millisecond)
	if n := first.accepts.Load(); n != had {
		t.Fatalf("the dead locator was opened again %d times inside the retry", n-had)
	}
	wait(t, "the next try, at the retry", func() bool { return first.accepts.Load() > had })
}

// A stream that is answered and then closed before it lived two probe
// intervals counts against the link like one left unanswered: three are
// tried again after the retry, and from the fourth the wait doubles. Each
// costs the end that opens two stamps. The interval is the one in force on
// the link, here the peer's 30 s and not this gateway's own short one: each
// stream lives longer than two of its own.
func TestLocatorClosedEarly(t *testing.T) {
	lowProbe(t)
	w := &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 900}
	var only *path
	dial, ans, tab := reached(t, "tm_site_early", 0x60, w, func(to string) []grants.Locator {
		only = newPath(t, to)
		return []grants.Locator{only.locator(1, 1)}
	})
	w.start(ans, tab, false)
	w.probe = 100 * time.Millisecond
	w.start(dial, tab, false)
	p := dial.peer(t)
	var at [5]time.Time
	for i := range at {
		var s *session
		wait(t, "the link", func() bool {
			s = p.cur.Load()
			return s != nil && p.up() && only.accepts.Load() == int64(i+1)
		})
		at[i] = time.Unix(0, only.last.Load())
		time.Sleep(400 * time.Millisecond)
		_ = s.conn.Close()
	}
	if iv := p.g.Interval(); iv != 30*time.Second {
		t.Fatalf("interval in force %s, want the peer's 30s", iv)
	}
	if gap := at[4].Sub(at[3]); gap < 2400*time.Millisecond {
		t.Fatalf("the fifth stream opened %s after the fourth, each closed at once: want twice the retry of 1s at the least", gap)
	}
}

// A route whose only locator is a via locator is never reached directly:
// the locator's address is a transit station's, and a gateway with no hop
// link to that station opens nothing there. Here the address leads to the
// gateway itself, so a stream opened to it as if it were the gateway's
// would carry: none is, and the packets for it count as having no path.
func TestViaOnlyNeverDirect(t *testing.T) {
	w := &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 900}
	var station *path
	stationKey := w.gateway(0x7f, "tm_site_via").id
	dial, ans, tab := reached(t, "tm_site_via", 0x70, w, func(to string) []grants.Locator {
		station = newPath(t, to)
		l := station.locator(1, 1)
		l.Via = stationKey
		return []grants.Locator{l}
	})
	w.start(ans, tab, false)
	w.start(dial, tab, false)
	p := dial.peer(t)
	if ls := *p.locs.Load(); len(ls) != 1 || !ls[0].HasVia() {
		t.Fatalf("the peer's locators: %+v", ls)
	}
	dst := "2001:db8:b::10"
	for range 20 {
		dial.dev.in <- udp("2001:db8:a::1", dst, 1000, 100)
		time.Sleep(150 * time.Millisecond)
	}
	if n := station.accepts.Load(); n != 0 {
		t.Fatalf("%d streams were opened to a via locator's address as if it were the gateway's", n)
	}
	if p.cur.Load() != nil || dial.n.Counters.LinkStreams.Load() != 0 || dial.n.Counters.OutUnicast.Load() != 0 || len(drain(ans.dev)) != 0 {
		t.Fatal("a via-only route carried without transit")
	}
	if dial.n.Counters.OutNoPath.Load() == 0 {
		t.Fatalf("the packets were not counted as having no path: %v", dial.n.Snapshot())
	}
}
