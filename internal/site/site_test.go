package site

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/bca"
	bcarrier "github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/bcommon/headerwork"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bcommon/verify"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/fabric"
	"github.com/lightwebinc/bgateway/internal/flowtap"
	"github.com/lightwebinc/bgateway/internal/fwd"
	"github.com/lightwebinc/bgateway/internal/grants"
	"github.com/lightwebinc/bgateway/internal/link"
	"github.com/lightwebinc/bgateway/internal/policy/packet"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/seal"
	"github.com/lightwebinc/bgateway/internal/stamp"
)

const orig = "bgateway.test"

type memSeen struct {
	mu sync.Mutex
	m  map[postage.Outpoint][32]byte
}

func (s *memSeen) Lookup(o postage.Outpoint) ([32]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.m[o]
	return c, ok
}
func (s *memSeen) Add(o postage.Outpoint, c [32]byte, _ uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.m[o]; !ok {
		s.m[o] = c
	}
	return nil
}
func (*memSeen) Sync() error   { return nil }
func (*memSeen) Floor() uint32 { return 0 }

// stamps is one hand-built sheet.
type stamps struct {
	mu    sync.Mutex
	sheet *transaction.Transaction   // the first sheet
	more  []*transaction.Transaction // the sheets after the first, when there are
	per   uint32                     // stamps on each sheet
	key   [16]byte
	next  uint32
	n     uint32
	fail  error // what Next answers, when set: no stamp is taken
	fault bool  // Next panics
}

func (s *stamps) Next(context.Context) (link.Stamp, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fault {
		panic("a fault while a stamp is taken")
	}
	if s.fail != nil {
		return link.Stamp{}, s.fail
	}
	if s.next >= s.n {
		return link.Stamp{}, fmt.Errorf("%w: out of stamps", link.ErrStamps)
	}
	i := s.next
	s.next++
	sheet := s.sheet
	if i >= s.per {
		sheet = s.more[i/s.per-1]
	}
	return link.Stamp{Sheet: sheet, Key: s.key, Vout: i % s.per}, nil
}

// device is a TUN made of two channels.
type device struct {
	in     chan []byte // what the kernel routes into the device
	out    chan []byte // what the gateway writes to the kernel
	closed chan struct{}
	once   sync.Once
	// refuse makes Emit fail, faulty makes Close panic, and slow makes
	// Emit take a while.
	refuse, faulty, slow atomic.Bool
}

func newDevice() *device {
	return &device{in: make(chan []byte, 4096), out: make(chan []byte, 4096), closed: make(chan struct{})}
}
func (d *device) Read(b []byte) (int, error) {
	select {
	case p := <-d.in:
		return copy(b, p), nil
	case <-d.closed:
		return 0, io.EOF
	}
}
func (d *device) Emit(p []byte) error {
	if d.refuse.Load() {
		return errors.New("the device takes nothing")
	}
	if d.slow.Load() {
		time.Sleep(5 * time.Millisecond)
	}
	select {
	case <-d.closed:
		return errors.New("the device is closed")
	default:
	}
	d.out <- bytes.Clone(p)
	return nil
}
func (d *device) Close() error {
	d.once.Do(func() { close(d.closed) })
	if d.faulty.Load() {
		panic("a fault while the device is closed")
	}
	return nil
}

type world struct {
	mem    *memNet              // the network the gateways are on; nil is real sockets
	meters map[*gw]*flowtap.Tap // a gateway's own meter, for startVia
	t      *testing.T
	tr     *goldentest.Tracker
	height uint32
	retry  time.Duration // between tries of a link; zero is a second
	conns  int           // delivery connections; zero is the default
	shared bool          // a shared listener brings the delivery records
	bars   bool          // the network's owner does not allow packets on the topic
	group  Group         // the network's group as the next gateway made reads it; nil reads none
	probe  time.Duration // the probe interval; zero is the default
	draw   func(n uint64) uint64
	now    func() time.Time // the clock; nil is the wall clock
	period time.Duration    // the period; zero is the default
	logf   func(format string, args ...any)
	carry  string                                // the carry name of the next gateway made; empty is none
	bounds Bounds                                // the bounds of the next gateway made; zero is the defaults
	take   func(ctx context.Context, obj []byte) // takes the next gateway's control records, when set
	// perSheet is the stamps on each sheet of the next gateway made, of
	// 600 in all; zero is one sheet. A peer decodes every output of the
	// sheet it is shown at every stream, which is slow under the race
	// detector: a test of many streams spreads its stamps over sheets.
	perSheet uint32
	// certified and certParams are the next networks' Config.Certified and
	// CertParams.
	certified  bool
	certParams bca.Params
}

type gw struct {
	id      [33]byte
	w       wallet.Interface
	st      *stamps
	dev     *device
	ll, dl  net.Listener
	n       *Network
	cancel  context.CancelFunc
	done    chan error
	ended   error // what the run returned when it was stopped
	seen    *memSeen
	network string
	tap     *flowtap.Tap // the link meter, when the test sets one
	disk    postage.Seen // the record of stamps used, when it is not seen
	addr    string       // the gateway's address, when not a::2 or b::2
	certs   [][]byte     // the certificates g shows its peers
}

func (w *world) gateway(seed byte, topic string) *gw {
	w.t.Helper()
	k, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{seed}, 32))
	pw, err := wallet.NewCompletedProtoWallet(k)
	if err != nil {
		w.t.Fatal(err)
	}
	g := &gw{w: pw, dev: newDevice(), seen: &memSeen{m: map[postage.Outpoint][32]byte{}}, network: topic}
	copy(g.id[:], k.PubKey().Compressed())
	var key [16]byte
	key[0] = seed
	lock, err := bcarrier.FundingLock(context.Background(), pw, orig, stamp.Params(key))
	if err != nil {
		w.t.Fatal(err)
	}
	nowhere := chainhash.Hash(bytes.Repeat([]byte{seed}, 32))
	const n = 600
	per := w.perSheet
	if per == 0 {
		per = n
	}
	var sheets []*transaction.Transaction
	for j := range n / per {
		tx := transaction.NewTransaction()
		tx.AddInput(&transaction.TransactionInput{SourceTXID: &nowhere, SourceTxOutIndex: j, UnlockingScript: &script.Script{}, SequenceNumber: transaction.MaxTxInSequenceNum})
		for range per {
			tx.AddOutput(&transaction.TransactionOutput{Satoshis: 5, LockingScript: lock})
		}
		w.height++
		goldentest.Proven(tx, w.height)
		w.tr.Roots[w.height] = tx.TxID().String()
		sheets = append(sheets, tx)
	}
	g.st = &stamps{sheet: sheets[0], more: sheets[1:], per: per, key: key, n: n}
	for _, l := range []*net.Listener{&g.ll, &g.dl} {
		if w.mem != nil {
			*l = w.mem.listen()
			continue
		}
		if *l, err = net.Listen("tcp", "127.0.0.1:0"); err != nil {
			w.t.Fatal(err)
		}
	}
	return g
}

func (g *gw) locator() netip.AddrPort { return netip.MustParseAddrPort(g.ll.Addr().String()) }

func grantOf(net [32]byte, g *gw, prefix string) grants.Grant {
	return grants.Grant{Network: net, Member: g.id, Role: grants.RoleGateway, Evidence: grants.EvidenceGrant, Expiry: 1 << 40, Sequence: 1,
		Prefixes: []grants.Prefix{{Prefix: netip.MustParsePrefix(prefix), MaxLen: 64}}}
}

func routeOf(net [32]byte, g *gw, site, prefix string) grants.Route {
	return grants.Route{Network: net, Gateway: g.id, Site: []byte(site), Preference: 100, Expiry: 1 << 40, Sequence: 1,
		Prefixes:  []grants.Prefix{{Prefix: netip.MustParsePrefix(prefix)}},
		Locators:  []grants.Locator{{Addr: g.locator(), Priority: 1, Weight: 1, Transport: grants.TransportLink}},
		Authority: []grants.Authority{{Kind: grants.EvidenceGrant}}}
}

// start runs g on the table t, with copies of topic batches to others.
func (w *world) start(g *gw, t *grants.Table, clearTopic bool, copies ...string) {
	w.t.Helper()
	g.n = w.network(g, t, clearTopic, copies...)
	w.run(g)
}

// run runs g's network.
func (w *world) run(g *gw) {
	n := g.n
	ctx, cancel := context.WithCancel(context.Background())
	g.cancel, g.done = cancel, make(chan error, 1)
	go func() { g.done <- n.Run(ctx) }()
	w.t.Cleanup(func() { g.stop(); n.Close() })
}

func (w *world) verifier(g *gw) *postage.Verifier {
	return &postage.Verifier{Headers: w.tr, MaxBytes: stamp.MaxProof, Policy: postage.Policy{MinValue: 1, MaxAge: 144, MinConf: 1, Seen: g.seen}}
}

func mustAddr(s string) netip.Addr { return netip.MustParseAddr(s) }

// network makes g's network on the table t, not yet run.
func (w *world) network(g *gw, t *grants.Table, clearTopic bool, copies ...string) *Network {
	w.t.Helper()
	tab, err := fwd.New(t, g.id, 7, time.Now())
	if err != nil {
		w.t.Fatal(err)
	}
	addr := netip.MustParseAddr("2001:db8:a::2")
	if !tab.Granted(g.id, addr, time.Now()) {
		addr = netip.MustParseAddr("2001:db8:b::2")
	}
	if g.addr != "" {
		addr = netip.MustParseAddr(g.addr)
	}
	retry := w.retry
	if retry == 0 {
		retry = time.Second
	}
	var used postage.Seen = g.seen
	if g.disk != nil {
		used = g.disk
	}
	var control Control
	if w.take != nil {
		control = Control{Carry: "ctl_" + g.network, Take: w.take, MaxObject: 1 << 16}
	}
	n, err := New(Config{Bounds: w.bounds, Control: control, Topic: g.network, Wallet: g.w, Originator: orig, Identity: g.id, Table: tab, Now: w.now, Period: w.period, Logf: w.logf,
		Verifier: &postage.Verifier{Headers: w.tr, MaxBytes: stamp.MaxProof, Policy: postage.Policy{MinValue: 1, MaxAge: 144, MinConf: 1, Seen: used}},
		Stamps:   g.st, Device: g.dev, MTU: 1280, Address: addr, ClearTopic: clearTopic, OwnerBarsClearTopic: w.bars, Plane: Plane{Topic: w.carry, Copies: copies, MaxConnections: w.conns, Shared: w.shared},
		Retry: retry, BatchWait: time.Millisecond, LinkListener: g.ll, DeliverListener: g.dl, Meter: g.tap, Group: w.group, Probe: w.probe, Draw: w.draw,
		Certified: w.certified, CertParams: w.certParams, Certs: g.certs})
	if err != nil {
		w.t.Fatal(err)
	}
	return n
}

func (g *gw) stop() {
	if g.cancel != nil {
		g.cancel()
		g.ended = <-g.done
		g.cancel = nil
	}
}

func wait(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for range 1000 {
		if ok() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func udp(src, dst string, sport uint16, size int) []byte {
	return packet.BuildUDP(netip.AddrPortFrom(netip.MustParseAddr(src), sport), netip.AddrPortFrom(netip.MustParseAddr(dst), 9000), 64, make([]byte, size))
}

// drain empties a device's delivered packets.
func drain(d *device) [][]byte {
	var out [][]byte
	for {
		select {
		case p := <-d.out:
			out = append(out, p)
		default:
			return out
		}
	}
}

// three is one network: site a with one gateway, site b with two.
func three(t *testing.T, topic string, clearTopic bool, seed byte) (w *world, a, b1, b2 *gw, tab *grants.Table) {
	t.Helper()
	w = &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 900 + uint32(seed)}
	a, b1, b2 = w.gateway(seed+1, topic), w.gateway(seed+2, topic), w.gateway(seed+3, topic)
	net := objfmt.TopicID(topic)
	tab = &grants.Table{Network: net, Sequence: 1, Issued: 1, Expiry: 1 << 40,
		Grants: []grants.Grant{grantOf(net, a, "2001:db8:a::/48"), grantOf(net, b1, "2001:db8:b::/48"), grantOf(net, b2, "2001:db8:b::/48")},
		Routes: []grants.Route{routeOf(net, a, "a", "2001:db8:a::/64"), routeOf(net, b1, "b", "2001:db8:b::/64"), routeOf(net, b2, "b", "2001:db8:b::/64")}}
	return
}

// took is how many packets of topic batches g checked and delivered.
func took(g *gw) uint64 {
	return g.n.Counters.InDelivered.Load()
}

func linked(t *testing.T, gs ...*gw) {
	t.Helper()
	down := func() []string {
		var d []string
		for _, g := range gs {
			for k, p := range g.n.view.Load().peers {
				if !p.up() {
					c := &g.n.Counters
					d = append(d, fmt.Sprintf("%x to %x: answer %v, streams %d, strangers %d, evicted %d, dead %d",
						g.id[:4], k[:4], p.answer, c.LinkStreams.Load(), c.LinkStrangers.Load(), c.LinkEvicted.Load(), c.LinksDead.Load()))
				}
			}
		}
		return d
	}
	for range 1000 {
		if len(down()) == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for the links: %d down\n%s", len(down()), strings.Join(down(), "\n"))
}

// Known destinations go straight to their gateway, sealed. Two gateways
// serve site b: flows are shared between them, each flow keeps to one, and
// when one stops the traffic goes on through the other.
func TestKnownUnicastAndTwoGateways(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_test", false, 0x10)
	for _, g := range []*gw{a, b1, b2} {
		w.start(g, tab, false)
	}
	linked(t, a, b1, b2)
	const flows, each = 40, 5
	for i := range flows * each {
		a.n.Out(udp("2001:db8:a::10", "2001:db8:b::10", uint16(1000+i%flows), 100))
	}
	wait(t, "delivery", func() bool { return b1.n.Counters.InDelivered.Load()+b2.n.Counters.InDelivered.Load() == flows*each })
	at := map[uint16]*gw{}
	for _, g := range []*gw{b1, b2} {
		got := drain(g.dev)
		if len(got) < each*5 {
			t.Fatalf("a gateway of two carried %d of %d packets", len(got), flows*each)
		}
		for _, p := range got {
			in, _ := packet.Parse(p)
			if was, ok := at[in.SrcPort]; ok && was != g {
				t.Fatalf("flow %d was split across both gateways", in.SrcPort)
			}
			at[in.SrcPort] = g
		}
	}
	if a.n.Counters.OutUnicast.Load() != flows*each || a.n.Counters.OutTopic.Load() != 0 {
		t.Fatalf("sender: %d unicast, %d topic", a.n.Counters.OutUnicast.Load(), a.n.Counters.OutTopic.Load())
	}
	// And back, through either.
	b1.n.Out(udp("2001:db8:b::10", "2001:db8:a::10", 1, 100))
	b2.n.Out(udp("2001:db8:b::10", "2001:db8:a::10", 2, 100))
	wait(t, "the way back", func() bool { return a.n.Counters.InDelivered.Load() == 2 })
	// A destination inside the site's own routes is never sent out.
	b1.n.Out(udp("2001:db8:b::10", "2001:db8:b::11", 1, 100))
	if b1.n.Counters.OutLocal.Load() != 1 {
		t.Fatal("a packet for the site itself went out")
	}

	b1.stop()
	wait(t, "the sender to see one gateway gone", func() bool { return !a.n.view.Load().peers[b1.id].up() })
	before := b2.n.Counters.InDelivered.Load()
	for i := range flows {
		a.n.Out(udp("2001:db8:a::10", "2001:db8:b::10", uint16(1000+i), 100))
	}
	wait(t, "every flow through the gateway that is left", func() bool { return b2.n.Counters.InDelivered.Load() == before+flows })
	b2.stop()
	wait(t, "the sender to see both gone", func() bool { return !a.n.view.Load().peers[b2.id].up() })
	a.n.Out(udp("2001:db8:a::10", "2001:db8:b::10", 1, 100))
	if a.n.Counters.OutNoPath.Load() != 1 {
		t.Fatal("no gateway up, and the packet was not counted as having no path")
	}
}

// What a gateway refuses on the way out.
func TestOutRefusals(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_test", false, 0x20)
	for _, g := range []*gw{a, b1, b2} {
		w.start(g, tab, false)
	}
	linked(t, a, b1, b2)
	c := &a.n.Counters
	a.n.Out(udp("2001:db8:b::10", "2001:db8:b::11", 1, 10)) // a source of another site's
	a.n.Out(udp("2001:db8:f::10", "2001:db8:b::11", 1, 10)) // a source nobody holds
	if c.OutSource.Load() != 2 {
		t.Fatalf("source outside the grant: %d", c.OutSource.Load())
	}
	a.n.Out(udp("fe80::1", "2001:db8:b::11", 1, 10))
	a.n.Out(udp("2001:db8:a::10", "ff02::1", 1, 10))
	if c.OutScope.Load() != 2 {
		t.Fatalf("link-local scope: %d", c.OutScope.Load())
	}
	a.n.Out(packet.BuildUDP(netip.MustParseAddrPort("192.0.2.1:1"), netip.MustParseAddrPort("192.0.2.2:2"), 64, nil))
	a.n.Out([]byte{0x60, 1, 2})
	if c.OutNotIPv6.Load() != 1 || c.OutMalformed.Load() != 1 {
		t.Fatalf("not IPv6 %d, malformed %d", c.OutNotIPv6.Load(), c.OutMalformed.Load())
	}
	// No route and no leave to use the topic: dropped, not shown to all.
	a.n.Out(udp("2001:db8:a::10", "2001:db8:d::1", 1, 10))
	a.n.Out(udp("2001:db8:a::10", "ff15::97", 1, 10))
	if c.OutNoRoute.Load() != 2 || c.OutTopic.Load() != 0 {
		t.Fatalf("no route: %d", c.OutNoRoute.Load())
	}
	// Oversize: the standard answer, to the packet's source, from the
	// gateway's address, naming the limit.
	big := udp("2001:db8:a::10", "2001:db8:b::10", 1, 3000)
	a.n.Out(big)
	got := drain(a.dev)
	if len(got) != 1 || c.OutTooBig.Load() != 1 {
		t.Fatalf("%d answers", len(got))
	}
	in, err := packet.Parse(got[0])
	if err != nil || in.Proto != packet.ProtoICMPv6 || got[0][40] != 2 || in.Dst.String() != "2001:db8:a::10" || in.Src.String() != "2001:db8:a::2" ||
		got[0][46] != 0x05 || got[0][47] != 0x00 || !bytes.Equal(got[0][48:], big[:1232]) {
		t.Fatalf("answer: %v % x", err, got[0][:56])
	}
	if b1.n.Counters.InPackets.Load()+b2.n.Counters.InPackets.Load() != 0 {
		t.Fatal("a refused packet was sent")
	}
	// The answers are bounded.
	for range 3 * tooBigPerSecond {
		a.n.Out(big)
	}
	if c.OutTooBigQuiet.Load() == 0 || c.OutTooBig.Load() > 2*tooBigPerSecond {
		t.Fatalf("answers not bounded: %d sent, %d held", c.OutTooBig.Load(), c.OutTooBigQuiet.Load())
	}
}

// A batch's sources are held to the signing gateway's grant, as the
// receiver's own static file gives it: a gateway that believes it holds
// more is refused, packet by packet.
func TestSourceOutsideSignersGrant(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_test", false, 0x30)
	wide := *tab
	wide.Grants = append([]grants.Grant(nil), tab.Grants...)
	wide.Grants[0] = grantOf(tab.Network, a, "2001:db8::/32") // what a tells itself
	w.start(a, &wide, false)
	w.start(b1, tab, false)
	w.start(b2, tab, false)
	linked(t, a, b1, b2)
	a.n.Out(udp("2001:db8:b::66", "2001:db8:b::10", 1, 10)) // b's own prefix, signed by a
	a.n.Out(udp("2001:db8:f::66", "2001:db8:b::10", 2, 10)) // nobody's
	a.n.Out(udp("2001:db8:a::10", "2001:db8:b::10", 3, 10)) // a's
	in := func() uint64 { return b1.n.Counters.InPackets.Load() + b2.n.Counters.InPackets.Load() }
	// A packet is counted in before it is judged: wait for each to be
	// refused or delivered.
	wait(t, "the batches", func() bool {
		return in() == 3 && b1.n.Counters.InSource.Load()+b2.n.Counters.InSource.Load()+b1.n.Counters.InDelivered.Load()+b2.n.Counters.InDelivered.Load() == 3
	})
	if r := b1.n.Counters.InSource.Load() + b2.n.Counters.InSource.Load(); r != 2 {
		t.Fatalf("%d refused for their source, want 2", r)
	}
	if d := b1.n.Counters.InDelivered.Load() + b2.n.Counters.InDelivered.Load(); d != 1 {
		t.Fatalf("%d delivered, want 1", d)
	}
}

// capture is a listener that keeps what one connection writes to it.
type capture struct {
	ln  net.Listener
	mu  sync.Mutex
	buf bytes.Buffer
}

func newCapture(t *testing.T) *capture {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	c := &capture{ln: ln}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		b := make([]byte, 64<<10)
		for {
			k, err := conn.Read(b)
			c.mu.Lock()
			c.buf.Write(b[:k])
			c.mu.Unlock()
			if err != nil {
				return
			}
		}
	}()
	return c
}

func (c *capture) records(t *testing.T) [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	b := c.buf.Bytes()
	var out [][]byte
	for len(b) > 0 {
		k, err := objfmt.BEEFDeliverySize(b)
		if err != nil || k > len(b) {
			break
		}
		out = append(out, bytes.Clone(b[:k]))
		b = b[k:]
	}
	return out
}

// Everything else goes to the topic: groups, and destinations no route
// names. A batch counts once however often, and on whichever path, it is
// shown.
func TestTopic(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_test", true, 0x40)
	cap := newCapture(t)
	w.start(a, tab, true, b1.dl.Addr().String(), b2.dl.Addr().String(), cap.ln.Addr().String())
	w.start(b1, tab, true, a.dl.Addr().String())
	w.start(b2, tab, true)
	linked(t, a, b1, b2)
	a.n.Out(udp("2001:db8:a::10", "ff15::97", 1, 10))
	wait(t, "the group", func() bool { return took(b1) == 1 && took(b2) == 1 })
	a.n.Out(udp("2001:db8:a::10", "2001:db8:d::1", 1, 10)) // no route: every member sees it, none delivers it
	wait(t, "the unknown destination", func() bool {
		for _, g := range []*gw{b1, b2} {
			if g.n.Counters.InNotOurs.Load() != 1 {
				return false
			}
		}
		return true
	})
	groups := b1.n.Counters.InDelivered.Load() + b2.n.Counters.InDelivered.Load()
	if a.n.Counters.OutTopic.Load() != 2 || a.n.Counters.OutUnicast.Load() != 0 {
		t.Fatal("not on the topic")
	}
	// Known destinations still go direct while the topic is in use.
	a.n.Out(udp("2001:db8:a::10", "2001:db8:b::10", 1, 10))
	wait(t, "the known destination", func() bool { return a.n.Counters.OutUnicast.Load() == 1 })
	wait(t, "its delivery", func() bool { return b1.n.Counters.InDelivered.Load()+b2.n.Counters.InDelivered.Load() == groups+1 })
	delivered := b1.n.Counters.InDelivered.Load()

	// The same record again: a duplicate, dropped quietly.
	wait(t, "the capture", func() bool { return len(cap.records(t)) == 2 })
	recs := cap.records(t)
	b1.n.Delivery(context.Background(), recs[0])
	if b1.n.chk.Counters.Refused[fabric.Duplicate].Load() != 1 || b1.n.Counters.InDelivered.Load() != delivered {
		t.Fatal("a batch shown twice was not a duplicate")
	}
	// The same carrier on the other path. The link's screen drops it, since
	// its packets are in the clear; and behind the screen the one verifier
	// of the network knows the stamp is used, on whichever path it came.
	_, payload, _, err := objfmt.DecodeBEEFDelivery(recs[0])
	if err != nil {
		t.Fatal(err)
	}
	obj, _, err := objfmt.SplitBEEFPayload(payload)
	if err != nil {
		t.Fatal(err)
	}
	tx, _, _, err := carrier.DecodeBEEFWithID(obj, stamp.MaxProof)
	if err != nil {
		t.Fatal(err)
	}
	raw := tx.Bytes()
	if b1.n.pass(link.KindCarrier, raw) {
		t.Fatal("packets in the clear passed the link's screen")
	}
	proof, err := a.st.sheet.AtomicBEEF(false)
	if err != nil {
		t.Fatal(err)
	}
	sheet, code, why := b1.n.cfg.Verifier.AddSheet(context.Background(), proof, stamp.Profile())
	if code != verify.Verified {
		t.Fatal(code, why)
	}
	if _, code, _ := b1.n.cfg.Verifier.CheckOn(context.Background(), sheet, raw, stamp.Profile()); code != verify.RefusedReplay {
		t.Fatalf("the carrier on the other path: %s, want a replay", code)
	}
	// A record under another topic, and one from a gateway that is no
	// member, are refused.
	other := objfmt.EncodeBEEFDelivery(objfmt.TopicID("tm_other"), payload)
	b1.n.Delivery(context.Background(), other)
	if b1.n.Counters.TopicWrongNet.Load() != 1 {
		t.Fatal("another topic's record was taken")
	}
	// A batch of a gateway that holds no grant in the network is not taken,
	// though its stamp and its signature are good.
	x := w.gateway(0x4f, "tm_site_test")
	xst, _ := x.st.Next(context.Background())
	xobj, _, err := fabric.Mint(context.Background(), x.w, orig, x.id, xst, objfmt.TopicID("tm_site_test"), 1, uint64(time.Now().UnixMicro()), //nolint:gosec // a test time
		[][]byte{udp("2001:db8:a::10", "2001:db8:b::10", 1, 10)}, true)
	if err != nil {
		t.Fatal(err)
	}
	xsub, err := carrier.Submission("tm_site_test", xobj, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	b1.n.Delivery(context.Background(), objfmt.EncodeBEEFDelivery(objfmt.TopicID("tm_site_test"), xsub))
	if b1.n.chk.Counters.Refused[fabric.NotAllowed].Load() != 1 || b1.n.Counters.InDelivered.Load() != delivered {
		t.Fatalf("a batch of no member: %d refused as not allowed", b1.n.chk.Counters.Refused[fabric.NotAllowed].Load())
	}
	// Its own batch, come back from the fabric, is not delivered.
	a.n.Delivery(context.Background(), recs[0])
	if a.n.chk.Counters.Refused[fabric.NotAllowed].Load() != 1 || a.n.Counters.InPackets.Load() != 0 {
		t.Fatal("a gateway took its own batch")
	}
	b1.n.Delivery(context.Background(), []byte("not a record"))
	if b1.n.Counters.TopicFraming.Load() != 1 {
		t.Fatal("framing")
	}
}

// A sealed carrier, an offer, and a sheet pass the screen; a carrier for
// another network does not.
func TestScreen(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_test", false, 0x50)
	for _, g := range []*gw{a, b1, b2} {
		w.start(g, tab, false)
	}
	linked(t, a, b1, b2)
	a.n.Out(udp("2001:db8:a::10", "2001:db8:b::10", 1, 10))
	wait(t, "delivery", func() bool { return b1.n.Counters.InDelivered.Load()+b2.n.Counters.InDelivered.Load() == 1 })
	for _, g := range []*gw{a, b1, b2} {
		if g.n.Counters.LinkScreened.Load() != 0 {
			t.Fatal("the screen dropped a link's own frames")
		}
	}
	// A whole carrier for another network, made as the publisher makes one.
	st, _ := a.st.Next(context.Background())
	obj, _, err := fabric.Mint(context.Background(), a.w, orig, a.id, st, objfmt.TopicID("tm_other"), 1, 1, [][]byte{udp("2001:db8:a::1", "2001:db8:b::1", 1, 1)}, false)
	if err != nil {
		t.Fatal(err)
	}
	tx, _, _, err := carrier.DecodeBEEFWithID(obj, stamp.MaxProof)
	if err != nil {
		t.Fatal(err)
	}
	if b1.n.pass(link.KindCarrier, tx.Bytes()) {
		t.Fatal("another network's carrier passed the screen")
	}
	// Sealed, for another network and for this one.
	sealed := func(network string) []byte {
		_, e, _ := seal.OneTime()
		_, car := a.frames(t, &record.Batch{Network: objfmt.TopicID(network), Seq: 7, Type: record.TypeIPPackets, Suite: record.SuiteOneTime,
			KeyRef: seal.KeyRef(e, e), Body: make([]byte, 64)})
		return car
	}
	if b1.n.pass(link.KindCarrier, sealed("tm_other")) {
		t.Fatal("another network's sealed carrier passed the screen")
	}
	if !b1.n.pass(link.KindCarrier, sealed("tm_site_test")) {
		t.Fatal("this network's sealed carrier did not pass the screen")
	}
	// No link of a site gateway delivers a batch that is not sealed.
	for _, g := range []*gw{a, b1, b2} {
		for _, p := range g.n.view.Load().peers {
			if !p.g.Sealed() {
				t.Fatal("a link that takes batches in the clear")
			}
		}
	}
	if !b1.n.pass(link.KindSheet, []byte("anything")) || !b1.n.pass(link.KindCarrier, []byte("not a carrier")) {
		t.Fatal("the screen judged what is the link's to judge")
	}
}

// A stream that names no gateway this one answers costs nothing and is
// counted.
func TestStrangers(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_test", false, 0x60)
	for _, g := range []*gw{a, b1, b2} {
		w.start(g, tab, false)
	}
	linked(t, a, b1, b2)
	left := a.st.next
	for _, hello := range [][]byte{nil, {0, 0, 0, 2, link.KindCarrier, 7}, {0xff, 0xff, 0xff, 0xff}} {
		c, err := net.Dial("tcp", a.ll.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		_, _ = c.Write(hello)
		_ = c.(*net.TCPConn).CloseWrite()
		_, _ = io.ReadAll(c)
		_ = c.Close()
	}
	wait(t, "the strangers", func() bool { return a.n.Counters.LinkStrangers.Load() == 3 })
	if a.st.next != left {
		t.Fatal("a stranger cost a stamp")
	}
}

// Two networks with the same inner prefixes, side by side on the same pair
// of sites: what enters one leaves from that one only.
func TestTwoNetworksApart(t *testing.T) {
	wb, ab, bb1, bb2, tb := three(t, "tm_blue", true, 0x70)
	wr, ar, br1, br2, tr := three(t, "tm_red", true, 0x80)
	wb.start(ab, tb, true, bb1.dl.Addr().String(), br1.dl.Addr().String()) // blue also copies to red's door
	for _, g := range []*gw{bb1, bb2} {
		wb.start(g, tb, true)
	}
	for _, g := range []*gw{ar, br1, br2} {
		wr.start(g, tr, true)
	}
	linked(t, ab, bb1, bb2, ar, br1, br2)
	for i := range 20 {
		ab.n.Out(udp("2001:db8:a::10", "2001:db8:b::10", uint16(i), 10))
	}
	ab.n.Out(udp("2001:db8:a::10", "ff15::97", 1, 10))
	wait(t, "blue", func() bool { return took(bb1)+bb2.n.Counters.InDelivered.Load() == 21 })
	wait(t, "blue's batch at red's door", func() bool { return br1.n.Counters.TopicWrongNet.Load() == 1 })
	for _, g := range []*gw{ar, br1, br2} {
		if g.n.Counters.InPackets.Load() != 0 || len(drain(g.dev)) != 0 {
			t.Fatal("a packet crossed from one network to the other")
		}
	}
	_ = errors.New
}

func TestConfig(t *testing.T) {
	w, a, _, _, tab := three(t, "tm_site_test", false, 0x90)
	ft, err := fwd.New(tab, a.id, 1, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	good := func() Config {
		return Config{Topic: "tm_site_test", Wallet: a.w, Identity: a.id, Table: ft, Stamps: a.st, Device: a.dev, MTU: 1280,
			Address:  netip.MustParseAddr("2001:db8:a::2"),
			Verifier: &postage.Verifier{Headers: w.tr, MaxBytes: stamp.MaxProof, Policy: postage.Policy{Seen: a.seen}}}
	}
	if _, err := New(good()); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*Config){
		"no device":                    func(c *Config) { c.Device = nil },
		"a limit under IPv6's":         func(c *Config) { c.MTU = 1279 },
		"a limit over a batch's":       func(c *Config) { c.MTU = 9001 },
		"an address outside the grant": func(c *Config) { c.Address = netip.MustParseAddr("2001:db8:b::2") },
		"too many packets a batch":     func(c *Config) { c.Batch = MaxBatch + 1 },
		"a retry that spends stamps":   func(c *Config) { c.Retry = time.Millisecond },
		"a probe a second":             func(c *Config) { c.Probe = time.Second },
		"a probe every two hours":      func(c *Config) { c.Probe = 2 * time.Hour },
		"no record of stamps used":     func(c *Config) { c.Verifier = &postage.Verifier{Headers: w.tr} },
		"certified with no headers":    func(c *Config) { c.Certified = true },
		"certified with no spends": func(c *Config) {
			c.Certified, c.CertParams = true, bca.Lab(bca.FromStore(headerwork.NewStore()), 1)
		},
		"too many certificates": func(c *Config) { c.Certs = make([][]byte, link.MaxCerts+1) },
	} {
		c := good()
		edit(&c)
		if _, err := New(c); err == nil {
			t.Errorf("%s: made", name)
		}
	}
	// The site's own check, not link.New's behind it.
	c := good()
	c.Certified, c.CertParams = true, bca.Lab(bca.FromStore(headerwork.NewStore()), 1)
	if _, err := New(c); err == nil || !strings.Contains(err.Error(), "site: bad configuration: certified sources need a view of spends") {
		t.Errorf("certified with no spends: %v", err)
	}
}

func TestSnapshot(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_test", true, 0xa0)
	for _, g := range []*gw{a, b1, b2} {
		w.start(g, tab, true)
	}
	linked(t, a, b1, b2)
	a.n.Out(udp("2001:db8:f::10", "2001:db8:b::11", 1, 10))
	s := a.n.Snapshot()
	if s["out_source"] != 1 || s["links"] != 2 || s["links_up"] != 2 || s["link_offers"] < 2 {
		t.Fatalf("snapshot: %v", s)
	}
	for _, k := range []string{"in_source", "link_double_use", "link_duplicates", "topic_refused_duplicate", "topic_refused_double_use", "out_too_big", "in_not_ours"} {
		if _, ok := s[k]; !ok {
			t.Errorf("no counter %s", k)
		}
	}
}

// frames mints a carrier of g's for r on its next stamp, as a link does, and
// returns what a stream opens with: g's sheet, then the carrier.
func (g *gw) frames(t *testing.T, r *record.Batch) (sheet, car []byte) {
	t.Helper()
	st, err := g.st.Next(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	r.Publisher, r.SheetKey = g.id, st.Key
	if r.Created == 0 {
		r.Created = uint64(time.Now().UnixMicro()) //nolint:gosec // a test time
	}
	payload, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	c, err := bcarrier.Mint(context.Background(), g.w, orig, stamp.Params(st.Key), payload, st.Sheet, st.Vout)
	if err != nil {
		t.Fatal(err)
	}
	if sheet, err = st.Sheet.AtomicBEEF(false); err != nil {
		t.Fatal(err)
	}
	return sheet, c.Bytes()
}

// offer is an offer of from's made out to the gateway to.
func offer(from *gw, to [33]byte, made time.Time) *record.Batch {
	_, pub, _ := seal.OneTime()
	return &record.Batch{Network: objfmt.TopicID(from.network), Seq: uint64(made.UnixNano()), Type: record.TypeOffer, //nolint:gosec // a test time
		Created: uint64(made.UnixMicro()),                                                                             //nolint:gosec // a test time
		Body:    record.Offer{OneTime: pub, Receiver: to, NotAfter: uint32(time.Now().Add(time.Hour).Unix())}.Bytes()} //nolint:gosec // a test time
}

// show opens a stream to a gateway's link listener and writes frames to it.
func show(t *testing.T, to *gw, frames ...[]byte) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", to.ll.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	for i, f := range frames {
		kind := link.KindSheet
		if i == len(frames)-1 {
			kind = link.KindCarrier
		}
		if err := link.WriteFrame(c, kind, f); err != nil {
			t.Fatal(err)
		}
	}
	return c
}

// ends names, of a and one gateway of site b, the one that opens their link
// and the one that answers, and the gateway left over.
func ends(a, b1, b2 *gw) (dial, ans, third *gw) {
	if bytes.Compare(a.id[:], b1.id[:]) < 0 {
		return a, b1, b2
	}
	return b1, a, b2
}

// An offer names its receiver. One a gateway made out to another gateway of
// the network, read off that stream and shown here, takes no link and costs
// nothing; and one made out to this gateway that it never saw (a stream cut
// on its way) can take the link's stream, and still attracts no traffic: a
// link carries only once the peer has answered an offer made on that stream.
func TestOfferShownElsewhere(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_test", false, 0xb0)
	for _, g := range []*gw{a, b1, b2} {
		w.start(g, tab, false)
	}
	linked(t, a, b1, b2)
	dial, ans, third := ends(a, b1, b2)
	p := ans.n.view.Load().peers[dial.id]
	if !p.answer {
		t.Fatal("the test chose the wrong end")
	}
	spent := func() uint32 { ans.st.mu.Lock(); defer ans.st.mu.Unlock(); return ans.st.next }
	before := spent()

	sheet, car := dial.frames(t, offer(dial, third.id, time.Now()))
	c := show(t, ans, sheet, car)
	wait(t, "the offer made out to another gateway", func() bool { return ans.n.Counters.LinkStrangers.Load() == 1 })
	_, _ = io.ReadAll(c) // the gateway closed it
	if p.g.Counters.OtherOffer.Load() != 1 || ans.n.Counters.LinkDisplaced.Load() != 0 || !p.up() || spent() != before {
		t.Fatalf("an offer made out to another gateway: %d refused as another's, %d links displaced, link up %v, %d stamps spent",
			p.g.Counters.OtherOffer.Load(), ans.n.Counters.LinkDisplaced.Load(), p.up(), spent()-before)
	}

	// The peer is gone; someone who read an offer it made for this gateway
	// shows it.
	dial.stop()
	third.stop() // so that nothing else reaches the peer's site
	wait(t, "the link to end", func() bool { return p.cur.Load() == nil })
	taken := p.g.Counters.Offers.Load()
	sheet, car = dial.frames(t, offer(dial, ans.id, time.Now()))
	show(t, ans, sheet, car)
	wait(t, "the shown offer to be taken", func() bool { return p.g.Counters.Offers.Load() == taken+1 && p.cur.Load() != nil })
	noPath := ans.n.Counters.OutNoPath.Load()
	src, dst := "2001:db8:b::10", "2001:db8:a::10"
	if ans == a {
		src, dst = dst, src
	}
	for range 30 {
		if p.up() {
			t.Fatal("a shown offer made the link carry traffic")
		}
		time.Sleep(10 * time.Millisecond)
	}
	ans.n.Out(udp(src, dst, 1, 10))
	if ans.n.Counters.OutNoPath.Load() != noPath+1 || ans.n.Counters.OutUnicast.Load() != 0 {
		t.Fatalf("traffic for the peer's prefix went to a stream the peer does not hold: %d with no path, %d sent",
			ans.n.Counters.OutNoPath.Load()-noPath, ans.n.Counters.OutUnicast.Load())
	}
}

// Strangers cannot keep a link down. Streams that say nothing, that stop
// after a sheet, that show an old offer of the peer's, or that open in the
// name of the end that answers, hold no link and keep no peer from its own:
// the real link comes up while they are still connected, and more of them
// than the gateway reads at once only push the oldest out.
func TestStrangersCannotKeepALinkDown(t *testing.T) {
	was := firstAnswer
	firstAnswer = 2 * time.Minute
	t.Cleanup(func() { firstAnswer = was })
	w, a, b1, b2, tab := three(t, "tm_site_test", false, 0xc0)
	dial, ans, third := ends(a, b1, b2)
	w.start(ans, tab, false)
	w.start(third, tab, false)

	for range MaxStreams + 2 {
		show(t, ans) // silent
	}
	wait(t, "the oldest silent streams to be pushed out", func() bool { return ans.n.Counters.LinkEvicted.Load() >= 2 })
	sheet, _ := dial.frames(t, offer(dial, ans.id, time.Now()))
	show(t, ans, sheet, []byte("not a carrier"))
	_, old := dial.frames(t, offer(dial, ans.id, time.Now().Add(-10*time.Minute)))
	show(t, ans, sheet, old)
	wait(t, "the old offer to be refused", func() bool { return ans.n.Counters.LinkStrangers.Load() >= 2 })
	if ans.n.view.Load().peers[dial.id].cur.Load() != nil {
		t.Fatal("a stranger holds the link")
	}

	// The end that opens tries again only after an hour: a link that comes
	// up came up on its first stream, which no stranger pushed out. How long
	// that takes is the opening's checks, which a busy host slows; the end
	// that opens would end an unanswered stream after firstAnswer: here it
	// waits as long as the test does (set above, before anything runs).
	w.retry = time.Hour
	began := time.Now()
	w.start(dial, tab, false)
	w.retry = 0
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	// They come from their own address, as strangers do: from the peer's
	// own address each one would be one of the peer's MaxPerSource and end
	// its opening one time in two.
	away := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 2)}}
	go func() { // and they keep coming
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
				if c, err := away.Dial("tcp", ans.ll.Addr().String()); err == nil {
					_ = link.WriteFrame(c, link.KindSheet, sheet)
					defer c.Close()
				}
			}
		}
	}()
	up := func() bool {
		for _, g := range []*gw{dial, ans} {
			for _, p := range g.n.view.Load().peers {
				if !p.up() {
					return false
				}
			}
		}
		return true
	}
	for !up() && time.Since(began) < 2*time.Minute {
		time.Sleep(10 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	if !up() {
		t.Fatalf("the link did not come up on its first stream under strangers: %d evicted, %d strangers",
			ans.n.Counters.LinkEvicted.Load(), ans.n.Counters.LinkStrangers.Load())
	}
	t.Logf("the link came up in %s under strangers", time.Since(began).Round(time.Millisecond))
	dial.st.mu.Lock()
	spent := dial.st.next
	dial.st.mu.Unlock()
	// Two test offers above; then, for each link it opens, an offer and the
	// one that confirms, and one for each link it answers.
	if spent > 3+4 {
		t.Fatalf("the gateway that opens spent %d stamps", spent)
	}
	if ans.n.Counters.LinkDisplaced.Load() != 0 {
		t.Fatal("a stranger displaced a link")
	}

	// A stream in the name of the end that answers, at the end that opens:
	// that end answers nobody on this link.
	sheet, car := ans.frames(t, offer(ans, dial.id, time.Now()))
	strangers := dial.n.Counters.LinkStrangers.Load()
	show(t, dial, sheet, car)
	wait(t, "the stream at the end that opens", func() bool { return dial.n.Counters.LinkStrangers.Load() == strangers+1 })
	if dial.n.Counters.LinkDisplaced.Load() != 0 || !dial.n.view.Load().peers[ans.id].up() {
		t.Fatal("the end that opens a link let a stream take it")
	}

	// The peer opens a new stream (it restarted): it verifies, and takes
	// the link from the old one.
	dial.stop()
	dial2 := *dial
	dial2.dev, dial2.cancel = newDevice(), nil
	var err error
	if dial2.ll, err = net.Listen("tcp", "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	if dial2.dl, err = net.Listen("tcp", "127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	w.start(&dial2, tab, false)
	wait(t, "the link again", func() bool { return dial2.n.view.Load().peers[ans.id].up() && ans.n.view.Load().peers[dial.id].up() })
}

// routed is a packet with a Routing header that has a segment left.
func routed(src, dst string) []byte {
	u := udp(src, dst, 1, 10)
	ext := make([]byte, 24)
	ext[0], ext[1], ext[2], ext[3] = 17, 2, 4, 1
	p := append(append(bytes.Clone(u[:40]), ext...), u[40:]...)
	p[6] = 43
	binary.BigEndian.PutUint16(p[4:], uint16(len(p)-40)) //nolint:gosec // a small test packet
	return p
}

// What is refused for its shape, at both doors.
func TestShapeRefusals(t *testing.T) {
	w, a, b1, _, tab := three(t, "tm_site_test", false, 0xd0)
	w.start(a, tab, false)
	w.start(b1, tab, false)
	a.n.Out(routed("2001:db8:a::10", "2001:db8:b::10"))
	if a.n.Counters.OutSourceRouted.Load() != 1 {
		t.Fatal("a source-routed packet from the site was not counted")
	}
	c := &b1.n.Counters
	good := udp("2001:db8:a::10", "2001:db8:b::10", 1, 10)
	b1.n.deliver(a.id, [][]byte{routed("2001:db8:a::10", "2001:db8:b::10"), udp("2001:db8:a::10", "2001:db8:b::10", 1, 1280-48+1), good,
		udp("2001:db8:a::10", "2001:db8:b::10", 1, 1280-48)}, nil)
	if c.InSourceRouted.Load() != 1 || c.InOversize.Load() != 1 || c.InDelivered.Load() != 2 || c.InPackets.Load() != 4 {
		t.Fatalf("from the network: %d source routed, %d oversize, %d delivered of %d", c.InSourceRouted.Load(), c.InOversize.Load(),
			c.InDelivered.Load(), c.InPackets.Load())
	}
	// A later fragment over the limit, and an ICMPv6 error over the limit,
	// are dropped without an answer.
	frag := udp("2001:db8:a::10", "2001:db8:b::10", 1, 3000)
	fh := []byte{17, 0, 0x00, 0xb9, 0, 0, 0, 1} // offset 23, more fragments
	later := append(append(bytes.Clone(frag[:40]), fh...), frag[40:]...)
	later[6] = 44
	binary.BigEndian.PutUint16(later[4:], uint16(len(later)-40)) //nolint:gosec // a test packet
	a.n.Out(later)
	ans, ok := fwd.TooBig(frag, mustParse(t, frag), 1280, netip.MustParseAddr("2001:db8:a::10"))
	if !ok {
		t.Fatal("no error to test with")
	}
	bigErr := append(bytes.Clone(ans), make([]byte, 600)...)       // an error, made larger than the limit
	binary.BigEndian.PutUint16(bigErr[4:], uint16(len(bigErr)-40)) //nolint:gosec // a test packet
	a.n.Out(bigErr)
	if a.n.Counters.OutTooBig.Load() != 0 || a.n.Counters.OutTooBigQuiet.Load() != 2 || len(drain(a.dev)) != 0 {
		t.Fatalf("a later fragment or an error was answered: %d answers, %d quiet", a.n.Counters.OutTooBig.Load(), a.n.Counters.OutTooBigQuiet.Load())
	}
}

func mustParse(t *testing.T, p []byte) packet.Info {
	t.Helper()
	in, err := packet.Parse(p)
	if err != nil {
		t.Fatal(err)
	}
	return in
}

// seqOf is the seq of the batch record in one delivery record.
func seqOf(t *testing.T, rec []byte) uint64 {
	t.Helper()
	r, _ := batchOf(t, rec)
	return r.Seq
}

// batchOf is the batch record a delivery record carries, and its carrier.
func batchOf(t *testing.T, rec []byte) (*record.Batch, []byte) {
	t.Helper()
	_, payload, _, err := objfmt.DecodeBEEFDelivery(rec)
	if err != nil {
		t.Fatal(err)
	}
	obj, _, err := objfmt.SplitBEEFPayload(payload)
	if err != nil {
		t.Fatal(err)
	}
	tx, _, _, err := carrier.DecodeBEEFWithID(obj, stamp.MaxProof)
	if err != nil {
		t.Fatal(err)
	}
	pk, err := postage.PeekCarrier(tx.Bytes(), stamp.MaxProof, stamp.Profile())
	if err != nil {
		t.Fatal(err)
	}
	r, err := record.DecodeBatch(pk.Payload)
	if err != nil {
		t.Fatal(err)
	}
	return r, tx.Bytes()
}

// A gateway's batches are numbered by one counter, whatever they travel on:
// the number is the seal's nonce and a stamp's record names it, so one used
// on a link is never used again on another link or on the topic.
func TestSeqNeverRepeats(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_test", true, 0xe0)
	cap := newCapture(t)
	w.start(a, tab, true, cap.ln.Addr().String())
	w.start(b1, tab, true)
	w.start(b2, tab, true)
	linked(t, a, b1, b2)
	group := udp("2001:db8:a::10", "ff15::97", 1, 10)
	a.n.Out(group)
	wait(t, "the first topic batch", func() bool { return len(cap.records(t)) == 1 })
	const flows = 16 // enough to use both links
	for i := range flows {
		a.n.Out(udp("2001:db8:a::10", "2001:db8:b::10", uint16(i), 10))
		wait(t, "a sealed batch", func() bool { return a.n.Counters.OutUnicast.Load() == uint64(i+1) }) //nolint:gosec // a small count
	}
	a.n.Out(group)
	wait(t, "the second topic batch", func() bool { return len(cap.records(t)) == 2 })
	recs := cap.records(t)
	s1, s2 := seqOf(t, recs[0]), seqOf(t, recs[1])
	if s2 != s1+flows+1 {
		t.Fatalf("topic batches numbered %d and %d around %d sealed batches on the links: the links and the topic do not share one count", s1, s2, flows)
	}
	a.st.mu.Lock()
	spent := uint64(a.st.next)
	a.st.mu.Unlock()
	if got := a.n.seq.Load(); got != spent || got != s2 {
		t.Fatalf("%d stamps spent, the count at %d, the last batch numbered %d: a number was used twice or not at all", spent, got, s2)
	}
}

// The end of the static file, or of the gateway's own grant in it when that
// is earlier, stops the network at the gateway, cleanly, with an error a
// supervisor can act on, and with a warning before it.
func TestExpiry(t *testing.T) {
	for _, c := range []struct {
		name, what string
		own        bool
	}{{"file", "the static file", false}, {"grant", "this gateway's grant in the static file", true}} {
		t.Run(c.name, func(t *testing.T) {
			w, a, _, _, tab := three(t, "tm_site_test", false, 0xf0)
			short := *tab
			// The network's clock is the test's: the first check warns, and
			// the end comes when the clock is moved past it, however busy
			// the host is.
			var mu sync.Mutex
			var said []string
			began, skew := time.Now(), time.Duration(0)
			now := func() time.Time { mu.Lock(); defer mu.Unlock(); return began.Add(skew) }
			soon := uint64(began.Add(10 * time.Minute).Unix()) //nolint:gosec // a test time
			if c.own {
				short.Grants = append([]grants.Grant(nil), tab.Grants...)
				short.Grants[0].Expiry = soon
			} else {
				short.Expiry = soon
			}
			ft, err := fwd.New(&short, a.id, 7, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			n, err := New(Config{Topic: a.network, Wallet: a.w, Originator: orig, Identity: a.id, Table: ft,
				Verifier: &postage.Verifier{Headers: w.tr, MaxBytes: stamp.MaxProof, Policy: postage.Policy{MinValue: 1, MaxAge: 144, MinConf: 1, Seen: a.seen}},
				Stamps:   a.st, Device: a.dev, MTU: 1280, Address: netip.MustParseAddr("2001:db8:a::2"), LinkListener: a.ll, Now: now,
				Logf: func(f string, args ...any) { mu.Lock(); said = append(said, fmt.Sprintf(f, args...)); mu.Unlock() }})
			if err != nil {
				t.Fatal(err)
			}
			defer n.Close()
			if got := n.Expires().Unix(); got != int64(soon) { //nolint:gosec // a test time
				t.Fatalf("the network is said to end at %d, not %d", got, soon)
			}
			done := make(chan error, 1)
			go func() { done <- n.Run(context.Background()) }()
			wait(t, "the warning", func() bool {
				mu.Lock()
				defer mu.Unlock()
				for _, s := range said {
					if strings.HasPrefix(s, "WARNING: ") {
						return true
					}
				}
				return false
			})
			mu.Lock()
			skew = 11 * time.Minute
			mu.Unlock()
			select {
			case err := <-done:
				if !errors.Is(err, ErrExpired) {
					t.Fatalf("the gateway ended with %v", err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("the gateway ran on past its end")
			}
			mu.Lock()
			defer mu.Unlock()
			warned, ended := false, false
			for _, s := range said {
				warned = warned || strings.HasPrefix(s, "WARNING: "+c.what+" expires in")
				ended = ended || strings.HasPrefix(s, "EXPIRED: "+c.what+" ended at")
			}
			if !warned || !ended {
				t.Fatalf("not said: %q", said)
			}
		})
	}
}

// A connection to the delivery listener that says nothing is closed.
func TestDeliverIdle(t *testing.T) {
	was := deliverIdle
	deliverIdle = 200 * time.Millisecond
	t.Cleanup(func() { deliverIdle = was })
	w, a, _, _, tab := three(t, "tm_site_test", true, 0x08)
	w.start(a, tab, true)
	c, err := net.Dial("tcp", a.dl.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("a silent delivery connection was kept: %v", err)
	}
	a.stop() // before the limit is put back
}

// from opens a connection to a listener from a source address.
func from(t *testing.T, to net.Listener, src string) net.Conn {
	t.Helper()
	d := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP(src)}, Timeout: 5 * time.Second}
	c, err := d.Dial("tcp", to.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func (g *gw) feeds() int {
	return g.n.feeds.len()
}

// The two listeners are counted apart. Strangers at the link listener close
// and refuse no delivery connection, and delivery connections close no
// stream that is awaited and keep no link from coming up. A delivery
// listener that is full closes the connection that has been silent longest.
func TestListenersApart(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_test", true, 0x18)
	w.conns = 4
	dial, ans, third := ends(a, b1, b2)
	w.start(ans, tab, true)
	w.start(third, tab, true)

	for i := range 2 * MaxStreams {
		from(t, ans.ll, fmt.Sprintf("127.0.3.%d", i+1)) // silent, each from its own address
	}
	wait(t, "the link listener to fill", func() bool { return ans.n.Counters.LinkEvicted.Load() >= MaxStreams })
	feeds := make([]net.Conn, 4)
	for i := range feeds {
		feeds[i] = from(t, ans.dl, "127.0.0.1")
		wait(t, "a delivery connection", func() bool { return ans.feeds() == i+1 })
	}
	for i := range 20 {
		from(t, ans.ll, fmt.Sprintf("127.0.4.%d", i+1))
	}
	wait(t, "more strangers", func() bool { return ans.n.Counters.LinkEvicted.Load() >= MaxStreams+20 })
	if ans.feeds() != 4 || ans.n.Counters.TopicEvicted.Load() != 0 {
		t.Fatalf("strangers at the link listener: %d delivery connections left, %d closed", ans.feeds(), ans.n.Counters.TopicEvicted.Load())
	}
	// All but the first say something: a record of another topic, counted
	// and dropped.
	rec := objfmt.EncodeBEEFDelivery(objfmt.TopicID("tm_other"), []byte("x"))
	for _, c := range feeds[1:] {
		if _, err := c.Write(rec); err != nil {
			t.Fatal(err)
		}
	}
	wait(t, "the records", func() bool { return ans.n.Counters.TopicRecords.Load() == 3 })
	from(t, ans.dl, "127.0.0.1")
	wait(t, "the silent one to make room", func() bool { return ans.n.Counters.TopicEvicted.Load() == 1 })
	_ = feeds[0].SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := feeds[0].Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("the connection silent longest was kept: %v", err)
	}
	for _, c := range feeds[1:] {
		if _, err := c.Write(rec); err != nil {
			t.Fatal(err)
		}
	}
	wait(t, "the others to be read still", func() bool { return ans.n.Counters.TopicRecords.Load() == 6 })

	// The delivery listener is full, and stays so: the link comes up, and a
	// stream that is awaited is not closed for a delivery connection.
	w.start(dial, tab, true)
	linked(t, dial, ans, third)
	time.Sleep(100 * time.Millisecond)
	evicted := ans.n.Counters.LinkEvicted.Load()
	silent := from(t, ans.ll, "127.0.5.1")
	wait(t, "the stream to be counted", func() bool {
		ans.n.pendMu.Lock()
		defer ans.n.pendMu.Unlock()
		for _, w := range ans.n.pending {
			if w.src == netip.MustParsePrefix("127.0.5.1/32") {
				return true
			}
		}
		return false
	})
	evicted = ans.n.Counters.LinkEvicted.Load() - evicted // one, if the list was full
	for range 3 * 4 {
		from(t, ans.dl, "127.0.0.1")
	}
	wait(t, "delivery connections to make room for each other", func() bool { return ans.n.Counters.TopicEvicted.Load() == 13 })
	if evicted > 1 {
		t.Fatalf("%d awaited streams closed for one new one", evicted)
	}
	ans.n.pendMu.Lock()
	still := false
	for _, w := range ans.n.pending {
		still = still || w.c.RemoteAddr().String() == silent.LocalAddr().String()
	}
	ans.n.pendMu.Unlock()
	if !still {
		t.Fatal("delivery connections closed a stream awaited at the link listener")
	}
}

// flood opens silent streams to a gateway's link listener, some 400 a
// second, from the address src gives for each, until what it returns is
// called.
func flood(t *testing.T, to *gw, src func(i int) string) (stop func()) {
	t.Helper()
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		var open []net.Conn
		defer func() {
			for _, c := range open {
				_ = c.Close()
			}
		}()
		for i := 0; ; i++ {
			select {
			case <-done:
				return
			case <-time.After(2500 * time.Microsecond):
			}
			d := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP(src(i))}, Timeout: time.Second}
			if c, err := d.Dial("tcp", to.ll.Addr().String()); err == nil {
				if open = append(open, c); len(open) > 64 {
					_ = open[0].Close()
					open = open[1:]
				}
			}
		}
	}()
	return func() { close(done); wg.Wait() }
}

// A flood of silent streams does not keep a link down. From one address it
// can close only its own streams: a peer that is slow to speak after it
// connects is never among them. From many addresses it closes streams at
// random: a slow peer gets through in a few tries, and a gateway, whose
// opening leaves with its connection, links as if there were no flood.
func TestFloods(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_test", false, 0x28)
	dial, ans, third := ends(a, b1, b2)
	w.start(ans, tab, false)
	w.start(third, tab, false)
	p := ans.n.view.Load().peers[dial.id]
	// slow connects, waits, and then opens a stream in the peer's name. It
	// reports whether the gateway answered.
	slow := func(delay time.Duration) bool {
		sheet, car := dial.frames(t, offer(dial, ans.id, time.Now()))
		c := from(t, ans.ll, "127.0.0.1")
		defer c.Close()
		time.Sleep(delay)
		_ = link.WriteFrame(c, link.KindSheet, sheet)
		_ = link.WriteFrame(c, link.KindCarrier, car)
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		n, _ := c.Read(make([]byte, 1))
		return n == 1
	}
	gone := func() {
		wait(t, "the stream to end", func() bool { return p.cur.Load() == nil })
	}

	evicted := ans.n.Counters.LinkEvicted.Load()
	stop := flood(t, ans, func(int) string { return "127.0.0.9" })
	wait(t, "the flood from one address", func() bool { return ans.n.Counters.LinkEvicted.Load() > evicted+100 })
	for i := range 5 {
		if !slow(50 * time.Millisecond) {
			t.Fatalf("try %d: a flood from one address closed another's stream", i)
		}
		gone()
	}
	stop()

	evicted = ans.n.Counters.LinkEvicted.Load()
	stop = flood(t, ans, func(i int) string { return fmt.Sprintf("127.1.%d.%d", i/250%250, 1+i%250) })
	defer stop()
	wait(t, "the flood from many addresses", func() bool { return ans.n.Counters.LinkEvicted.Load() > evicted+100 })
	// Slower still, so that more streams than are awaited at once arrive
	// while it waits: were the oldest closed, it would never get through.
	tries := 0
	for !slow(100 * time.Millisecond) {
		if tries++; tries == 150 {
			t.Fatal("a slow peer never got through a flood from many addresses")
		}
	}
	gone()
	dial.st.mu.Lock()
	before := dial.st.next
	dial.st.mu.Unlock()
	began := time.Now()
	w.start(dial, tab, false)
	linked(t, dial, ans, third)
	if d := time.Since(began); d > 5*time.Second {
		t.Fatalf("the links took %s to come up under a flood", d)
	}
	dial.st.mu.Lock()
	spent := dial.st.next - before
	dial.st.mu.Unlock()
	// Two links: an offer and the one that confirms for each it opens, one
	// for each it answers; and room for one stream lost to the flood.
	if spent > 4+2 {
		t.Fatalf("the gateway spent %d stamps to link under a flood", spent)
	}
}

// What a link costs the end that opens it. A stream that is closed before
// any answer has cost one stamp, and the next try comes no later for it. A
// peer that cannot be reached costs one stamp, not one a try.
func TestDialCost(t *testing.T) {
	life := openingLife
	openingLife = 300 * time.Millisecond // the offer kept for the next try is soon too old
	t.Cleanup(func() { openingLife = life })
	w, a, b1, b2, _ := three(t, "tm_site_test", false, 0x38)
	dial, ans, _ := ends(a, b1, b2)
	id := objfmt.TopicID("tm_site_test")
	tab := &grants.Table{Network: id, Sequence: 1, Issued: 1, Expiry: 1 << 40,
		Grants: []grants.Grant{grantOf(id, a, "2001:db8:a::/48"), grantOf(id, b1, "2001:db8:b::/48")},
		Routes: []grants.Route{routeOf(id, a, "a", "2001:db8:a::/64"), routeOf(id, b1, "b", "2001:db8:b::/64")}}
	var accepts atomic.Int64
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		for {
			c, err := ans.ll.Accept()
			if err != nil {
				return
			}
			accepts.Add(1)
			_ = c.Close()
		}
	}()
	spent := func() int64 { dial.st.mu.Lock(); defer dial.st.mu.Unlock(); return int64(dial.st.next) }
	began := time.Now()
	w.start(dial, tab, false)
	wait(t, "four tries", func() bool { return accepts.Load() >= 4 })
	four := time.Since(began)
	// Three waits of a second to a second and a quarter. Were each put off
	// twice as long as the last, the fourth try would come after seven.
	if d := four; d > 5500*time.Millisecond {
		t.Fatalf("four tries took %s: a stream closed before any answer put the next try off", d)
	}
	// The fourth in a row with no answer puts the fifth off: it does not
	// come a second and a quarter later, as the others did.
	time.Sleep(1600 * time.Millisecond)
	if n := accepts.Load(); n != 4 {
		t.Fatalf("%d tries: the wait did not grow after streams that were not answered", n)
	}
	if s, n := spent(), accepts.Load(); s < n || s > n+1 {
		t.Fatalf("%d stamps spent on %d streams that were closed before any answer", s, n)
	}
	_ = ans.ll.Close()
	<-closed
	time.Sleep(500 * time.Millisecond) // the stream in hand ends
	was := spent()
	time.Sleep(3500 * time.Millisecond) // three tries or so
	if s := spent(); s > was+1 {
		t.Fatalf("%d stamps spent on a peer that cannot be reached", s-was)
	}
}

// Openings are verified a few at a time. One that finds every place taken
// and the line full, or that waits too long in it, is ended unchecked: its
// stamp is not used, and it is good when shown again.
func TestCheckBound(t *testing.T) {
	was := checkWait
	checkWait = 100 * time.Millisecond
	t.Cleanup(func() { checkWait = was })
	w, a, b1, b2, tab := three(t, "tm_site_test", false, 0x48)
	dial, ans, third := ends(a, b1, b2)
	w.start(ans, tab, false)
	w.start(third, tab, false)
	if cap(ans.n.checks) != MaxChecks {
		t.Fatalf("%d openings are verified at once", cap(ans.n.checks))
	}
	for range MaxChecks {
		ans.n.checks <- struct{}{}
	}
	p := ans.n.view.Load().peers[dial.id]
	sheet, car := dial.frames(t, offer(dial, ans.id, time.Now()))
	c := show(t, ans, sheet, car)
	wait(t, "the opening to give up its place in line", func() bool { return ans.n.Counters.LinkCheckBusy.Load() == 1 })
	_, _ = io.ReadAll(c)
	if ans.n.queued.Load() != 0 || len(ans.n.checks) != MaxChecks {
		t.Fatalf("%d in line, %d being verified", ans.n.queued.Load(), len(ans.n.checks))
	}
	for range MaxChecks {
		<-ans.n.checks
	}
	ans.n.queued.Store(MaxChecksWaiting) // the line is full
	c = show(t, ans, sheet, car)
	wait(t, "the opening to find the line full", func() bool { return ans.n.Counters.LinkCheckBusy.Load() == 2 })
	_, _ = io.ReadAll(c)
	if p.cur.Load() != nil || p.g.Counters.Offers.Load() != 0 || ans.n.queued.Load() != MaxChecksWaiting {
		t.Fatal("an opening that was not checked took the link")
	}
	ans.n.queued.Store(0)
	show(t, ans, sheet, car)
	wait(t, "the same opening to be taken", func() bool { return p.g.Counters.Offers.Load() == 1 && p.cur.Load() != nil })
	if ans.n.queued.Load() != 0 || len(ans.n.checks) != 0 {
		t.Fatalf("%d in line, %d being verified, with nothing to verify", ans.n.queued.Load(), len(ans.n.checks))
	}
}

// A fresh, verified opening of the peer's takes the link from a stream that
// runs; a second one a moment later does not; and once that moment has
// passed the peer's next stream takes it again.
func TestDisplacement(t *testing.T) {
	was := displaceEvery
	displaceEvery = 1500 * time.Millisecond
	t.Cleanup(func() { displaceEvery = was })
	w, a, b1, b2, tab := three(t, "tm_site_test", false, 0x58)
	for _, g := range []*gw{a, b1, b2} {
		w.start(g, tab, false)
	}
	linked(t, a, b1, b2)
	dial, ans, _ := ends(a, b1, b2)
	p := ans.n.view.Load().peers[dial.id]
	s1, c1 := dial.frames(t, offer(dial, ans.id, time.Now()))
	s2, c2 := dial.frames(t, offer(dial, ans.id, time.Now()))
	old := p.cur.Load()
	show(t, ans, s1, c1)
	wait(t, "the running stream to be displaced", func() bool {
		cur := p.cur.Load()
		return ans.n.Counters.LinkDisplaced.Load() == 1 && cur != nil && cur != old
	})
	select {
	case <-old.done:
	case <-time.After(5 * time.Second):
		t.Fatal("the displaced stream runs on")
	}
	cur := p.cur.Load()
	c := show(t, ans, s2, c2)
	wait(t, "the second to be refused", func() bool { return ans.n.Counters.LinkTooSoon.Load() >= 1 })
	_, _ = io.ReadAll(c)
	if ans.n.Counters.LinkDisplaced.Load() != 1 || p.cur.Load() != cur {
		t.Fatal("the link changed streams twice in a moment")
	}
	linked(t, dial, ans)
	// The moment is no longer than the peer's wait between tries (a second
	// here): its own next stream was not refused.
	if ans.n.Counters.LinkDisplaced.Load() != 2 || ans.n.Counters.LinkTooSoon.Load() != 1 {
		t.Fatalf("%d streams displaced, %d refused", ans.n.Counters.LinkDisplaced.Load(), ans.n.Counters.LinkTooSoon.Load())
	}
}

// A batch of the topic's, in the clear, shown as a stream's opening is not
// looked at: its stamp is not used, and the batch is delivered when it
// comes by the topic.
func TestClearBatchAsOpening(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_test", true, 0x68)
	for _, g := range []*gw{a, b1, b2} {
		w.start(g, tab, true)
	}
	linked(t, a, b1, b2)
	dial, ans, _ := ends(a, b1, b2)
	src := "2001:db8:a::10"
	if dial != a {
		src = "2001:db8:b::10"
	}
	id := objfmt.TopicID("tm_site_test")
	st, _ := dial.st.Next(context.Background())
	obj, _, err := fabric.Mint(context.Background(), dial.w, orig, dial.id, st, id, 1<<30, uint64(time.Now().UnixMicro()), //nolint:gosec // a test time
		[][]byte{udp(src, "ff15::97", 1, 10)}, true)
	if err != nil {
		t.Fatal(err)
	}
	tx, _, _, err := carrier.DecodeBEEFWithID(obj, stamp.MaxProof)
	if err != nil {
		t.Fatal(err)
	}
	sheet, err := st.Sheet.AtomicBEEF(false)
	if err != nil {
		t.Fatal(err)
	}
	strangers := ans.n.Counters.LinkStrangers.Load()
	c := show(t, ans, sheet, tx.Bytes())
	wait(t, "the batch to be turned away", func() bool { return ans.n.Counters.LinkStrangers.Load() == strangers+1 })
	_, _ = io.ReadAll(c)
	if ans.n.Counters.LinkDisplaced.Load() != 0 || !ans.n.view.Load().peers[dial.id].up() {
		t.Fatal("a batch of the topic's took a link")
	}
	sub, err := carrier.Submission("tm_site_test", obj, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	before := took(ans)
	ans.n.Delivery(context.Background(), objfmt.EncodeBEEFDelivery(id, sub))
	if took(ans) != before+1 {
		t.Fatalf("the batch was not delivered by the topic after it was shown as an opening: %d replays",
			ans.n.chk.Counters.Refused[fabric.Duplicate].Load())
	}
}

// Streams that open and are not answered cost a stamp each, so the wait
// between them grows: over a day against a peer that takes every stream and
// answers none, a gateway spends a few hundred stamps, not one a second.
// The first three in a row cost no more wait: a stream lost to a flood is
// tried again at once.
func TestUnansweredDay(t *testing.T) {
	for k := range flatTries + 1 {
		if w := retryWait(time.Second, k); w != time.Second {
			t.Fatalf("after %d unanswered streams the wait is %s", k, w)
		}
	}
	if retryWait(time.Second, flatTries+1) != 2*time.Second || retryWait(time.Second, 1000) != unansweredWait ||
		retryWait(10*time.Minute, 1000) != 10*time.Minute {
		t.Fatal("the wait does not double up to its limit")
	}
	streams := 0
	for at := time.Duration(0); at < 24*time.Hour; at += retryWait(time.Second, streams) {
		streams++
	}
	if streams > 24*12+flatTries+10 {
		t.Fatalf("%d stamps in a day on a peer that answers nothing", streams)
	}
}

// The end that opens waits for the peer's answer no longer than the end
// that answers waits for an opening: a peer that takes the stream and says
// nothing is left, and the next locator tried.
func TestSilentPeer(t *testing.T) {
	was := firstAnswer
	firstAnswer = 300 * time.Millisecond
	t.Cleanup(func() { firstAnswer = was })
	w, a, b1, b2, _ := three(t, "tm_site_test", false, 0x78)
	dial, ans, _ := ends(a, b1, b2)
	second, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	id := objfmt.TopicID("tm_site_test")
	tab := &grants.Table{Network: id, Sequence: 1, Issued: 1, Expiry: 1 << 40,
		Grants: []grants.Grant{grantOf(id, a, "2001:db8:a::/48"), grantOf(id, b1, "2001:db8:b::/48")},
		Routes: []grants.Route{routeOf(id, a, "a", "2001:db8:a::/64"), routeOf(id, b1, "b", "2001:db8:b::/64")}}
	for i := range tab.Routes {
		if tab.Routes[i].Gateway == ans.id {
			tab.Routes[i].Locators = append(tab.Routes[i].Locators,
				grants.Locator{Addr: netip.MustParseAddrPort(second.Addr().String()), Priority: 2, Weight: 1, Transport: grants.TransportLink})
		}
	}
	var got [2]atomic.Int64
	for i, ln := range []net.Listener{ans.ll, second} {
		t.Cleanup(func() { _ = ln.Close() })
		go func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				got[i].Add(1)
				t.Cleanup(func() { _ = c.Close() }) // held, and silent
			}
		}()
	}
	w.start(dial, tab, false)
	wait(t, "both locators to be tried", func() bool { return got[0].Load() >= 1 && got[1].Load() >= 1 })
	if got[0].Load() != 1 || got[1].Load() != 1 {
		t.Fatalf("the locators were tried %d and %d times", got[0].Load(), got[1].Load())
	}
}

// An opening kept from a try that did not connect is not sent once it is
// too old for the peer to answer: the stream opens with a new offer.
func TestStaleOpeningNotSent(t *testing.T) {
	life := openingLife
	openingLife = 200 * time.Millisecond
	t.Cleanup(func() { openingLife = life })
	w, a, b1, b2, _ := three(t, "tm_site_test", false, 0x88)
	dial, ans, _ := ends(a, b1, b2)
	id := objfmt.TopicID("tm_site_test")
	tab := &grants.Table{Network: id, Sequence: 1, Issued: 1, Expiry: 1 << 40,
		Grants: []grants.Grant{grantOf(id, a, "2001:db8:a::/48"), grantOf(id, b1, "2001:db8:b::/48")},
		Routes: []grants.Route{routeOf(id, a, "a", "2001:db8:a::/64"), routeOf(id, b1, "b", "2001:db8:b::/64")}}
	addr := ans.ll.Addr().String()
	_ = ans.ll.Close() // the peer is away
	spent := func() uint32 { dial.st.mu.Lock(); defer dial.st.mu.Unlock(); return dial.st.next }
	w.start(dial, tab, false)
	wait(t, "the opening", func() bool { return spent() == 1 })
	time.Sleep(1500 * time.Millisecond) // a try or two more, the opening too old by then
	if spent() != 1 {
		t.Fatalf("%d stamps spent on a peer that is away", spent())
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Skipf("the peer's address could not be taken again: %v", err)
	}
	defer ln.Close()
	c, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, _, err := link.ReadFrame(c); err != nil {
		t.Fatal(err)
	}
	if spent() != 2 {
		t.Fatalf("%d stamps spent: the stream opened with the offer made %s before", spent(), "the peer came back")
	}
}

// One source holds at most its share of the delivery connections: one more
// from it closes its own most silent, and no other source's.
func TestDeliverShare(t *testing.T) {
	w, a, _, _, tab := three(t, "tm_site_test", true, 0x98)
	w.conns = 32
	w.start(a, tab, true)
	if a.n.feeds.share() != 8 {
		t.Fatalf("a share of %d in 32", a.n.feeds.share())
	}
	other := from(t, a.dl, "127.0.0.8") // the most silent of all
	wait(t, "the other source", func() bool { return a.feeds() == 1 })
	var mine []net.Conn
	for i := range 8 {
		mine = append(mine, from(t, a.dl, "127.0.0.7"))
		wait(t, "a connection", func() bool { return a.feeds() == i+2 })
	}
	from(t, a.dl, "127.0.0.7")
	wait(t, "the source's own to make room", func() bool { return a.n.Counters.TopicEvicted.Load() == 1 })
	_ = mine[0].SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := mine[0].Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("the source's most silent connection was kept: %v", err)
	}
	rec := objfmt.EncodeBEEFDelivery(objfmt.TopicID("tm_other"), []byte("x"))
	if _, err := other.Write(rec); err != nil {
		t.Fatal(err)
	}
	wait(t, "the other source's record", func() bool { return a.n.Counters.TopicRecords.Load() == 1 })
	if a.feeds() != 9 {
		t.Fatalf("%d connections held", a.feeds())
	}
}

// orderDevice is a device that says when it is closed.
type orderDevice struct {
	*device
	say func(string)
}

func (d *orderDevice) Close() error { d.say("device closed"); return d.device.Close() }

// A network that stops takes its routes back while its device is there:
// they point at it, and are gone with it.
func TestRoutesBeforeDevice(t *testing.T) {
	w, a, _, _, tab := three(t, "tm_site_test", false, 0xa8)
	var mu sync.Mutex
	var said []string
	say := func(s string) { mu.Lock(); said = append(said, s); mu.Unlock() }
	ft, err := fwd.New(tab, a.id, 7, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	n, err := New(Config{Topic: a.network, Wallet: a.w, Originator: orig, Identity: a.id, Table: ft,
		Verifier: &postage.Verifier{Headers: w.tr, MaxBytes: stamp.MaxProof, Policy: postage.Policy{MinValue: 1, MaxAge: 144, MinConf: 1, Seen: a.seen}},
		Stamps:   a.st, Device: &orderDevice{a.dev, say}, MTU: 1280, Address: netip.MustParseAddr("2001:db8:a::2"), LinkListener: a.ll,
		Routes: func(_ context.Context, want []netip.Prefix) error {
			say(fmt.Sprintf("%d routes", len(want)))
			return nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- n.Run(ctx) }()
	wait(t, "the routes", func() bool { mu.Lock(); defer mu.Unlock(); return len(said) > 0 })
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	n.routes(context.Background()) // and none comes back
	mu.Lock()
	defer mu.Unlock()
	if len(said) != 3 || said[0] != "1 routes" || said[1] != "0 routes" || said[2] != "device closed" {
		t.Fatalf("on the way down: %q", said)
	}
}

// One delivery listener for two networks. A record goes to the network the
// plane carries under its name and to no other; a name no network has is
// counted once, by the listener; and a network that has stopped is passed
// over.
func TestLane(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	wb, ab, bb, _, tabb := three(t, "tm_site_blue", true, 0xb8)
	wr, ar, br, _, tabr := three(t, "tm_site_red", true, 0xc8)
	wb.start(ab, tabb, true)
	wr.start(ar, tabr, true)
	wb.start(bb, tabb, true, ln.Addr().String())
	wr.start(br, tabr, true, ln.Addr().String())
	if _, err := NewLane(0, ab.n, bb.n); err == nil {
		t.Fatal("two networks under one name share a listener")
	}
	// A name longer than the plane carries, and no carry name set.
	_, sealed, _, _, tabs := three(t, "tm_site_"+strings.Repeat("x", 64), false, 0xd8)
	wb.shared = true // asked for, and still nothing is taken from a topic the plane cannot name
	wb.start(sealed, tabs, false)
	wb.shared = false
	if _, err := NewLane(0, ab.n, sealed.n); err == nil || sealed.n.chk != nil {
		t.Fatal("a network that takes nothing from its topic is on a shared listener")
	}
	if _, err := NewLane(0); err == nil {
		t.Fatal("a shared listener with no network")
	}
	lane, err := NewLane(0, ab.n, ar.n)
	if err != nil {
		t.Fatal(err)
	}
	if lane.feeds.max != DefaultDeliverConns {
		t.Fatalf("%d connections", lane.feeds.max)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan struct{})
	go func() { lane.Serve(ctx, ln); close(served) }()
	t.Cleanup(func() { cancel(); <-served })

	bb.n.Out(udp("2001:db8:b::10", "ff15::97", 1, 10))
	wait(t, "blue's group", func() bool { return ab.n.Counters.InDelivered.Load() == 1 })
	br.n.Out(udp("2001:db8:b::10", "ff15::97", 1, 10))
	wait(t, "red's group", func() bool { return ar.n.Counters.InDelivered.Load() == 1 })
	br.n.Out(udp("2001:db8:b::10", "ff15::98", 1, 10))
	wait(t, "red's second", func() bool { return ar.n.Counters.InDelivered.Load() == 2 })
	c := from(t, ln, "127.0.0.1")
	if _, err := c.Write(objfmt.EncodeBEEFDelivery(objfmt.TopicID("tm_other"), []byte("x"))); err != nil {
		t.Fatal(err)
	}
	wait(t, "the unknown name", func() bool { return lane.Counters.UnknownTopic.Load() == 1 })
	for _, g := range []*gw{ab, ar} {
		if g.n.Counters.TopicWrongNet.Load() != 0 || g.n.Counters.TopicFraming.Load() != 0 {
			t.Fatal("a network was shown a record that was not under its name")
		}
	}
	if ab.n.Counters.TopicRecords.Load() != 1 || ar.n.Counters.TopicRecords.Load() != 2 || ab.n.Counters.InDelivered.Load() != 1 ||
		lane.Counters.Records.Load() != 4 || lane.Snapshot()["deliver_unknown_topic"] != 1 {
		t.Fatalf("blue took %d records, red %d, of %d", ab.n.Counters.TopicRecords.Load(), ar.n.Counters.TopicRecords.Load(), lane.Counters.Records.Load())
	}
	ar.stop()
	br.n.Out(udp("2001:db8:b::10", "ff15::97", 1, 10))
	wait(t, "the record for a network that has stopped", func() bool { return lane.Counters.Stopped.Load() == 1 })
	if ar.n.Counters.TopicRecords.Load() != 2 {
		t.Fatal("a stopped network was handed a record")
	}
}

// The delivery listener holds no more connections than its limit, however
// many sources they come from; and the one closed to make room is the one
// whose last record is oldest, not the one that connected first.
func TestDeliverCap(t *testing.T) {
	w, a, _, _, tab := three(t, "tm_site_test", true, 0xe8)
	w.conns = 8 // a source's share is 4
	w.start(a, tab, true)
	var conns []net.Conn
	for i := range 8 {
		conns = append(conns, from(t, a.dl, fmt.Sprintf("127.0.6.%d", i+1)))
		wait(t, "a connection", func() bool { return a.feeds() == i+1 })
	}
	rec := objfmt.EncodeBEEFDelivery(objfmt.TopicID("tm_other"), []byte("x"))
	for i, c := range conns {
		if i == 3 {
			continue // connected fourth, and silent
		}
		time.Sleep(2 * time.Millisecond)
		if _, err := c.Write(rec); err != nil {
			t.Fatal(err)
		}
	}
	wait(t, "the records", func() bool { return a.n.Counters.TopicRecords.Load() == 7 })
	from(t, a.dl, "127.0.6.9")
	wait(t, "room to be made", func() bool { return a.n.Counters.TopicEvicted.Load() == 1 })
	_ = conns[3].SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := conns[3].Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("the silent connection was kept: %v", err)
	}
	for i, c := range conns {
		if i != 3 {
			if _, err := c.Write(rec); err != nil {
				t.Fatal(err)
			}
		}
	}
	wait(t, "the others to be read still", func() bool { return a.n.Counters.TopicRecords.Load() == 14 })
	if a.feeds() != 8 {
		t.Fatalf("%d connections held of 8", a.feeds())
	}
}

// holdDevice is a device whose reader does not return until it is let go.
type holdDevice struct {
	*device
	held    chan struct{}
	reading atomic.Bool
}

func (d *holdDevice) Read(b []byte) (int, error) {
	d.reading.Store(true)
	n, err := d.device.Read(b)
	if err != nil {
		<-d.held
	}
	return n, err
}

// A network that is stopping is handed nothing more by a shared listener,
// from the moment it is told to stop and not only once it has stopped.
func TestLaneStopping(t *testing.T) {
	w, a, _, _, tab := three(t, "tm_site_test", true, 0xf8)
	ft, err := fwd.New(tab, a.id, 7, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	dev := &holdDevice{device: a.dev, held: make(chan struct{})}
	n, err := New(Config{Topic: a.network, Wallet: a.w, Originator: orig, Identity: a.id, Table: ft,
		Verifier: &postage.Verifier{Headers: w.tr, MaxBytes: stamp.MaxProof, Policy: postage.Policy{MinValue: 1, MaxAge: 144, MinConf: 1, Seen: a.seen}},
		Stamps:   a.st, Device: dev, MTU: 1280, Address: netip.MustParseAddr("2001:db8:a::2"), LinkListener: a.ll,
		ClearTopic: true, Plane: Plane{Shared: true}})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	lane, err := NewLane(0, n)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- n.Run(ctx) }()
	rec := objfmt.EncodeBEEFDelivery(n.carry, []byte("x"))
	lane.take(context.Background(), rec)
	if n.Counters.TopicRecords.Load() != 1 {
		t.Fatal("a running network was not handed its record")
	}
	wait(t, "the device's reader", dev.reading.Load)
	cancel()
	wait(t, "the network to be marked as stopping", func() bool {
		n.life.RLock()
		defer n.life.RUnlock()
		return n.ended
	})
	select {
	case err := <-done:
		t.Fatalf("the network had stopped already: the test shows nothing (%v)", err)
	default:
	}
	lane.take(context.Background(), rec)
	if lane.Counters.Stopped.Load() != 1 || n.Counters.TopicRecords.Load() != 1 {
		t.Fatal("a stopping network was handed a record")
	}
	close(dev.held)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
