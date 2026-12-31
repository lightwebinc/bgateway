package site

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"time"

	"github.com/lightwebinc/bcommon/postage"

	"github.com/lightwebinc/bgateway/internal/flowtap"
	"github.com/lightwebinc/bgateway/internal/fwd"
	"github.com/lightwebinc/bgateway/internal/link"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/stamp"
	"github.com/lightwebinc/bgateway/internal/transit"
)

// A gateway reaches another through a transit station when the other's
// route names the station in a via locator and this network is configured
// to use it (Config.Transit). The two gateways' link is the same link as a
// direct one, sealed end to end, with the same opening, offers and checks;
// only its stream is carried another way: each frame of it rides a hop
// carrier (record.Hop) on the hop link to the station, which checks it and
// sends it on in a hop carrier of its own. The gateway that receives it
// checks the hop link's carrier (the last hop) like any link batch, and the
// origin's in full on the end-to-end link.

// TransitStation is a transit station a network may reach gateways through.
type TransitStation struct {
	Key [33]byte
	// Network is the TopicID of the station's transit topic: the hop link
	// to it runs there.
	Network [32]byte
}

// MaxStreamsVia bounds the end-to-end streams one origin may have open
// through transit at this gateway, its own included.
const MaxStreamsVia = 2

// MaxPendingVia bounds the streams through transit not yet verified: those
// whose sheets wait for their carrier, and those being checked.
const MaxPendingVia = 16

// maxOpeningSheets bounds the sheets a stream through transit opens with.
const maxOpeningSheets = 3

// waiting is the sheets of a stream through transit that wait for its
// first carrier.
type waiting struct {
	at     time.Time
	sheets [][2][]byte
}

// viaQueue bounds the frames waiting on one stream through transit.
const viaQueue = 64

type streamKey struct {
	station, peer [33]byte
	id            uint64
}

// DefaultHopLimit is the hop limit this gateway's hop carriers start with:
// the links a frame may cross, the first included.
const DefaultHopLimit = 4

// hopRun is what a hop carrier that opens a stream needs of Run.
type hopRun struct {
	ctx   context.Context //nolint:containedctx // Run's
	spawn func(func())
}

// viaKey is the context key of the station an end-to-end stream runs
// through.
type viaKey struct{}

// hopMeter is the two directed links with one transit station, at the
// gateway's own meter. A paid station meters the same two on its side, under
// the same ids and in the same bytes: whole carriers of the end-to-end
// links, whatever they hold. So the gateway's payer reads its own count of
// what it pays for, and the lower of the two settles.
//
// Out is counted once the hop link took the carrier. In is counted once the
// end-to-end link has verified the carrier: what a station made up, sent
// twice or bent is not.
type hopMeter struct{ out, in *flowtap.Link }

// meterVia counts one carrier on a link with a station.
func (n *Network) meterVia(l *flowtap.Link, size int) {
	n.cfg.Meter.Add(l, uint64(size), 1) //nolint:gosec // a length
}

// tookVia counts a verified carrier that came through a station.
func (n *Network) tookVia(ctx context.Context, size int) {
	if st, ok := ctx.Value(viaKey{}).([33]byte); ok {
		n.meterVia(n.hopMeters[st].in, size)
	}
}

// newHops makes the network's hop links, when it uses transit.
func (n *Network) newHops() error {
	if len(n.cfg.Transit) == 0 {
		return nil
	}
	if n.cfg.HopLimit == 0 {
		n.cfg.HopLimit = DefaultHopLimit
	}
	n.vconns = map[streamKey]*vconn{}
	n.vpend = map[streamKey]*waiting{}
	n.stations = map[[33]byte][32]byte{}
	n.hopMeters = map[[33]byte]hopMeter{}
	for _, s := range n.cfg.Transit {
		if s.Key == n.cfg.Identity {
			return fmt.Errorf("%w: a transit station that is this gateway", ErrConfig)
		}
		n.stations[s.Key] = s.Network
		if n.cfg.Meter != nil {
			var m hopMeter
			var err error
			if m.out, err = n.cfg.Meter.Link(n.network, n.cfg.Identity, s.Key); err != nil {
				return err
			}
			if m.in, err = n.cfg.Meter.Link(n.network, s.Key, n.cfg.Identity); err != nil {
				return err
			}
			n.hopMeters[s.Key] = m
		}
	}
	h, err := transit.New(transit.Config{Wallet: n.cfg.Wallet, Originator: n.cfg.Originator, Identity: n.cfg.Identity,
		Verifier: n.cfg.Verifier, Stamps: n.stamps, Period: n.cfg.Period, Probe: n.cfg.Probe, Retry: n.cfg.Retry, MSS: n.cfg.MSS, MSSSetting: "link.mss",
		Turn: n.turn, Hop: n.hopIn, Down: n.hopDown, Now: n.cfg.Now, Guard: n.guard, Logf: n.cfg.Logf})
	if err != nil {
		return err
	}
	n.hops = h
	return n.setStations(n.cfg.Table)
}

// setStations makes hop links to the stations the network uses that the
// table's routes name in via locators, at the places they name, and ends
// the others.
func (n *Network) setStations(t *fwd.Table) error {
	if n.hops == nil {
		return nil
	}
	var ns []transit.Neighbor
	for k, ls := range t.Stations() {
		if topic, ok := n.stations[k]; ok {
			ns = append(ns, transit.Neighbor{Key: k, Network: topic, Locators: ls})
		}
	}
	return n.hops.Set(ns)
}

// openVia opens a stream to p through the station via: an end-to-end
// stream that rides hop carriers. It fails when the hop link is not up.
func (n *Network) openVia(p *peer, via [33]byte) (net.Conn, error) {
	if n.hops == nil || !n.hops.Up(via) {
		return nil, errNoTransit
	}
	var b [8]byte
	var id uint64
	for id == 0 {
		_, _ = crand.Read(b[:])
		id = binary.BigEndian.Uint64(b[:])
	}
	k := streamKey{station: via, peer: p.key, id: id}
	vc := n.newVconn(k)
	vc.verified = true
	n.vmu.Lock()
	n.vconns[k] = vc
	n.vmu.Unlock()
	n.Counters.TransitStreams.Add(1)
	return vc, nil
}

// hopIn takes one hop carrier's body that a station sent, its own carrier
// checked by the hop link: the frame is for this gateway, of a peer that is
// not this gateway, and goes to the end-to-end stream it belongs to, where
// the link checks it in full.
func (n *Network) hopIn(station [33]byte, body []byte) {
	n.Counters.TransitHops.Add(1)
	h, err := record.ParseHop(body)
	if err != nil {
		n.Counters.TransitMalformed.Add(1)
		return
	}
	self := n.cfg.Identity
	switch {
	case h.Destination != self:
		// A gateway is never a transit station.
		n.Counters.TransitNotOurs.Add(1)
		return
	case h.Origin == self, h.Previous == self:
		n.Counters.TransitLoop.Add(1)
		return
	}
	if h.Kind == record.HopCarrier {
		// The carrier is the origin's: the end-to-end link takes the
		// peer's carriers only and checks everything else.
		pk, err := postage.PeekCarrier(h.Object, stamp.MaxProof, n.profile)
		if err != nil {
			n.Counters.TransitOrigin.Add(1)
			return
		}
		if pub, _, err := record.Peek(pk.Payload); err != nil || pub != h.Origin {
			n.Counters.TransitOrigin.Add(1)
			return
		}
	}
	p := n.view.Load().peers[h.Origin]
	if p == nil {
		n.Counters.TransitStranger.Add(1)
		return
	}
	k := streamKey{station: station, peer: h.Origin, id: h.Stream}
	n.vmu.Lock()
	vc := n.vconns[k]
	if vc == nil {
		vc = n.newStream(k, p, &h)
	}
	n.vmu.Unlock()
	if vc != nil && !vc.put(h.Kind, h.Object) {
		n.Counters.TransitQueueFull.Add(1)
	}
}

// newStream takes the frame of a stream this gateway does not hold, under
// vmu. A sheet waits, bounded, for its carrier; a carrier opens a stream
// that holds one of the origin's MaxStreamsVia only once its opening has
// verified, as a stream at the link listener does; anything else is
// refused. A stream this gateway would open itself is never one the peer
// starts. It returns the stream the frame goes to, or nil.
func (n *Network) newStream(k streamKey, p *peer, h *record.Hop) *vconn {
	run := n.hopRun
	now := time.Now()
	for pk, w := range n.vpend {
		if now.Sub(w.at) > link.DefaultFirstFrame {
			delete(n.vpend, pk)
		}
	}
	if !p.answer || run == nil || (h.Kind != record.HopSheet && h.Kind != record.HopCarrier) {
		n.Counters.TransitStream.Add(1)
		return nil
	}
	if h.Kind == record.HopSheet {
		w := n.vpend[k]
		if w == nil {
			if n.pendingVia(k.station) >= n.pendingShare() {
				n.Counters.TransitStream.Add(1)
				return nil
			}
			w = &waiting{at: now}
			n.vpend[k] = w
		}
		if len(w.sheets) >= maxOpeningSheets {
			n.Counters.TransitStream.Add(1)
			return nil
		}
		w.sheets = append(w.sheets, [2][]byte{{link.KindSheet}, append([]byte(nil), h.Object...)})
		return nil
	}
	open, checking := 0, 0
	for o, vc := range n.vconns {
		switch {
		case !vc.verified:
			checking++
		case o.peer == h.Origin:
			open++
		}
	}
	if open >= MaxStreamsVia || checking >= MaxPendingVia {
		n.Counters.TransitStream.Add(1)
		return nil
	}
	var held [][2][]byte
	if w := n.vpend[k]; w != nil {
		held = w.sheets
		delete(n.vpend, k)
	}
	car := append([]byte(nil), h.Object...)
	vc := n.newVconn(k)
	n.vconns[k] = vc
	run.spawn(func() {
		defer n.guard()
		defer func() { _ = vc.Close() }()
		got, first := n.opening(run.ctx, held, car)
		n.vmu.Lock()
		ok := got == p && n.claim(k, vc)
		n.vmu.Unlock()
		if !ok {
			n.Counters.TransitUnverified.Add(1)
			return
		}
		n.Counters.TransitStreams.Add(1)
		n.meterVia(n.hopMeters[k.station].in, len(car)) // verified as the opening, not by the link
		if err := n.serve(run.ctx, p, vc, held, first, nil); err != nil && run.ctx.Err() == nil {
			n.cfg.Logf("link from %x through %x ended: %v", p.key[:8], k.station[:8], err)
		}
	})
	// The carrier is the opening's, not a frame to read again.
	return nil
}

// claim makes vc, whose opening verified, one of its origin's streams
// through transit, if it is still held and the origin has a slot left now:
// other openings may have verified while it was checked. Under vmu.
func (n *Network) claim(k streamKey, vc *vconn) bool {
	if n.vconns[k] != vc || n.verifiedVia(k.peer) >= MaxStreamsVia {
		return false
	}
	vc.verified = true
	return true
}

// pendingShare is the streams whose sheets may wait at once through one
// station: a share of MaxPendingVia, so that one station cannot take every
// place.
func (n *Network) pendingShare() int {
	return max(2, MaxPendingVia/max(1, len(n.stations)))
}

// pendingVia is how many streams through station have sheets waiting.
// Under vmu.
func (n *Network) pendingVia(station [33]byte) int {
	c := 0
	for k := range n.vpend {
		if k.station == station {
			c++
		}
	}
	return c
}

// verifiedVia is how many verified streams through transit peer has, under
// vmu.
func (n *Network) verifiedVia(peer [33]byte) int {
	c := 0
	for o, vc := range n.vconns {
		if o.peer == peer && vc.verified {
			c++
		}
	}
	return c
}

// hopDown ends every end-to-end stream through a station whose hop link's
// stream ended: their link opens again.
func (n *Network) hopDown(station [33]byte) {
	n.vmu.Lock()
	var gone []*vconn
	for k, vc := range n.vconns {
		if k.station == station {
			gone = append(gone, vc)
		}
	}
	n.vmu.Unlock()
	for _, vc := range gone {
		_ = vc.Close()
	}
}

// vconn is an end-to-end stream through a transit station: what the link
// writes goes, frame by frame, in hop carriers on the hop link; what the
// station brings for it is read.
type vconn struct {
	n    *Network
	k    streamKey
	in   chan []byte
	kick chan struct{}
	done chan struct{}
	once sync.Once
	// verified, under the network's vmu: the stream's opening verified, or
	// this gateway opened it.
	verified bool

	mu       sync.Mutex
	rbuf     []byte
	wbuf     []byte
	rdl, wdl time.Time
}

func (n *Network) newVconn(k streamKey) *vconn {
	return &vconn{n: n, k: k, in: make(chan []byte, viaQueue), kick: make(chan struct{}, 1), done: make(chan struct{})}
}

// put queues one frame for the reader, or reports that the queue is full.
func (v *vconn) put(kind byte, obj []byte) bool {
	frame := make([]byte, 5, 5+len(obj))
	binary.BigEndian.PutUint32(frame, uint32(1+len(obj))) //nolint:gosec // bounded by the record
	frame[4] = kind
	frame = append(frame, obj...)
	select {
	case <-v.done:
		return true
	case v.in <- frame:
		return true
	default:
		return false
	}
}

func (v *vconn) Read(b []byte) (int, error) {
	for {
		v.mu.Lock()
		if len(v.rbuf) > 0 {
			k := copy(b, v.rbuf)
			v.rbuf = v.rbuf[k:]
			v.mu.Unlock()
			return k, nil
		}
		dl := v.rdl
		v.mu.Unlock()
		var expire <-chan time.Time
		var t *time.Timer
		if !dl.IsZero() {
			d := time.Until(dl)
			if d <= 0 {
				return 0, os.ErrDeadlineExceeded
			}
			t = time.NewTimer(d)
			expire = t.C
		}
		var err error
		select {
		case f := <-v.in:
			v.mu.Lock()
			v.rbuf = f
			v.mu.Unlock()
		case <-v.done:
			err = net.ErrClosed
		case <-expire:
			err = os.ErrDeadlineExceeded
		case <-v.kick:
		}
		if t != nil {
			t.Stop()
		}
		if err != nil {
			return 0, err
		}
	}
}

// Write takes the link's frames and sends each whole one in a hop carrier
// of this gateway's, on one stamp. Frames of a kind that does not cross
// transit (certificates) are dropped and counted.
func (v *vconn) Write(b []byte) (int, error) {
	select {
	case <-v.done:
		return 0, net.ErrClosed
	default:
	}
	v.mu.Lock()
	v.wbuf = append(v.wbuf, b...)
	dl := v.wdl
	v.mu.Unlock()
	ctx := context.Background()
	v.n.vmu.Lock()
	if run := v.n.hopRun; run != nil {
		ctx = run.ctx
	}
	v.n.vmu.Unlock()
	if !dl.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, dl)
		defer cancel()
	}
	for {
		v.mu.Lock()
		if len(v.wbuf) < 4 {
			v.mu.Unlock()
			return len(b), nil
		}
		size := int(binary.BigEndian.Uint32(v.wbuf))
		if size < 1 || size > link.MaxFrame {
			v.mu.Unlock()
			_ = v.Close()
			return 0, link.ErrFrame
		}
		if len(v.wbuf) < 4+size {
			v.mu.Unlock()
			return len(b), nil
		}
		kind, obj := v.wbuf[4], append([]byte(nil), v.wbuf[5:4+size]...)
		v.wbuf = v.wbuf[4+size:]
		v.mu.Unlock()
		if kind != link.KindSheet && kind != link.KindCarrier && kind != link.KindNeedSheet {
			v.n.Counters.TransitKind.Add(1)
			continue
		}
		self := v.n.cfg.Identity
		h := record.Hop{Limit: v.n.cfg.HopLimit, Origin: self, Destination: v.k.peer, Previous: self, Stream: v.k.id, Kind: kind, Object: obj}
		body, err := h.Bytes()
		if err != nil {
			_ = v.Close()
			return 0, err
		}
		if err := v.n.hops.Send(ctx, v.k.station, body); err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				err = os.ErrDeadlineExceeded
			}
			_ = v.Close()
			return 0, err
		}
		if kind == link.KindCarrier {
			v.n.meterVia(v.n.hopMeters[v.k.station].out, len(obj))
		}
	}
}

// Close ends the stream: it no longer takes frames.
func (v *vconn) Close() error {
	v.once.Do(func() {
		close(v.done)
		v.n.vmu.Lock()
		if v.n.vconns[v.k] == v {
			delete(v.n.vconns, v.k)
		}
		v.n.vmu.Unlock()
	})
	return nil
}

func (v *vconn) SetDeadline(t time.Time) error {
	_ = v.SetReadDeadline(t)
	return v.SetWriteDeadline(t)
}

func (v *vconn) SetReadDeadline(t time.Time) error {
	v.mu.Lock()
	v.rdl = t
	v.mu.Unlock()
	select {
	case v.kick <- struct{}{}:
	default:
	}
	return nil
}

func (v *vconn) SetWriteDeadline(t time.Time) error {
	v.mu.Lock()
	v.wdl = t
	v.mu.Unlock()
	return nil
}

func (v *vconn) LocalAddr() net.Addr  { return viaAddr(v.n.cfg.Identity) }
func (v *vconn) RemoteAddr() net.Addr { return viaAddr(v.k.station) }

// viaAddr names a stream's end by a station's key.
type viaAddr [33]byte

func (a viaAddr) Network() string { return "transit" }
func (a viaAddr) String() string  { return "transit:" + hex.EncodeToString(a[:8]) }
