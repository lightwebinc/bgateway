package transit

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bcommon/verify"

	"github.com/lightwebinc/bgateway/internal/flowtap"
	"github.com/lightwebinc/bgateway/internal/link"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/stamp"
)

// Bounds of a station.
const (
	// MaxSheetsPerNeighbor bounds the origins' sheets a station holds of
	// what one neighbor brought, oldest first out: a neighbor pushes out
	// only sheets it brought itself.
	MaxSheetsPerNeighbor = 1024
	// MaxSheetBytesPerNeighbor bounds the bytes of those sheets.
	MaxSheetBytesPerNeighbor = 64 << 20
	// MaxSheetStreams bounds the streams one sheet held waits to go on with.
	MaxSheetStreams = 8
	// QueueLen bounds the hop carriers waiting, from one neighbor to be
	// checked, and to one neighbor to be sent: past it they are dropped.
	QueueLen = 256
)

// sendWait bounds how long a station waits to hand a hop carrier on.
const sendWait = 5 * time.Second

// StationNeighbor is a neighbor of a transit station, and the gateways it
// reaches beyond itself: a batch for one of them goes to it.
type StationNeighbor struct {
	Neighbor
	Reach [][33]byte
	// Networks are the networks (record network ids) the station carries
	// for the neighbor, from it or to it. With a meter each neighbor names
	// one at least: a carrier on a network not named for both the neighbor
	// it came from and the one it goes to is refused before the meter is
	// asked, so carriers that name networks of their own make no links,
	// and nothing is carried on a network the neighbor's channel does not
	// bill.
	Networks [][record.NetworkSize]byte
	// Cap, when set, bounds what the station sends the neighbor in a meter
	// period (sendcap.go); it needs a meter. With a door every neighbor
	// sets it, or says Uncapped.
	Cap      *Cap
	Uncapped bool
}

// StationConfig configures a transit station.
type StationConfig struct {
	// Links configures its hop links; Hop and Down are the station's own.
	Links Config
	// Origin checks the origins' sheets and carriers: from headers, with a
	// record of stamps used of its own, apart from the hop links'.
	Origin    *postage.Verifier
	Neighbors []StationNeighbor
	// Tap, when set, is shown every hop carrier the station opened and
	// parsed: all the station can read of a batch. Tests use it.
	Tap func(h record.Hop)
	// Door, when set, is asked for the neighbor a hop carrier came from and
	// the one it goes to (door.go): transit paid.
	Door *Door
	// Meter, when set, meters each origin carrier the station took and sent
	// on, per directed link (network, from, to): the network is the origin's
	// record's, the bytes the origin carrier's. A carrier the meter has no
	// room for is refused, never carried free. Sheets ride with their first
	// carrier and are not metered.
	Meter *flowtap.Tap
}

// StationCounters count what a station did with the hop carriers it took.
// Each refusal is one cause.
type StationCounters struct {
	Taken            atomic.Uint64 // hop carriers taken from a neighbor that passed the link's checks
	Forwarded        atomic.Uint64 // sent on, in a hop carrier of the station's own
	ForwardedBytes   atomic.Uint64 // the frames' objects, in bytes
	Sheets           atomic.Uint64 // origins' sheets checked and held
	RefusedMalformed atomic.Uint64 // the body does not parse
	RefusedHops      atomic.Uint64 // the hop limit would reach zero here (transit_hops)
	RefusedLoop      atomic.Uint64 // the station, or the neighbor it came from, would see it again (transit_loop)
	RefusedOrigin    atomic.Uint64 // the origin's sheet or carrier does not verify, or names another publisher (transit_origin)
	RefusedDuplicate atomic.Uint64 // the origin's carrier on a stamp used here already
	RefusedDoubleUse atomic.Uint64 // another carrier of the origin's on a stamp used here
	RefusedSheet     atomic.Uint64 // the origin's carrier came before its sheet
	RefusedNoPath    atomic.Uint64 // no neighbor up toward the destination
	QueueFull        atomic.Uint64 // dropped: the queue from that neighbor, or to the next, was full
	SendErrors       atomic.Uint64 // not sent for another cause
	RefusedUnfunded  atomic.Uint64 // the door stopped the neighbor it came from or goes to (transit_unfunded)
	RefusedSlow      atomic.Uint64 // the door slowed that neighbor and its bucket was empty
	RefusedUnmetered atomic.Uint64 // the meter has no room for the carrier's links (its stamp is spent)
	RefusedNetwork   atomic.Uint64 // the carrier's network is not named for the neighbor it came from or goes to
	RefusedCap       atomic.Uint64 // past the send cap of the neighbor it goes to, or its sender's share (its stamp is not used)
	MeteredIn        atomic.Uint64 // origin carriers metered in from a neighbor
	MeteredInBytes   atomic.Uint64 // their bytes
	MeteredOut       atomic.Uint64 // origin carriers metered out to a neighbor, once sent
	MeteredOutBytes  atomic.Uint64 // their bytes
}

// Station is a transit station.
type Station struct {
	cfg   StationConfig
	links *Links
	reach map[[33]byte][][33]byte                        // destination: the neighbors that reach it
	nets  map[[33]byte]map[[record.NetworkSize]byte]bool // neighbor: the networks carried for it, read only
	caps  *sendCaps                                      // nil without a meter
	ctx   atomic.Pointer[context.Context]

	Counters StationCounters

	smu     sync.Mutex
	shelves map[[33]byte]*shelf // by the neighbor that brought them

	qmu  sync.Mutex
	inq  map[[33]byte]chan []byte // bodies from a neighbor, to be checked
	outq map[[33]byte]*outbox     // bodies to a neighbor, to be sent
}

// outItem is one body to send, and the link it is metered on once sent.
type outItem struct {
	b []byte
	meterTo
	from [33]byte
}

// meterTo is where an origin carrier is metered out, and the bytes held
// against the next neighbor's send cap until it is sent or dropped. Both are
// zero for what is not metered.
type meterTo struct {
	l *flowtap.Link
	n uint64
}

// originStream is one origin's stream.
type originStream struct {
	origin [33]byte
	stream uint64
}

// heldSheet is a sheet that checked, and the origins' streams it came on
// that have not had it sent on: it goes on just before the first carrier
// on it that verifies, never alone.
type heldSheet struct {
	sh      *postage.Sheet
	raw     []byte
	sum     [32]byte
	streams map[originStream]struct{}
}

// shelf is the sheets of one neighbor's bringing, by txid, and by the
// hash of their bytes.
type shelf struct {
	m     map[chainhash.Hash]*heldSheet
	raw   map[[32]byte]chainhash.Hash
	order []chainhash.Hash
	bytes int
}

// NewStation makes a transit station. It opens nothing.
func NewStation(cfg StationConfig) (*Station, error) {
	if cfg.Origin == nil || cfg.Origin.Headers == nil || cfg.Origin.Policy.Seen == nil || cfg.Origin.Policy.To != nil {
		return nil, fmt.Errorf("%w: the origin's verifier needs headers and a record of stamps used, and no door", link.ErrConfig)
	}
	if cfg.Origin == cfg.Links.Verifier {
		return nil, fmt.Errorf("%w: the origin's verifier and the hop links' are one", link.ErrConfig)
	}
	link.Guard(cfg.Origin)
	s := &Station{cfg: cfg, reach: map[[33]byte][][33]byte{}, shelves: map[[33]byte]*shelf{},
		inq: map[[33]byte]chan []byte{}, outq: map[[33]byte]*outbox{}, nets: map[[33]byte]map[[record.NetworkSize]byte]bool{}}
	if cfg.Meter != nil {
		s.caps = newSendCaps(cfg.Meter.Period(), cfg.Links.Now)
	}
	ns := make([]Neighbor, 0, len(cfg.Neighbors))
	for _, n := range cfg.Neighbors {
		if cfg.Meter != nil && len(n.Networks) == 0 {
			return nil, fmt.Errorf("%w: with a meter, neighbor %x names no network", link.ErrConfig, n.Key)
		}
		switch {
		case n.Cap != nil && (cfg.Meter == nil || n.Uncapped):
			return nil, fmt.Errorf("%w: neighbor %x: a send cap needs a meter, and is not for one uncapped", link.ErrConfig, n.Key)
		case n.Cap != nil:
			if err := n.Cap.Check(); err != nil {
				return nil, fmt.Errorf("neighbor %x: %w", n.Key, err)
			}
			s.caps.set(n.Key, *n.Cap)
		case cfg.Door != nil && !n.Uncapped:
			return nil, fmt.Errorf("%w: with a door, neighbor %x has no send cap and is not said to be uncapped", link.ErrConfig, n.Key)
		}
		m := map[[record.NetworkSize]byte]bool{}
		for _, id := range n.Networks {
			m[id] = true
		}
		s.nets[n.Key] = m
		ns = append(ns, n.Neighbor)
		for _, d := range n.Reach {
			s.reach[d] = append(s.reach[d], n.Key)
		}
	}
	lc := cfg.Links
	lc.Hop = s.hop
	var err error
	if s.links, err = New(lc); err != nil {
		return nil, err
	}
	if err := s.links.Set(ns); err != nil {
		return nil, err
	}
	return s, nil
}

// Run runs the station until ctx ends, answering hop links on ln.
func (s *Station) Run(ctx context.Context, ln net.Listener) {
	s.ctx.Store(&ctx)
	s.links.Run(ctx, ln)
}

// Close destroys every key the station's hop links hold.
func (s *Station) Close() { s.links.Close() }

// Up reports whether the hop link to a neighbor is up.
func (s *Station) Up(key [33]byte) bool { return s.links.Up(key) }

// Snapshot is every counter of the station by name: its own under
// "transit_", and its hop links'.
func (s *Station) Snapshot() map[string]uint64 {
	out := s.links.Snapshot()
	own := map[string]uint64{}
	addCounters(own, &s.Counters)
	for k, v := range own {
		out["transit_"+k] = v
	}
	return out
}

// hop takes one hop carrier's body a neighbor sent, on that link's
// goroutine: it waits, copied, in the neighbor's own queue, checked in
// turn by a worker of that neighbor's. A neighbor that is slow to check,
// or a next hop that is slow to take, holds up no other.
func (s *Station) hop(from [33]byte, body []byte) {
	s.Counters.Taken.Add(1)
	if !s.admit(from, len(body)) {
		return
	}
	s.qmu.Lock()
	q := s.inq[from]
	if q == nil {
		q = make(chan []byte, QueueLen)
		s.inq[from] = q
		go s.work(from, q)
	}
	s.qmu.Unlock()
	select {
	case q <- append([]byte(nil), body...):
	default:
		s.Counters.QueueFull.Add(1)
	}
}

func (s *Station) runCtx() context.Context {
	if c := s.ctx.Load(); c != nil {
		return *c
	}
	return context.Background()
}

func (s *Station) work(from [33]byte, q chan []byte) {
	ctx := s.runCtx()
	for {
		select {
		case <-ctx.Done():
			return
		case b := <-q:
			s.check(ctx, from, b)
		}
	}
}

// check checks one hop carrier's body a neighbor sent and sends it on: the
// hop below was checked by the link (the neighbor's carrier, its stamp from
// headers, once, the seal); here the hop limit, loops, and the origin's
// stamp and signature. A station never opens what the origin sealed and
// reads no network's grants.
func (s *Station) check(ctx context.Context, from [33]byte, body []byte) {
	h, err := record.ParseHop(body)
	if err != nil {
		s.Counters.RefusedMalformed.Add(1)
		return
	}
	if s.cfg.Tap != nil {
		s.cfg.Tap(h)
	}
	self := s.cfg.Links.Identity
	switch {
	case h.Origin == self, h.Destination == self, h.Previous == self:
		// A station is never a gateway at either end, and a batch it
		// passed on before is not taken again.
		s.Counters.RefusedLoop.Add(1)
		return
	case from == h.Origin && h.Previous != h.Origin:
		// The origin's own hop carrier names no station before it.
		s.Counters.RefusedMalformed.Add(1)
		return
	case h.Limit <= 1:
		// The link to the next station would be one more than the sender
		// allowed.
		s.Counters.RefusedHops.Add(1)
		return
	}
	next, ok := s.next(h.Destination)
	switch {
	case !ok:
		s.Counters.RefusedNoPath.Add(1)
		return
	case next == from || next == h.Previous || next == h.Origin:
		// Back where it came from.
		s.Counters.RefusedLoop.Add(1)
		return
	case !s.admit(next, len(body)):
		// Judged before the origin's stamp is used here, so a batch
		// refused for the next neighbor's channel can come again.
		return
	}
	switch h.Kind {
	case record.HopSheet:
		// Held, not sent: a sheet goes on only with a carrier of the
		// origin's on it that verifies, which is what ties it to the
		// origin.
		s.holdSheet(ctx, from, &h)
		return
	case record.HopCarrier:
		sheet, out, ok := s.carrier(ctx, from, next, &h)
		if !ok {
			return
		}
		if sheet != nil {
			sh := h
			sh.Kind, sh.Object = record.HopSheet, sheet
			s.send(from, next, sh, meterTo{})
		}
		s.send(from, next, h, out)
		return
	}
	// Any other kind, such as a gateway's request for a sheet it lacks,
	// is gated by the door both ways (above) and is not metered.
	s.send(from, next, h, meterTo{})
}

// admit asks the door, when there is one, whether n bytes may cross to or
// from a neighbor.
func (s *Station) admit(key [33]byte, n int) bool {
	if s.cfg.Door == nil {
		return true
	}
	ok, v := s.cfg.Door.Admit(key, n)
	switch {
	case ok:
		return true
	case v == Stop:
		s.Counters.RefusedUnfunded.Add(1)
	default:
		s.Counters.RefusedSlow.Add(1)
	}
	return false
}

// holdSheet checks a sheet from headers and holds it in the neighbor's
// shelf, once whoever it is shown as: the station cannot tell a sheet's
// issuer from the sheet (its stamps are locked to keys only the issuer can
// derive), so the carrier on it, signed by the origin, is what ties the two.
// The same bytes shown again are not checked again.
func (s *Station) holdSheet(ctx context.Context, from [33]byte, h *record.Hop) {
	sum := sha256.Sum256(h.Object)
	s.smu.Lock()
	sf := s.shelf(from)
	e := sf.m[sf.raw[sum]]
	if e == nil || sf.raw[sum] == (chainhash.Hash{}) {
		s.smu.Unlock()
		sh, code, _ := s.cfg.Origin.AddSheet(ctx, h.Object, stamp.Profile())
		if code != verify.Verified {
			s.Counters.RefusedOrigin.Add(1)
			return
		}
		s.Counters.Sheets.Add(1)
		s.smu.Lock()
		e = sf.put(sh.ID(), sh, h.Object, sum)
	}
	defer s.smu.Unlock()
	o := originStream{origin: h.Origin, stream: h.Stream}
	if _, ok := e.streams[o]; !ok && len(e.streams) >= MaxSheetStreams {
		for k := range e.streams {
			delete(e.streams, k)
			break
		}
	}
	e.streams[o] = struct{}{}
}

// shelf is from's shelf. The caller holds smu.
func (s *Station) shelf(from [33]byte) *shelf {
	sf := s.shelves[from]
	if sf == nil {
		sf = &shelf{m: map[chainhash.Hash]*heldSheet{}, raw: map[[32]byte]chainhash.Hash{}}
		s.shelves[from] = sf
	}
	return sf
}

// put holds a sheet that checked, once by its txid; past
// MaxSheetsPerNeighbor sheets or MaxSheetBytesPerNeighbor bytes the oldest
// go. The caller holds smu.
func (sf *shelf) put(id chainhash.Hash, sh *postage.Sheet, raw []byte, sum [32]byte) *heldSheet {
	if e := sf.m[id]; e != nil {
		return e
	}
	e := &heldSheet{sh: sh, raw: append([]byte(nil), raw...), sum: sum, streams: map[originStream]struct{}{}}
	sf.m[id] = e
	sf.raw[sum] = id
	sf.order = append(sf.order, id)
	sf.bytes += len(raw)
	for len(sf.order) > 1 && (len(sf.order) > MaxSheetsPerNeighbor || sf.bytes > MaxSheetBytesPerNeighbor) {
		old := sf.m[sf.order[0]]
		sf.bytes -= len(old.raw)
		delete(sf.raw, old.sum)
		delete(sf.m, sf.order[0])
		sf.order = sf.order[1:]
	}
	return e
}

// carrier checks an origin's carrier: its record is a batch record of the
// origin's, and its stamp and signature verify on a sheet this neighbor
// showed. It returns the sheet to send on first, when the origin's stream
// has not had it, and where to meter the carrier once sent to next; it
// meters the carrier in from from.
func (s *Station) carrier(ctx context.Context, from, next [33]byte, h *record.Hop) ([]byte, meterTo, bool) {
	p := stamp.Profile()
	pk, err := postage.PeekCarrier(h.Object, stamp.MaxProof, p)
	if err != nil {
		s.Counters.RefusedOrigin.Add(1)
		return nil, meterTo{}, false
	}
	pub, network, _, err := record.PeekNetwork(pk.Payload)
	if err != nil || pub != h.Origin {
		s.Counters.RefusedOrigin.Add(1)
		return nil, meterTo{}, false
	}
	// A metered station carries only the networks named for both
	// neighbors, checked before anything is spent or held.
	if s.cfg.Meter != nil && (!s.nets[from][network] || !s.nets[next][network]) {
		s.Counters.RefusedNetwork.Add(1)
		return nil, meterTo{}, false
	}
	s.smu.Lock()
	var e *heldSheet
	if sf := s.shelves[from]; sf != nil {
		e = sf.m[pk.Sheet]
	}
	s.smu.Unlock()
	if e == nil {
		s.Counters.RefusedSheet.Add(1)
		return nil, meterTo{}, false
	}
	// Held before the origin's stamp is used, so a carrier refused for the
	// cap can come again, and given back unless it goes on to send.
	n := uint64(len(h.Object))
	if !s.caps.hold(from, next, n) {
		s.Counters.RefusedCap.Add(1)
		return nil, meterTo{}, false
	}
	passed := false
	defer func() {
		if !passed {
			s.caps.settle(from, next, n, false)
		}
	}()
	_, code, _ := s.cfg.Origin.CheckOn(ctx, e.sh, h.Object, p)
	switch code {
	case verify.Verified:
	case verify.RefusedReplay:
		s.Counters.RefusedDuplicate.Add(1)
		return nil, meterTo{}, false
	case verify.RefusedFork:
		s.Counters.RefusedDoubleUse.Add(1)
		return nil, meterTo{}, false
	default:
		s.Counters.RefusedOrigin.Add(1)
		return nil, meterTo{}, false
	}
	// The links are taken only for a verified carrier, so a forged one
	// makes none. What the meter cannot hold is refused, never carried
	// free; its stamp is spent.
	var in, out *flowtap.Link
	if s.cfg.Meter != nil {
		self := s.cfg.Links.Identity
		in, err = s.cfg.Meter.Link(network, from, self)
		if err == nil {
			out, err = s.cfg.Meter.Link(network, self, next)
		}
		if err != nil {
			s.Counters.RefusedUnmetered.Add(1)
			return nil, meterTo{}, false
		}
	}
	passed = true
	mt := meterTo{l: out, n: n}
	if in != nil {
		s.cfg.Meter.Add(in, n, 1)
		s.Counters.MeteredIn.Add(1)
		s.Counters.MeteredInBytes.Add(n)
	}
	s.smu.Lock()
	defer s.smu.Unlock()
	o := originStream{origin: h.Origin, stream: h.Stream}
	if _, ok := e.streams[o]; ok {
		delete(e.streams, o)
		return e.raw, mt, true
	}
	return nil, mt, true
}

// send queues h for next, in a hop carrier of the station's own: the hop
// limit one less, and the neighbor it came from as the one before. Each
// neighbor has a queue of its own toward next, taken in turn: one that
// fills its queue drops only its own.
func (s *Station) send(from, next [33]byte, h record.Hop, mt meterTo) {
	h.Limit--
	h.Previous = from
	out, err := h.Bytes()
	if err != nil {
		s.Counters.RefusedMalformed.Add(1)
		s.caps.settle(from, next, mt.n, false)
		return
	}
	s.qmu.Lock()
	ob := s.outq[next]
	if ob == nil {
		ob = &outbox{queues: map[[33]byte]chan outItem{}, wake: make(chan struct{}, 1)}
		s.outq[next] = ob
		go s.sender(next, ob)
	}
	q := ob.queues[from]
	if q == nil {
		q = make(chan outItem, QueueLen)
		ob.queues[from] = q
		ob.ring = append(ob.ring, from)
	}
	s.qmu.Unlock()
	select {
	case q <- outItem{b: out, meterTo: mt, from: from}:
		select {
		case ob.wake <- struct{}{}:
		default:
		}
	default:
		s.Counters.QueueFull.Add(1)
		s.caps.settle(from, next, mt.n, false)
	}
}

// outbox is what waits to be sent to one neighbor: a queue for each
// neighbor it came from.
type outbox struct {
	queues map[[33]byte]chan outItem // under the station's qmu
	ring   [][33]byte                // under qmu
	wake   chan struct{}
}

// take is the next body to send, from the queues in turn after the one at
// *turn; ok false when there is none.
func (s *Station) take(ob *outbox, turn *int) (outItem, bool) {
	s.qmu.Lock()
	defer s.qmu.Unlock()
	for range ob.ring {
		*turn = (*turn + 1) % len(ob.ring)
		select {
		case it := <-ob.queues[ob.ring[*turn]]:
			return it, true
		default:
		}
	}
	return outItem{}, false
}

func (s *Station) sender(next [33]byte, ob *outbox) {
	ctx := s.runCtx()
	turn := -1
	for {
		it, ok := s.take(ob, &turn)
		if !ok {
			select {
			case <-ctx.Done():
				return
			case <-ob.wake:
			}
			continue
		}
		sctx, cancel := context.WithTimeout(ctx, sendWait)
		err := s.links.Send(sctx, next, it.b)
		cancel()
		if it.n > 0 {
			s.caps.settle(it.from, next, it.n, err == nil)
		}
		switch {
		case err == nil:
			s.Counters.Forwarded.Add(1)
			s.Counters.ForwardedBytes.Add(uint64(len(it.b) - record.HopHeader)) //nolint:gosec // a parsed body
			if it.l != nil {
				s.cfg.Meter.Add(it.l, it.n, 1)
				s.Counters.MeteredOut.Add(1)
				s.Counters.MeteredOutBytes.Add(it.n)
			}
		case errors.Is(err, ErrNoPath):
			s.Counters.RefusedNoPath.Add(1)
		default:
			s.Counters.SendErrors.Add(1)
		}
	}
}

// next is the neighbor a batch for dest goes to: dest itself when it is a
// neighbor, or else one that reaches it, the first that is up.
func (s *Station) next(dest [33]byte) ([33]byte, bool) {
	if s.links.Has(dest) {
		return dest, true
	}
	ns := s.reach[dest]
	for _, n := range ns {
		if s.links.Up(n) {
			return n, true
		}
	}
	if len(ns) > 0 {
		return ns[0], true
	}
	return [33]byte{}, false
}

// snake writes a field name in lower case with underscores.
func snake(s string) string {
	var b strings.Builder
	for i, r := range s {
		if unicode.IsUpper(r) && i > 0 {
			b.WriteByte('_')
		}
		b.WriteRune(unicode.ToLower(r))
	}
	return b.String()
}

// addCounters sums every counter of v (a pointer to a struct of
// atomic.Uint64) into out.
func addCounters(out map[string]uint64, v any) {
	rv := reflect.ValueOf(v).Elem()
	for i := range rv.NumField() {
		if c, ok := rv.Field(i).Addr().Interface().(*atomic.Uint64); ok {
			out[snake(rv.Type().Field(i).Name)] += c.Load()
		}
	}
}
