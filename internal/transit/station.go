package transit

import (
	"context"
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

	"github.com/lightwebinc/bgateway/internal/link"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/stamp"
)

// MaxSheets bounds the origins' sheets a station holds, oldest first out.
const MaxSheets = 4096

// sendWait bounds how long a station waits to hand a hop carrier on.
const sendWait = 5 * time.Second

// StationNeighbor is a neighbor of a transit station, and the gateways it
// reaches beyond itself: a batch for one of them goes to it.
type StationNeighbor struct {
	Neighbor
	Reach [][33]byte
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
	SendErrors       atomic.Uint64 // not sent for another cause
}

// Station is a transit station.
type Station struct {
	cfg   StationConfig
	links *Links
	reach map[[33]byte][][33]byte // destination: the neighbors that reach it
	ctx   atomic.Pointer[context.Context]

	Counters StationCounters

	smu    sync.Mutex
	sheets map[chainhash.Hash]*postage.Sheet
	order  []chainhash.Hash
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
	s := &Station{cfg: cfg, reach: map[[33]byte][][33]byte{}, sheets: map[chainhash.Hash]*postage.Sheet{}}
	ns := make([]Neighbor, 0, len(cfg.Neighbors))
	for _, n := range cfg.Neighbors {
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

// hop checks one hop carrier's body a neighbor sent and sends it on: the
// hop below was checked by the link (the neighbor's carrier, its stamp from
// headers, once, the seal); here the hop limit, loops, and the origin's
// stamp and signature. A station never opens what the origin sealed and
// reads no network's grants.
func (s *Station) hop(from [33]byte, body []byte) {
	s.Counters.Taken.Add(1)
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
	ctx := context.Background()
	if c := s.ctx.Load(); c != nil {
		ctx = *c
	}
	if !s.origin(ctx, &h) {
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
	}
	h.Limit--
	h.Previous = from
	out, err := h.Bytes()
	if err != nil {
		s.Counters.RefusedMalformed.Add(1)
		return
	}
	sctx, cancel := context.WithTimeout(ctx, sendWait)
	defer cancel()
	switch err := s.links.Send(sctx, next, out); {
	case err == nil:
		s.Counters.Forwarded.Add(1)
		s.Counters.ForwardedBytes.Add(uint64(len(h.Object)))
	case errors.Is(err, ErrNoPath):
		s.Counters.RefusedNoPath.Add(1)
	default:
		s.Counters.SendErrors.Add(1)
	}
}

// origin checks what the hop carrier holds of the origin's: a sheet from
// headers, a carrier's stamp and signature on a sheet held, its record a
// batch record of the origin's. Nothing in it is opened.
func (s *Station) origin(ctx context.Context, h *record.Hop) bool {
	p := stamp.Profile()
	switch h.Kind {
	case record.HopSheet:
		sh, code, _ := s.cfg.Origin.AddSheet(ctx, h.Object, p)
		if code != verify.Verified {
			s.Counters.RefusedOrigin.Add(1)
			return false
		}
		s.hold(sh)
		s.Counters.Sheets.Add(1)
		return true
	case record.HopCarrier:
		pk, err := postage.PeekCarrier(h.Object, stamp.MaxProof, p)
		if err != nil {
			s.Counters.RefusedOrigin.Add(1)
			return false
		}
		pub, _, err := record.Peek(pk.Payload)
		if err != nil || pub != h.Origin {
			s.Counters.RefusedOrigin.Add(1)
			return false
		}
		s.smu.Lock()
		sh := s.sheets[pk.Sheet]
		s.smu.Unlock()
		if sh == nil {
			s.Counters.RefusedSheet.Add(1)
			return false
		}
		_, code, _ := s.cfg.Origin.CheckOn(ctx, sh, h.Object, p)
		switch code {
		case verify.Verified:
			return true
		case verify.RefusedReplay:
			s.Counters.RefusedDuplicate.Add(1)
		case verify.RefusedFork:
			s.Counters.RefusedDoubleUse.Add(1)
		default:
			s.Counters.RefusedOrigin.Add(1)
		}
		return false
	}
	return true // a request for a sheet: 32 bytes, answered for by the hop below
}

// hold keeps a sheet, the oldest going first past MaxSheets.
func (s *Station) hold(sh *postage.Sheet) {
	s.smu.Lock()
	defer s.smu.Unlock()
	id := sh.ID()
	if _, ok := s.sheets[id]; !ok {
		s.order = append(s.order, id)
		if len(s.order) > MaxSheets {
			delete(s.sheets, s.order[0])
			s.order = s.order[1:]
		}
	}
	s.sheets[id] = sh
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
