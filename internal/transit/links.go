// Package transit is forwarding with proof: hop links between stations, and
// the transit station that carries other gateways' batches between its
// neighbors.
//
// A hop link is a link (package link) between two stations on a transit
// topic: sealed, on stamps, checked from headers like any link. What it
// carries is hop carriers (payload type 5, record.Hop): each holds one frame
// of an end-to-end stream between two gateways, the origin's carrier inside
// unchanged. A transit station checks the hop below (the neighbor's hop
// carrier, which the link checks) and the origin's stamp and signature,
// replaces the neighbor's hop carrier with one of its own, and sends it on
// toward the destination. It never opens what the origin sealed, and holds
// no network's tables.
package transit

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bcommon/verify"

	"github.com/lightwebinc/bgateway/internal/fwd"
	"github.com/lightwebinc/bgateway/internal/link"
	"github.com/lightwebinc/bgateway/internal/linksock"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/stamp"
)

// Bounds of the hop links' listener.
const (
	// MaxPending bounds the streams at the listener whose opening frames
	// are still awaited; one more is closed unread.
	MaxPending = 16
	// MaxChecks bounds the openings being verified at once.
	MaxChecks = 4
	// DefaultRetry is the least wait between two tries to open a hop link.
	DefaultRetry = 5 * time.Second
	// maxRetry is the most the wait grows to after unanswered tries.
	maxRetry = 5 * time.Minute
	// displaceEvery is the least time between two streams taking a hop
	// link from a stream that runs.
	displaceEvery = 5 * time.Second
	writeTimeout  = 5 * time.Second
	// stallTell is when an opening that got no answer is looked at for a
	// stall on the path: before link.DefaultFirstFrame, when the stream is
	// closed. A site link tells at the same time.
	stallTell = link.DefaultFirstFrame * 4 / 5
)

// ErrNoPath is a hop link that is not up: nothing was sent, and no stamp
// spent.
var ErrNoPath = errors.New("transit: no hop link up to that station")

// Neighbor is a station at the other end of a hop link.
type Neighbor struct {
	Key [33]byte
	// Network is the TopicID of the transit topic the hop link runs on.
	Network [32]byte
	// Locators are where this end opens the hop link. With none this end
	// answers: the neighbor opens it.
	Locators []fwd.Locator
}

// Config configures the hop links of one station.
type Config struct {
	Wallet     wallet.Interface
	Originator string
	Identity   [33]byte
	// Verifier checks the neighbors' hop carriers: their stamps, from
	// headers, and its record of stamps used.
	Verifier *postage.Verifier
	Stamps   link.Stamps
	// Period, Probe and Retry are the links': zero is link.DefaultPeriod,
	// link.DefaultProbe and DefaultRetry.
	Period, Probe, Retry time.Duration
	// MSS is the segment size of the hop links this end opens, as
	// site.Config.MSS: zero is linksock.DefaultMSS, negative none. The
	// listener's is its maker's.
	MSS int
	// MSSSetting names the setting MSS comes from, for the log: "transit.mss"
	// when empty (a station); a gateway's hop links take "link.mss".
	MSSSetting string
	// Turn, when set, bounds the checks in flight (link.Config.Turn).
	Turn func(ctx context.Context) (done func())
	// Hop is handed each hop carrier's body that a neighbor sent and that
	// passed the link's checks, with the neighbor's key. It must not keep
	// the slice. It is called from the neighbor's read loop: one at a time
	// for a neighbor.
	Hop func(from [33]byte, body []byte)
	// Down, when set, is told when a hop link's stream ends.
	Down func(key [33]byte)
	Logf func(format string, args ...any)
	Now  func() time.Time
	// Guard, when set, is deferred in every goroutine the links start.
	Guard func()
}

// Counters count what the hop links did, apart from what each link counts.
type Counters struct {
	Streams   atomic.Uint64 // streams a hop link ran on
	Strangers atomic.Uint64 // streams at the listener that did not open with a good offer of a neighbor this end answers
	Evicted   atomic.Uint64 // streams awaited that were closed to make room
	Displaced atomic.Uint64 // streams ended because the neighbor opened a newer one that verified
	TooSoon   atomic.Uint64 // verified streams refused: the link changed streams a moment ago
	Dead      atomic.Uint64 // streams ended for no sign of life
	Packets   atomic.Uint64 // batches of packets a neighbor sent on a hop link: never delivered
	Sent      atomic.Uint64 // hop carriers sent
	NoPath    atomic.Uint64 // hop carriers not sent: the hop link was not up
	SendErrs  atomic.Uint64 // hop carriers not sent for another cause

	OpeningStalled atomic.Uint64 // tries whose opening sat unacknowledged after retransmission: the path, likely
}

// hop is the link to one neighbor.
type hop struct {
	key    [33]byte
	answer bool
	locs   atomic.Pointer[[]fwd.Locator]
	g      *link.Gateway
	take   sync.Mutex
	cur    atomic.Pointer[session]
	taken  time.Time
	gone   atomic.Bool
	// stallSaid: a stalled opening was logged and no stream answered since.
	stallSaid atomic.Bool
	stop      context.CancelFunc
	done      chan struct{}
}

type session struct {
	conn net.Conn
	done chan struct{}
}

// Links are the hop links of one station.
type Links struct {
	cfg Config

	Counters Counters

	mu      sync.Mutex
	hops    map[[33]byte]*hop
	retired map[string]uint64 // the counters of links that have ended
	runCtx  context.Context   //nolint:containedctx // Run's, for links made while it runs
	wg      sync.WaitGroup

	pendMu  sync.Mutex
	pending []net.Conn
	checks  chan struct{}
	draw    func(n uint64) uint64
}

// New makes the hop links of a station. It opens nothing.
func New(cfg Config) (*Links, error) {
	if cfg.Wallet == nil || cfg.Verifier == nil || cfg.Stamps == nil || cfg.Hop == nil {
		return nil, fmt.Errorf("%w: a wallet, a verifier, stamps and a taker of hop carriers are required", link.ErrConfig)
	}
	if cfg.Retry <= 0 {
		cfg.Retry = DefaultRetry
	}
	if cfg.Probe == 0 {
		cfg.Probe = link.DefaultProbe
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	if cfg.Guard == nil {
		cfg.Guard = func() {}
	}
	if cfg.Down == nil {
		cfg.Down = func([33]byte) {}
	}
	link.Guard(cfg.Verifier)
	var mu sync.Mutex
	r := rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())) //nolint:gosec // a fair choice of locator, not a secret
	return &Links{cfg: cfg, hops: map[[33]byte]*hop{}, retired: map[string]uint64{}, checks: make(chan struct{}, MaxChecks),
		draw: func(n uint64) uint64 { mu.Lock(); defer mu.Unlock(); return r.Uint64N(n) }}, nil
}

// newHop makes the link to a neighbor. It opens nothing.
func (l *Links) newHop(n Neighbor) (*hop, error) {
	h := &hop{key: n.Key, answer: len(n.Locators) == 0}
	locs := n.Locators
	h.locs.Store(&locs)
	from := n.Key
	g, err := link.New(link.Config{Wallet: l.cfg.Wallet, Originator: l.cfg.Originator, Identity: l.cfg.Identity, Peer: n.Key, Network: n.Network,
		Verifier: l.cfg.Verifier, Stamps: l.cfg.Stamps, Answer: h.answer, Confirm: !h.answer, Period: l.cfg.Period,
		WriteTimeout: writeTimeout, Probe: l.cfg.Probe, Turn: l.cfg.Turn, Guard: l.cfg.Guard, Now: l.cfg.Now,
		Logf: func(format string, args ...any) {
			l.cfg.Logf("the hop link with %x: "+format, append([]any{from[:8]}, args...)...)
		},
		// A hop link carries hop carriers only: packets on it reach no one.
		Deliver: func([][]byte) { l.Counters.Packets.Add(1) },
		Hop:     func(body []byte) { l.cfg.Hop(from, body) },
	})
	if err != nil {
		return nil, err
	}
	h.g = g
	return h, nil
}

// Set makes the hop links to the neighbors given, and ends those to any
// other. A neighbor named before keeps its link; new locators are used at
// its next try.
func (l *Links) Set(ns []Neighbor) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	want := map[[33]byte]bool{}
	var errs []error
	for _, n := range ns {
		if n.Key == l.cfg.Identity {
			errs = append(errs, fmt.Errorf("%w: a neighbor that is this station", link.ErrConfig))
			continue
		}
		want[n.Key] = true
		if h := l.hops[n.Key]; h != nil {
			locs := n.Locators
			h.locs.Store(&locs)
			continue
		}
		h, err := l.newHop(n)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		l.hops[n.Key] = h
		if l.runCtx != nil {
			l.launch(h)
		}
	}
	for k, h := range l.hops {
		if !want[k] {
			delete(l.hops, k)
			l.retire(h)
		}
	}
	return errors.Join(errs...)
}

// launch starts a hop's dial loop, when this end opens it. The caller holds
// mu, and Run runs.
func (l *Links) launch(h *hop) {
	ctx, stop := context.WithCancel(l.runCtx)
	h.stop, h.done = stop, make(chan struct{})
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		defer close(h.done)
		defer l.cfg.Guard()
		if !h.answer {
			l.dial(ctx, h)
		}
		<-ctx.Done()
	}()
}

// retire ends a hop link: its loop stops, its stream closes, and its keys
// are destroyed once both have. The caller holds mu.
func (l *Links) retire(h *hop) {
	h.gone.Store(true)
	if h.stop != nil {
		h.stop()
	}
	if s := h.cur.Load(); s != nil {
		_ = s.conn.Close()
	}
	go func() {
		defer l.cfg.Guard()
		if h.done != nil {
			<-h.done
		}
		for s := h.cur.Load(); s != nil; s = h.cur.Load() {
			<-s.done
		}
		h.g.Close()
		l.mu.Lock()
		addCounters(l.retired, &h.g.Counters)
		l.mu.Unlock()
	}()
}

// Run runs the hop links until ctx ends: it opens those this end opens and,
// with ln, answers the others.
func (l *Links) Run(ctx context.Context, ln net.Listener) {
	l.mu.Lock()
	l.runCtx = ctx
	for _, h := range l.hops {
		l.launch(h)
	}
	l.mu.Unlock()
	if ln != nil {
		context.AfterFunc(ctx, func() { _ = ln.Close() })
		l.accept(ctx, ln)
	}
	<-ctx.Done()
	l.wg.Wait()
}

// Close destroys every key the hop links hold.
func (l *Links) Close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, h := range l.hops {
		h.g.Close()
	}
}

// Up reports whether the hop link to key runs and the neighbor has proven,
// on its stream, that it holds its key.
func (l *Links) Up(key [33]byte) bool {
	l.mu.Lock()
	h := l.hops[key]
	l.mu.Unlock()
	return h != nil && h.cur.Load() != nil && h.g.Proven()
}

// Has reports whether key is a neighbor.
func (l *Links) Has(key [33]byte) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.hops[key] != nil
}

// Send sends one hop carrier's body to the neighbor key, sealed, on one
// stamp. ErrNoPath is a link that is not up, and nothing was spent.
func (l *Links) Send(ctx context.Context, key [33]byte, body []byte) error {
	l.mu.Lock()
	h := l.hops[key]
	l.mu.Unlock()
	if h == nil || h.cur.Load() == nil || !h.g.Proven() {
		l.Counters.NoPath.Add(1)
		return ErrNoPath
	}
	err := h.g.SendHop(ctx, body)
	switch {
	case err == nil:
		l.Counters.Sent.Add(1)
	case errors.Is(err, link.ErrNoOffer), errors.Is(err, link.ErrNotRunning):
		l.Counters.NoPath.Add(1)
		return fmt.Errorf("%w: %w", ErrNoPath, err)
	default:
		l.Counters.SendErrs.Add(1)
	}
	return err
}

// Snapshot is the hop links' counters: their own under "hop_", and the sum
// of every link's, those that have ended included, under "hop_link_".
func (l *Links) Snapshot() map[string]uint64 {
	out := map[string]uint64{}
	addCounters(out, &l.Counters)
	links := map[string]uint64{}
	l.mu.Lock()
	for k, v := range l.retired {
		links[k] = v
	}
	up := 0
	for _, h := range l.hops {
		addCounters(links, &h.g.Counters)
		if h.cur.Load() != nil && h.g.Proven() {
			up++
		}
	}
	n := len(l.hops)
	l.mu.Unlock()
	res := map[string]uint64{"hop_links": uint64(n), "hop_links_up": uint64(up)} //nolint:gosec // counts
	for k, v := range out {
		res["hop_"+k] = v
	}
	for k, v := range links {
		res["hop_link_"+k] = v
	}
	return res
}

// stream is what a link runs over: the frames read before it was taken,
// then the connection.
type stream struct {
	io.Reader
	net.Conn
}

func (s *stream) Read(b []byte) (int, error) { return s.Reader.Read(b) }

// serve runs h's link over conn. held are frames already read from it, and
// first, when not nil, the record its first carrier held, which the
// verifier has checked.
func (l *Links) serve(ctx context.Context, h *hop, conn net.Conn, held []byte, first []byte, opening *link.Opening) error {
	s := &session{conn: conn, done: make(chan struct{})}
	h.take.Lock()
	if old := h.cur.Load(); old != nil {
		if now := time.Now(); now.Sub(h.taken) < min(displaceEvery, l.cfg.Retry) {
			h.take.Unlock()
			l.Counters.TooSoon.Add(1)
			return errors.New("transit: the hop link changed streams a moment ago")
		} else {
			h.taken = now
		}
		l.Counters.Displaced.Add(1)
		_ = old.conn.Close()
		select {
		case <-old.done:
		case <-ctx.Done():
			h.take.Unlock()
			return ctx.Err()
		}
	}
	h.cur.Store(s)
	h.take.Unlock()
	defer func() {
		h.cur.CompareAndSwap(s, nil)
		close(s.done)
		l.cfg.Down(h.key)
	}()
	if h.gone.Load() {
		_ = conn.Close()
		return errors.New("transit: the neighbor is no longer named")
	}
	l.Counters.Streams.Add(1)
	rw := &stream{Reader: io.MultiReader(bytes.NewReader(held), conn), Conn: conn}
	var err error
	if opening != nil {
		err = h.g.RunOpening(ctx, rw, opening)
	} else {
		err = h.g.RunFirst(ctx, rw, first)
	}
	_ = conn.Close()
	if errors.Is(err, link.ErrDead) {
		l.Counters.Dead.Add(1)
	}
	return err
}

// accept answers the streams neighbors open.
func (l *Links) accept(ctx context.Context, ln net.Listener) {
	backoff := 5 * time.Millisecond
	for {
		c, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(2*backoff, time.Second)
			continue
		}
		backoff = 5 * time.Millisecond
		l.pendMu.Lock()
		if len(l.pending) >= MaxPending {
			out := rand.IntN(len(l.pending)) //nolint:gosec // a fair choice, not a secret
			_ = l.pending[out].Close()
			l.pending = append(l.pending[:out:out], l.pending[out+1:]...)
			l.Counters.Evicted.Add(1)
		}
		l.pending = append(l.pending, c)
		l.pendMu.Unlock()
		stop := context.AfterFunc(ctx, func() { _ = c.Close() })
		l.wg.Add(1)
		go func() {
			defer l.wg.Done()
			defer l.cfg.Guard()
			defer stop()
			defer func() { _ = c.Close() }()
			l.answer(ctx, c)
		}()
	}
}

// settle takes a stream off the list of those awaited.
func (l *Links) settle(c net.Conn) {
	l.pendMu.Lock()
	defer l.pendMu.Unlock()
	for i, p := range l.pending {
		if p == c {
			l.pending = append(l.pending[:i:i], l.pending[i+1:]...)
			return
		}
	}
}

// answer serves a stream a neighbor opened. It is a stranger's until it has
// shown a sheet the verifier takes and, on it, a carrier that verifies and
// holds a fresh offer of a neighbor this end answers, made out to this
// station (link.Gateway.FirstOffer). Until then it touches no link.
func (l *Links) answer(ctx context.Context, c net.Conn) {
	_ = c.SetReadDeadline(time.Now().Add(link.DefaultFirstFrame))
	var held bytes.Buffer
	var sheets [][]byte
	var car []byte
	for range 4 {
		kind, obj, err := link.ReadFrame(c)
		if err != nil || (kind != link.KindSheet && kind != link.KindCarrier) {
			break
		}
		_ = link.WriteFrame(&held, kind, obj)
		if kind == link.KindCarrier {
			car = obj
			break
		}
		sheets = append(sheets, obj)
	}
	l.settle(c)
	h, first := l.opening(ctx, sheets, car)
	if h == nil {
		l.Counters.Strangers.Add(1)
		return
	}
	_ = c.SetReadDeadline(time.Time{})
	// The opening's frames were checked here: the link takes the carrier's
	// record as its first, and sees the sheets again, which it holds.
	frames := held.Bytes()
	frames = frames[:len(frames)-(5+len(car))]
	if err := l.serve(ctx, h, c, frames, first, nil); err != nil && ctx.Err() == nil {
		l.cfg.Logf("the hop link from %x ended: %v", h.key[:8], err)
	}
}

// opening judges the frames a stream opened with: sheets, then a carrier.
func (l *Links) opening(ctx context.Context, sheets [][]byte, car []byte) (*hop, []byte) {
	if car == nil {
		return nil, nil
	}
	p := stamp.Profile()
	pk, err := postage.PeekCarrier(car, stamp.MaxProof, p)
	if err != nil {
		return nil, nil
	}
	pub, _, err := record.Peek(pk.Payload)
	if err != nil {
		return nil, nil
	}
	l.mu.Lock()
	h := l.hops[pub]
	l.mu.Unlock()
	if h == nil || !h.answer {
		return nil, nil
	}
	select {
	case l.checks <- struct{}{}:
		defer func() { <-l.checks }()
	case <-time.After(2 * time.Second):
		return nil, nil
	case <-ctx.Done():
		return nil, nil
	}
	var sheet *postage.Sheet
	for _, b := range sheets {
		s, code, _ := l.cfg.Verifier.AddSheet(ctx, b, p)
		if code != verify.Verified {
			return nil, nil
		}
		if s.ID() == pk.Sheet {
			sheet = s
		}
	}
	if sheet == nil {
		return nil, nil
	}
	st, code, _ := l.cfg.Verifier.CheckOn(ctx, sheet, car, p)
	if code != verify.Verified || !h.g.FirstOffer(st.Payload) {
		return nil, nil
	}
	return h, st.Payload
}

// mss is the hop links' segment size, 0 for none.
func (l *Links) mss() int { return linksock.Size(l.cfg.MSS) }

// mssSetting is the name of the setting the segment size comes from.
func (l *Links) mssSetting() string {
	if l.cfg.MSSSetting == "" {
		return "transit.mss"
	}
	return l.cfg.MSSSetting
}

// dial keeps h's link open: each try goes to one locator, the lowest
// priority drawn by weight; a try that does not connect moves to the next.
// The wait between tries doubles after tries left unanswered.
func (l *Links) dial(ctx context.Context, h *hop) {
	unanswered := 0
	for ctx.Err() == nil {
		op, err := h.g.Prepare(ctx)
		if err != nil {
			if errors.Is(err, link.ErrStamps) || errors.Is(err, link.ErrClosed) {
				l.cfg.Logf("the hop link with %x stops: %v", h.key[:8], err)
				return
			}
			op = nil
		}
		ls := *h.locs.Load()
		skip := map[fwd.Place]bool{}
		for range ls {
			i, ok := fwd.Choose(ls, func(p fwd.Place) bool { return !skip[p] && !p.Addr.Addr().IsUnspecified() }, l.draw)
			if !ok || op == nil {
				break
			}
			conn, err := (&net.Dialer{Timeout: 10 * time.Second, Control: linksock.Control(l.mss())}).DialContext(ctx, "tcp", ls[i].Addr.String())
			if err != nil {
				skip[ls[i].Place()] = true
				continue
			}
			taken := h.g.Counters.Offers.Load()
			// A stuck opening is told before the end that answers gives
			// up on its first frame (also link.DefaultFirstFrame) and
			// closes, which would leave nothing to read the stall from: at
			// the same time a site link tells it.
			tell := time.AfterFunc(stallTell, func() {
				defer l.cfg.Guard()
				if h.g.Counters.Offers.Load() != taken {
					return
				}
				if s, stalled := linksock.Stalled(conn); stalled {
					l.Counters.OpeningStalled.Add(1)
					if !h.stallSaid.Swap(true) {
						l.cfg.Logf("the hop link to %x at %v: no answer in %v and the opening is stuck on the path: %v. %s (docs/site.md, Path MTU)", h.key[:8], ls[i].Addr, stallTell, s, linksock.Hint(l.mss(), l.mssSetting()))
					}
				}
			})
			late := time.AfterFunc(link.DefaultFirstFrame, func() {
				defer l.cfg.Guard()
				if h.g.Counters.Offers.Load() == taken {
					_ = conn.Close() // the peer did not answer
				}
			})
			stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
			err = l.serve(ctx, h, conn, nil, nil, op)
			tell.Stop()
			late.Stop()
			stop()
			op = nil
			if h.g.Counters.Offers.Load() == taken {
				unanswered++
			} else {
				unanswered = 0
				h.stallSaid.Store(false)
			}
			if ctx.Err() == nil {
				l.cfg.Logf("the hop link to %x at %v ended: %v", h.key[:8], ls[i].Addr, err)
			}
			break
		}
		h.g.Discard(op)
		wait := l.cfg.Retry
		for i := 3; i < unanswered && wait < maxRetry; i++ {
			wait *= 2
		}
		wait = min(wait, max(maxRetry, l.cfg.Retry))
		wait += time.Duration(rand.Int64N(int64(wait)/4 + 1)) //nolint:gosec // jitter
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
	}
}
