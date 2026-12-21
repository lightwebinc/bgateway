package link

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bcommon/verify"

	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/seal"
	"github.com/lightwebinc/bgateway/internal/stamp"
)

// Defaults.
const (
	// DefaultPeriod is how often a gateway offers a new one-time key.
	DefaultPeriod = time.Hour
	// Skew is the clock difference allowed for: a sender stops sealing to an
	// offer this long before it ends, and a holder takes an offer that ends
	// up to this long past two periods ahead.
	Skew = time.Minute
	// MaxParked bounds the carriers held while their sheet is asked for.
	MaxParked = 64
	// MaxKeys bounds the keys agreed under one offer: the one-time keys the
	// peer may seal from before this gateway offers again.
	MaxKeys = 16
)

// Errors.
var (
	// ErrNoOffer is a send with no offer of the peer's to seal to.
	ErrNoOffer = errors.New("link: the peer has offered no key that is still good")
	// ErrConfig is a configuration that cannot run.
	ErrConfig = errors.New("link: bad configuration")
)

// Stamp is one unused stamp: the mined sheet, the 16 bytes its stamp key is
// derived from, and the output.
type Stamp struct {
	Sheet *transaction.Transaction
	Key   [record.SheetKeySize]byte
	Vout  uint32
}

// Stamps hands a gateway its own unused stamps, each once.
type Stamps interface {
	Next(ctx context.Context) (Stamp, error)
}

// Config configures one end of a link.
type Config struct {
	// Wallet signs this gateway's carriers; Identity is its identity key.
	Wallet     wallet.Interface
	Originator string
	Identity   [33]byte
	// Peer is the gateway at the other end: the one publisher allowed.
	Peer [33]byte
	// Network is the network's TopicID.
	Network [32]byte
	// Verifier checks what arrives. It is this network's alone, its policy
	// the router's constraints; its MaxBytes should be stamp.MaxProof.
	Verifier *postage.Verifier
	// Stamps is this gateway's own postage.
	Stamps Stamps
	// Deliver is handed the packets of a batch that passed every check.
	Deliver func(packets [][]byte)
	// AllowClear forwards a batch that is not sealed; the default refuses.
	AllowClear bool
	// Period is how often a new key is offered; zero is DefaultPeriod.
	Period time.Duration
	// Now is the clock; nil is time.Now.
	Now func() time.Time
}

// Counters count what a gateway did with what arrived. Each is one cause.
type Counters struct {
	Forwarded  atomic.Uint64 // batches whose packets were delivered
	Packets    atomic.Uint64 // packets delivered
	Offers     atomic.Uint64 // offers of the peer's taken
	Duplicates atomic.Uint64 // the same carrier on a stamp used here
	DoubleUse  atomic.Uint64 // another carrier on a stamp used here
	Stale      atomic.Uint64 // a sheet below the floor, too old or too young
	Refused    atomic.Uint64 // any other refusal of the verifier's
	NotAllowed atomic.Uint64 // a publisher that is not the peer
	WrongNet   atomic.Uint64 // a record for another network
	Clear      atomic.Uint64 // not sealed, where sealing is required
	Unopened   atomic.Uint64 // sealed, and no key of ours opens it
	BadBody    atomic.Uint64 // opened, and not packets
	BadOffer   atomic.Uint64 // an offer that ends too late or has ended
	Parked     atomic.Uint64 // carriers held for a sheet
	ParkFull   atomic.Uint64 // carriers dropped: too many held
	Skipped    atomic.Uint64 // frames of an unknown kind, payload type or suite
}

// own is one of this gateway's offers: the one-time key and the keys agreed
// under it.
type own struct {
	priv     *ec.PrivateKey
	pub      [33]byte
	notAfter time.Time
	keys     map[[seal.KeyRefLen]byte]*seal.Key
}

// peerOffer is the peer's offer this gateway seals to, and what it made for
// it.
type peerOffer struct {
	oneTime  [33]byte
	notAfter time.Time
	e        *ec.PrivateKey
	key      *seal.Key
	ref      []byte
}

// Gateway is one end of a link.
type Gateway struct {
	cfg      Config
	p        postage.Profile
	Counters Counters

	wmu  sync.Mutex // serializes writes to the stream and guards sent
	w    io.Writer
	sent map[chainhash.Hash]bool
	mine map[chainhash.Hash][]byte // this gateway's sheets, as proofs

	mu     sync.Mutex
	seq    uint64
	offers map[[seal.OfferRefLen]byte]*own
	peer   *peerOffer
	held   map[chainhash.Hash]*postage.Sheet
	parked map[chainhash.Hash][][]byte
	nPark  int
}

// New makes one end of a link.
func New(cfg Config) (*Gateway, error) {
	switch {
	case cfg.Wallet == nil, cfg.Verifier == nil, cfg.Verifier.Headers == nil, cfg.Stamps == nil, cfg.Deliver == nil:
		return nil, fmt.Errorf("%w: a wallet, a verifier with headers, stamps and a delivery are required", ErrConfig)
	case cfg.Verifier.Policy.To != nil:
		return nil, fmt.Errorf("%w: a batch stamp is made out to no door", ErrConfig)
	case cfg.Identity == cfg.Peer:
		return nil, fmt.Errorf("%w: the peer is this gateway", ErrConfig)
	}
	if cfg.Period <= 0 {
		cfg.Period = DefaultPeriod
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Gateway{
		cfg:    cfg,
		p:      stamp.Profile(),
		sent:   map[chainhash.Hash]bool{},
		mine:   map[chainhash.Hash][]byte{},
		offers: map[[seal.OfferRefLen]byte]*own{},
		held:   map[chainhash.Hash]*postage.Sheet{},
		parked: map[chainhash.Hash][][]byte{},
	}, nil
}

// Run serves the link over rw until ctx ends or the stream fails: it offers
// a key now and every period, and checks every frame that arrives. Every
// stream starts with a new offer, so a gateway that restarted, and so lost
// what it held, is sealed to again at once.
func (g *Gateway) Run(ctx context.Context, rw io.ReadWriter) error {
	g.wmu.Lock()
	g.w, g.sent = rw, map[chainhash.Hash]bool{}
	g.wmu.Unlock()
	if err := g.Offer(ctx); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		t := time.NewTicker(g.cfg.Period)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				_ = g.Offer(ctx) // a failed offer is tried again next period
			}
		}
	}()
	for {
		kind, obj, err := ReadFrame(rw)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		switch kind {
		case KindSheet:
			g.sheet(ctx, obj)
		case KindCarrier:
			g.carrier(ctx, obj)
		case KindNeedSheet:
			g.resend(obj)
		default:
			g.Counters.Skipped.Add(1)
		}
	}
}

// Close destroys every key this gateway holds for the link.
func (g *Gateway) Close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for ref, o := range g.offers {
		g.drop(ref, o)
	}
	g.dropPeer()
}

func (g *Gateway) drop(ref [seal.OfferRefLen]byte, o *own) {
	seal.Zero(o.priv)
	for _, k := range o.keys {
		k.Forget()
	}
	delete(g.offers, ref)
}

func (g *Gateway) dropPeer() {
	if g.peer != nil {
		seal.Zero(g.peer.e)
		g.peer.key.Forget()
		g.peer = nil
	}
}

// expire destroys what has ended. The caller holds mu.
func (g *Gateway) expire(now time.Time) {
	for ref, o := range g.offers {
		if !now.Before(o.notAfter) {
			g.drop(ref, o)
		}
	}
	if g.peer != nil && !now.Before(g.peer.notAfter) {
		g.dropPeer()
	}
}

// mint signs a carrier for r on this gateway's next stamp and writes it, its
// sheet first when the peer has not been sent it on this stream.
func (g *Gateway) mint(ctx context.Context, r *record.Batch) error {
	st, err := g.cfg.Stamps.Next(ctx)
	if err != nil {
		return fmt.Errorf("link: stamp: %w", err)
	}
	r.Publisher, r.Network, r.SheetKey = g.cfg.Identity, g.cfg.Network, st.Key
	r.Created = uint64(g.cfg.Now().UnixMicro()) //nolint:gosec // a clock after 1970
	payload, err := r.Encode()
	if err != nil {
		return err
	}
	car, err := carrier.Mint(ctx, g.cfg.Wallet, g.cfg.Originator, stamp.Params(st.Key), payload, st.Sheet, st.Vout)
	if err != nil {
		return fmt.Errorf("link: mint: %w", err)
	}
	id := *st.Sheet.TxID()
	g.wmu.Lock()
	defer g.wmu.Unlock()
	if g.w == nil {
		return fmt.Errorf("%w: the link is not running", ErrConfig)
	}
	if _, ok := g.mine[id]; !ok {
		proof, err := st.Sheet.AtomicBEEF(false)
		if err != nil {
			return fmt.Errorf("link: sheet proof: %w", err)
		}
		g.mine[id] = proof
	}
	if !g.sent[id] {
		if err := WriteFrame(g.w, KindSheet, g.mine[id]); err != nil {
			return err
		}
		g.sent[id] = true
	}
	return WriteFrame(g.w, KindCarrier, car.Bytes())
}

// next uses up a seq. The caller holds mu.
func (g *Gateway) next() uint64 {
	g.seq++
	return g.seq
}

// Offer makes a new one-time key and offers it to the peer, good for two
// periods.
func (g *Gateway) Offer(ctx context.Context) error {
	priv, pub, err := seal.OneTime()
	if err != nil {
		return err
	}
	now := g.cfg.Now()
	end := now.Add(2 * g.cfg.Period)
	g.mu.Lock()
	g.expire(now)
	g.offers[seal.OfferRef(pub)] = &own{priv: priv, pub: pub, notAfter: end, keys: map[[seal.KeyRefLen]byte]*seal.Key{}}
	seq := g.next()
	g.mu.Unlock()
	return g.mint(ctx, &record.Batch{Seq: seq, Type: record.TypeOffer,
		Body: record.Offer{OneTime: pub, NotAfter: uint32(end.Unix())}.Bytes()}) //nolint:gosec // before 2106
}

// Send seals packets to the peer's offer and sends them as one batch, with
// pad zero bytes of padding inside the seal. The seq it takes is used up
// whether or not the batch is sent.
func (g *Gateway) Send(ctx context.Context, packets [][]byte, pad int) error {
	plain, err := record.EncodePackets(packets, pad)
	if err != nil {
		return err
	}
	now := g.cfg.Now()
	g.mu.Lock()
	g.expire(now)
	po := g.peer
	if po == nil || !now.Before(po.notAfter.Add(-Skew)) {
		g.mu.Unlock()
		return ErrNoOffer
	}
	seq := g.next()
	aad := seal.AAD(record.Magic2, g.cfg.Identity, g.cfg.Network, record.TypeIPPackets, seal.Suite, po.ref)
	body, err := po.key.Seal(nil, seq, aad, plain)
	ref := po.ref
	g.mu.Unlock()
	if err != nil {
		return err
	}
	return g.mint(ctx, &record.Batch{Seq: seq, Type: record.TypeIPPackets, Suite: record.SuiteOneTime, KeyRef: ref, Body: body})
}

// resend answers a request for one of this gateway's sheets.
func (g *Gateway) resend(obj []byte) {
	if len(obj) != chainhash.HashSize {
		g.Counters.Skipped.Add(1)
		return
	}
	g.wmu.Lock()
	defer g.wmu.Unlock()
	if proof, ok := g.mine[chainhash.Hash(obj)]; ok && g.w != nil {
		_ = WriteFrame(g.w, KindSheet, proof)
	}
}

// count files a refusal of the verifier's under its cause.
func (g *Gateway) count(code verify.Code) {
	switch code {
	case verify.RefusedReplay:
		g.Counters.Duplicates.Add(1)
	case verify.RefusedFork:
		g.Counters.DoubleUse.Add(1)
	case verify.RefusedStale:
		g.Counters.Stale.Add(1)
	default:
		g.Counters.Refused.Add(1)
	}
}

// sheet takes a sheet and checks the carriers that waited for it.
func (g *Gateway) sheet(ctx context.Context, proof []byte) {
	s, code, _ := g.cfg.Verifier.AddSheet(ctx, proof, g.p)
	if code != verify.Verified {
		g.count(code)
		return
	}
	g.mu.Lock()
	g.held[s.ID()] = s
	waiting := g.parked[s.ID()]
	delete(g.parked, s.ID())
	g.nPark -= len(waiting)
	g.mu.Unlock()
	for _, c := range waiting {
		g.carrier(ctx, c)
	}
}

// carrier checks one carrier and acts on its record: bounds and shape, the
// publisher, the verifier's steps, and only then the body.
func (g *Gateway) carrier(ctx context.Context, raw []byte) {
	pk, err := postage.PeekCarrier(raw, stamp.MaxProof, g.p)
	if err != nil {
		g.Counters.Refused.Add(1)
		return
	}
	pub, _, err := record.Peek(pk.Payload)
	if err != nil {
		g.Counters.Refused.Add(1)
		return
	}
	if pub != g.cfg.Peer {
		g.Counters.NotAllowed.Add(1)
		return
	}
	g.mu.Lock()
	s := g.held[pk.Sheet]
	if s == nil {
		if g.nPark >= MaxParked {
			g.mu.Unlock()
			g.Counters.ParkFull.Add(1)
			return
		}
		first := len(g.parked[pk.Sheet]) == 0
		g.parked[pk.Sheet] = append(g.parked[pk.Sheet], raw)
		g.nPark++
		g.mu.Unlock()
		g.Counters.Parked.Add(1)
		if first {
			g.wmu.Lock()
			if g.w != nil {
				_ = WriteFrame(g.w, KindNeedSheet, pk.Sheet[:])
			}
			g.wmu.Unlock()
		}
		return
	}
	g.mu.Unlock()

	st, code, _ := g.cfg.Verifier.CheckOn(ctx, s, raw, g.p)
	if code != verify.Verified {
		g.count(code)
		return
	}
	// The verifier wrote the stamp to its record; make that durable before
	// acting on it, as its contract asks. A record that syncs in groups does
	// so here at its own pace.
	if seen := g.cfg.Verifier.Policy.Seen; seen != nil {
		if err := seen.Sync(); err != nil {
			g.Counters.Refused.Add(1)
			return
		}
	}
	g.act(st.Payload)
}

// act is what a checked record does.
func (g *Gateway) act(payload []byte) {
	r, err := record.DecodeBatch(payload)
	if err != nil {
		g.Counters.Refused.Add(1)
		return
	}
	if r.Network != g.cfg.Network {
		g.Counters.WrongNet.Add(1)
		return
	}
	switch r.Type {
	case record.TypeOffer:
		g.takeOffer(r)
	case record.TypeIPPackets:
		g.packets(r)
	default:
		g.Counters.Skipped.Add(1)
	}
}

// takeOffer holds the peer's offer if it is good and ends later than the one
// held, and makes the one-time key this gateway seals to it with.
func (g *Gateway) takeOffer(r *record.Batch) {
	o, err := record.ParseOffer(r.Body)
	if err != nil {
		g.Counters.BadOffer.Add(1)
		return
	}
	now := g.cfg.Now()
	end := time.Unix(int64(o.NotAfter), 0)
	if !now.Before(end) || end.After(now.Add(2*g.cfg.Period+Skew)) {
		g.Counters.BadOffer.Add(1)
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.expire(now)
	if g.peer != nil && !end.After(g.peer.notAfter) {
		return // the one held ends no earlier
	}
	e, ePub, err := seal.OneTime()
	if err != nil {
		g.Counters.BadOffer.Add(1)
		return
	}
	key, err := seal.Derive(e, o.OneTime, seal.Names{SenderOneTime: ePub, ReceiverOneTime: o.OneTime,
		Sender: g.cfg.Identity, Receiver: r.Publisher, Network: g.cfg.Network})
	if err != nil {
		seal.Zero(e)
		g.Counters.BadOffer.Add(1)
		return
	}
	g.dropPeer()
	g.peer = &peerOffer{oneTime: o.OneTime, notAfter: end, e: e, key: key, ref: seal.KeyRef(ePub, o.OneTime)}
	g.Counters.Offers.Add(1)
}

// packets opens a batch and delivers it.
func (g *Gateway) packets(r *record.Batch) {
	var plain []byte
	switch r.Suite {
	case record.SuiteNone:
		if !g.cfg.AllowClear {
			g.Counters.Clear.Add(1)
			return
		}
		plain = r.Body
	case record.SuiteOneTime:
		var ok bool
		if plain, ok = g.open(r); !ok {
			g.Counters.Unopened.Add(1)
			return
		}
	default:
		g.Counters.Skipped.Add(1)
		return
	}
	pkts, err := record.DecodePackets(plain)
	if err != nil {
		g.Counters.BadBody.Add(1)
		return
	}
	g.Counters.Forwarded.Add(1)
	g.Counters.Packets.Add(uint64(len(pkts)))
	g.cfg.Deliver(pkts)
}

// open opens a sealed record under the key it names, agreeing the key the
// first time it is named. It holds the lock, so a key is never dropped under
// it.
func (g *Gateway) open(r *record.Batch) ([]byte, bool) {
	e, offerRef, err := seal.SplitKeyRef(r.KeyRef)
	if err != nil {
		return nil, false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.expire(g.cfg.Now())
	o := g.offers[offerRef]
	if o == nil {
		return nil, false
	}
	var ref [seal.KeyRefLen]byte
	copy(ref[:], r.KeyRef)
	k := o.keys[ref]
	if k == nil {
		if len(o.keys) >= MaxKeys {
			return nil, false
		}
		k, err = seal.Derive(o.priv, e, seal.Names{SenderOneTime: e, ReceiverOneTime: o.pub,
			Sender: r.Publisher, Receiver: g.cfg.Identity, Network: g.cfg.Network})
		if err != nil {
			return nil, false
		}
		o.keys[ref] = k
	}
	plain, err := k.Open(r.Seq, seal.AAD(record.Magic2, r.Publisher, r.Network, r.Type, r.Suite, r.KeyRef), r.Body)
	return plain, err == nil
}
