package link

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"net/netip"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/bca"
	"github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bcommon/verify"

	"github.com/lightwebinc/bgateway/internal/certspend"
	"github.com/lightwebinc/bgateway/internal/fabric"
	"github.com/lightwebinc/bgateway/internal/linksock"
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
	// MaxCerts bounds the certificates shown, and checked, on one stream.
	MaxCerts = 16
	// MaxCert bounds one certificate: its registering transaction, proof
	// and header. A registration is a small transaction.
	MaxCert = 16 << 10
	// MaxKeys bounds the keys agreed under one offer: the one-time keys the
	// peer may seal from before this gateway offers again.
	MaxKeys = 16
	// MaxSheets bounds the sheets held, the peer's and this gateway's own
	// alike; the oldest goes first, and is asked for again if it is needed.
	MaxSheets = 64
	// DefaultFirstFrame is how long an answering end waits for the peer's
	// first offer on a new stream before it ends the stream.
	DefaultFirstFrame = 10 * time.Second
	// ParkAge is how long a carrier waits for its sheet.
	ParkAge = 30 * time.Second
	// AskEvery is the least time between two requests for one sheet.
	AskEvery = time.Second
	// DefaultSyncEvery is how often the record of stamps used is made
	// durable.
	DefaultSyncEvery = 100 * time.Millisecond
	// housekeeping is how often keys and parked carriers are looked over.
	housekeeping = time.Second
	// DefaultCertRecheck is how often the peer's certificates held on a
	// stream are checked again (Config.CertRecheck).
	DefaultCertRecheck = certspend.DefaultRecheck
	// maxReplies bounds the replies waiting to be written.
	maxReplies = 16
	// DefaultProbe is how long a link may be quiet one way before the quiet
	// end sends a probe; MinProbe and MaxProbe bound it where an operator
	// sets it. Two intervals with no sign of life from the peer end the
	// stream (ErrDead), three at the end that answers.
	DefaultProbe = 30 * time.Second
	MinProbe     = 5 * time.Second
	MaxProbe     = time.Hour
	// DefaultBeat is how often each end writes a beat (KindBeat), less up
	// to a quarter at random; DefaultBeatMult how many beat intervals may
	// pass with nothing read before the stream is dead, BFD's detect
	// multiplier. MinBeat and MaxBeat bound an operator's interval,
	// MaxBeatMult its multiplier.
	DefaultBeat     = 300 * time.Millisecond
	DefaultBeatMult = 3
	MinBeat         = 50 * time.Millisecond
	MaxBeat         = 10 * time.Second
	MaxBeatMult     = 50
	// NoRTOFloor is the least detection time where the connection's
	// retransmission timeout cannot be read (not Linux, or no TCP state).
	NoRTOFloor = 3 * time.Second
)

// Errors.
var (
	// ErrNoOffer is a send with no offer of the peer's to seal to.
	ErrNoOffer = errors.New("link: the peer has offered no key that is still good")
	// ErrConfig is a configuration that cannot run.
	// ErrStamps is a stamp source with no stamp to hand out, now or later:
	// none left, or a reservation that could not be written. A Stamps
	// wraps it; Run returns it, and trying again would only cost the peer.
	ErrStamps = errors.New("link: no stamp to be had")
	ErrConfig = errors.New("link: bad configuration")
	// ErrNotRunning is a send or an offer with no stream to write to. No
	// stamp is spent on it.
	ErrNotRunning = errors.New("link: no stream")
	// ErrDead is a stream that brought no sign of life from the peer for two
	// probe intervals, or three at the end that answers. Run returns it.
	ErrDead = errors.New("link: no sign of life from the peer")
	// ErrClosed is a gateway used after Close.
	ErrClosed = errors.New("link: closed")
)

// DeadError is a stream that beats found dead: nothing read for Silent,
// past the detection time. It is ErrDead.
type DeadError struct {
	Silent time.Duration
}

func (e *DeadError) Error() string {
	return fmt.Sprintf("%v: nothing read for %v", ErrDead, e.Silent.Round(time.Millisecond))
}

// Is makes a DeadError ErrDead.
func (e *DeadError) Is(target error) bool { return target == ErrDead }

// Stamp is one unused stamp: the mined sheet, the 16 bytes its stamp key is
// derived from, and the output.
type Stamp = fabric.Stamp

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
	// the router's constraints; its MaxBytes should be stamp.MaxProof. New
	// puts a lock around its record of stamps used (Policy.Seen).
	Verifier *postage.Verifier
	// Stamps is this gateway's own postage.
	Stamps Stamps
	// Deliver is handed the packets of a batch that passed every check.
	Deliver func(packets [][]byte)
	// AllowClear forwards a batch that is not sealed; the default refuses.
	AllowClear bool
	// Answer makes this the end that waits: it offers on a stream only
	// after the peer's first offer there has verified. The end that accepts
	// connections sets it, so that connecting costs a stranger's target
	// nothing; the two ends of a link must not both set it.
	Answer bool
	// FirstFrame is how long an answering end waits for the peer's first
	// offer on a new stream; zero is DefaultFirstFrame.
	FirstFrame time.Duration
	// Period is how often a new key is offered; zero is DefaultPeriod. Both
	// ends must use the same: an offer that ends more than two of the
	// holder's periods ahead is refused.
	Period time.Duration
	// SyncEvery is how often the record of stamps used is made durable;
	// zero is DefaultSyncEvery. Packets are not held for it: after a crash a
	// batch from the last interval may be delivered once more, which IP
	// allows.
	SyncEvery time.Duration
	// Prefix, when valid, is the network's inner prefix: a packet is
	// delivered only if it is IPv6 and its source is inside it.
	Prefix netip.Prefix
	// Certified asks more of a packet's source: it must be an address the
	// peer has shown a certificate for on this stream, checked under
	// CertParams (its Chain is then required). A certificate proves the
	// interface identifier under the peer's key, never the prefix.
	Certified bool
	// CheckCerts takes and checks the peer's certificates as Certified
	// does, and leaves the decision on each packet to the caller, which
	// asks HasCert: a site gateway asks only of sources the peer signs for
	// under its own grant (a border carries others'). Certified implies it.
	CheckCerts bool
	CertParams bca.Params
	// CertRecheck is how often each certificate held on a stream is checked
	// again in full under CertParams; one that no longer verifies (its
	// registration spent, or its block no longer the chain's) is dropped,
	// and its address counts no more. So a certificate stops counting
	// within one CertRecheck and one check of its taking back. Zero is
	// DefaultCertRecheck. At most MaxCerts are held, so the work is bounded.
	CertRecheck time.Duration
	// Certs are this gateway's own certificates, shown to the peer after
	// this gateway's first offer on every stream: at most MaxCerts, each at
	// most MaxCert bytes.
	Certs [][]byte
	// Seq, when set, numbers this gateway's batches in place of a count of
	// its own: a gateway with several links on one network shares one, so
	// a seq never repeats across them while it runs.
	Seq *atomic.Uint64
	// Confirm makes the end that opened a stream offer once more when the
	// peer's first offer there is taken, so the peer too holds an offer that
	// answers one of its own (Proven). It costs that end one more stamp a
	// stream.
	Confirm bool
	// WriteTimeout, when not zero, bounds each write to a stream that has
	// write deadlines (a network connection): a write that takes longer
	// ends the stream.
	WriteTimeout time.Duration
	// Probe, when not zero, is the probe interval, the same at both ends. An
	// end that has sent no batch for one interval sends a probe, and answers
	// a probe of the peer's when it has sent no batch for one interval: so
	// an end spends at most one stamp an interval on probes and answers
	// together, and none while it sends anything else. A sign of life is a
	// checked record of the peer's, made within the last interval and Skew,
	// that is an offer made out to this gateway or opens under a key of this
	// gateway's. A stream with none for two intervals ends with ErrDead, at
	// an answering end (Answer) with none for three.
	// Zero sends and answers no probe and never ends a stream for silence.
	//
	// Each end states its interval in the record of every offer it makes
	// (record.KOfferProbe), and both go by the longer of the two. A peer
	// whose offers state none, or one outside ProbeFloor to MaxProbe, gets
	// no probe and is never judged dead. Logf, when set, is told once for
	// the link of each of: a peer that states none, an offer that states
	// one out of bounds, and a peer whose longer interval is the one in
	// force (with both), since that moves when a dead path is noticed.
	Probe time.Duration
	// ProbeFloor is the least interval taken from a peer's offer; zero is
	// MinProbe.
	ProbeFloor time.Duration
	// Beat is how often this end writes a beat (KindBeat), less up to a
	// quarter at random: zero is DefaultBeat, below zero none. A beat costs
	// no stamp. Once a beat of the peer's has been read on a stream, the
	// stream is dead (a DeadError, which is ErrDead) when nothing at all
	// has been read on it for the detection time: BeatMult intervals, and
	// never less than BeatMult times the connection's retransmission
	// timeout and one interval, so that a lost segment and its
	// retransmission are not taken for a dead path. The end that answers
	// waits twice that, so that the end that opens, which can move the
	// link, sees the death first. A peer that sends no beats is judged by
	// probes alone.
	Beat time.Duration
	// BeatMult is the detect multiplier: zero is DefaultBeatMult.
	BeatMult int
	Logf     func(format string, args ...any)
	// keepEvery, when set, is how often the housekeeping runs. Tests that
	// run it by hand set it long.
	keepEvery time.Duration
	// taken, when set, is called by the read loop after each frame it
	// reads: tests hold the loop busy with it.
	taken func(kind byte)
	// Handover, when set, is handed each handover of the peer's that opened
	// and parsed: the secret of one period of the peer's topic traffic
	// (docs/topic-sealing.md). It says what became of it. The secret is
	// cleared when it returns. Nil skips payload type 3.
	Handover func(h *record.Handover) Verdict
	// Hop, when set, is handed the body of each hop carrier of the peer's
	// (payload type 5) that opened under suite 1: the link is a hop link
	// between two stations, and whoever runs it checks and forwards what is
	// inside (record.ParseHop). It must not keep the slice. Nil skips
	// payload type 5.
	Hop func(body []byte)
	// Turn, when set, is called before the stamp of a carrier that arrived
	// is checked, and returns what to call when the check has ended: whoever
	// runs several links bounds the checks in flight with it. It may wait;
	// the stream is not read meanwhile.
	Turn func(ctx context.Context) (done func())
	// Took, when set, is told the size of each carrier of the peer's whose
	// stamp and signature verified, before its record is acted on. ctx is
	// Run's, or one derived from it.
	Took func(ctx context.Context, n int)
	// Guard, when set, is deferred in every goroutine the link starts for
	// a stream: whoever runs the link recovers a panic there with it.
	Guard func()
	// Now is the clock; nil is time.Now.
	Now func() time.Time
}

// Verdict is what became of a handover.
type Verdict uint8

// The verdicts.
const (
	// HandoverTaken: a new key is held.
	HandoverTaken Verdict = iota
	// HandoverKept: the key was held already; nothing changed.
	HandoverKept
	// HandoverLate: its period has ended.
	HandoverLate
	// HandoverConflict: another key is held under the same name, and stays.
	HandoverConflict
	// HandoverBad: it ends too far ahead, or gives no key.
	HandoverBad
	// HandoverSkipped: the taker holds no topic keys; counted as skipped.
	HandoverSkipped
)

// maxHanded bounds the periods remembered as handed on one stream.
const maxHanded = 4

// Counters count what a gateway did with what arrived. Each is one cause.
type Counters struct {
	Forwarded  atomic.Uint64 // batches whose packets were delivered
	Stalled    atomic.Uint64 // streams ended because a write took longer than WriteTimeout
	Packets    atomic.Uint64 // packets delivered
	Offers     atomic.Uint64 // offers of the peer's taken
	OfferKept  atomic.Uint64 // offers of the peer's passed over: the one held ends no earlier
	SyncFailed atomic.Uint64 // the record of stamps used did not reach the disk
	AskDropped atomic.Uint64 // replies not written: too many waiting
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
	OtherOffer atomic.Uint64 // an offer made out to another gateway
	Parked     atomic.Uint64 // carriers held for a sheet
	ParkFull   atomic.Uint64 // carriers dropped: too many held
	ParkAged   atomic.Uint64 // carriers dropped: their sheet did not come in time
	Skipped    atomic.Uint64 // frames of an unknown kind, payload type or suite

	Certs         atomic.Uint64 // certificates of the peer's that verified
	CertRefused   atomic.Uint64 // certificates that did not, or one too many
	CertEarly     atomic.Uint64 // certificates before the peer's first offer: not looked at
	CertDropped   atomic.Uint64 // certificates taken that a later check refused: their addresses count no more
	NotIPv6       atomic.Uint64 // packets dropped: not IPv6, where a source is checked
	OutsidePrefix atomic.Uint64 // packets dropped: the source is outside the network's prefix
	ForgedSource  atomic.Uint64 // packets dropped: the source is no certified address of the peer's

	ProbesSent     atomic.Uint64 // probes sent: nothing else was, for an interval
	ProbesAnswered atomic.Uint64 // answers of the peer's taken
	ProbesTaken    atomic.Uint64 // probes of the peer's taken
	AnswersSent    atomic.Uint64 // answers sent
	Late           atomic.Uint64 // checked records that are no sign of life: made too long ago, or ahead of the clock
	NoProbe        atomic.Uint64 // streams on which the peer's offer stated no probe interval this gateway takes: no probes, and silence ends nothing
	ProbeBad       atomic.Uint64 // offers of the peer's that stated a probe interval outside the bounds: taken as stating none
	BeatsSent      atomic.Uint64 // beats written
	BeatsTaken     atomic.Uint64 // beats of the peer's read
	BeatDead       atomic.Uint64 // streams ended by beats: nothing read for the detection time

	Handovers        atomic.Uint64 // handovers of the peer's that gave a new key
	HandoverKept     atomic.Uint64 // handovers of a key held already
	HandoverLate     atomic.Uint64 // handovers of a period that has ended
	HandoverConflict atomic.Uint64 // handovers of another key under a name held: the key held stays
	BadHandover      atomic.Uint64 // handovers that do not parse, or end too far ahead

	Hops atomic.Uint64 // hop carriers of the peer's that opened and were handed on (Config.Hop)
}

// own is one of this gateway's offers: the one-time key and the keys agreed
// under it.
type own struct {
	priv     *ec.PrivateKey
	pub      [33]byte
	notAfter time.Time
	keys     map[[seal.KeyRefLen]byte]*seal.Key
	gen      uint64 // the stream it was made on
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

// guarded serializes a record of stamps used.
type guarded struct {
	mu sync.Mutex
	s  postage.Seen
}

// Guard makes a verifier's record of stamps used safe for several
// goroutines, when it is not yet. New does this for the verifier it is
// given. Whoever makes links on a verifier that is already in use (a table
// swapped in while others run) calls Guard once before anything runs, last
// of all that wraps the record: a later New then finds it guarded and
// writes nothing to a verifier others are reading.
func Guard(v *postage.Verifier) {
	if _, ok := v.Policy.Seen.(*guarded); !ok {
		v.Policy.Seen = &guarded{s: v.Policy.Seen}
	}
}

func (g *guarded) Lookup(o postage.Outpoint) ([32]byte, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.s.Lookup(o)
}

func (g *guarded) Add(o postage.Outpoint, c [32]byte, h uint32) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.s.Add(o, c, h)
}

func (g *guarded) Sync() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.s.Sync()
}

func (g *guarded) Floor() uint32 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.s.Floor()
}

// waiting is the carriers parked for one sheet.
type waiting struct {
	carriers [][]byte
	since    time.Time // the first carrier's arrival
	asked    time.Time // the last request for the sheet
}

type reply struct {
	kind   byte
	object []byte
}

// Gateway is one end of a link.
type Gateway struct {
	cfg Config
	// period is the period in force, in nanoseconds: an offer is made
	// due, made and checked by the one in force then. Keys already offered
	// keep the end they were given.
	period atomic.Int64
	p      postage.Profile

	Counters Counters

	// wmu serializes minting and writing, so a sheet always goes before the
	// first carrier on it, and guards w, wgen and sent. It is held while a
	// write blocks, so nothing the read loop does may wait for it.
	wmu  sync.Mutex
	w    io.Writer
	wgen uint64 // the stream's number
	sent map[chainhash.Hash]bool

	// rmu guards what the read loop needs to answer: never held across a
	// write. Taken after wmu where both are held.
	rmu       sync.Mutex
	replies   chan reply
	mine      map[chainhash.Hash][]byte // this gateway's sheets, as proofs
	mineOrder []chainhash.Hash

	mu        sync.Mutex
	closed    bool
	running   bool
	gen       uint64 // counts streams: what was sealed for one is not written to the next
	seq       uint64
	offered   time.Time     // when the last offer was made
	heard     bool          // the peer's offer was taken on this stream
	beatGo    chan struct{} // closed when this stream's beats may start (startBeats)
	proven    bool          // the peer answered an offer made on this stream
	quiet     func()        // lifts the wait for the peer's first offer
	kick      chan struct{}
	offers    map[[seal.OfferRefLen]byte]*own
	peer      *peerOffer
	held      map[chainhash.Hash]*postage.Sheet
	heldOrder []chainhash.Hash
	parked    map[chainhash.Hash]*waiting
	nPark     int

	// life is when the peer last gave a sign of life on this stream, or
	// when the stream began; answer says a probe of the peer's waits for
	// its answer. Both under mu. out is when this gateway last wrote a batch
	// to the stream, in unix nanoseconds.
	life   time.Time
	answer bool
	out    atomic.Int64
	// keeping serializes keep: its quiet check and the probe or answer it
	// sends are one step, so two runs (the housekeeping and a direct call)
	// never both find the link quiet and spend two stamps in an interval.
	keeping sync.Mutex
	// theirs is the probe interval the peer's last offer on this stream
	// stated, or zero; noted that a stream without one was counted, and
	// told that Logf was told of it. Under mu. tried is when a probe was
	// last tried and not sent, in unix nanoseconds.
	theirs      time.Duration
	noted, told bool
	tried       atomic.Int64
	// toldBad and toldLonger: Logf was told of an interval out of bounds,
	// and of a longer one in force. offerTried is when an offer was last
	// tried and not sent, its stamp perhaps spent. Under mu.
	toldBad, toldLonger bool
	// stating, when set, is the interval the next offers state in place
	// of Probe. Tests set it.
	stating    atomic.Pointer[time.Duration]
	offerTried time.Time
	// handed are the periods (suite 2 key references) handed to the peer
	// on this stream, newest last: under mu.
	handed [][record.KeyRefSuite2]byte
	// handTried is when a handover was last tried and not sent, its stamp
	// perhaps spent. Under mu.
	handTried time.Time

	peerKey *ec.PublicKey
	// The peer's certified addresses on this stream, how many certificates
	// it has had checked, and whether ours were shown: the read loop's and
	// Offer's, under mu.
	certs     *certspend.Held[netip.Addr]
	certTries int
	showed    bool
	// early is a certificate of the peer's passed over before its offer
	// was taken; asked that this end has asked for them again; again that
	// the peer asked for ours and reshown that it was answered: each once
	// a stream.
	early, asked, again, reshown bool
}

// New makes one end of a link.
func New(cfg Config) (*Gateway, error) {
	switch {
	case cfg.Wallet == nil, cfg.Verifier == nil, cfg.Verifier.Headers == nil, cfg.Stamps == nil, cfg.Deliver == nil:
		return nil, fmt.Errorf("%w: a wallet, a verifier with headers, stamps and a delivery are required", ErrConfig)
	case cfg.Verifier.Policy.To != nil:
		return nil, fmt.Errorf("%w: a batch stamp is made out to no door", ErrConfig)
	case cfg.Verifier.Policy.Seen == nil:
		return nil, fmt.Errorf("%w: a verifier with no record of stamps used would deliver a batch twice", ErrConfig)
	case cfg.Identity == cfg.Peer:
		return nil, fmt.Errorf("%w: the peer is this gateway", ErrConfig)
	case (cfg.Certified || cfg.CheckCerts) && cfg.CertParams.Chain == nil:
		return nil, fmt.Errorf("%w: certified sources need a header source to check certificates against", ErrConfig)
	case (cfg.Certified || cfg.CheckCerts) && cfg.CertParams.Spends == nil:
		return nil, fmt.Errorf("%w: certified sources need a view of spends: a certificate whose registration is spent certifies nothing", ErrConfig)
	case cfg.Prefix.IsValid() && (!cfg.Prefix.Addr().Is6() || cfg.Prefix.Addr().Is4In6() || cfg.Prefix.Masked() != cfg.Prefix):
		return nil, fmt.Errorf("%w: %v is not a masked IPv6 prefix", ErrConfig, cfg.Prefix)
	case len(cfg.Certs) > MaxCerts:
		return nil, fmt.Errorf("%w: %d certificates, at most %d", ErrConfig, len(cfg.Certs), MaxCerts)
	case cfg.Probe < 0:
		return nil, fmt.Errorf("%w: a probe interval below zero", ErrConfig)
	case cfg.Beat > 0 && (cfg.Beat < MinBeat || cfg.Beat > MaxBeat):
		return nil, fmt.Errorf("%w: a beat interval of %s, outside %s to %s", ErrConfig, cfg.Beat, MinBeat, MaxBeat)
	case cfg.BeatMult < 0 || cfg.BeatMult > MaxBeatMult:
		return nil, fmt.Errorf("%w: a beat multiplier of %d, outside 1 to %d", ErrConfig, cfg.BeatMult, MaxBeatMult)
	}
	for i, c := range cfg.Certs {
		if len(c) == 0 || len(c) > MaxCert {
			return nil, fmt.Errorf("%w: certificate %d is %d bytes, at most %d", ErrConfig, i, len(c), MaxCert)
		}
	}
	peerKey, err := ec.PublicKeyFromBytes(cfg.Peer[:])
	if err != nil {
		return nil, fmt.Errorf("%w: the peer's key: %v", ErrConfig, err)
	}
	if cfg.Period <= 0 {
		cfg.Period = DefaultPeriod
	}
	if cfg.FirstFrame <= 0 {
		cfg.FirstFrame = DefaultFirstFrame
	}
	if cfg.SyncEvery <= 0 {
		cfg.SyncEvery = DefaultSyncEvery
	}
	if cfg.CertRecheck <= 0 {
		cfg.CertRecheck = DefaultCertRecheck
	}
	if cfg.ProbeFloor <= 0 {
		cfg.ProbeFloor = MinProbe
	}
	if cfg.Beat == 0 {
		cfg.Beat = DefaultBeat
	}
	if cfg.BeatMult == 0 {
		cfg.BeatMult = DefaultBeatMult
	}
	// The record is synced from a goroutine of its own while the verifier
	// reads and writes it, and a record (postage.Log) need not be safe for
	// two: guard it.
	Guard(cfg.Verifier)
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Guard == nil {
		cfg.Guard = func() {}
	}
	g := &Gateway{
		cfg:     cfg,
		peerKey: peerKey,
		certs:   certspend.NewHeld[netip.Addr](),
		p:       stamp.Profile(),
		sent:    map[chainhash.Hash]bool{},
		mine:    map[chainhash.Hash][]byte{},
		offers:  map[[seal.OfferRefLen]byte]*own{},
		held:    map[chainhash.Hash]*postage.Sheet{},
		parked:  map[chainhash.Hash]*waiting{},
		kick:    make(chan struct{}, 1),
	}
	g.period.Store(int64(cfg.Period))
	return g, nil
}

// every is the period in force.
func (g *Gateway) every() time.Duration { return time.Duration(g.period.Load()) }

// SetPeriod changes how often a key is offered, from the next offer on. It
// touches no stream and no key already offered. Zero or less changes
// nothing.
func (g *Gateway) SetPeriod(d time.Duration) {
	if d > 0 {
		g.period.Store(int64(d))
	}
}

// Run serves the link over rw until ctx ends or the stream fails: it offers
// a key now and every period, and checks every frame that arrives. One Run
// at a time.
//
// Every stream starts clean: what was held of the peer's is dropped and a
// new offer made, so a gateway that restarted, and so lost its keys, is
// sealed to again at once. An answering end (Config.Answer) makes its offer
// only once the peer's first offer on the stream has verified, and ends a
// stream (one with a read deadline, as a network connection has) that
// brings none within Config.FirstFrame: a stranger who connects costs it nothing. An offer costs a stamp, so a caller that
// reconnects waits between tries.
//
// When rw is an io.Closer, Run closes it when ctx ends, which is what lets a
// blocked read return; with any other stream the caller ends it.
func (g *Gateway) Run(ctx context.Context, rw io.ReadWriter) error {
	return g.RunFirst(ctx, rw, nil)
}

// RunFirst is Run on a stream whose first record the caller has already had
// the verifier check (its stamp is in the record of stamps used): first is
// that record, and it is acted on before anything is read. FirstOffer says
// beforehand whether it would be taken.
func (g *Gateway) RunFirst(ctx context.Context, rw io.ReadWriter, first []byte) error {
	return g.run(ctx, rw, first, nil)
}

func (g *Gateway) run(ctx context.Context, rw io.ReadWriter, first []byte, opening *Opening) error {
	g.mu.Lock()
	switch {
	case g.closed:
		g.mu.Unlock()
		return ErrClosed
	case g.running:
		g.mu.Unlock()
		return fmt.Errorf("%w: the link is running already", ErrConfig)
	}
	g.running = true
	g.gen++
	gen := g.gen
	g.dropPeer()
	g.parked, g.nPark = map[chainhash.Hash]*waiting{}, 0
	g.heard, g.quiet, g.proven = false, nil, false
	g.beatGo = make(chan struct{})
	beatGo := g.beatGo
	g.certs, g.certTries, g.showed = certspend.NewHeld[netip.Addr](), 0, false
	g.early, g.asked, g.again, g.reshown = false, false, false, false
	g.life, g.answer = g.cfg.Now(), false
	g.theirs, g.noted, g.offerTried = 0, false, time.Time{}
	g.tried.Store(0)
	g.handed, g.handTried = nil, time.Time{}
	g.out.Store(g.life.UnixNano())
	// An answering end spends nothing on a stream until the peer has
	// proven itself, and does not wait long for that.
	if d, ok := rw.(interface{ SetReadDeadline(time.Time) error }); ok && g.cfg.Answer {
		_ = d.SetReadDeadline(time.Now().Add(g.cfg.FirstFrame))
		g.quiet = func() { _ = d.SetReadDeadline(time.Time{}) }
	}
	g.mu.Unlock()

	replies := make(chan reply, maxReplies)
	g.rmu.Lock()
	g.replies = replies
	g.rmu.Unlock()
	var w io.Writer = rw
	if d, ok := rw.(interface{ SetWriteDeadline(time.Time) error }); ok && g.cfg.WriteTimeout > 0 {
		w = &timed{w: rw, d: d, limit: g.cfg.WriteTimeout, stalled: &g.Counters.Stalled, end: func() {
			if c, ok := rw.(io.Closer); ok {
				_ = c.Close()
			}
		}}
	}
	g.wmu.Lock()
	g.w, g.wgen, g.sent = w, gen, map[chainhash.Hash]bool{}
	g.wmu.Unlock()

	ctx, cancel := context.WithCancel(context.WithValue(ctx, streamKey{}, gen))
	var wg sync.WaitGroup
	// keepErr is why the housekeeping ended the stream: no stamp to be had,
	// or no sign of life from the peer.
	var keepErr atomic.Pointer[error]
	defer func() {
		cancel()
		wg.Wait()
		g.wmu.Lock()
		g.w = nil
		g.wmu.Unlock()
		g.rmu.Lock()
		g.replies = nil
		g.rmu.Unlock()
		g.sync()
		g.mu.Lock()
		g.running = false
		g.mu.Unlock()
	}()
	if c, ok := rw.(io.Closer); ok {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer g.cfg.Guard()
			<-ctx.Done()
			_ = c.Close()
		}()
	}
	// Replies to what arrives are written here, never in the read loop: a
	// peer that stops reading cannot stop this gateway reading.
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer g.cfg.Guard()
		for {
			select {
			case <-ctx.Done():
				return
			case r := <-replies:
				g.wmu.Lock()
				_ = WriteFrame(w, r.kind, r.object)
				g.wmu.Unlock()
			}
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer g.cfg.Guard()
		every := housekeeping
		if g.cfg.Probe > 0 {
			// Silence is measured in quarters of an interval at the least.
			every = min(every, g.cfg.Probe/4)
		}
		if g.cfg.keepEvery > 0 {
			every = g.cfg.keepEvery
		}
		keep := time.NewTicker(every)
		flush := time.NewTicker(g.cfg.SyncEvery)
		defer keep.Stop()
		defer flush.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-flush.C:
				g.sync()
				continue
			case <-keep.C:
			case <-g.kick:
			}
			if err := g.keep(ctx); err != nil {
				keepErr.Store(&err)
				cancel() // ends the stream: Run returns the error
				return
			}
		}
	}()
	rx := &lifeReader{r: rw}
	rx.at.Store(time.Now().UnixNano())
	if g.cfg.Beat > 0 && socket(rw) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer g.cfg.Guard()
			// No beat before the opening: the end that opens beats once
			// its offer is written, the end that answers once it has
			// taken the peer's.
			select {
			case <-ctx.Done():
				return
			case <-beatGo:
			}
			if err := g.beat(ctx, w, rw, rx); err != nil {
				keepErr.Store(&err)
				cancel()
			}
		}()
	}
	if g.cfg.Certified || g.cfg.CheckCerts {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer g.cfg.Guard()
			t := time.NewTicker(g.cfg.CertRecheck)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					g.recheck(ctx)
				}
			}
		}()
	}
	switch {
	case opening != nil:
		// The offer was made before the stream was: it is this stream's now.
		g.mu.Lock()
		o := g.offers[opening.ref]
		if o != nil {
			o.gen = gen
			g.offered = g.cfg.Now()
		}
		show := o != nil && len(g.cfg.Certs) > 0
		g.showed = show
		g.mu.Unlock()
		if o == nil {
			return ErrNoOffer // it ended before it was used
		}
		g.wmu.Lock()
		_, err := w.Write(opening.frames)
		g.sent[opening.sheet] = true
		g.wmu.Unlock()
		g.out.Store(g.cfg.Now().UnixNano())
		if err != nil {
			return err
		}
		g.startBeats()
		if show {
			if err := g.show(gen); err != nil {
				return err
			}
		}
	case !g.cfg.Answer:
		if err := g.Offer(ctx); err != nil {
			return err
		}
		g.startBeats()
	}
	if first != nil {
		g.act(gen, first)
	}
	for {
		kind, obj, err := ReadFrame(rx)
		if err != nil {
			if e := keepErr.Load(); e != nil {
				return *e
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		if g.cfg.taken != nil {
			g.cfg.taken(kind)
		}
		switch kind {
		case KindSheet:
			g.sheet(ctx, obj)
		case KindCarrier:
			g.carrier(ctx, obj)
		case KindNeedSheet:
			g.resend(obj)
		case KindCert:
			g.cert(ctx, obj)
		case KindBeat:
			g.Counters.BeatsTaken.Add(1)
			rx.beats.Store(true)
		case KindNeedCerts:
			// Answered from the housekeeping, never from the read loop.
			g.mu.Lock()
			if !g.reshown {
				g.again = true
			}
			g.mu.Unlock()
			select {
			case g.kick <- struct{}{}:
			default:
			}
		default:
			g.Counters.Skipped.Add(1)
		}
	}
}

// streamKey is the run's context key for its stream number (gen).
type streamKey struct{}

// startBeats lets this stream's beats start (Config.Beat).
func (g *Gateway) startBeats() {
	g.mu.Lock()
	g.startBeatsLocked()
	g.mu.Unlock()
}

// offerBeats starts the beats of the end that answers once it has taken
// the peer's offer on stream gen; g.mu is held. Only the stream that took
// the offer starts its beats: a late one never lets a newer stream's start.
func (g *Gateway) offerBeats(gen uint64) {
	if g.cfg.Answer && gen == g.gen {
		g.startBeatsLocked()
	}
}

func (g *Gateway) startBeatsLocked() {
	if g.beatGo != nil {
		close(g.beatGo)
		g.beatGo = nil
	}
}

// socket reports whether rw is a connection of the kernel's (it has a
// working SyscallConn): beats run only on such, never on an end-to-end
// stream through a transit station, which rides hop carriers.
func socket(rw io.ReadWriter) bool {
	sc, ok := rw.(syscall.Conn)
	if !ok {
		return false
	}
	_, err := sc.SyscallConn()
	return err == nil
}

// lifeReader notes whether a Read is outstanding, and since when nothing
// has come: from the later of the last bytes read and the start of the
// Read now waiting. Time the read loop spends on what it read (checks,
// the record of stamps, a sheet) is not silence: the peer cannot be heard
// while nobody listens, and its writes wait on this end's window.
type lifeReader struct {
	r     io.Reader
	at    atomic.Int64 // unix nanoseconds
	in    atomic.Bool  // a Read is outstanding
	beats atomic.Bool
}

func (l *lifeReader) Read(b []byte) (int, error) {
	l.at.Store(time.Now().UnixNano())
	l.in.Store(true)
	n, err := l.r.Read(b)
	l.in.Store(false)
	if n > 0 {
		l.at.Store(time.Now().UnixNano())
	}
	return n, err
}

// silent is how long a Read has waited with nothing, 0 when none waits.
// While the loop is busy the beats judge nothing: a path that dies then is
// caught by the write timeout or the kernel's watch (linksock.Keep).
func (l *lifeReader) silent() time.Duration {
	if !l.in.Load() {
		return 0
	}
	return time.Since(time.Unix(0, l.at.Load()))
}

// kernelHeard is linksock.Heard. A variable for the tests: a relay in a
// test acknowledges what it throws away.
var kernelHeard = linksock.Heard

// beat writes a beat every interval, less up to a quarter at random (as
// BFD jitters), and ends the stream with a DeadError once the peer has
// beaten on it and nothing has been read for the detection time.
func (g *Gateway) beat(ctx context.Context, w io.Writer, rw io.ReadWriter, rx *lifeReader) error {
	every, mult := g.cfg.Beat, time.Duration(g.cfg.BeatMult)
	var rto time.Duration
	rtoKnown := false
	var watch time.Duration // the kernel watch last set here
	for {
		d := every - time.Duration(rand.Int64N(int64(every)/4+1)) //nolint:gosec // jitter
		t := time.NewTimer(d)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil
		case <-t.C:
		}
		silent := rx.silent()
		if c, ok := rw.(net.Conn); ok {
			// The kernel's own sign of life: a data segment from the
			// peer, though a lost segment ahead of it keeps the reader
			// waiting. A path that loses some is not taken for one that
			// is cut.
			if h, ok := kernelHeard(c); ok && h < silent {
				silent = h
			}
			// The retransmission timeout of a stream that is heard
			// well: a stalled one's grows with its backoff.
			if r, ok := linksock.RTO(c); ok && silent < every {
				rto, rtoKnown = r, true
				// Once the peer has beaten (the opening answered), the
				// kernel's watch follows the path's RTO as it is now.
				if w := linksock.WatchFor(r); rx.beats.Load() && w != watch {
					linksock.Retime(c, w)
					watch = w
				}
			}
		}
		if rx.beats.Load() {
			limit := max(mult*every, mult*rto+every)
			if !rtoKnown {
				// No kernel state to read (not Linux): the path's
				// retransmission timeout is not known, so a lost
				// segment is given seconds.
				limit = max(limit, NoRTOFloor)
			}
			if g.cfg.Answer {
				limit *= 2
			}
			if silent >= limit {
				g.Counters.BeatDead.Add(1)
				return &DeadError{Silent: silent}
			}
		}
		g.wmu.Lock()
		err := WriteFrame(w, KindBeat, nil)
		g.wmu.Unlock()
		if err != nil {
			return nil // the read loop sees the stream end
		}
		g.Counters.BeatsSent.Add(1)
	}
}

// timed bounds each write: one that fails, or takes longer than limit, ends
// the stream.
type timed struct {
	w     io.Writer
	d     interface{ SetWriteDeadline(time.Time) error }
	limit time.Duration
	end   func()
	// stalled counts a write that ran past limit: a busy stream whose path
	// was cut ends here, not by the want of a sign of life.
	stalled *atomic.Uint64
}

func (t *timed) Write(b []byte) (int, error) {
	_ = t.d.SetWriteDeadline(time.Now().Add(t.limit))
	n, err := t.w.Write(b)
	if err != nil {
		if errors.Is(err, os.ErrDeadlineExceeded) && t.stalled != nil {
			t.stalled.Add(1)
		}
		t.end()
	}
	return n, err
}

// Proven reports whether the peer has, on the stream that runs, answered an
// offer this gateway made on that stream: it sent an offer that names one,
// or a sealed batch that opened under one. Only the holder of the peer's key,
// reading this stream now, can have: a copy of anything it sent elsewhere or
// earlier proves nothing.
func (g *Gateway) Proven() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.running && g.proven
}

// keep is the housekeeping: what has ended is destroyed, carriers that
// waited too long for a sheet are dropped, and a new offer is made when one
// is due. A failed offer is tried again at the next turn, unless it failed
// for want of a stamp (ErrStamps), which keep returns to end the stream.
// With a probe interval it also ends a stream the peer has been silent on
// for two intervals, or three at an answering end (ErrDead), answers a probe, and sends one: each only
// when this gateway has written no batch for an interval, so the answer
// and the probe of one interval are one stamp at most.
func (g *Gateway) keep(ctx context.Context) error {
	g.keeping.Lock()
	defer g.keeping.Unlock()
	now := g.cfg.Now()
	g.mu.Lock()
	g.expire(now)
	for id, w := range g.parked {
		if now.Sub(w.since) > ParkAge {
			g.Counters.ParkAged.Add(uint64(len(w.carriers)))
			g.nPark -= len(w.carriers)
			delete(g.parked, id)
		}
	}
	due := !now.Before(g.offered.Add(g.every())) && (g.heard || !g.cfg.Answer)
	// An offer that failed after its stamp was taken is not tried again at
	// every turn: it waits an interval, as a probe does.
	wait := g.retryWait()
	due = due && (g.offerTried.IsZero() || now.Sub(g.offerTried) >= wait)
	// The peer passed over our certificates (its sheet check or its offer
	// check ran late) and asks for them again: once a stream, and only
	// after they were shown.
	again := g.again && g.showed && !g.reshown
	if again {
		g.again, g.reshown = false, true
	}
	gen := g.gen
	probe := g.interval()
	// The end that answers waits an interval longer: it cannot move the
	// link, and were it first to end the stream, the end that opens would
	// see a stream that closed, not one that died.
	limit := 2 * probe
	if g.cfg.Answer {
		limit = 3 * probe
	}
	dead := probe > 0 && now.Sub(g.life) >= limit
	answer := g.answer
	g.answer = false
	g.mu.Unlock()
	if dead {
		return ErrDead
	}
	if again {
		_ = g.show(gen)
	}
	if due {
		// Any other failure is tried again at the next turn; with no stamp
		// to be had there is no next turn.
		err := g.Offer(ctx)
		if err != nil && !errors.Is(err, ErrStamps) && !errors.Is(err, ErrNotRunning) && !errors.Is(err, ErrClosed) {
			g.mu.Lock()
			g.offerTried = now
			g.mu.Unlock()
		}
		if errors.Is(err, ErrStamps) {
			return err
		}
	}
	// A probe is a batch and costs a stamp: neither it nor an answer is
	// sent while anything else was sent in the interval, the offer above
	// included. An answer that is not sent now is not owed later: this
	// gateway's own batches are the peer's sign of life.
	if probe > 0 && now.Sub(time.Unix(0, max(g.out.Load(), g.tried.Load()))) >= probe {
		kind, sent := record.ProbeAsk, &g.Counters.ProbesSent
		if answer {
			kind, sent = record.ProbeAnswer, &g.Counters.AnswersSent
		}
		switch err := g.probe(ctx, kind); {
		case err == nil:
			sent.Add(1)
		case errors.Is(err, ErrStamps):
			return err
		case errors.Is(err, ErrNoOffer), errors.Is(err, ErrNotRunning), errors.Is(err, ErrClosed):
			// Nothing was spent.
		default:
			// The stamp may be gone (it is taken before the carrier is
			// signed and written): the next try waits an interval, like
			// one that was sent.
			g.tried.Store(now.UnixNano())
		}
	}
	return nil
}

// interval is the probe interval in force on this stream: the longer of
// this gateway's and the one the peer's offer stated, or zero while either
// states none. The caller holds mu.
func (g *Gateway) interval() time.Duration {
	if g.cfg.Probe <= 0 || g.theirs <= 0 {
		return 0
	}
	return max(g.cfg.Probe, g.theirs)
}

// Interval is the probe interval in force on the stream that runs, or ran
// last: zero when the peer stated none, or has made no offer yet.
func (g *Gateway) Interval() time.Duration {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.interval()
}

// stated takes the probe interval a checked offer of the peer's states.
// The caller holds mu.
func (g *Gateway) stated(r *record.Batch, now time.Time) {
	logf := g.cfg.Logf
	if logf == nil {
		logf = func(string, ...any) {}
	}
	d, ok := record.OfferedProbe(r)
	if ok && (d < g.cfg.ProbeFloor || d > MaxProbe) {
		g.Counters.ProbeBad.Add(1)
		ok = false
		if !g.toldBad {
			g.toldBad = true
			logf("the peer's offer states a probe interval of %s, outside %s to %s: taken as none stated", d, g.cfg.ProbeFloor, MaxProbe)
		}
	}
	was := g.theirs
	if g.theirs = 0; ok {
		g.theirs = d
		if was <= 0 && g.cfg.Probe > 0 {
			// Silence is counted from now, not from before there was an
			// interval to count it by.
			g.life = now
		}
		if d > g.cfg.Probe && g.cfg.Probe > 0 && !g.toldLonger {
			g.toldLonger = true
			logf("the peer's probe interval of %s is in force, not this gateway's %s: a dead path is noticed after %s", d, g.cfg.Probe, 2*d)
		}
		return
	}
	if g.cfg.Probe <= 0 || g.noted {
		return
	}
	g.noted = true
	g.Counters.NoProbe.Add(1)
	if !g.told {
		g.told = true
		logf("the peer's offer states no probe interval this gateway takes: a quiet link is not probed and silence does not end it")
	}
}

// offerKeys is what the record of this gateway's offers states beside the
// offer: its probe interval, when it has one.
func (g *Gateway) offerKeys() map[uint64]record.RawMessage {
	d := g.cfg.Probe
	if s := g.stating.Load(); s != nil {
		d = *s
	}
	if d <= 0 {
		return nil
	}
	return record.OfferProbe(d)
}

// probe sends a probe or its answer, sealed to the peer's offer.
func (g *Gateway) probe(ctx context.Context, kind byte) error {
	r, gen, err := g.seal(record.TypeProbe, record.Probe(kind))
	if err != nil {
		return err
	}
	return g.mint(ctx, r, gen)
}

// sign takes a checked record of the peer's, made at created by the peer's
// clock, as a sign of life, when it was made within the last interval and
// Skew. An older record proves the peer was there then, and whoever held it
// back could show it now. The caller holds mu.
func (g *Gateway) sign(created uint64, now time.Time) {
	switch {
	case g.interval() <= 0:
	case !g.fresh(created, now):
		g.Counters.Late.Add(1)
	default:
		g.life = now
	}
}

// fresh reports whether a record made at created was made within the last
// probe interval and Skew. The caller holds mu.
func (g *Gateway) fresh(created uint64, now time.Time) bool {
	made := time.UnixMicro(int64(min(created, math.MaxInt64))) //nolint:gosec // bounded
	d := now.Sub(made)
	return d <= g.interval()+Skew && d >= -Skew
}

// probed is what a checked probe of the peer's does: opened, it is a sign
// of life, and one that asks is answered from the housekeeping when this
// gateway has been quiet. Nothing of it is delivered.
func (g *Gateway) probed(r *record.Batch) {
	if r.Suite != record.SuiteOneTime {
		g.Counters.Skipped.Add(1)
		return
	}
	plain, ok := g.open(r)
	if !ok {
		g.Counters.Unopened.Add(1)
		return
	}
	kind, err := record.ParseProbe(plain)
	if err != nil {
		g.Counters.BadBody.Add(1)
		return
	}
	switch kind {
	case record.ProbeAsk:
		// One made too long ago is not answered: it is no sign of life,
		// and its sender is not waiting for the answer.
		g.mu.Lock()
		owed := g.interval() > 0 && g.fresh(r.Created, g.cfg.Now())
		g.answer = g.answer || owed
		g.mu.Unlock()
		g.Counters.ProbesTaken.Add(1)
		if !owed {
			return
		}
		select {
		case g.kick <- struct{}{}:
		default:
		}
	case record.ProbeAnswer:
		g.Counters.ProbesAnswered.Add(1)
	default:
		g.Counters.Skipped.Add(1)
	}
}

// sync makes the record of stamps used durable.
func (g *Gateway) sync() {
	if err := g.cfg.Verifier.Policy.Seen.Sync(); err != nil {
		g.Counters.SyncFailed.Add(1)
	}
}

// enqueue hands a reply to the writer, or drops it when too many wait.
func (g *Gateway) enqueue(kind byte, object []byte) {
	g.rmu.Lock()
	ch := g.replies
	g.rmu.Unlock()
	if ch == nil {
		return
	}
	select {
	case ch <- reply{kind, object}:
	default:
		g.Counters.AskDropped.Add(1)
	}
}

// Close destroys every key this gateway holds for the link, for good: a
// closed gateway offers and sends nothing. The caller ends Run by ending its
// context or its stream.
func (g *Gateway) Close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.closed = true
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

// build signs a carrier for r on this gateway's next stamp and returns it
// with its sheet's name and proof. It writes nothing.
func (g *Gateway) build(ctx context.Context, r *record.Batch) (id chainhash.Hash, proof, car []byte, err error) {
	st, err := g.cfg.Stamps.Next(ctx)
	if err != nil {
		return id, nil, nil, fmt.Errorf("link: stamp: %w", err)
	}
	r.Publisher, r.Network, r.SheetKey = g.cfg.Identity, g.cfg.Network, st.Key
	r.Created = uint64(g.cfg.Now().UnixMicro()) //nolint:gosec // a clock after 1970
	payload, err := r.Encode()
	if err != nil {
		return id, nil, nil, err
	}
	c, err := carrier.Mint(ctx, g.cfg.Wallet, g.cfg.Originator, stamp.Params(st.Key), payload, st.Sheet, st.Vout)
	if err != nil {
		return id, nil, nil, fmt.Errorf("link: mint: %w", err)
	}
	id = *st.Sheet.TxID()
	g.rmu.Lock()
	proof, ok := g.mine[id]
	g.rmu.Unlock()
	if !ok {
		if proof, err = st.Sheet.AtomicBEEF(false); err != nil {
			return id, nil, nil, fmt.Errorf("link: sheet proof: %w", err)
		}
		g.rmu.Lock()
		g.mine[id] = proof
		g.mineOrder = append(g.mineOrder, id)
		if len(g.mineOrder) > MaxSheets {
			delete(g.mine, g.mineOrder[0])
			g.mineOrder = g.mineOrder[1:]
		}
		g.rmu.Unlock()
	}
	return id, proof, c.Bytes(), nil
}

// mint signs a carrier for r on this gateway's next stamp and writes it, its
// sheet first when the peer has not been sent it on this stream. With no
// stream, or on a stream newer than the one r was made for (gen), it spends
// no stamp.
func (g *Gateway) mint(ctx context.Context, r *record.Batch, gen uint64) error {
	g.wmu.Lock()
	defer g.wmu.Unlock()
	if g.w == nil || g.wgen != gen {
		return ErrNotRunning
	}
	id, proof, car, err := g.build(ctx, r)
	if err != nil {
		return err
	}
	if !g.sent[id] {
		if err := WriteFrame(g.w, KindSheet, proof); err != nil {
			return err
		}
		g.sent[id] = true
	}
	if err := WriteFrame(g.w, KindCarrier, car); err != nil {
		return err
	}
	g.out.Store(g.cfg.Now().UnixNano())
	return nil
}

// Opening is the first offer of a stream, made before the stream exists:
// the sheet and the carrier, ready to be written in one piece the moment a
// connection opens.
type Opening struct {
	ref    [seal.OfferRefLen]byte
	sheet  chainhash.Hash
	frames []byte
	made   time.Time
}

// Made is when the opening's offer was made. The peer answers it only while
// it is fresh.
func (o *Opening) Made() time.Time { return o.made }

// Prepare makes the offer a stream will open with, and spends its stamp
// now: the end that opens then has nothing to compute between connecting
// and speaking. RunOpening uses it; Discard drops one that will not be used.
func (g *Gateway) Prepare(ctx context.Context) (*Opening, error) {
	if g.cfg.Answer {
		return nil, fmt.Errorf("%w: the end that answers opens no stream", ErrConfig)
	}
	priv, pub, err := seal.OneTime()
	if err != nil {
		return nil, err
	}
	now := g.cfg.Now()
	end := now.Add(2 * g.every())
	ref := seal.OfferRef(pub)
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		seal.Zero(priv)
		return nil, ErrClosed
	}
	g.expire(now)
	// The offer belongs to no stream yet (gen 0 is no stream's number).
	o := &own{priv: priv, pub: pub, notAfter: end, keys: map[[seal.KeyRefLen]byte]*seal.Key{}}
	g.offers[ref] = o
	seq := g.next()
	g.mu.Unlock()
	id, proof, car, err := g.build(ctx, &record.Batch{Seq: seq, Type: record.TypeOffer,
		Unknown: g.offerKeys(),
		Body:    record.Offer{OneTime: pub, Receiver: g.cfg.Peer, NotAfter: uint32(end.Unix())}.Bytes()}) //nolint:gosec // before 2106
	if err != nil {
		g.mu.Lock()
		if g.offers[ref] == o {
			g.drop(ref, o)
		}
		g.mu.Unlock()
		return nil, err
	}
	var b bytes.Buffer
	_ = WriteFrame(&b, KindSheet, proof)
	_ = WriteFrame(&b, KindCarrier, car)
	return &Opening{ref: ref, sheet: id, frames: b.Bytes(), made: now}, nil
}

// Discard destroys the key of an opening that will not be used.
func (g *Gateway) Discard(o *Opening) {
	if o == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if own := g.offers[o.ref]; own != nil && own.gen == 0 {
		g.drop(o.ref, own)
	}
}

// RunOpening is Run on a stream that opens with o: its frames are written
// at once, in one piece, and no other offer is made first.
func (g *Gateway) RunOpening(ctx context.Context, rw io.ReadWriter, o *Opening) error {
	return g.run(ctx, rw, nil, o)
}

// next uses up a seq. The caller holds mu.
func (g *Gateway) next() uint64 {
	if g.cfg.Seq != nil {
		return g.cfg.Seq.Add(1)
	}
	g.seq++
	return g.seq
}

// Offer makes a new one-time key and offers it to the peer, good for two
// periods. An offer that is not sent leaves no key behind.
func (g *Gateway) Offer(ctx context.Context) error {
	priv, pub, err := seal.OneTime()
	if err != nil {
		return err
	}
	now := g.cfg.Now()
	end := now.Add(2 * g.every())
	ref := seal.OfferRef(pub)
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		seal.Zero(priv)
		return ErrClosed
	}
	g.expire(now)
	o := &own{priv: priv, pub: pub, notAfter: end, keys: map[[seal.KeyRefLen]byte]*seal.Key{}, gen: g.gen}
	g.offers[ref] = o
	seq, gen := g.next(), g.gen
	// The offer names the peer's offer taken on this stream, if any: the
	// peer then knows this one was made by a reader of its own.
	var answers [seal.OfferRefLen]byte
	if g.heard && g.peer != nil {
		answers = seal.OfferRef(g.peer.oneTime)
	}
	g.mu.Unlock()
	err = g.mint(ctx, &record.Batch{Seq: seq, Type: record.TypeOffer,
		Unknown: g.offerKeys(),
		Body:    record.Offer{OneTime: pub, Receiver: g.cfg.Peer, Answers: answers, NotAfter: uint32(end.Unix())}.Bytes()}, gen) //nolint:gosec // before 2106
	g.mu.Lock()
	if err != nil {
		if g.offers[ref] == o {
			g.drop(ref, o)
		}
		g.mu.Unlock()
		return err
	}
	g.offered = now
	show := !g.showed && g.gen == gen && len(g.cfg.Certs) > 0
	if show {
		g.showed = true
	}
	g.mu.Unlock()
	if show {
		return g.show(gen)
	}
	return nil
}

// show writes this gateway's certificates to the stream numbered gen. They
// go after its first offer there, so the peer, which looks at none before
// it has taken an offer, has taken one by the time they arrive.
func (g *Gateway) show(gen uint64) error {
	g.wmu.Lock()
	defer g.wmu.Unlock()
	if g.w == nil || g.wgen != gen {
		return ErrNotRunning
	}
	for _, c := range g.cfg.Certs {
		if err := WriteFrame(g.w, KindCert, c); err != nil {
			return err
		}
	}
	return nil
}

// cert checks a certificate of the peer's and, if it holds, takes its
// address as a source the peer may send from on this stream. Nothing is
// looked at before the peer's first offer here has verified, and at most
// MaxCerts are checked on a stream, so the work a stream can ask for is
// bounded and a stranger can ask for none.
func (g *Gateway) cert(ctx context.Context, raw []byte) {
	if !g.cfg.Certified && !g.cfg.CheckCerts {
		g.Counters.Skipped.Add(1)
		return
	}
	g.mu.Lock()
	heard, full := g.heard, g.certTries >= MaxCerts
	if heard && !full {
		g.certTries++
	}
	if !heard {
		g.early = true
	}
	g.mu.Unlock()
	switch {
	case !heard:
		g.Counters.CertEarly.Add(1)
		return
	case full, len(raw) > MaxCert:
		g.Counters.CertRefused.Add(1)
		return
	}
	c, err := bca.ParseCert(raw, MaxCert)
	if err != nil {
		g.Counters.CertRefused.Add(1)
		return
	}
	addr, err := bca.Generate(c)
	if err != nil || (g.cfg.Prefix.IsValid() && !g.cfg.Prefix.Contains(addr)) {
		g.Counters.CertRefused.Add(1)
		return
	}
	if err := bca.Verify(ctx, addr, g.peerKey, c, g.cfg.CertParams); err != nil {
		g.Counters.CertRefused.Add(1)
		return
	}
	g.mu.Lock()
	held, key := g.certs, g.peerKey
	g.mu.Unlock()
	held.Add(addr, certspend.Entry{Addr: addr, Key: key, Cert: c})
	g.Counters.Certs.Add(1)
}

// recheck checks the certificates held on this stream again
// (certspend.Held.Recheck) and counts those dropped.
func (g *Gateway) recheck(ctx context.Context) {
	g.mu.Lock()
	held := g.certs
	g.mu.Unlock()
	g.Counters.CertDropped.Add(uint64(held.Recheck(ctx, g.cfg.CertParams))) //nolint:gosec // a count
}

// HasCert reports whether the peer has shown, on the stream it runs on, a
// certificate that cert checked for addr. A new stream starts with none.
func (g *Gateway) HasCert(addr netip.Addr) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	ok := g.certs.Has(addr)
	return ok
}

// admit keeps the packets whose source this network allows the peer.
func (g *Gateway) admit(pkts [][]byte) [][]byte {
	if !g.cfg.Prefix.IsValid() && !g.cfg.Certified {
		return pkts
	}
	out := pkts[:0]
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, p := range pkts {
		// An IPv6 header is 40 bytes; the source is bytes 8 to 23.
		if len(p) < 40 || p[0]>>4 != 6 {
			g.Counters.NotIPv6.Add(1)
			continue
		}
		src := netip.AddrFrom16([16]byte(p[8:24]))
		if g.cfg.Prefix.IsValid() && !g.cfg.Prefix.Contains(src) {
			g.Counters.OutsidePrefix.Add(1)
			continue
		}
		if g.cfg.Certified {
			if !g.certs.Has(src) {
				g.Counters.ForgedSource.Add(1)
				continue
			}
		}
		out = append(out, p)
	}
	return out
}

// Send seals packets to the peer's offer and sends them as one batch, with
// pad zero bytes of padding inside the seal. The seq it takes is used up
// whether or not the batch is sent.
func (g *Gateway) Send(ctx context.Context, packets [][]byte, pad int) error {
	plain, err := record.EncodePackets(packets, pad)
	if err != nil {
		return err
	}
	r, gen, err := g.seal(record.TypeIPPackets, plain)
	if err != nil {
		return err
	}
	return g.mint(ctx, r, gen)
}

// seal makes the record of payload type typ that holds plain sealed to the
// peer's offer, and says which stream it is for. It uses up a seq, and
// spends no stamp.
func (g *Gateway) seal(typ uint8, plain []byte) (*record.Batch, uint64, error) {
	return g.sealIf(typ, plain, nil)
}

// errNotNow is sealIf's answer when its condition does not hold.
var errNotNow = errors.New("link: not now")

// sealIf is seal where ok holds. ok is asked under mu, together with the
// stream generation the record is sealed for: what it finds true of the
// stream is true of the one stream the record can be written on. Nothing is
// spent when it does not hold.
func (g *Gateway) sealIf(typ uint8, plain []byte, ok func(now time.Time) bool) (*record.Batch, uint64, error) {
	now := g.cfg.Now()
	g.wmu.Lock()
	up := g.w != nil
	g.wmu.Unlock()
	if !up {
		return nil, 0, ErrNotRunning // before a seq or a stamp is spent
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return nil, 0, ErrClosed
	}
	if ok != nil && !ok(now) {
		return nil, 0, errNotNow
	}
	g.expire(now)
	po := g.peer
	if po == nil || !now.Before(po.notAfter.Add(-Skew)) {
		return nil, 0, ErrNoOffer
	}
	seq, gen := g.next(), g.gen
	aad := seal.AAD(record.Magic2, g.cfg.Identity, g.cfg.Network, typ, seal.Suite, po.ref)
	body, err := po.key.Seal(nil, seq, aad, plain)
	if err != nil {
		return nil, 0, err
	}
	return &record.Batch{Seq: seq, Type: typ, Suite: record.SuiteOneTime, KeyRef: po.ref, Body: body}, gen, nil
}

// Hand gives the peer the secret of one period of this gateway's topic
// traffic, sealed like any batch of the link, once a stream: it reports
// whether it was sent now. Nothing is sent, and no stamp spent, on a stream
// that is not proven or that was handed this period already.
func (g *Gateway) Hand(ctx context.Context, h *record.Handover) (bool, error) {
	ref := h.KeyRef()
	body := h.Bytes()
	// The stream is proven, and the period not yet handed on it, as seen
	// under the one lock that also reads the generation the record is
	// sealed for: a stream that replaced a proven one is not handed on
	// the old one's proof.
	r, gen, err := g.sealIf(record.TypeHandover, body, func(now time.Time) bool {
		if !g.running || !g.proven || slices.Contains(g.handed, ref) {
			return false
		}
		return g.handTried.IsZero() || now.Sub(g.handTried) >= g.retryWait()
	})
	clear(body)
	switch {
	case errors.Is(err, errNotNow), errors.Is(err, ErrNotRunning), errors.Is(err, ErrNoOffer):
		return false, nil // nothing was spent: the next turn asks again
	case err != nil:
		return false, err
	}
	if err := g.mint(ctx, r, gen); err != nil {
		// Its stamp may be spent: the next try on this stream waits an
		// interval, as an offer that failed does.
		if !errors.Is(err, ErrStamps) && !errors.Is(err, ErrNotRunning) {
			g.mu.Lock()
			if g.gen == gen {
				g.handTried = g.cfg.Now()
			}
			g.mu.Unlock()
		}
		return false, err
	}
	g.mu.Lock()
	if g.gen == gen {
		if g.handed = append(g.handed, ref); len(g.handed) > maxHanded {
			g.handed = g.handed[1:]
		}
	}
	g.mu.Unlock()
	return true, nil
}

// retryWait is how long a send that failed after its stamp was taken waits
// before it is tried again: one probe interval. The caller holds mu.
func (g *Gateway) retryWait() time.Duration {
	if wait := g.interval(); wait > 0 {
		return wait
	}
	return max(g.cfg.Probe, DefaultProbe)
}

// handover takes a handover of the peer's: sealed under suite 1, opened,
// parsed, and then judged by whoever holds the keys (Config.Handover).
func (g *Gateway) handover(r *record.Batch) {
	if g.cfg.Handover == nil || r.Suite != record.SuiteOneTime {
		g.Counters.Skipped.Add(1)
		return
	}
	plain, ok := g.open(r)
	if !ok {
		g.Counters.Unopened.Add(1)
		return
	}
	h, err := record.ParseHandover(plain)
	clear(plain)
	if err != nil {
		g.Counters.BadHandover.Add(1)
		return
	}
	v := g.cfg.Handover(&h)
	clear(h.Hand[:])
	switch v {
	case HandoverTaken:
		g.Counters.Handovers.Add(1)
	case HandoverKept:
		g.Counters.HandoverKept.Add(1)
	case HandoverLate:
		g.Counters.HandoverLate.Add(1)
	case HandoverConflict:
		g.Counters.HandoverConflict.Add(1)
	case HandoverSkipped:
		g.Counters.Skipped.Add(1)
	default:
		g.Counters.BadHandover.Add(1)
	}
}

// resend answers a request for one of this gateway's sheets.
func (g *Gateway) resend(obj []byte) {
	if len(obj) != chainhash.HashSize {
		g.Counters.Skipped.Add(1)
		return
	}
	g.rmu.Lock()
	proof, ok := g.mine[chainhash.Hash(obj)]
	g.rmu.Unlock()
	if ok {
		g.enqueue(KindSheet, proof)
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

// sheet takes a sheet and checks the carriers that waited for it. A sheet
// that is refused leaves them waiting: it is asked for again when the next
// carrier on it arrives, so a header source one block behind costs a moment,
// not the sheet.
func (g *Gateway) sheet(ctx context.Context, proof []byte) {
	s, code, _ := g.cfg.Verifier.AddSheet(ctx, proof, g.p)
	if code != verify.Verified {
		g.count(code)
		return
	}
	id := s.ID()
	g.mu.Lock()
	if _, ok := g.held[id]; !ok {
		g.heldOrder = append(g.heldOrder, id)
		if len(g.heldOrder) > MaxSheets {
			delete(g.held, g.heldOrder[0])
			g.heldOrder = g.heldOrder[1:]
		}
	}
	g.held[id] = s
	var carriers [][]byte
	if w := g.parked[id]; w != nil {
		carriers = w.carriers
		g.nPark -= len(carriers)
		delete(g.parked, id)
	}
	g.mu.Unlock()
	for _, c := range carriers {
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
		now := g.cfg.Now()
		w := g.parked[pk.Sheet]
		if w == nil {
			w = &waiting{since: now}
			g.parked[pk.Sheet] = w
		}
		ask := now.Sub(w.asked) >= AskEvery
		if ask {
			w.asked = now
		}
		full := g.nPark >= MaxParked
		if !full {
			w.carriers = append(w.carriers, raw)
			g.nPark++
		} else if len(w.carriers) == 0 {
			delete(g.parked, pk.Sheet)
		}
		g.mu.Unlock()
		if full {
			g.Counters.ParkFull.Add(1)
		} else {
			g.Counters.Parked.Add(1)
		}
		if ask {
			g.enqueue(KindNeedSheet, pk.Sheet[:])
		}
		return
	}
	g.mu.Unlock()

	done := func() {}
	if g.cfg.Turn != nil {
		done = g.cfg.Turn(ctx)
	}
	st, code, _ := g.cfg.Verifier.CheckOn(ctx, s, raw, g.p)
	done()
	if code != verify.Verified {
		g.count(code)
		return
	}
	if g.cfg.Took != nil {
		g.cfg.Took(ctx, len(raw))
	}
	// The verifier wrote the stamp to its record. The record reaches the
	// disk every SyncEvery, and packets are not held for it (Config).
	sgen, _ := ctx.Value(streamKey{}).(uint64)
	g.act(sgen, st.Payload)
}

// act is what a checked record does.
func (g *Gateway) act(gen uint64, payload []byte) {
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
		g.takeOffer(gen, r)
	case record.TypeIPPackets:
		g.packets(r)
	case record.TypeProbe:
		g.probed(r)
	case record.TypeHandover:
		g.handover(r)
	case record.TypeHop:
		g.hop(r)
	default:
		g.Counters.Skipped.Add(1)
	}
}

// hop takes a hop carrier of the peer's: sealed under suite 1, opened, and
// handed to whoever runs the link (Config.Hop), which checks what is inside.
func (g *Gateway) hop(r *record.Batch) {
	if g.cfg.Hop == nil || r.Suite != record.SuiteOneTime {
		g.Counters.Skipped.Add(1)
		return
	}
	plain, ok := g.open(r)
	if !ok {
		g.Counters.Unopened.Add(1)
		return
	}
	g.Counters.Hops.Add(1)
	g.cfg.Hop(plain)
	clear(plain)
}

// SendHop seals a hop carrier's body (record.Hop) to the peer's offer and
// sends it, on one stamp. The seq it takes is used up whether or not it is
// sent.
func (g *Gateway) SendHop(ctx context.Context, body []byte) error {
	r, gen, err := g.seal(record.TypeHop, body)
	if err != nil {
		return err
	}
	return g.mint(ctx, r, gen)
}

// checkOffer judges an offer of the peer's in a verified record: its form,
// that it is made out to this gateway, its end, and, when first (the offer
// an answering end has yet to answer on a stream), that it was made just
// now. It counts what it refuses. The caller holds mu when first is read
// from the gateway's state; it reads none itself.
func (g *Gateway) checkOffer(r *record.Batch, first bool, now time.Time) (record.Offer, time.Time, bool) {
	o, err := record.ParseOffer(r.Body)
	if err != nil {
		g.Counters.BadOffer.Add(1)
		return o, time.Time{}, false
	}
	// An offer names its receiver, under the publisher's signature: one
	// made out to another gateway of the network, shown here by anyone who
	// read it, is not taken.
	if o.Receiver != g.cfg.Identity {
		g.Counters.OtherOffer.Add(1)
		return o, time.Time{}, false
	}
	end := time.Unix(int64(o.NotAfter), 0)
	if !now.Before(end) || end.After(now.Add(2*g.every()+Skew)) {
		g.Counters.BadOffer.Add(1)
		return o, end, false
	}
	// The offer an answering end answers must have been made just now: an
	// offer names no stream, so without this an old one of the peer's that
	// this end never recorded, shown on a new stream by anyone, would cost
	// it a stamp and hold the stream.
	if first {
		made := time.UnixMicro(int64(min(r.Created, math.MaxInt64))) //nolint:gosec // bounded
		if d := now.Sub(made); d > g.cfg.FirstFrame+Skew || d < -Skew {
			g.Counters.BadOffer.Add(1)
			return o, end, false
		}
	}
	return o, end, true
}

// FirstOffer reports whether payload, a record the verifier has checked
// (publisher, stamp, signature), is an offer of the peer's that an answering
// end would take as the first of a new stream. It changes nothing but the
// counters of what it refuses.
func (g *Gateway) FirstOffer(payload []byte) bool {
	r, err := record.DecodeBatch(payload)
	switch {
	case err != nil:
		g.Counters.Refused.Add(1)
		return false
	case r.Publisher != g.cfg.Peer:
		g.Counters.NotAllowed.Add(1)
		return false
	case r.Network != g.cfg.Network:
		g.Counters.WrongNet.Add(1)
		return false
	case r.Type != record.TypeOffer:
		g.Counters.Skipped.Add(1)
		return false
	}
	_, _, ok := g.checkOffer(r, true, g.cfg.Now())
	return ok
}

// takeOffer holds the peer's offer if it is good and ends later than the one
// held, and makes the one-time key this gateway seals to it with.
func (g *Gateway) takeOffer(gen uint64, r *record.Batch) {
	now := g.cfg.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
	g.expire(now)
	o, end, ok := g.checkOffer(r, g.cfg.Answer && !g.heard, now)
	if !ok {
		return
	}
	// The peer names an offer of ours made on this stream: it is reading
	// this stream, now.
	g.stated(r, now)
	if mine := g.offers[o.Answers]; mine != nil && mine.gen == g.gen {
		g.proven = true
		// Only an offer that answers one made on this stream shows the
		// peer reading this stream.
		g.sign(r.Created, now)
	}
	if g.peer != nil && !end.After(g.peer.notAfter) {
		g.Counters.OfferKept.Add(1)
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
	if !g.heard {
		g.heard = true
		g.offerBeats(gen)
		if g.early && !g.asked {
			// Certificates came before this offer was taken (it waited
			// for its sheet): ask for them again, once.
			g.asked = true
			g.enqueue(KindNeedCerts, nil)
		}
		if g.quiet != nil {
			g.quiet()
		}
		if g.cfg.Answer || g.cfg.Confirm {
			// The peer is who it says: answer with an offer of our own,
			// from the housekeeping, never from the read loop. The end that
			// opened the stream has offered already; with Config.Confirm it
			// offers once more, now naming the peer's offer.
			g.offered = time.Time{}
			select {
			case g.kick <- struct{}{}:
			default:
			}
		}
	}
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
	if pkts = g.admit(pkts); len(pkts) == 0 {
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
	now := g.cfg.Now()
	g.expire(now)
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
	if err == nil {
		if o.gen == g.gen {
			g.proven = true // sealed to an offer made on this stream
			g.sign(r.Created, now)
		}
	}
	return plain, err == nil
}

// Sealed reports whether the gateway delivers sealed batches only.
func (g *Gateway) Sealed() bool { return !g.cfg.AllowClear }
