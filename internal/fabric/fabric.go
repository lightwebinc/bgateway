// Package fabric is record version 2 on the fabric: batches of packets, one
// to many, each on a stamp of a sheet its publisher mined. A publisher makes
// objects (Mint); a router checks them (Checker) with bcommon's postage
// verifier under the batch profile, the checks the unicast link runs.
//
// An object is a BEEF object, as the plane carries. Its subject is the
// carrier. The sheet comes with it, with its Merkle path, in the first
// object a publisher makes on a sheet and now and then after (Atomic BEEF);
// every other object names the sheet by txid only. A router that does not
// hold the sheet answers Miss: its caller keeps the object until the sheet
// is known (AddSheet) or gives it up.
//
// Nothing on the fabric is sealed: one sender, many receivers, no key
// agreed. A sealed batch is refused here.
package fabric

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	bcarrier "github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bcommon/verify"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/seal"
	"github.com/lightwebinc/bgateway/internal/stamp"
)

// Reason is why an object was not delivered. Each is one cause, with its
// own counter.
type Reason uint8

// Reasons.
const (
	OK          Reason = iota
	Oversize           // the object is larger than the bound
	Malformed          // not a BEEF object, or it does not parse
	Shape              // the subject is not a carrier: one input, no proof of its own
	Miss               // the sheet is not held and did not come with the object
	BadSheet           // the sheet that came with the object was refused
	NotAllowed         // the publisher is not admitted
	Duplicate          // the same carrier on a stamp used here
	DoubleUse          // another carrier on a stamp used here
	Stale              // a sheet below the floor, too old or too young
	Refused            // any other refusal of the verifier's
	WrongNet           // a record for another network than the delivery's
	Type               // a payload type that is not packets
	Sealed             // a sealed batch: nothing on the fabric is
	BadBody            // not packets
	Unavailable        // no verdict: the header source or the record of stamps used did not answer
	NoKey              // sealed under a period key that is not held: the stamp was not looked at
	Unopened           // sealed, stamped, and the key held does not open it
	Closed             // in the clear, where clear traffic is not allowed
	nReasons
)

// NReasons is the number of reasons, OK included: the size of an array
// indexed by Reason.
const NReasons = int(nReasons)

var reasonNames = [nReasons]string{"ok", "oversize", "malformed", "shape", "sheet_miss", "bad_sheet", "not_allowed",
	"duplicate", "double_use", "stale", "refused", "wrong_network", "type", "sealed", "bad_body", "unavailable",
	"no_key", "unopened", "closed"}

func (r Reason) String() string {
	if r < nReasons {
		return reasonNames[r]
	}
	return "unknown"
}

// Reasons lists every refusal reason, for metrics.
func Reasons() []Reason {
	out := make([]Reason, 0, nReasons-1)
	for r := OK + 1; r < nReasons; r++ {
		out = append(out, r)
	}
	return out
}

// Refusal is an object not delivered.
type Refusal struct {
	Reason Reason
	// Sheet is the sheet a Miss waits for, or the one BadSheet refused.
	Sheet chainhash.Hash
	// Publisher is who the object claims to be from, when it parsed that
	// far (nothing has checked the claim on a Miss).
	Publisher [33]byte
	Claimed   bool
	Why       string
}

func (r *Refusal) Error() string { return "fabric: " + r.Reason.String() + ": " + r.Why }

// Batch is a checked batch.
type Batch struct {
	Publisher [33]byte
	Network   [32]byte
	Seq       uint64
	// Created is when the publisher made it, microseconds since 1970.
	Created uint64
	// Sheet and Vout are the stamp it used.
	Sheet chainhash.Hash
	Vout  uint32
	// Carrier is the carrier's txid.
	Carrier chainhash.Hash
	Packets [][]byte
	// Sealed says the batch came sealed under a period key, and KeyRef is
	// then its key reference.
	Sealed bool
	KeyRef [record.KeyRefSuite2]byte
}

// DefaultMaxSheets bounds the sheets a Checker holds.
const DefaultMaxSheets = 4096

// Config configures a Checker.
type Config struct {
	// Verifier checks sheets and carriers. Its Policy.To must be nil (a
	// batch stamp is made out to no door) and its Policy.Seen set: the
	// record of stamps used is what makes a batch count once. MaxBytes
	// should be stamp.MaxProof.
	Verifier *postage.Verifier
	// Admit, when set, says whether a publisher may send on a network. It
	// is asked on the record's own claim, before any signature is checked,
	// and the claim is then proven. It is a policy, not a shield: anyone
	// can name an admitted publisher, and is found out only at the
	// signature.
	Admit func(publisher [33]byte, network [32]byte) bool
	// Clear, when set, says whether a batch in the clear is taken now. Nil
	// takes it.
	Clear func() bool
	// Key, when set, finds the period key a batch sealed under suite 2
	// names: the publisher the record claims, and its key reference. Nil
	// refuses every sealed batch. A key it returns is used once, after the
	// stamp, whatever becomes of it meanwhile.
	Key func(publisher [33]byte, ref [record.KeyRefSuite2]byte) Opener
	// MaxObject bounds an object; zero is stamp.MaxProof.
	MaxObject int
	// MaxSheets bounds the sheets held; zero is DefaultMaxSheets. The
	// oldest goes first; its batches then answer Miss until it is shown
	// again, and the record of stamps used still refuses a second use.
	MaxSheets int
	// Now is the clock; nil is time.Now.
	Now func() time.Time
}

// Opener opens a sealed body: a period key as a member holds it.
type Opener interface {
	Open(seq uint64, aad, sealed []byte) ([]byte, error)
}

// The record of stamps used (Verifier.Policy.Seen) is wrapped by New in a
// lock of its own, in place: after New, reach it through the Checker (Sync)
// or through Verifier.Policy.Seen, never through a handle kept from before.

// Counters count what a Checker did.
type Counters struct {
	Accepted atomic.Uint64
	Packets  atomic.Uint64
	Sheets   atomic.Uint64 // sheets checked and held
	Evicted  atomic.Uint64 // sheets dropped for room
	Refused  [nReasons]atomic.Uint64
}

// Checker checks version 2 objects. It is safe for concurrent use.
type Checker struct {
	cfg Config
	p   postage.Profile

	Counters Counters

	mu    sync.RWMutex
	held  map[chainhash.Hash]*postage.Sheet
	order []chainhash.Hash
	// bad remembers sheets that were refused, so the same bad sheet shown
	// again costs a lookup: until the time held, which is short for a
	// Merkle path the headers did not confirm (the header source may be a
	// block behind) and long for any other refusal.
	bad      map[chainhash.Hash]time.Time
	badOrder []chainhash.Hash
}

// How long a refused sheet is remembered, and how many are.
const (
	badLag   = 10 * time.Second
	badFinal = 10 * time.Minute
	maxBad   = 4096
)

// ErrConfig is a configuration that cannot run.
var ErrConfig = errors.New("fabric: bad configuration")

// seen puts a lock around a record of stamps used: the verifier writes it
// from many goroutines' checks and a caller syncs it from another.
type seen struct {
	mu sync.Mutex
	s  postage.Seen
}

func (g *seen) Lookup(o postage.Outpoint) ([32]byte, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.s.Lookup(o)
}

func (g *seen) Add(o postage.Outpoint, c [32]byte, h uint32) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.s.Add(o, c, h)
}

func (g *seen) Sync() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.s.Sync()
}

func (g *seen) Floor() uint32 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.s.Floor()
}

// New returns a Checker.
func New(cfg Config) (*Checker, error) {
	switch {
	case cfg.Verifier == nil || cfg.Verifier.Headers == nil:
		return nil, fmt.Errorf("%w: a verifier with headers is required", ErrConfig)
	case cfg.Verifier.Policy.To != nil:
		return nil, fmt.Errorf("%w: a batch stamp is made out to no door", ErrConfig)
	case cfg.Verifier.Policy.Seen == nil:
		return nil, fmt.Errorf("%w: a verifier with no record of stamps used would deliver a batch twice", ErrConfig)
	}
	if cfg.MaxObject <= 0 {
		cfg.MaxObject = stamp.MaxProof
	}
	if cfg.MaxSheets <= 0 {
		cfg.MaxSheets = DefaultMaxSheets
	}
	if _, ok := cfg.Verifier.Policy.Seen.(*seen); !ok {
		cfg.Verifier.Policy.Seen = &seen{s: cfg.Verifier.Policy.Seen}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Checker{cfg: cfg, p: stamp.Profile(), held: map[chainhash.Hash]*postage.Sheet{}, bad: map[chainhash.Hash]time.Time{}}, nil
}

// Sync makes the record of stamps used durable.
func (c *Checker) Sync() error { return c.cfg.Verifier.Policy.Seen.Sync() }

// Holds reports whether the sheet is held.
func (c *Checker) Holds(id chainhash.Hash) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.held[id] != nil
}

func (c *Checker) refuse(r Reason, format string, args ...any) *Refusal {
	c.Counters.Refused[r].Add(1)
	return &Refusal{Reason: r, Why: fmt.Sprintf(format, args...)}
}

// AddSheet checks a sheet (Atomic BEEF of the sheet with its Merkle path)
// and holds it. A sheet held already is checked again and replaced.
func (c *Checker) AddSheet(ctx context.Context, proof []byte) (chainhash.Hash, *Refusal) {
	s, r := c.add(ctx, proof)
	if r != nil {
		return chainhash.Hash{}, r
	}
	return s.ID(), nil
}

func (c *Checker) add(ctx context.Context, proof []byte) (*postage.Sheet, *Refusal) {
	s, r, why := c.prove(ctx, proof)
	if s == nil {
		return nil, c.refuse(r, "%s", why)
	}
	return s, nil
}

// prove checks a sheet and holds it, or says why not. It counts nothing.
func (c *Checker) prove(ctx context.Context, proof []byte) (*postage.Sheet, Reason, string) {
	s, code, why := c.cfg.Verifier.AddSheet(ctx, proof, c.p)
	if code != verify.Verified {
		r := BadSheet
		switch code {
		case verify.RefusedStale:
			r = Stale
		case verify.Error:
			r = Unavailable
		}
		return nil, r, fmt.Sprintf("%s: %s", code, why)
	}
	c.hold(s)
	return s, 0, ""
}

func (c *Checker) hold(s *postage.Sheet) {
	id := s.ID()
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.bad, id)
	if _, ok := c.held[id]; !ok {
		c.order = append(c.order, id)
		c.Counters.Sheets.Add(1)
		if len(c.order) > c.cfg.MaxSheets {
			delete(c.held, c.order[0])
			c.order = append(c.order[:0:0], c.order[1:]...)
			c.Counters.Evicted.Add(1)
		}
	}
	c.held[id] = s
}

// remember notes a refused sheet until the time its refusal stands.
func (c *Checker) remember(id chainhash.Hash, lag bool) {
	d := badFinal
	if lag {
		d = badLag
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.bad[id]; !ok {
		c.badOrder = append(c.badOrder, id)
		if len(c.badOrder) > maxBad {
			delete(c.bad, c.badOrder[0])
			c.badOrder = append(c.badOrder[:0:0], c.badOrder[1:]...)
		}
	}
	c.bad[id] = c.cfg.Now().Add(d)
}

// Check checks one object delivered under network (the delivery's TopicID)
// and returns its batch. A *Refusal with Reason Miss means the sheet is not
// held: nothing was judged, and the same object may be checked again once
// it is.
func (c *Checker) Check(ctx context.Context, obj []byte, network [32]byte) (*Batch, *Refusal) {
	if len(obj) > c.cfg.MaxObject {
		return nil, c.refuse(Oversize, "object of %d bytes", len(obj))
	}
	tx, _, _, err := carrier.DecodeBEEFWithID(obj, c.cfg.MaxObject)
	if err != nil {
		return nil, c.refuse(Malformed, "%v", err)
	}
	if len(tx.Inputs) != 1 || tx.Inputs[0].SourceTXID == nil || tx.MerklePath != nil {
		return nil, c.refuse(Shape, "the subject is not a carrier")
	}
	raw := tx.Bytes()
	pk, err := postage.PeekCarrier(raw, c.cfg.Verifier.MaxBytes, c.p)
	if err != nil {
		return nil, c.refuse(Shape, "%v", err)
	}
	pub, _, err := record.Peek(pk.Payload)
	if err != nil {
		return nil, c.refuse(Shape, "%v", err)
	}
	if c.cfg.Admit != nil && !c.cfg.Admit(pub, network) {
		r := c.refuse(NotAllowed, "publisher %x", pub)
		r.Publisher, r.Claimed = pub, true
		return nil, r
	}
	// The record is judged before the stamp is: these are the bytes the
	// verifier will prove, and a copy shown under another topic must leave
	// the stamp unused, or anyone could spend a publisher's stamps for it.
	rec, err := record.DecodeBatch(pk.Payload)
	if err != nil {
		return nil, c.refuse(Shape, "%v", err)
	}
	switch {
	case rec.Network != network:
		return nil, c.refuse(WrongNet, "the record is for network %x", rec.Network[:8])
	case rec.Type != record.TypeIPPackets:
		return nil, c.refuse(Type, "payload type %d", rec.Type)
	}
	// What the record's clear fields and this gateway's own state decide is
	// decided here, before the stamp: a clear batch where none is allowed,
	// a suite the topic does not carry, a period key that is not held.
	var pkts [][]byte
	var key Opener
	noKey := false
	switch rec.Suite {
	case record.SuiteNone:
		if c.cfg.Clear != nil && !c.cfg.Clear() {
			return nil, c.refuse(Closed, "a batch in the clear")
		}
		if pkts, err = record.DecodePackets(rec.Body); err != nil {
			return nil, c.refuse(BadBody, "%v", err)
		}
	case record.SuiteTopic:
		if c.cfg.Key == nil {
			return nil, c.refuse(Sealed, "suite %d", rec.Suite)
		}
		key = c.cfg.Key(pub, [record.KeyRefSuite2]byte(rec.KeyRef))
		noKey = key == nil
	default:
		return nil, c.refuse(Sealed, "suite %d", rec.Suite)
	}
	claim := func(r *Refusal) *Refusal {
		r.Sheet, r.Publisher, r.Claimed = pk.Sheet, pub, true
		return r
	}
	// The sheet: held, or come with the object and then checked on its own
	// Merkle proof, once, and held.
	var s *postage.Sheet
	sheet := func(refuse func(Reason, string, ...any) *Refusal) *Refusal {
		c.mu.RLock()
		s = c.held[pk.Sheet]
		until, bad := c.bad[pk.Sheet]
		c.mu.RUnlock()
		if s == nil {
			src := tx.Inputs[0].SourceTransaction
			switch {
			case src == nil:
				return claim(refuse(Miss, "sheet %s is not held", pk.Sheet))
			case src.MerklePath == nil:
				return claim(refuse(BadSheet, "the sheet came with no Merkle path"))
			case bad && c.cfg.Now().Before(until):
				return claim(refuse(BadSheet, "sheet %s was refused a moment ago", pk.Sheet))
			}
			// The sheet came with the object: check it, once, and hold it.
			proof, err := src.AtomicBEEF(false)
			if err != nil {
				return claim(refuse(BadSheet, "%v", err))
			}
			var r Reason
			var why string
			if s, r, why = c.prove(ctx, proof); s == nil {
				if r != Unavailable {
					c.remember(pk.Sheet, r == BadSheet)
				}
				return claim(refuse(r, "%s", why))
			}
			if s.ID() != pk.Sheet {
				return claim(refuse(BadSheet, "the sheet that came is not the one the carrier spends"))
			}
		}
		return nil
	}
	if noKey {
		// The stamp is not looked at and stays unused. A sheet that rides
		// the batch is taken all the same: it is proven by its own Merkle
		// path, whoever holds a key, and it costs this check once a sheet,
		// as it does for a batch that opens. Without it the batches that
		// follow the handover would wait for the next one that carries it.
		// What is wrong with the sheet is not this batch's refusal, and is
		// not counted as one.
		_ = sheet(func(r Reason, _ string, _ ...any) *Refusal { return &Refusal{Reason: r} })
		r := c.refuse(NoKey, "no key for %x", rec.KeyRef)
		r.Publisher, r.Claimed = pub, true
		return nil, r
	}
	if r := sheet(c.refuse); r != nil {
		return nil, r
	}
	st, code, why := c.cfg.Verifier.CheckOn(ctx, s, raw, c.p)
	if code != verify.Verified {
		r := Refused
		switch code {
		case verify.RefusedReplay:
			r = Duplicate
		case verify.RefusedFork:
			r = DoubleUse
		case verify.RefusedStale:
			r = Stale
		case verify.Error:
			r = Unavailable
		}
		// The sheet is named, and held: a caller with batches waiting for
		// it can let them go though this one is refused.
		rf := c.refuse(r, "%s: %s", code, why)
		rf.Sheet = pk.Sheet
		return nil, rf
	}
	// The stamp is recorded, and reaches the disk at the caller's next
	// Sync: after a crash a batch from the last interval may be delivered
	// once more, which IP allows.
	if key != nil {
		// A sealed body is opened only now, as on a link: its sender has
		// signed and paid for it.
		plain, err := key.Open(rec.Seq, seal.AAD(record.Magic2, rec.Publisher, rec.Network, rec.Type, rec.Suite, rec.KeyRef), rec.Body)
		if err != nil {
			rf := c.refuse(Unopened, "the key held does not open it")
			rf.Sheet = pk.Sheet
			return nil, rf
		}
		if pkts, err = record.DecodePackets(plain); err != nil {
			rf := c.refuse(BadBody, "%v", err)
			rf.Sheet = pk.Sheet
			return nil, rf
		}
	}
	c.Counters.Accepted.Add(1)
	c.Counters.Packets.Add(uint64(len(pkts)))
	var ref [record.KeyRefSuite2]byte
	if key != nil {
		copy(ref[:], rec.KeyRef)
	}
	return &Batch{KeyRef: ref, Publisher: rec.Publisher, Network: rec.Network, Seq: rec.Seq, Created: rec.Created,
		Sheet: pk.Sheet, Vout: pk.Vout, Carrier: st.Carrier, Packets: pkts, Sealed: key != nil}, nil
}

// ErrSize is an object Mint built that is larger than a router takes.
var ErrSize = errors.New("fabric: the object is too large")

// Stamp is one unused stamp of a publisher's: the mined sheet, the 16 bytes
// its stamp key is derived from, and the output.
type Stamp struct {
	Sheet *transaction.Transaction
	Key   [record.SheetKeySize]byte
	Vout  uint32
}

// Mint makes one object: packets as a batch of network, numbered seq, made
// at created (microseconds since 1970), on the stamp. With withSheet the
// object carries the sheet and its Merkle path, for a router that has not
// seen it; without, it names the sheet by txid only. It returns the object
// and the carrier's txid.
func Mint(ctx context.Context, w wallet.Interface, originator string, identity [33]byte, st Stamp,
	network [32]byte, seq, created uint64, packets [][]byte, withSheet bool) ([]byte, chainhash.Hash, error) {
	var none chainhash.Hash
	body, err := record.EncodePackets(packets, 0)
	if err != nil {
		return nil, none, err
	}
	return MintRecord(ctx, w, originator, st, &record.Batch{Publisher: identity, Network: network, Seq: seq,
		Type: record.TypeIPPackets, Suite: record.SuiteNone, Body: body, Created: created}, withSheet)
}

// MintRecord makes one object from a batch record on the stamp, whose sheet
// key it writes into the record: Mint, for a record built elsewhere (a
// sealed one).
func MintRecord(ctx context.Context, w wallet.Interface, originator string, st Stamp, rec *record.Batch, withSheet bool) ([]byte, chainhash.Hash, error) {
	var none chainhash.Hash
	rec.SheetKey = st.Key
	payload, err := rec.Encode()
	if err != nil {
		return nil, none, err
	}
	car, err := bcarrier.Mint(ctx, w, originator, stamp.Params(st.Key), payload, st.Sheet, st.Vout)
	if err != nil {
		return nil, none, fmt.Errorf("fabric: mint: %w", err)
	}
	id := *car.TxID()
	if withSheet {
		if st.Sheet.MerklePath == nil {
			return nil, none, errors.New("fabric: the sheet has no Merkle path")
		}
		car.Inputs[0].SourceTransaction = st.Sheet
		obj, err := car.AtomicBEEF(false)
		if err == nil && len(obj) > stamp.MaxProof {
			err = fmt.Errorf("%w: with its sheet it is %d bytes, over the %d a router takes", ErrSize, len(obj), stamp.MaxProof)
		}
		return obj, id, err
	}
	car.Inputs[0].SourceTransaction = nil
	obj, err := carrier.BEEFTxidOnly(car)
	return obj, id, err
}
