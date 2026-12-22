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

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	bcarrier "github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bcommon/verify"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/stamp"
)

// Reason is why an object was not delivered. Each is one cause, with its
// own counter.
type Reason uint8

// Reasons.
const (
	OK         Reason = iota
	Oversize          // the object is larger than the bound
	Malformed         // not a BEEF object, or it does not parse
	Shape             // the subject is not a carrier: one input, no proof of its own
	Miss              // the sheet is not held and did not come with the object
	BadSheet          // the sheet that came with the object was refused
	NotAllowed        // the publisher is not admitted
	Duplicate         // the same carrier on a stamp used here
	DoubleUse         // another carrier on a stamp used here
	Stale             // a sheet below the floor, too old or too young
	Refused           // any other refusal of the verifier's
	WrongNet          // a record for another network than the delivery's
	Type              // a payload type that is not packets
	Sealed            // a sealed batch: nothing on the fabric is
	BadBody           // not packets
	nReasons
)

var reasonNames = [nReasons]string{"ok", "oversize", "malformed", "shape", "sheet_miss", "bad_sheet", "not_allowed",
	"duplicate", "double_use", "stale", "refused", "wrong_network", "type", "sealed", "bad_body"}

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
	// Sheet is the sheet a Miss waits for.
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
	// Sheet and Vout are the stamp it used; Height the sheet's block.
	Sheet   chainhash.Hash
	Vout    uint32
	Packets [][]byte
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
	// is asked before the carrier's signatures are checked, on the
	// record's own claim, and that claim is then proven.
	Admit func(publisher [33]byte, network [32]byte) bool
	// MaxObject bounds an object; zero is stamp.MaxProof.
	MaxObject int
	// MaxSheets bounds the sheets held; zero is DefaultMaxSheets. The
	// oldest goes first; its batches then answer Miss until it is shown
	// again, and the record of stamps used still refuses a second use.
	MaxSheets int
}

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
}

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
	return &Checker{cfg: cfg, p: stamp.Profile(), held: map[chainhash.Hash]*postage.Sheet{}}, nil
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
	s, code, why := c.cfg.Verifier.AddSheet(ctx, proof, c.p)
	if code != verify.Verified {
		r := BadSheet
		if code == verify.RefusedStale {
			r = Stale
		}
		return chainhash.Hash{}, c.refuse(r, "%s: %s", code, why)
	}
	c.hold(s)
	return s.ID(), nil
}

func (c *Checker) hold(s *postage.Sheet) {
	id := s.ID()
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.held[id]; !ok {
		c.order = append(c.order, id)
		c.Counters.Sheets.Add(1)
		if len(c.order) > c.cfg.MaxSheets {
			delete(c.held, c.order[0])
			c.order = c.order[1:]
			c.Counters.Evicted.Add(1)
		}
	}
	c.held[id] = s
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
	c.mu.RLock()
	s := c.held[pk.Sheet]
	c.mu.RUnlock()
	if s == nil {
		// The sheet came with the object: check it, once, and hold it.
		if src := tx.Inputs[0].SourceTransaction; src != nil && src.MerklePath != nil {
			proof, err := src.AtomicBEEF(false)
			if err != nil {
				return nil, c.refuse(BadSheet, "%v", err)
			}
			if _, r := c.AddSheet(ctx, proof); r != nil {
				r.Publisher, r.Claimed = pub, true
				return nil, r
			}
			c.mu.RLock()
			s = c.held[pk.Sheet]
			c.mu.RUnlock()
		}
		if s == nil {
			r := c.refuse(Miss, "sheet %s is not held", pk.Sheet)
			r.Sheet, r.Publisher, r.Claimed = pk.Sheet, pub, true
			return nil, r
		}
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
		}
		return nil, c.refuse(r, "%s: %s", code, why)
	}
	// The stamp is used from here on, whatever the record turns out to be.
	rec, err := record.DecodeBatch(st.Payload)
	if err != nil {
		return nil, c.refuse(Refused, "%v", err)
	}
	switch {
	case rec.Network != network:
		return nil, c.refuse(WrongNet, "the record is for network %x", rec.Network[:8])
	case rec.Type != record.TypeIPPackets:
		return nil, c.refuse(Type, "payload type %d", rec.Type)
	case rec.Suite != record.SuiteNone:
		return nil, c.refuse(Sealed, "suite %d", rec.Suite)
	}
	pkts, err := record.DecodePackets(rec.Body)
	if err != nil {
		return nil, c.refuse(BadBody, "%v", err)
	}
	c.Counters.Accepted.Add(1)
	c.Counters.Packets.Add(uint64(len(pkts)))
	return &Batch{Publisher: rec.Publisher, Network: rec.Network, Seq: rec.Seq, Created: rec.Created,
		Sheet: pk.Sheet, Vout: pk.Vout, Packets: pkts}, nil
}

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
// seen it; without, it names the sheet by txid only.
func Mint(ctx context.Context, w wallet.Interface, originator string, identity [33]byte, st Stamp,
	network [32]byte, seq, created uint64, packets [][]byte, withSheet bool) ([]byte, error) {
	body, err := record.EncodePackets(packets, 0)
	if err != nil {
		return nil, err
	}
	rec := &record.Batch{Publisher: identity, Network: network, Seq: seq, SheetKey: st.Key,
		Type: record.TypeIPPackets, Suite: record.SuiteNone, Body: body, Created: created}
	payload, err := rec.Encode()
	if err != nil {
		return nil, err
	}
	car, err := bcarrier.Mint(ctx, w, originator, stamp.Params(st.Key), payload, st.Sheet, st.Vout)
	if err != nil {
		return nil, fmt.Errorf("fabric: mint: %w", err)
	}
	if withSheet {
		if st.Sheet.MerklePath == nil {
			return nil, errors.New("fabric: the sheet has no Merkle path")
		}
		car.Inputs[0].SourceTransaction = st.Sheet
		return car.AtomicBEEF(false)
	}
	car.Inputs[0].SourceTransaction = nil
	return carrier.BEEFTxidOnly(car)
}
