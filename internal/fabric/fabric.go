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
// Anyone can name a publisher in a record. So nothing is kept in a
// publisher's name, not an object that waits and not a sheet, before the
// publisher's signatures on the carrier are checked (Claim). A batch on a
// sheet that is held needs no such step: its check is the proof.
//
// Nothing on the fabric is sealed: one sender, many receivers, no key
// agreed. A sealed batch is refused here.
package fabric

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	bcarrier "github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/guard"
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
	Unproven           // the publisher the record names did not make this carrier
	nReasons
)

// NReasons is the number of reasons, OK included: the size of an array
// indexed by Reason.
const NReasons = int(nReasons)

var reasonNames = [nReasons]string{"ok", "oversize", "malformed", "shape", "sheet_miss", "bad_sheet", "not_allowed",
	"duplicate", "double_use", "stale", "refused", "wrong_network", "type", "sealed", "bad_body", "unavailable",
	"no_key", "unopened", "closed", "claim"}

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
	// far. Only Claim proves it.
	Publisher [33]byte
	Claimed   bool
	// Claim is set on a Miss, and only there: the publisher proved that it
	// made this carrier, so a caller may keep the object in its name.
	Claim *Claim
	Why   string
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
	// Sealed says the batch came sealed under a period key.
	Sealed bool
}

// Default bounds on the sheets a Checker holds, in all and in bytes as they
// travel (a sheet takes a few times that in memory). One publisher's sheets
// are held to 1/PublisherShare of each.
const (
	DefaultMaxSheets     = 4096
	DefaultMaxSheetBytes = 128 << 20
	PublisherShare       = 4
)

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
	// MaxSheets and MaxSheetBytes bound the sheets held; zero is the
	// default. A publisher at its share (PublisherShare) loses its own
	// oldest; past the whole bound, the publisher that holds the most does.
	// The batches of a sheet dropped answer Miss until it is shown again,
	// and the record of stamps used still refuses a second use.
	MaxSheets     int
	MaxSheetBytes int64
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
	Reorged  atomic.Uint64 // sheets dropped because their block left the chain
	Unasked  atomic.Uint64 // recheck questions the header source did not answer
	Refused  [nReasons]atomic.Uint64
}

// Checker checks version 2 objects. It is safe for concurrent use.
type Checker struct {
	cfg Config
	p   postage.Profile

	Counters Counters

	sheets sheets
	// saveMu holds saves apart; saved is what the last one saw of
	// sheets.changes.
	saveMu sync.Mutex
	saved  uint64

	// bad remembers sheet proofs that were refused, by their hash, so the
	// same bad proof shown again costs a lookup: until the time held, which
	// is short for a Merkle path the headers did not confirm (the header
	// source may be a block behind) and long for any other refusal. It is
	// the proof that is remembered and not the sheet's txid: anyone can put a
	// false Merkle path on a genuine sheet, and the genuine one must still
	// be taken.
	badMu    sync.Mutex
	bad      map[[32]byte]time.Time
	badOrder [][32]byte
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
	if cfg.MaxSheetBytes <= 0 {
		cfg.MaxSheetBytes = DefaultMaxSheetBytes
	}
	if _, ok := cfg.Verifier.Policy.Seen.(*seen); !ok {
		cfg.Verifier.Policy.Seen = &seen{s: cfg.Verifier.Policy.Seen}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Checker{cfg: cfg, p: stamp.Profile(), sheets: newSheets(cfg.MaxSheets, cfg.MaxSheetBytes), bad: map[[32]byte]time.Time{}}, nil
}

// Sync makes the record of stamps used durable.
func (c *Checker) Sync() error { return c.cfg.Verifier.Policy.Seen.Sync() }

// Holds reports whether the sheet is held.
func (c *Checker) Holds(id chainhash.Hash) bool { return c.sheets.get(id) != nil }

func (c *Checker) refuse(r Reason, format string, args ...any) *Refusal {
	c.Counters.Refused[r].Add(1)
	return &Refusal{Reason: r, Why: fmt.Sprintf(format, args...)}
}

// Claim is what a publisher proved of one carrier without its sheet: it
// made the carrier, and signed it over a stamp of this value and lock at
// this output of the sheet. It is made by Check and by LoadSheets alone.
type Claim struct {
	Publisher [33]byte
	// Carrier is the carrier's txid.
	Carrier chainhash.Hash

	sheet chainhash.Hash
	vout  uint32
	value uint64
	lock  []byte
	key   [record.SheetKeySize]byte
}

// on reports whether s is the sheet the claim is on: it has the very stamp
// the publisher signed for. A publisher that names another's sheet is found
// out here, before the sheet is held in its name.
func (cl *Claim) on(s *postage.Sheet) bool {
	if s.ID() != cl.sheet {
		return false
	}
	value, lock, ok := s.Output(cl.vout)
	return ok && value == cl.value && bytes.Equal(lock, cl.lock)
}

// prove proves that the publisher an object names made its carrier.
func (c *Checker) prove(ctx context.Context, o *postage.Object) (*Claim, Reason, string) {
	cl, code, why := c.cfg.Verifier.CheckObjectClaim(ctx, o, c.p)
	switch code {
	case verify.Verified:
	case verify.Error:
		return nil, Unavailable, fmt.Sprintf("%s: %s", code, why)
	default:
		return nil, Unproven, fmt.Sprintf("%s: %s", code, why)
	}
	_, key, err := record.Peek(cl.Payload)
	if err != nil {
		return nil, Unproven, err.Error()
	}
	return &Claim{Publisher: cl.Minter, Carrier: cl.Carrier, sheet: cl.Outpoint.Txid, vout: cl.Outpoint.Index,
		value: cl.Value, lock: cl.Lock, key: key}, OK, ""
}

// AddSheet checks a sheet (Atomic BEEF of the sheet with its Merkle path)
// and holds it. A sheet held already is checked again and replaced. With
// claims, the sheet is held in the name of the first publisher whose claim
// is on it, and refused when none is; without, it is held in nobody's.
func (c *Checker) AddSheet(ctx context.Context, proof []byte, claims ...*Claim) (chainhash.Hash, *Refusal) {
	s, r, why := c.checkSheet(ctx, proof)
	if s == nil {
		return chainhash.Hash{}, c.refuse(r, "%s", why)
	}
	owner := &Claim{}
	if len(claims) > 0 {
		i := slices.IndexFunc(claims, func(cl *Claim) bool { return cl.on(s) })
		if i < 0 {
			return chainhash.Hash{}, c.refuse(BadSheet, "sheet %s has no stamp that a claim on it was signed for", s.ID())
		}
		owner = claims[i]
	}
	c.hold(s, owner, len(proof), anyRoom)
	return s.ID(), nil
}

// checkSheet checks a sheet, or says why not. It holds and counts nothing.
func (c *Checker) checkSheet(ctx context.Context, proof []byte) (*postage.Sheet, Reason, string) {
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
	return s, OK, ""
}

func (c *Checker) hold(s *postage.Sheet, by *Claim, size int, m makeRoom) bool {
	ok, added, evicted := c.sheets.hold(s, by, int64(size), m)
	if added {
		c.Counters.Sheets.Add(1)
	}
	c.Counters.Evicted.Add(uint64(evicted)) //nolint:gosec // a count
	return ok
}

// refused reports whether a sheet proof was refused a moment ago.
func (c *Checker) refused(proof [32]byte) bool {
	c.badMu.Lock()
	defer c.badMu.Unlock()
	until, ok := c.bad[proof]
	return ok && c.cfg.Now().Before(until)
}

// remember notes a refused sheet proof until the time its refusal stands.
func (c *Checker) remember(proof [32]byte, lag bool) {
	d := badFinal
	if lag {
		d = badLag
	}
	c.badMu.Lock()
	defer c.badMu.Unlock()
	if _, ok := c.bad[proof]; !ok {
		c.badOrder = append(c.badOrder, proof)
		if len(c.badOrder) > maxBad {
			delete(c.bad, c.badOrder[0])
			c.badOrder = append(c.badOrder[:0:0], c.badOrder[1:]...)
		}
	}
	c.bad[proof] = c.cfg.Now().Add(d)
}

// takeSheet is the sheet that came with an object: the publisher's claim is
// proven first, then the sheet on its own Merkle path, once, and it is held
// in that publisher's name.
//
// Anyone can show a publisher's old carriers again. One whose stamp was used
// here already moves no other sheet out: its sheet is held only where there
// is room, and where there is none the record of stamps used refuses it
// without a look at the sheet. One whose stamp is never judged (noKey) takes
// the place only of sheets of the same publisher from lower blocks that its
// batches are not on (newerRoom): a publisher at its share has its next
// sheet held before its key comes, and an old carrier shown again moves
// neither a later sheet nor one in use.
func (c *Checker) takeSheet(ctx context.Context, o *postage.Object, noKey bool) (*postage.Sheet, Reason, string) {
	proof, err := o.SheetProof()
	if err != nil {
		return nil, BadSheet, err.Error()
	}
	id := sha256.Sum256(proof)
	if c.refused(id) {
		return nil, BadSheet, fmt.Sprintf("sheet %s was refused a moment ago", o.Sheet)
	}
	by, used := c.cfg.Verifier.Policy.Seen.Lookup(postage.NewOutpoint(o.Sheet, o.Vout))
	cl, r, why := c.prove(ctx, o)
	if cl == nil {
		return nil, r, why
	}
	m := anyRoom
	var height uint32
	switch {
	case used:
		m = onlyRoom
	case noKey:
		m = newerRoom
		if !c.sheets.room(o.Sheet, cl.Publisher, int64(len(proof)), 0, onlyRoom) {
			// The block the sheet says it is in, not proven yet: enough
			// to turn old copies away before a check of the sheet.
			height = claimedHeight(proof)
		}
	}
	if m != anyRoom && !c.sheets.room(o.Sheet, cl.Publisher, int64(len(proof)), height, m) {
		switch {
		case !used:
			return nil, NoKey, "no room for its sheet"
		case by == [32]byte(o.Carrier):
			return nil, Duplicate, "the same carrier was taken here before"
		}
		return nil, DoubleUse, fmt.Sprintf("the stamp was used here by another carrier %s", chainhash.Hash(by))
	}
	s, r, why := c.checkSheet(ctx, proof)
	if s == nil {
		if r != Unavailable {
			c.remember(id, r == BadSheet)
		}
		return nil, r, why
	}
	if !cl.on(s) {
		return nil, BadSheet, "the sheet that came does not have the stamp the carrier is signed for"
	}
	if !c.hold(s, cl, len(proof), m) && m == newerRoom {
		return nil, NoKey, "no room for its sheet"
	}
	return s, OK, ""
}

// claimedHeight is the height a sheet's proof says its block is at, and 0
// when it says none.
func claimedHeight(proof []byte) uint32 {
	_, tx, _, err := guard.ParseBEEF(proof, len(proof))
	if err != nil || tx == nil || tx.MerklePath == nil {
		return 0
	}
	return tx.MerklePath.BlockHeight
}

// missed judges an object whose sheet is neither held nor with it: what the
// record of stamps used already decides is refused, and what is left is a
// Miss with its publisher proven.
func (c *Checker) missed(ctx context.Context, o *postage.Object) (*Claim, Reason, string) {
	by, used := c.cfg.Verifier.Policy.Seen.Lookup(postage.NewOutpoint(o.Sheet, o.Vout))
	if used && by == [32]byte(o.Carrier) {
		return nil, Duplicate, "the same carrier was taken here before"
	}
	cl, r, why := c.prove(ctx, o)
	switch {
	case cl == nil:
		return nil, r, why
	case used:
		return nil, DoubleUse, fmt.Sprintf("the stamp was used here by another carrier %s", chainhash.Hash(by))
	}
	return cl, Miss, fmt.Sprintf("sheet %s is not held", o.Sheet)
}

// Check checks one object delivered under network (the delivery's TopicID)
// and returns its batch. A *Refusal with Reason Miss means the sheet is not
// held: its publisher is proven (Refusal.Claim), the stamp is not judged, and
// the same object may be checked again once the sheet is held.
func (c *Checker) Check(ctx context.Context, obj []byte, network [32]byte) (*Batch, *Refusal) {
	if len(obj) > c.cfg.MaxObject {
		return nil, c.refuse(Oversize, "object of %d bytes", len(obj))
	}
	// Parsed once, under bounds of a carrier and its sheet: what is read here
	// is what is proven below.
	o, err := postage.ParseObject(obj, c.cfg.MaxObject, c.p)
	switch {
	case errors.Is(err, postage.ErrNotCarrier):
		return nil, c.refuse(Shape, "%v", err)
	case err != nil:
		return nil, c.refuse(Malformed, "%v", err)
	}
	pub, _, err := record.Peek(o.Payload)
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
	rec, err := record.DecodeBatch(o.Payload)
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
	s := c.sheets.get(o.Sheet)
	if noKey {
		// The stamp is not looked at and stays unused. A sheet that rides
		// the batch is taken all the same: whoever holds a key, it is proven
		// by its publisher's signatures and its own Merkle path, and it costs
		// this check once a sheet, as it does for a batch that opens. Without
		// it the batches that follow the handover would wait for the next one
		// that carries it. What is wrong with the sheet is not this batch's
		// refusal, and is not counted as one.
		if s == nil && o.HasSheet() {
			_, _, _ = c.takeSheet(ctx, o, true)
		}
		r := c.refuse(NoKey, "no key for %x", rec.KeyRef)
		r.Publisher, r.Claimed = pub, true
		return nil, r
	}
	// The sheet: held, or come with the object and then checked, once, and
	// held.
	if s == nil {
		var cl *Claim
		var r Reason
		var why string
		if o.HasSheet() {
			s, r, why = c.takeSheet(ctx, o, false)
		} else {
			cl, r, why = c.missed(ctx, o)
		}
		if s == nil {
			rf := c.refuse(r, "%s", why)
			rf.Sheet, rf.Publisher, rf.Claimed, rf.Claim = o.Sheet, pub, true, cl
			return nil, rf
		}
	}
	st, code, why := c.cfg.Verifier.CheckObjectOn(ctx, s, o, c.p)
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
		rf.Sheet = o.Sheet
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
			rf.Sheet = o.Sheet
			return nil, rf
		}
		if pkts, err = record.DecodePackets(plain); err != nil {
			rf := c.refuse(BadBody, "%v", err)
			rf.Sheet = o.Sheet
			return nil, rf
		}
	}
	c.sheets.passed(o.Sheet)
	c.Counters.Accepted.Add(1)
	c.Counters.Packets.Add(uint64(len(pkts)))
	return &Batch{Publisher: rec.Publisher, Network: rec.Network, Seq: rec.Seq, Created: rec.Created,
		Sheet: o.Sheet, Vout: o.Vout, Carrier: st.Carrier, Packets: pkts, Sealed: key != nil}, nil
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
