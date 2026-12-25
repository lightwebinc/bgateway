// Package grants is a network's static signed file: the member grants and
// the route records its owner signs. A gateway reads it at start and takes
// from it who may send from which prefix and where each prefix lives.
//
// The file is an envelope around a table. Every map is deterministic CBOR
// (bcommon cbor) with unsigned integer keys, read through bcommon record;
// docs/site.md gives each field with its number and its ranges.
//
//	envelope "gwf" 0x01: kind, body, signer, signature
//	table    "gwt" 0x01: network, sequence, issued, expiry, grants, routes
//	grant    "gwg" 0x01: one member's authority over prefixes
//	route    "gwo" 0x01: where one gateway's prefixes live
//
// The signature is the signer's key under [1, "ip gateway"], key id "grants",
// counterparty anyone, over SHA-256 of the envelope magic, the kind as two
// bytes big-endian and the body. Anyone derives that key from the signer's
// identity key; Verify takes the signer only when it is the network's
// owner, which the provable topic's ownership proof names.
//
// Keys above a map's last defined key and below 64 are kept and ignored. A
// key of 64 or above that this reader does not know refuses the file, so a
// field a gateway must obey can be added later. Every list is in ascending
// order of its elements' encodings, with no duplicates: one set has one
// encoding.
package grants

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net/netip"
	"sort"
	"time"

	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/cbor"
	"github.com/lightwebinc/bcommon/chaintoken"
	"github.com/lightwebinc/bcommon/guard"
	"github.com/lightwebinc/bcommon/pushdrop"
	"github.com/lightwebinc/bcommon/record"

	"github.com/lightwebinc/bgateway/internal/tags"
)

// Magics, key 0 of each record.
const (
	MagicFile  = "gwf\x01"
	MagicTable = "gwt\x01"
	MagicGrant = "gwg\x01"
	MagicRoute = "gwo\x01"
)

// KeyID is the key id of the key that signs an envelope.
const KeyID = "grants"

// Bounds. A file that exceeds any of them is refused, by Sign and by Verify
// alike.
const (
	MaxFile      = 1 << 20
	MaxGrants    = 1024
	MaxRoutes    = 1024
	MaxPrefixes  = 64
	MaxLocators  = 16
	MaxTags      = 32
	MaxTag       = 32
	MaxAuthority = 8
	MaxEvidence  = 4096
	MaxSite      = 32
	MaxTerms     = 1024
	MaxEndpoint  = 255
	// MaxSignature bounds a DER signature.
	MaxSignature = 72
	// MaxIgnorableKey is the highest key a reader may ignore.
	MaxIgnorableKey = 63
	// Skew is how far ahead of this gateway's clock a table may be issued.
	Skew = 5 * time.Minute
)

// Numbered values. Each numbered field is one byte with the same ranges:
// 0 and 255 reserved, 1 to 127 assigned by the document, 128 to 191 first
// come first served, 192 to 254 private or experimental use. A value above
// 255 refuses the file. A value in range that this reader does not know is
// not an error: the entry it marks grants or reaches nothing here.
const (
	// Envelope kinds.
	KindTable uint8 = 1 // a table of grants and routes, signed by the owner
	KindGrant uint8 = 2 // one grant, signed by the owner (not read yet)
	KindRoute uint8 = 3 // one route record, signed by its gateway (not read yet)

	// Address families: the Internet's address family numbers.
	FamilyIPv4 uint8 = 1
	FamilyIPv6 uint8 = 2

	// Roles of a member.
	RoleGateway uint8 = 1 // signs batches from, and holds routes for, its prefixes

	// Evidence kinds of prefix authority.
	EvidenceGrant       uint8 = 1 // a member grant signed by the network's owner
	EvidenceAttestation uint8 = 2 // a registry attestation over key, prefixes and AS number
	EvidenceOrigin      uint8 = 3 // agreement with a validated route origin authorization

	// Locator transports.
	TransportLink uint8 = 1 // the sealed unicast link, a TCP stream
)

// DefaultPreference is a route's preference when its writer has no reason
// to choose another.
const DefaultPreference = 100

// Errors.
var (
	// ErrField is a field outside its rule.
	ErrField = errors.New("grants: invalid field")
	// ErrCritical is a key of 64 or above this reader does not know.
	ErrCritical = errors.New("grants: unknown key that must be understood")
	// ErrKind is an envelope of a kind this reader does not take.
	ErrKind = errors.New("grants: not a table")
	// ErrSigner is a file signed by another key than the network's owner.
	ErrSigner = errors.New("grants: not signed by the network's owner")
	// ErrSignature is a signature that does not verify.
	ErrSignature = errors.New("grants: bad signature")
	// ErrNetwork is a record for another network.
	ErrNetwork = errors.New("grants: another network's record")
	// ErrExpired is a table past its expiry, or issued ahead of the clock.
	ErrExpired = errors.New("grants: the table is not current")
	// ErrSequence is a table older than one this gateway has taken.
	ErrSequence = errors.New("grants: a lower sequence than the last one taken")
	// ErrAuthority is a route with a prefix no grant of the file covers.
	ErrAuthority = errors.New("grants: a route without prefix authority")
	// ErrSite: a route names a site its grant does not (bvpc vrec.ErrSite).
	ErrSite = errors.New("grants: a route in a site its grant does not name")
)

// Prefix is one prefix of either family. MaxLen is read in a grant only:
// the longest prefix inside it a route may name.
type Prefix struct {
	netip.Prefix
	MaxLen int
	Extra  cbor.Map
}

// Grant is a member grant: the owner's word that Member may use Prefixes.
type Grant struct {
	Network  [32]byte
	Member   [33]byte
	Prefixes []Prefix
	Role     uint8
	// Evidence names the kind of authority; EvidenceData is its bytes,
	// empty for an owner's grant.
	Evidence     uint8
	EvidenceData []byte
	// AS is the member's AS number; HasAS says whether it is given.
	AS       uint32
	HasAS    bool
	Expiry   uint64 // unix seconds
	Sequence uint64
	// Site is the site the member's gateway belongs to: a route of its may
	// name only this site, and with none, no site. Empty is none.
	Site  []byte
	Extra cbor.Map
}

// Locator is one outer address a gateway is reached at.
type Locator struct {
	Addr netip.AddrPort
	// Priority orders locators, lowest first; Weight shares load among
	// those of one priority.
	Priority  uint8
	Weight    uint8
	Transport uint8
	// Via, when not zero, makes this a via locator (key 7): the gateway is
	// reached through the transit station with this key, at Addr, which is
	// the station's address and never the gateway's own.
	Via   [33]byte
	Extra cbor.Map
}

// HasVia reports whether the locator is a via locator.
func (l Locator) HasVia() bool { return l.Via != [33]byte{} }

// Authority is one piece of evidence a route shows for its prefixes.
type Authority struct {
	Kind     uint8
	Evidence []byte
	Extra    cbor.Map
}

// Terms are a gateway's door terms and channel endpoint.
type Terms struct {
	Door     []byte
	Endpoint string
	Extra    cbor.Map
}

// Route is a route record: Gateway reaches Prefixes at Locators.
type Route struct {
	Network  [32]byte
	Gateway  [33]byte
	Prefixes []Prefix
	Locators []Locator
	// OriginAS is the AS the prefixes originate in; HasOriginAS says
	// whether it is given.
	OriginAS    uint32
	HasOriginAS bool
	// Site names the site this gateway serves; gateways of one site share
	// it. Empty is none.
	Site []byte
	// Preference orders gateways for one prefix, highest first.
	Preference uint32
	Tags       [][]byte
	Authority  []Authority
	Terms      *Terms
	Expiry     uint64 // unix seconds
	Sequence   uint64
	Extra      cbor.Map
}

// Table is a network's grants and routes.
type Table struct {
	Network  [32]byte
	Sequence uint64
	Issued   uint64 // unix seconds
	Expiry   uint64 // unix seconds
	Grants   []Grant
	Routes   []Route
	Extra    cbor.Map
}

// Derivation is the signing key's derivation: counterparty anyone, so
// anyone recomputes the key from the signer's identity key.
func Derivation() pushdrop.Derivation {
	return pushdrop.Derivation{Protocol: tags.Protocol, KeyID: KeyID}
}

func kv(k uint64, v cbor.Value) cbor.Pair { return cbor.Pair{Key: k, Val: v} }

func famOf(a netip.Addr) uint8 {
	if a.Is4() {
		return FamilyIPv4
	}
	return FamilyIPv6
}

// checkPrefix holds a prefix to its form: a plain address of its family,
// masked.
func checkPrefix(p netip.Prefix) error {
	if !p.IsValid() || p.Addr().Is4In6() || p.Addr().Zone() != "" || p.Masked() != p {
		return fmt.Errorf("%w: %v is not a masked prefix", ErrField, p)
	}
	return nil
}

func (p Prefix) value(grant bool) (cbor.Value, error) {
	if err := checkPrefix(p.Prefix); err != nil {
		return nil, err
	}
	m := cbor.Map{kv(1, uint64(famOf(p.Addr()))), kv(2, p.Addr().AsSlice()[:(p.Bits()+7)/8]), kv(3, uint64(p.Bits()))} //nolint:gosec // 0 to 128
	if grant {
		if p.MaxLen < p.Bits() || p.MaxLen > p.Addr().BitLen() {
			return nil, fmt.Errorf("%w: maximum length %d of %v", ErrField, p.MaxLen, p.Prefix)
		}
		m = append(m, kv(4, uint64(p.MaxLen))) //nolint:gosec // bounded above
	} else if p.MaxLen != 0 {
		return nil, fmt.Errorf("%w: a route's prefix has no maximum length", ErrField)
	}
	return withExtra(m, p.Extra, 4)
}

// withExtra adds the kept pairs, which must sit above last and below 64.
func withExtra(m, extra cbor.Map, last uint64) (cbor.Map, error) {
	if err := record.CheckExtra(extra, last, len(m)); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrField, err)
	}
	for _, p := range extra {
		if k, _ := p.Key.(uint64); k > MaxIgnorableKey {
			return nil, fmt.Errorf("%w: key %d", ErrCritical, k)
		}
	}
	return append(m, extra...), nil
}

// list encodes n elements and returns them in ascending order of their
// encodings, refusing a duplicate.
func list(n, maxN int, what string, at func(i int) (cbor.Value, error)) ([]cbor.Value, error) {
	if n > maxN {
		return nil, fmt.Errorf("%w: %d %s, at most %d", ErrField, n, what, maxN)
	}
	type el struct {
		v cbor.Value
		b []byte
	}
	els := make([]el, n)
	for i := range els {
		v, err := at(i)
		if err != nil {
			return nil, err
		}
		b, err := cbor.Encode(v)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrField, err)
		}
		els[i] = el{v, b}
	}
	sort.Slice(els, func(i, j int) bool { return bytes.Compare(els[i].b, els[j].b) < 0 })
	out := make([]cbor.Value, n)
	for i := range els {
		if i > 0 && bytes.Equal(els[i-1].b, els[i].b) {
			return nil, fmt.Errorf("%w: the same %s twice", ErrField, what)
		}
		out[i] = els[i].v
	}
	return out, nil
}

func prefixList(ps []Prefix, grant bool) ([]cbor.Value, error) {
	if len(ps) == 0 {
		return nil, fmt.Errorf("%w: no prefix", ErrField)
	}
	return list(len(ps), MaxPrefixes, "prefixes", func(i int) (cbor.Value, error) { return ps[i].value(grant) })
}

func checkKey(k [33]byte, what string) error {
	if _, err := guard.ParsePubKey(k[:]); err != nil {
		return fmt.Errorf("%w: %s: %w", ErrField, what, err)
	}
	return nil
}

func (g *Grant) value() (cbor.Value, error) {
	if err := checkKey(g.Member, "member"); err != nil {
		return nil, err
	}
	ps, err := prefixList(g.Prefixes, true)
	if err != nil {
		return nil, err
	}
	switch {
	case g.Role == 0 || g.Role == 255, g.Evidence == 0 || g.Evidence == 255:
		return nil, fmt.Errorf("%w: a reserved role or evidence kind", ErrField)
	case len(g.EvidenceData) > MaxEvidence:
		return nil, fmt.Errorf("%w: evidence of %d bytes", ErrField, len(g.EvidenceData))
	case g.Expiry == 0 || g.Sequence == 0:
		return nil, fmt.Errorf("%w: a grant needs an expiry and a sequence", ErrField)
	case !g.HasAS && g.AS != 0:
		return nil, fmt.Errorf("%w: an AS number that is not marked as given", ErrField)
	case len(g.Site) > MaxSite:
		return nil, fmt.Errorf("%w: a site of %d bytes", ErrField, len(g.Site))
	}
	m := cbor.Map{kv(0, []byte(MagicGrant)), kv(1, g.Network[:]), kv(2, g.Member[:]), kv(3, ps),
		kv(4, uint64(g.Role)), kv(5, uint64(g.Evidence)), kv(6, bytes.Clone(nonNil(g.EvidenceData))),
		kv(8, g.Expiry), kv(9, g.Sequence)}
	if g.HasAS {
		m = append(m, kv(7, uint64(g.AS)))
	}
	if len(g.Site) > 0 {
		m = append(m, kv(10, bytes.Clone(g.Site)))
	}
	return withExtra(m, g.Extra, 10)
}

func nonNil(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}

// value encodes a locator of the route of gateway self.
func (l Locator) value(self [33]byte) (cbor.Value, error) {
	a := l.Addr.Addr()
	switch {
	case !l.Addr.IsValid() || a.Is4In6() || a.Zone() != "" || l.Addr.Port() == 0:
		return nil, fmt.Errorf("%w: locator %v", ErrField, l.Addr)
	case l.Transport == 0 || l.Transport == 255:
		return nil, fmt.Errorf("%w: a reserved transport", ErrField)
	}
	m := cbor.Map{kv(1, uint64(famOf(a))), kv(2, a.AsSlice()), kv(3, uint64(l.Addr.Port())),
		kv(4, uint64(l.Priority)), kv(5, uint64(l.Weight)), kv(6, uint64(l.Transport))}
	if l.HasVia() {
		if err := checkVia(l.Via, self); err != nil {
			return nil, err
		}
		m = append(m, kv(7, bytes.Clone(l.Via[:])))
	}
	return withExtra(m, l.Extra, 7)
}

// checkVia holds a via key: a valid key, and not the route's own gateway.
func checkVia(via, self [33]byte) error {
	if err := checkKey(via, "via"); err != nil {
		return err
	}
	if via == self {
		return fmt.Errorf("%w: a via key that is the route's own gateway", ErrField)
	}
	return nil
}

func (r *Route) value() (cbor.Value, error) {
	if err := checkKey(r.Gateway, "gateway"); err != nil {
		return nil, err
	}
	ps, err := prefixList(r.Prefixes, false)
	if err != nil {
		return nil, err
	}
	if len(r.Locators) == 0 || len(r.Authority) == 0 {
		return nil, fmt.Errorf("%w: a route needs a locator and an authority", ErrField)
	}
	ls, err := list(len(r.Locators), MaxLocators, "locators", func(i int) (cbor.Value, error) { return r.Locators[i].value(r.Gateway) })
	if err != nil {
		return nil, err
	}
	ts, err := list(len(r.Tags), MaxTags, "tags", func(i int) (cbor.Value, error) {
		if n := len(r.Tags[i]); n == 0 || n > MaxTag {
			return nil, fmt.Errorf("%w: a tag of %d bytes", ErrField, n)
		}
		return bytes.Clone(r.Tags[i]), nil
	})
	if err != nil {
		return nil, err
	}
	as, err := list(len(r.Authority), MaxAuthority, "authorities", func(i int) (cbor.Value, error) {
		a := r.Authority[i]
		if a.Kind == 0 || a.Kind == 255 || len(a.Evidence) > MaxEvidence {
			return nil, fmt.Errorf("%w: authority kind %d with %d bytes", ErrField, a.Kind, len(a.Evidence))
		}
		return withExtra(cbor.Map{kv(1, uint64(a.Kind)), kv(2, bytes.Clone(nonNil(a.Evidence)))}, a.Extra, 2)
	})
	if err != nil {
		return nil, err
	}
	switch {
	case len(r.Site) > MaxSite:
		return nil, fmt.Errorf("%w: a site of %d bytes", ErrField, len(r.Site))
	case r.Expiry == 0 || r.Sequence == 0:
		return nil, fmt.Errorf("%w: a route needs an expiry and a sequence", ErrField)
	case !r.HasOriginAS && r.OriginAS != 0:
		return nil, fmt.Errorf("%w: an origin AS that is not marked as given", ErrField)
	}
	m := cbor.Map{kv(0, []byte(MagicRoute)), kv(1, r.Network[:]), kv(2, r.Gateway[:]), kv(3, ps), kv(4, ls),
		kv(7, uint64(r.Preference)), kv(8, ts), kv(9, as), kv(11, r.Expiry), kv(12, r.Sequence)}
	if r.HasOriginAS {
		m = append(m, kv(5, uint64(r.OriginAS)))
	}
	if len(r.Site) > 0 {
		m = append(m, kv(6, bytes.Clone(r.Site)))
	}
	if t := r.Terms; t != nil {
		if len(t.Door) > MaxTerms || len(t.Endpoint) > MaxEndpoint {
			return nil, fmt.Errorf("%w: terms too long", ErrField)
		}
		tm, err := withExtra(cbor.Map{kv(1, bytes.Clone(nonNil(t.Door))), kv(2, t.Endpoint)}, t.Extra, 2)
		if err != nil {
			return nil, err
		}
		m = append(m, kv(10, tm))
	}
	return withExtra(m, r.Extra, 12)
}

// Encode writes the table: an envelope's body.
func (t *Table) Encode() ([]byte, error) {
	if t.Sequence == 0 || t.Expiry <= t.Issued {
		return nil, fmt.Errorf("%w: a table needs a sequence, and an expiry after its issue", ErrField)
	}
	gs, err := list(len(t.Grants), MaxGrants, "grants", func(i int) (cbor.Value, error) {
		if t.Grants[i].Network != t.Network {
			return nil, ErrNetwork
		}
		return t.Grants[i].value()
	})
	if err != nil {
		return nil, err
	}
	rs, err := list(len(t.Routes), MaxRoutes, "routes", func(i int) (cbor.Value, error) {
		if t.Routes[i].Network != t.Network {
			return nil, ErrNetwork
		}
		return t.Routes[i].value()
	})
	if err != nil {
		return nil, err
	}
	m, err := withExtra(cbor.Map{kv(0, []byte(MagicTable)), kv(1, t.Network[:]), kv(2, t.Sequence), kv(3, t.Issued),
		kv(4, t.Expiry), kv(5, gs), kv(6, rs)}, t.Extra, 6)
	if err != nil {
		return nil, err
	}
	b, err := record.Encode(m, nil, MaxFile)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrField, err)
	}
	return b, nil
}

// message is what an envelope's signature covers.
func message(kind uint8, body []byte) []byte {
	m := make([]byte, 0, len(MagicFile)+2+len(body))
	m = append(m, MagicFile...)
	m = binary.BigEndian.AppendUint16(m, uint16(kind))
	return append(m, body...)
}

// Sign writes the static file of t, signed by the wallet's identity: the
// network's owner. It checks what it wrote as a reader would, short of the
// clock.
func Sign(ctx context.Context, w wallet.Interface, originator string, t *Table) ([]byte, error) {
	if w == nil {
		return nil, fmt.Errorf("%w: no wallet", ErrField)
	}
	body, err := t.Encode()
	if err != nil {
		return nil, err
	}
	d := Derivation()
	res, err := w.CreateSignature(ctx, wallet.CreateSignatureArgs{
		EncryptionArgs: wallet.EncryptionArgs{ProtocolID: d.Protocol, KeyID: d.KeyID, Counterparty: d.Party()},
		Data:           message(KindTable, body),
	}, originator)
	if err != nil {
		return nil, err
	}
	if res == nil || res.Signature == nil {
		return nil, fmt.Errorf("%w: the wallet returned no signature", ErrSignature)
	}
	id, err := w.GetPublicKey(ctx, wallet.GetPublicKeyArgs{IdentityKey: true}, originator)
	if err != nil {
		return nil, err
	}
	file, err := record.Encode(cbor.Map{kv(0, []byte(MagicFile)), kv(1, uint64(KindTable)), kv(2, body),
		kv(3, id.PublicKey.Compressed()), kv(4, res.Signature.Serialize())}, nil, MaxFile)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrField, err)
	}
	var owner [33]byte
	copy(owner[:], id.PublicKey.Compressed())
	if _, err := Verify(file, owner, t.Network, time.Unix(int64(min(t.Issued, 1<<62)), 0), 0); err != nil { //nolint:gosec // bounded
		return nil, fmt.Errorf("grants: the file just signed does not verify: %w", err)
	}
	return file, nil
}

// Envelope is a file's outside: who signed which body. Nothing in it is
// checked beyond its form until Verify.
type Envelope struct {
	Kind      uint8
	Body      []byte
	Signer    [33]byte
	Signature []byte
}

// Open reads a file's envelope and checks its signature under its own
// signer. It does not say the signer is anyone's owner: Verify does.
func Open(file []byte) (*Envelope, error) {
	f, err := record.Decode(file, MaxFile, 4, []byte(MagicFile))
	if err != nil {
		return nil, err
	}
	// The signature covers the kind and the body, and nothing else of the
	// envelope: a key it does not know is one nobody signed.
	for _, e := range f.Extra {
		return nil, fmt.Errorf("%w: envelope key %v", ErrCritical, e.Key)
	}
	kind, err := f.Uint(1, 1, 254)
	if err != nil {
		return nil, err
	}
	body, err := f.BytesRange(2, 1, MaxFile)
	if err != nil {
		return nil, err
	}
	signer, err := f.BytesN(3, 33)
	if err != nil {
		return nil, err
	}
	sig, err := f.BytesRange(4, 8, MaxSignature)
	if err != nil {
		return nil, err
	}
	e := &Envelope{Kind: uint8(kind), Body: body, Signature: sig} //nolint:gosec // 1 to 254
	copy(e.Signer[:], signer)
	id, err := guard.ParsePubKey(signer)
	if err != nil {
		return nil, fmt.Errorf("%w: signer: %w", ErrField, err)
	}
	key, err := Derivation().ExpectedLockingKey(id)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrSignature, err)
	}
	if !chaintoken.VerifyField(key, message(e.Kind, body), sig) {
		return nil, ErrSignature
	}
	return e, nil
}

// Verify reads a network's static file and returns its table. In this
// order, stopping at the first failure: the size; the envelope's form; the
// signature under the signer's key; the signer is owner; the kind is a
// table; the table's form, and every grant's and route's; every record
// names network; the table is issued no later than Skew ahead of now and
// not expired (the expiry has no slack); no grant by evidence kind 1 carries
// evidence bytes; its sequence is at least minSequence; every prefix of every
// route lies inside a prefix an owner's grant (evidence kind 1, role
// gateway) of the file gives that route's gateway, no longer than the
// grant's maximum length, and the route shows evidence kind 1; and the
// route names the site of that grant, or neither names one (ErrSite).
//
// Expired grants and routes do not refuse the file: they grant and reach
// nothing (Grant.Expiry, Route.Expiry), which the caller holds them to.
func Verify(file []byte, owner [33]byte, network [32]byte, now time.Time, minSequence uint64) (*Table, error) {
	e, err := Open(file)
	if err != nil {
		return nil, err
	}
	if e.Signer != owner {
		return nil, fmt.Errorf("%w: signed by %x", ErrSigner, e.Signer)
	}
	if e.Kind != KindTable {
		return nil, fmt.Errorf("%w: envelope kind %d", ErrKind, e.Kind)
	}
	t, err := DecodeTable(e.Body)
	if err != nil {
		return nil, err
	}
	if t.Network != network {
		return nil, fmt.Errorf("%w: the table is for %x", ErrNetwork, t.Network[:8])
	}
	at := uint64(max(now.Unix(), 0)) //nolint:gosec // not negative
	switch {
	case t.Issued > at+uint64(Skew/time.Second):
		return nil, fmt.Errorf("%w: issued at %d, ahead of the clock", ErrExpired, t.Issued)
	case at >= t.Expiry:
		return nil, fmt.Errorf("%w: expired at %d", ErrExpired, t.Expiry)
	case t.Sequence < minSequence:
		return nil, fmt.Errorf("%w: %d, below %d", ErrSequence, t.Sequence, minSequence)
	}
	for i := range t.Grants {
		if g := &t.Grants[i]; g.Evidence == EvidenceGrant && len(g.EvidenceData) != 0 {
			return nil, fmt.Errorf("%w: a grant by evidence kind 1 carries no bytes: the owner's signature on the table is the evidence", ErrField)
		}
	}
	for i := range t.Routes {
		if err := t.covered(&t.Routes[i]); err != nil {
			return nil, err
		}
	}
	return t, nil
}

// Covers reports whether the grant gives its member authority, as an
// owner's grant to a gateway, over a prefix: inside one of the grant's and
// no longer than that one's maximum length.
func (g *Grant) Covers(p netip.Prefix) bool {
	if g.Role != RoleGateway || g.Evidence != EvidenceGrant {
		return false
	}
	for _, gp := range g.Prefixes {
		if gp.Addr().BitLen() == p.Addr().BitLen() && gp.Bits() <= p.Bits() && p.Bits() <= gp.MaxLen && gp.Contains(p.Addr()) {
			return true
		}
	}
	return false
}

// Holds reports whether the grant lets its member send from src: a gateway
// by an owner's grant, with src inside one of the grant's prefixes.
func (g *Grant) Holds(src netip.Addr) bool {
	if g.Role != RoleGateway || g.Evidence != EvidenceGrant {
		return false
	}
	for _, gp := range g.Prefixes {
		if gp.Contains(src) {
			return true
		}
	}
	return false
}

func (t *Table) covered(r *Route) error {
	owned := false
	for _, a := range r.Authority {
		if a.Kind == EvidenceGrant {
			if len(a.Evidence) != 0 {
				return fmt.Errorf("%w: evidence kind 1 carries no bytes in a table: the grant is in it", ErrField)
			}
			owned = true
		}
	}
	if !owned {
		return fmt.Errorf("%w: gateway %x shows no evidence of kind 1", ErrAuthority, r.Gateway[:8])
	}
	for _, p := range r.Prefixes {
		var other *Grant
		ok := false
		for i := range t.Grants {
			if g := &t.Grants[i]; g.Member == r.Gateway && g.Covers(p.Prefix) {
				if bytes.Equal(g.Site, r.Site) {
					ok = true
					break
				}
				other = g
			}
		}
		switch {
		case ok:
		case other != nil:
			// The same rule as bvpc's: the route's site is its grant's, or
			// neither names one.
			return fmt.Errorf("%w: the route of %x names the site %q and its grant names %q", ErrSite, r.Gateway[:8], r.Site, other.Site)
		default:
			return fmt.Errorf("%w: no grant gives %x the prefix %v", ErrAuthority, r.Gateway[:8], p.Prefix)
		}
	}
	return nil
}
