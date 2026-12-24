package grants

import (
	"bytes"
	"fmt"
	"math"
	"net/netip"

	"github.com/lightwebinc/bcommon/cbor"
	"github.com/lightwebinc/bcommon/record"
)

// critical refuses a kept key of 64 or above.
func critical(f *record.Fields) error {
	for _, p := range f.Extra {
		if k, _ := p.Key.(uint64); k > MaxIgnorableKey {
			return fmt.Errorf("%w: key %d", ErrCritical, k)
		}
	}
	return nil
}

// sub reads a nested map with keys up to last.
func sub(v cbor.Value, last uint64) (*record.Fields, error) {
	m, ok := v.(cbor.Map)
	if !ok {
		return nil, fmt.Errorf("%w: not a map", record.ErrType)
	}
	if len(m) > record.MaxKeys {
		return nil, fmt.Errorf("%w: a map of %d entries", record.ErrTooLarge, len(m))
	}
	f, err := record.Split(m, last)
	if err != nil {
		return nil, err
	}
	return f, critical(f)
}

// plain reads a nested map that has no magic: key 0 is not one of its keys.
func plain(v cbor.Value, last uint64) (*record.Fields, error) {
	f, err := sub(v, last)
	if err == nil && f.Has(0) {
		return nil, fmt.Errorf("%w: key 0 in a map with no magic", ErrField)
	}
	return f, err
}

// ascending holds a list to ascending order of its elements' encodings,
// with no duplicates.
func ascending(vs []cbor.Value) error {
	var prev []byte
	for i, v := range vs {
		b, err := cbor.Encode(v)
		if err != nil {
			return fmt.Errorf("%w: %w", record.ErrList, err)
		}
		if i > 0 && bytes.Compare(prev, b) >= 0 {
			return fmt.Errorf("%w: not distinct and ascending", record.ErrList)
		}
		prev = b
	}
	return nil
}

// array reads key k as a list of lo to hi elements in ascending order.
func array(f *record.Fields, k uint64, lo, hi int) ([]cbor.Value, error) {
	vs, err := f.Array(k, hi)
	if err != nil {
		return nil, err
	}
	if len(vs) < lo {
		return nil, fmt.Errorf("%w: key %d holds %d elements, at least %d", record.ErrList, k, len(vs), lo)
	}
	return vs, ascending(vs)
}

func decodePrefix(v cbor.Value, grant bool) (Prefix, error) {
	var p Prefix
	f, err := plain(v, 4)
	if err != nil {
		return p, err
	}
	fam, err := f.Uint(1, uint64(FamilyIPv4), uint64(FamilyIPv6))
	if err != nil {
		return p, err
	}
	size := 4
	if fam == uint64(FamilyIPv6) {
		size = 16
	}
	n, err := f.Uint(3, 0, uint64(size*8)) //nolint:gosec // 32 or 128
	if err != nil {
		return p, err
	}
	raw, err := f.BytesN(2, (int(n)+7)/8) //nolint:gosec // at most 128
	if err != nil {
		return p, err
	}
	full := make([]byte, size)
	copy(full, raw)
	a, _ := netip.AddrFromSlice(full)
	if a.Is4In6() {
		// An IPv4 prefix has one form, family 1: the encoder writes no other.
		return p, fmt.Errorf("%w: an IPv4-mapped prefix under family 2", ErrField)
	}
	p.Prefix = netip.PrefixFrom(a, int(n)) //nolint:gosec // at most 128
	if p.Masked() != p.Prefix {
		return p, fmt.Errorf("%w: bits set past the prefix length", ErrField)
	}
	switch {
	case grant:
		ml, err := f.Uint(4, n, uint64(size*8)) //nolint:gosec // 32 or 128
		if err != nil {
			return p, err
		}
		p.MaxLen = int(ml) //nolint:gosec // at most 128
	case f.Has(4):
		return p, fmt.Errorf("%w: a route's prefix has no maximum length", ErrField)
	}
	p.Extra = f.Extra
	return p, nil
}

func decodePrefixes(f *record.Fields, k uint64, grant bool) ([]Prefix, error) {
	vs, err := array(f, k, 1, MaxPrefixes)
	if err != nil {
		return nil, err
	}
	out := make([]Prefix, len(vs))
	for i, v := range vs {
		if out[i], err = decodePrefix(v, grant); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func key33(f *record.Fields, k uint64, what string) ([33]byte, error) {
	var out [33]byte
	b, err := f.BytesN(k, 33)
	if err != nil {
		return out, err
	}
	copy(out[:], b)
	return out, checkKey(out, what)
}

func network(f *record.Fields) ([32]byte, error) {
	var out [32]byte
	b, err := f.BytesN(1, 32)
	copy(out[:], b)
	return out, err
}

// optional reads an unsigned key that may be absent.
func optional(f *record.Fields, k, hi uint64) (uint64, bool, error) {
	if !f.Has(k) {
		return 0, false, nil
	}
	v, err := f.Uint(k, 0, hi)
	return v, true, err
}

func decodeGrant(v cbor.Value) (Grant, error) {
	var g Grant
	f, err := sub(v, 10)
	if err != nil {
		return g, err
	}
	if err := f.CheckMagic([]byte(MagicGrant)); err != nil {
		return g, err
	}
	if g.Network, err = network(f); err != nil {
		return g, err
	}
	if g.Member, err = key33(f, 2, "member"); err != nil {
		return g, err
	}
	if g.Prefixes, err = decodePrefixes(f, 3, true); err != nil {
		return g, err
	}
	role, err := f.Uint(4, 1, 254)
	if err != nil {
		return g, err
	}
	ev, err := f.Uint(5, 1, 254)
	if err != nil {
		return g, err
	}
	if g.EvidenceData, err = f.BytesRange(6, 0, MaxEvidence); err != nil {
		return g, err
	}
	as, has, err := optional(f, 7, math.MaxUint32)
	if err != nil {
		return g, err
	}
	if g.Expiry, err = f.Uint(8, 1, math.MaxUint64); err != nil {
		return g, err
	}
	if g.Sequence, err = f.Uint(9, 1, math.MaxUint64); err != nil {
		return g, err
	}
	if f.Has(10) {
		if g.Site, err = f.BytesRange(10, 1, MaxSite); err != nil {
			return g, err
		}
	}
	g.Role, g.Evidence, g.AS, g.HasAS, g.Extra = uint8(role), uint8(ev), uint32(as), has, f.Extra //nolint:gosec // bounded above
	return g, nil
}

// decodeLocator reads a locator of the route of gateway self.
func decodeLocator(v cbor.Value, self [33]byte) (Locator, error) {
	var l Locator
	f, err := plain(v, 7)
	if err != nil {
		return l, err
	}
	fam, err := f.Uint(1, uint64(FamilyIPv4), uint64(FamilyIPv6))
	if err != nil {
		return l, err
	}
	size := 4
	if fam == uint64(FamilyIPv6) {
		size = 16
	}
	raw, err := f.BytesN(2, size)
	if err != nil {
		return l, err
	}
	a, _ := netip.AddrFromSlice(raw)
	if a.Is4In6() {
		return l, fmt.Errorf("%w: an IPv4 address written as IPv6", ErrField)
	}
	port, err := f.Uint(3, 1, math.MaxUint16)
	if err != nil {
		return l, err
	}
	pri, err := f.Uint(4, 0, 255)
	if err != nil {
		return l, err
	}
	w, err := f.Uint(5, 0, 255)
	if err != nil {
		return l, err
	}
	tr, err := f.Uint(6, 1, 254)
	if err != nil {
		return l, err
	}
	l = Locator{Addr: netip.AddrPortFrom(a, uint16(port)), Priority: uint8(pri), Weight: uint8(w), //nolint:gosec // bounded above
		Transport: uint8(tr), Extra: f.Extra} //nolint:gosec // bounded above
	if f.Has(7) {
		if l.Via, err = key33(f, 7, "via"); err != nil {
			return l, err
		}
		if err := checkVia(l.Via, self); err != nil {
			return l, err
		}
	}
	return l, nil
}

func decodeRoute(v cbor.Value) (Route, error) {
	var r Route
	f, err := sub(v, 12)
	if err != nil {
		return r, err
	}
	if err := f.CheckMagic([]byte(MagicRoute)); err != nil {
		return r, err
	}
	if r.Network, err = network(f); err != nil {
		return r, err
	}
	if r.Gateway, err = key33(f, 2, "gateway"); err != nil {
		return r, err
	}
	if r.Prefixes, err = decodePrefixes(f, 3, false); err != nil {
		return r, err
	}
	ls, err := array(f, 4, 1, MaxLocators)
	if err != nil {
		return r, err
	}
	r.Locators = make([]Locator, len(ls))
	for i, v := range ls {
		if r.Locators[i], err = decodeLocator(v, r.Gateway); err != nil {
			return r, err
		}
	}
	as, has, err := optional(f, 5, math.MaxUint32)
	if err != nil {
		return r, err
	}
	r.OriginAS, r.HasOriginAS = uint32(as), has //nolint:gosec // bounded above
	if f.Has(6) {
		if r.Site, err = f.BytesRange(6, 1, MaxSite); err != nil {
			return r, err
		}
	}
	pref, err := f.Uint(7, 0, math.MaxUint32)
	if err != nil {
		return r, err
	}
	r.Preference = uint32(pref) //nolint:gosec // bounded above
	ts, err := array(f, 8, 0, MaxTags)
	if err != nil {
		return r, err
	}
	for _, v := range ts {
		b, ok := v.([]byte)
		if !ok || len(b) == 0 || len(b) > MaxTag {
			return r, fmt.Errorf("%w: a tag is 1 to %d bytes", ErrField, MaxTag)
		}
		r.Tags = append(r.Tags, b)
	}
	as2, err := array(f, 9, 1, MaxAuthority)
	if err != nil {
		return r, err
	}
	for _, v := range as2 {
		af, err := plain(v, 2)
		if err != nil {
			return r, err
		}
		kind, err := af.Uint(1, 1, 254)
		if err != nil {
			return r, err
		}
		ev, err := af.BytesRange(2, 0, MaxEvidence)
		if err != nil {
			return r, err
		}
		r.Authority = append(r.Authority, Authority{Kind: uint8(kind), Evidence: ev, Extra: af.Extra}) //nolint:gosec // 1 to 254
	}
	if tv, ok := f.Get(10); ok {
		tf, err := plain(tv, 2)
		if err != nil {
			return r, err
		}
		t := &Terms{Extra: tf.Extra}
		if t.Door, err = tf.BytesRange(1, 0, MaxTerms); err != nil {
			return r, err
		}
		if t.Endpoint, err = tf.Text(2); err != nil {
			return r, err
		}
		if len(t.Endpoint) > MaxEndpoint {
			return r, fmt.Errorf("%w: an endpoint of %d bytes", ErrField, len(t.Endpoint))
		}
		r.Terms = t
	}
	if r.Expiry, err = f.Uint(11, 1, math.MaxUint64); err != nil {
		return r, err
	}
	if r.Sequence, err = f.Uint(12, 1, math.MaxUint64); err != nil {
		return r, err
	}
	r.Extra = f.Extra
	return r, nil
}

// DecodeTable reads a table: an envelope's body. It checks the table's
// form and each record's, and that every record names the table's network;
// Verify checks the rest.
func DecodeTable(body []byte) (*Table, error) {
	f, err := record.Decode(body, MaxFile, 6, []byte(MagicTable))
	if err != nil {
		return nil, err
	}
	if err := critical(f); err != nil {
		return nil, err
	}
	t := &Table{Extra: f.Extra}
	if t.Network, err = network(f); err != nil {
		return nil, err
	}
	if t.Sequence, err = f.Uint(2, 1, math.MaxUint64); err != nil {
		return nil, err
	}
	if t.Issued, err = f.Uint(3, 0, math.MaxUint64); err != nil {
		return nil, err
	}
	if t.Expiry, err = f.Uint(4, 1, math.MaxUint64); err != nil {
		return nil, err
	}
	if t.Expiry <= t.Issued {
		return nil, fmt.Errorf("%w: the expiry is not after the issue", ErrField)
	}
	gs, err := array(f, 5, 0, MaxGrants)
	if err != nil {
		return nil, err
	}
	t.Grants = make([]Grant, len(gs))
	for i, v := range gs {
		if t.Grants[i], err = decodeGrant(v); err != nil {
			return nil, fmt.Errorf("grant %d: %w", i, err)
		}
		if t.Grants[i].Network != t.Network {
			return nil, fmt.Errorf("grant %d: %w", i, ErrNetwork)
		}
	}
	rs, err := array(f, 6, 0, MaxRoutes)
	if err != nil {
		return nil, err
	}
	t.Routes = make([]Route, len(rs))
	for i, v := range rs {
		if t.Routes[i], err = decodeRoute(v); err != nil {
			return nil, fmt.Errorf("route %d: %w", i, err)
		}
		if t.Routes[i].Network != t.Network {
			return nil, fmt.Errorf("route %d: %w", i, ErrNetwork)
		}
	}
	return t, nil
}
