package grants

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/netip"
	"time"
)

// The JSON form of a table: what an owner writes and `bgw-site grants
// sign` reads, and what `bgw-site grants show` prints. Times are RFC 3339;
// keys are 66 hex characters; a site and a tag are text.

// JSONPrefix is a grant's prefix.
type JSONPrefix struct {
	Prefix    netip.Prefix `json:"prefix"`
	MaxLength *int         `json:"max_length,omitempty"`
}

// JSONGrant is a grant.
type JSONGrant struct {
	Member       string       `json:"member"`
	Prefixes     []JSONPrefix `json:"prefixes"`
	Role         uint8        `json:"role"`
	Evidence     uint8        `json:"evidence"`
	EvidenceData string       `json:"evidence_data,omitempty"`
	AS           *uint32      `json:"as,omitempty"`
	Site         string       `json:"site,omitempty"`
	Expiry       time.Time    `json:"expiry"`
	Sequence     uint64       `json:"sequence"`
}

// JSONLocator is a locator.
type JSONLocator struct {
	Address   netip.AddrPort `json:"address"`
	Priority  uint8          `json:"priority"`
	Weight    uint8          `json:"weight"`
	Transport uint8          `json:"transport"`
	// Via, when set, is the hex key of the transit station the gateway is
	// reached through; Address is then the station's.
	Via string `json:"via,omitempty"`
}

// JSONAuthority is a piece of evidence.
type JSONAuthority struct {
	Kind     uint8  `json:"kind"`
	Evidence string `json:"evidence,omitempty"`
}

// JSONTerms are a gateway's terms.
type JSONTerms struct {
	Door     string `json:"door,omitempty"`
	Endpoint string `json:"endpoint,omitempty"`
}

// JSONRoute is a route record.
type JSONRoute struct {
	Gateway    string          `json:"gateway"`
	Prefixes   []netip.Prefix  `json:"prefixes"`
	Locators   []JSONLocator   `json:"locators"`
	OriginAS   *uint32         `json:"origin_as,omitempty"`
	Site       string          `json:"site,omitempty"`
	Preference *uint32         `json:"preference,omitempty"`
	Tags       []string        `json:"tags,omitempty"`
	Authority  []JSONAuthority `json:"authority,omitempty"`
	Terms      *JSONTerms      `json:"terms,omitempty"`
	Expiry     time.Time       `json:"expiry"`
	Sequence   uint64          `json:"sequence"`
}

// JSONTable is a table.
type JSONTable struct {
	Network  string      `json:"network,omitempty"`
	Sequence uint64      `json:"sequence"`
	Issued   time.Time   `json:"issued"`
	Expiry   time.Time   `json:"expiry"`
	Grants   []JSONGrant `json:"grants"`
	Routes   []JSONRoute `json:"routes"`
}

func key(s, what string) ([33]byte, error) {
	var k [33]byte
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != 33 {
		return k, fmt.Errorf("%w: %s is not 66 hex characters", ErrField, what)
	}
	copy(k[:], b)
	return k, checkKey(k, what)
}

func stamp(t time.Time, what string) (uint64, error) {
	if t.Unix() <= 0 {
		return 0, fmt.Errorf("%w: %s is not given", ErrField, what)
	}
	return uint64(t.Unix()), nil //nolint:gosec // positive
}

// ParseJSON reads the JSON form of a table for network. A route with no
// preference takes DefaultPreference; one with no authority shows the
// owner's grant, evidence kind 1. A field the form does not have is
// refused. What it returns is checked by Encode and by Verify, not here.
func ParseJSON(b []byte, network [32]byte) (*Table, error) {
	if len(b) > 4*MaxFile {
		return nil, fmt.Errorf("%w: %d bytes of JSON", ErrField, len(b))
	}
	var j JSONTable
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&j); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrField, err)
	}
	if dec.More() {
		return nil, fmt.Errorf("%w: more than one JSON value", ErrField)
	}
	if j.Network != "" && j.Network != hex.EncodeToString(network[:]) {
		return nil, fmt.Errorf("%w: the JSON names network %s", ErrNetwork, j.Network)
	}
	t := &Table{Network: network, Sequence: j.Sequence}
	var err error
	if t.Issued, err = stamp(j.Issued, "issued"); err != nil {
		return nil, err
	}
	if t.Expiry, err = stamp(j.Expiry, "expiry"); err != nil {
		return nil, err
	}
	for i, jg := range j.Grants {
		g := Grant{Network: network, Role: jg.Role, Evidence: jg.Evidence, Site: []byte(jg.Site), Sequence: jg.Sequence}
		what := fmt.Sprintf("grant %d", i)
		if g.Member, err = key(jg.Member, what+" member"); err != nil {
			return nil, err
		}
		if g.Expiry, err = stamp(jg.Expiry, what+" expiry"); err != nil {
			return nil, err
		}
		if g.EvidenceData, err = hex.DecodeString(jg.EvidenceData); err != nil {
			return nil, fmt.Errorf("%w: %s evidence_data is not hex", ErrField, what)
		}
		for _, p := range jg.Prefixes {
			if p.MaxLength == nil {
				return nil, fmt.Errorf("%w: %s: prefix %v needs a max_length", ErrField, what, p.Prefix)
			}
			g.Prefixes = append(g.Prefixes, Prefix{Prefix: p.Prefix, MaxLen: *p.MaxLength})
		}
		if jg.AS != nil {
			g.AS, g.HasAS = *jg.AS, true
		}
		t.Grants = append(t.Grants, g)
	}
	for i, jr := range j.Routes {
		r := Route{Network: network, Site: []byte(jr.Site), Preference: DefaultPreference, Sequence: jr.Sequence}
		what := fmt.Sprintf("route %d", i)
		if r.Gateway, err = key(jr.Gateway, what+" gateway"); err != nil {
			return nil, err
		}
		if r.Expiry, err = stamp(jr.Expiry, what+" expiry"); err != nil {
			return nil, err
		}
		for _, p := range jr.Prefixes {
			r.Prefixes = append(r.Prefixes, Prefix{Prefix: p})
		}
		for j, l := range jr.Locators {
			loc := Locator{Addr: l.Address, Priority: l.Priority, Weight: l.Weight, Transport: l.Transport}
			if l.Via != "" {
				if loc.Via, err = key(l.Via, fmt.Sprintf("%s locator %d via", what, j)); err != nil {
					return nil, err
				}
			}
			r.Locators = append(r.Locators, loc)
		}
		if jr.OriginAS != nil {
			r.OriginAS, r.HasOriginAS = *jr.OriginAS, true
		}
		if jr.Preference != nil {
			r.Preference = *jr.Preference
		}
		for _, tag := range jr.Tags {
			r.Tags = append(r.Tags, []byte(tag))
		}
		for _, a := range jr.Authority {
			ev, err := hex.DecodeString(a.Evidence)
			if err != nil {
				return nil, fmt.Errorf("%w: %s authority evidence is not hex", ErrField, what)
			}
			r.Authority = append(r.Authority, Authority{Kind: a.Kind, Evidence: ev})
		}
		if len(r.Authority) == 0 {
			r.Authority = []Authority{{Kind: EvidenceGrant}}
		}
		if jr.Terms != nil {
			door, err := hex.DecodeString(jr.Terms.Door)
			if err != nil {
				return nil, fmt.Errorf("%w: %s terms door is not hex", ErrField, what)
			}
			r.Terms = &Terms{Door: door, Endpoint: jr.Terms.Endpoint}
		}
		t.Routes = append(t.Routes, r)
	}
	return t, nil
}

func when(u uint64) time.Time { return time.Unix(int64(min(u, 1<<62)), 0).UTC() } //nolint:gosec // bounded

// JSON is the JSON form of t. Keys this reader kept without knowing them
// are not shown.
func (t *Table) JSON() *JSONTable {
	j := &JSONTable{Network: hex.EncodeToString(t.Network[:]), Sequence: t.Sequence, Issued: when(t.Issued), Expiry: when(t.Expiry),
		Grants: []JSONGrant{}, Routes: []JSONRoute{}}
	for _, g := range t.Grants {
		jg := JSONGrant{Member: hex.EncodeToString(g.Member[:]), Role: g.Role, Evidence: g.Evidence,
			EvidenceData: hex.EncodeToString(g.EvidenceData), Site: string(g.Site), Expiry: when(g.Expiry), Sequence: g.Sequence}
		for _, p := range g.Prefixes {
			jg.Prefixes = append(jg.Prefixes, JSONPrefix{Prefix: p.Prefix, MaxLength: &p.MaxLen})
		}
		if g.HasAS {
			jg.AS = &g.AS
		}
		j.Grants = append(j.Grants, jg)
	}
	for _, r := range t.Routes {
		jr := JSONRoute{Gateway: hex.EncodeToString(r.Gateway[:]), Site: string(r.Site), Preference: &r.Preference,
			Expiry: when(r.Expiry), Sequence: r.Sequence}
		for _, p := range r.Prefixes {
			jr.Prefixes = append(jr.Prefixes, p.Prefix)
		}
		for _, l := range r.Locators {
			jl := JSONLocator{Address: l.Addr, Priority: l.Priority, Weight: l.Weight, Transport: l.Transport}
			if l.HasVia() {
				jl.Via = hex.EncodeToString(l.Via[:])
			}
			jr.Locators = append(jr.Locators, jl)
		}
		if r.HasOriginAS {
			jr.OriginAS = &r.OriginAS
		}
		for _, tag := range r.Tags {
			jr.Tags = append(jr.Tags, string(tag))
		}
		for _, a := range r.Authority {
			jr.Authority = append(jr.Authority, JSONAuthority{Kind: a.Kind, Evidence: hex.EncodeToString(a.Evidence)})
		}
		if r.Terms != nil {
			jr.Terms = &JSONTerms{Door: hex.EncodeToString(r.Terms.Door), Endpoint: r.Terms.Endpoint}
		}
		j.Routes = append(j.Routes, jr)
	}
	return j
}
