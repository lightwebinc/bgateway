// Package fwd is a site gateway's forwarding table for one network, built
// from the network's verified static file (package grants) or from its
// checked records (bvpc vrec): where a destination's gateway is, which gateway of several carries a flow, and
// which sources a gateway may sign for. It also holds the peerings in force
// with other networks (peering.go), and writes the ICMPv6 "packet too big"
// and "hop limit exceeded" answers. Nothing here touches a socket or the
// kernel.
package fwd

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"net/netip"
	"slices"
	"sort"
	"time"

	"github.com/lightwebinc/bvpc/vrec"

	"github.com/lightwebinc/bgateway/internal/grants"
	"github.com/lightwebinc/bgateway/internal/policy/packet"
)

// Verdict is what the table says of a destination.
type Verdict uint8

// Verdicts.
const (
	// Unicast: a route names a gateway that is up; send to it.
	Unicast Verdict = iota
	// Topic: no route names the destination, or it is a multicast group.
	Topic
	// Local: the destination is inside a prefix this gateway, or another
	// gateway of its site, holds a route for. It is the site's own to
	// carry; sending it into the network would loop.
	Local
	// NoPath: routes name the destination and none of their gateways is up.
	NoPath
)

// ErrNotMember is a table with no live grant for this gateway.
var ErrNotMember = errors.New("fwd: the static file grants this gateway nothing")

// Peer is another gateway this one may open a link to.
type Peer struct {
	Key [33]byte
	// Locators are where it is reached, each address once: lowest priority
	// first, then highest weight. Choose picks the one a new stream goes to.
	Locators []Locator
	// Control says the gateway is of this gateway's own site: the link with
	// it carries no packets and no topic keys, and only says it is there.
	Control bool
}

// Locator is one place a gateway is reached, as its route record gives it.
type Locator struct {
	Addr netip.AddrPort
	// Priority orders locators, lowest first. Weight is a locator's share
	// of new streams among the locators of its priority.
	Priority, Weight uint8
}

// Choose picks the locator a new stream goes to: among those usable, the
// ones of the lowest priority, and of them one at random, each with a
// chance in proportion to its weight. A locator of weight 0 is chosen only
// when every usable locator of that priority has weight 0; they then share
// alike. draw gives a number below n, each with the same chance. Choose
// reports false when no locator is usable.
func Choose(ls []Locator, usable func(netip.AddrPort) bool, draw func(n uint64) uint64) (int, bool) {
	var first, count int
	var total uint64
	for i, l := range ls {
		if !usable(l.Addr) {
			continue
		}
		if count == 0 || l.Priority < ls[first].Priority {
			first, count, total = i, 0, 0
		}
		if l.Priority == ls[first].Priority {
			count++
			total += uint64(l.Weight)
		}
	}
	if count == 0 {
		return 0, false
	}
	pick := draw(max(total, uint64(count))) //nolint:gosec // a count
	for i, l := range ls {
		if !usable(l.Addr) || l.Priority != ls[first].Priority {
			continue
		}
		share := uint64(l.Weight)
		if total == 0 {
			share = 1
		}
		if pick < share {
			return i, true
		}
		pick -= share
	}
	return first, true // draw broke its bound
}

type held struct {
	prefix netip.Prefix
	expiry uint64
}

// Who holds a grant for a prefix.
const (
	heldSelf uint8 = 1 << iota
	heldOther
)

type route struct {
	gateway [33]byte
	salt    uint64 // of the gateway's key, for the flow's choice
	pref    uint32
	local   bool // this gateway's, or its site's
	peered  bool // by peering: the prefix is another network's
	expiry  uint64
}

// Table is the forwarding table of one network at one gateway. It does not
// change once made, and is safe for concurrent use.
type Table struct {
	self   [33]byte
	expiry uint64 // the static file's
	grants map[[33]byte][]held
	routes map[netip.Prefix][]route
	bits   []int // prefix lengths present, longest first
	// Who holds a grant for a prefix, ended or not, by the prefix itself:
	// what a lookup of a destination no route names reads, one probe for
	// each prefix length the grants use.
	held  map[netip.Prefix]uint8
	hbits []int
	peers []Peer
	seed  uint64
	// The site: its name, the other gateways of it that count when its
	// forwarder is chosen (mates), until when each gateway that names it
	// has a route (siteEnd), those that name it and do not count (unbound),
	// and how many gateways had their routes left out for naming two sites.
	site     []byte
	mates    []Peer
	siteEnd  map[[33]byte]uint64
	unbound  [][33]byte
	twoSites int
	// The peerings in force with other networks, and until when each key
	// holds a grant with the role border (peering.go).
	peerings []Peering
	border   map[[33]byte]uint64
}

// New builds the table of a verified static file for the gateway self.
// seed keys the flow hash; a gateway picks it at random when it starts.
func New(t *grants.Table, self [33]byte, seed uint64, now time.Time) (*Table, error) {
	tab := build(t, self, seed)
	if !tab.Member(self, now) {
		return nil, ErrNotMember
	}
	return tab, nil
}

// FromRecords builds the table of a network's records in force for the
// gateway self: the grants, the route records whose authority bvpc's check
// found to hold (a grant that covers them, or the two peering records of a
// peering), and the peerings ps that are in force and may be acted on. A
// grant to a border gateway gives what a grant to a gateway gives, and
// lets its holder carry for a peering that names it. A route by peering
// whose peering is not among ps is left out. Nothing ends the table as a
// whole: each grant, each route and each peering ends at its own expiry. A
// gateway the records grant nothing gets a table that carries nothing, for
// a grant may still come; Member says which it is.
func FromRecords(gs []*vrec.Grant, rs []*vrec.Route, ps []Peering, self [33]byte, seed uint64) *Table {
	t := &grants.Table{Expiry: math.MaxUint64}
	border := map[[33]byte]uint64{}
	prefixes := func(ps []vrec.Prefix) []grants.Prefix {
		out := make([]grants.Prefix, len(ps))
		for i, p := range ps {
			out[i] = grants.Prefix{Prefix: p.Prefix, MaxLen: p.MaxLen}
		}
		return out
	}
	for _, g := range gs {
		role := g.Role
		if role == vrec.RoleBorder {
			role = grants.RoleGateway
			if g.Evidence == vrec.EvidenceGrant {
				border[g.Member] = max(border[g.Member], g.Expiry)
			}
		}
		t.Grants = append(t.Grants, grants.Grant{Network: g.Network, Member: g.Member, Prefixes: prefixes(g.Prefixes), Role: role,
			Evidence: g.Evidence, Expiry: g.Expiry, Sequence: g.Sequence})
	}
	for _, r := range rs {
		ls := make([]grants.Locator, len(r.Locators))
		for i, l := range r.Locators {
			ls[i] = grants.Locator{Addr: l.Addr, Priority: l.Priority, Weight: l.Weight, Transport: l.Transport}
		}
		var as []grants.Authority
		for _, a := range r.Authority {
			as = append(as, grants.Authority{Kind: a.Kind, Evidence: a.Evidence})
		}
		t.Routes = append(t.Routes, grants.Route{Network: r.Network, Gateway: r.Gateway, Prefixes: prefixes(r.Prefixes), Locators: ls,
			Site: r.Site, Preference: r.Preference, Authority: as, Expiry: r.Expiry, Sequence: r.Sequence})
	}
	return buildPeered(t, self, seed, ps, border)
}

// peerOf is the network a route's prefixes belong to when the route is by
// peering: its one authority is of the kind peering and carries the peer.
func peerOf(r *grants.Route) (peer [32]byte, ok bool) {
	if len(r.Authority) != 1 || r.Authority[0].Kind != vrec.EvidencePeering || len(r.Authority[0].Evidence) != len(peer) {
		return peer, false
	}
	copy(peer[:], r.Authority[0].Evidence)
	return peer, true
}

func build(t *grants.Table, self [33]byte, seed uint64) *Table {
	return buildPeered(t, self, seed, nil, nil)
}

// buildPeered is build with the peerings a table is made with, and until
// when each key holds a grant with the role border.
func buildPeered(t *grants.Table, self [33]byte, seed uint64, ps []Peering, border map[[33]byte]uint64) *Table {
	tab := &Table{self: self, expiry: t.Expiry, grants: map[[33]byte][]held{}, routes: map[netip.Prefix][]route{}, seed: seed,
		peerings: ps, border: border}
	for i := range t.Grants {
		g := &t.Grants[i]
		if g.Role != grants.RoleGateway || g.Evidence != grants.EvidenceGrant {
			continue // a role or a kind of evidence this gateway does not read grants nothing
		}
		for _, p := range g.Prefixes {
			tab.grants[g.Member] = append(tab.grants[g.Member], held{p.Prefix, min(g.Expiry, t.Expiry)})
		}
	}
	tab.held = map[netip.Prefix]uint8{}
	hlen := map[int]bool{}
	for key, hs := range tab.grants {
		who := heldOther
		if key == self {
			who = heldSelf
		}
		for _, h := range hs {
			tab.held[h.prefix] |= who
			if !hlen[h.prefix.Bits()] {
				hlen[h.prefix.Bits()] = true
				tab.hbits = append(tab.hbits, h.prefix.Bits())
			}
		}
	}
	sort.Ints(tab.hbits)
	// A gateway is at one site: the one name its routes give. A route that
	// names none is at the site its gateway's other routes name. A gateway
	// whose routes name two sites is at neither: all its routes are left
	// out, at every gateway alike, and it is counted.
	sites := map[[33]byte][]byte{}
	clash := map[[33]byte]bool{}
	for i := range t.Routes {
		r := &t.Routes[i]
		if _, peered := peerOf(r); len(r.Site) == 0 || peered {
			continue // a route by peering says nothing of its gateway's site
		}
		if s, named := sites[r.Gateway]; named && !bytes.Equal(s, r.Site) {
			clash[r.Gateway] = true
		}
		sites[r.Gateway] = r.Site
	}
	tab.twoSites = len(clash)
	if !clash[self] {
		tab.site = sites[self]
	}
	tab.siteEnd = map[[33]byte]uint64{}
	unbound := map[[33]byte]bool{}
	seenLen := map[int]bool{}
	peers := map[[33]byte]*Peer{}
	for i := range t.Routes {
		r := &t.Routes[i]
		if clash[r.Gateway] {
			continue
		}
		mate := r.Gateway != self && len(tab.site) > 0 && bytes.Equal(sites[r.Gateway], tab.site)
		local := r.Gateway == self || mate
		h := sha256.Sum256(r.Gateway[:])
		peer, peered := peerOf(r)
		var pg *Peering
		if peered {
			// A route by peering is used only under a peering in force that
			// names its gateway, and only for what that peering imports.
			if pg = tab.peering(peer); pg == nil || pg.Clash || !pg.Names(r.Gateway) || border[r.Gateway] == 0 {
				continue
			}
		}
		for _, p := range r.Prefixes {
			// A route lives no longer than the grant under it.
			exp := min(r.Expiry, t.Expiry, tab.cover(r.Gateway, p.Prefix))
			if peered {
				// By peering: no longer than the peering and the gateway's
				// grant as a border.
				if !pg.holds(p.Prefix) {
					continue
				}
				exp = min(r.Expiry, pg.Expiry, border[r.Gateway])
			}
			tab.routes[p.Prefix] = append(tab.routes[p.Prefix], route{gateway: r.Gateway, salt: binary.BigEndian.Uint64(h[:8]),
				pref: r.Preference, local: local, peered: peered, expiry: exp})
			if !seenLen[p.Bits()] {
				seenLen[p.Bits()] = true
				tab.bits = append(tab.bits, p.Bits())
			}
			if mate && !peered {
				tab.siteEnd[r.Gateway] = max(tab.siteEnd[r.Gateway], exp)
			}
		}
		if r.Gateway == self {
			continue
		}
		// A site's name is the word of the gateway that signs the route.
		// What the owner signed is the grant: a gateway that names this
		// site counts for its forwarder, and gets a link, only when the
		// owner granted it a prefix that overlaps one of this gateway's.
		if mate && !tab.overlaps(r.Gateway, 0) {
			unbound[r.Gateway] = true
			continue
		}
		ls := make([]grants.Locator, 0, len(r.Locators))
		for _, l := range r.Locators {
			if l.Transport == grants.TransportLink {
				ls = append(ls, l)
			}
		}
		if len(ls) == 0 {
			continue
		}
		p := peers[r.Gateway]
		if p == nil {
			p = &Peer{Key: r.Gateway, Control: mate}
			peers[r.Gateway] = p
		}
		for _, l := range ls {
			p.Locators = append(p.Locators, Locator{Addr: l.Addr, Priority: l.Priority, Weight: l.Weight})
		}
	}
	sort.Sort(sort.Reverse(sort.IntSlice(tab.bits)))
	for _, p := range peers {
		// A gateway's routes may each name locators: they are one list, and
		// an address named twice counts once, at its lowest priority.
		ls := p.Locators
		sort.SliceStable(ls, func(i, j int) bool {
			if ls[i].Priority != ls[j].Priority {
				return ls[i].Priority < ls[j].Priority
			}
			if ls[i].Weight != ls[j].Weight {
				return ls[i].Weight > ls[j].Weight
			}
			return ls[i].Addr.Compare(ls[j].Addr) < 0
		})
		seen := map[netip.AddrPort]bool{}
		p.Locators = slices.DeleteFunc(ls, func(l Locator) bool {
			dup := seen[l.Addr]
			seen[l.Addr] = true
			return dup
		})
		if p.Control {
			tab.mates = append(tab.mates, *p)
		} else {
			tab.peers = append(tab.peers, *p)
		}
	}
	sort.Slice(tab.peers, func(i, j int) bool { return string(tab.peers[i].Key[:]) < string(tab.peers[j].Key[:]) })
	sort.Slice(tab.mates, func(i, j int) bool { return string(tab.mates[i].Key[:]) < string(tab.mates[j].Key[:]) })
	for k := range unbound {
		tab.unbound = append(tab.unbound, k)
	}
	slices.SortFunc(tab.unbound, func(a, b [33]byte) int { return bytes.Compare(a[:], b[:]) })
	if len(tab.grants[self]) == 0 {
		// A gateway with no grant carries nothing, so it opens no link: a
		// link costs stamps.
		tab.peers, tab.mates = nil, nil
	}
	return tab
}

// overlaps reports whether a grant of key's and a grant of this gateway's,
// both live at the unix time at, hold a common address: one prefix is inside
// the other.
func (t *Table) overlaps(key [33]byte, at uint64) bool {
	for _, a := range t.grants[t.self] {
		if at >= a.expiry {
			continue
		}
		for _, b := range t.grants[key] {
			if at < b.expiry && a.prefix.Overlaps(b.prefix) {
				return true
			}
		}
	}
	return false
}

// Site is the name of this gateway's site: the one name its own routes
// give. It is empty when they name none, or name two.
func (t *Table) Site() []byte { return t.site }

// Mates lists the other gateways of this gateway's site that count when the
// site's forwarder is chosen and have a locator this gateway can use, in key
// order: each names the site in its routes and holds a grant for a prefix
// that overlaps one of this gateway's. The link with each is a control link.
func (t *Table) Mates() []Peer { return t.mates }

// Unbound lists the gateways that name this gateway's site and hold no
// grant that overlaps one of its own, in key order: they get no link and do
// not count for the forwarder.
func (t *Table) Unbound() [][33]byte { return t.unbound }

// TwoSites is how many gateways had every route left out of the table
// because their routes name two different sites.
func (t *Table) TwoSites() int { return t.twoSites }

// SameSite reports whether key is another gateway that names this gateway's
// site in a live route. The name is the word of key's own route: it is
// enough to refuse key's topic batches, and never enough to count key for
// the forwarder (Mate).
func (t *Table) SameSite(key [33]byte, now time.Time) bool {
	return unix(now) < t.siteEnd[key]
}

// Mate reports whether key counts for the forwarder of this gateway's site
// now: it names the site in a live route, and a live grant of its own
// overlaps a live grant of this gateway's.
func (t *Table) Mate(key [33]byte, now time.Time) bool {
	return t.SameSite(key, now) && t.overlaps(key, unix(now))
}

// ForwarderLabel opens what Rank hashes.
const ForwarderLabel = "bgateway site forwarder v1"

// Rank is a gateway's rank for one network and period: the SHA-256 of
// ForwarderLabel, the network's 32 bytes, the gateway's 33-byte key and the
// period number as 8 bytes, big-endian. Of a site's live gateways the one
// with the lowest rank, compared byte by byte, is the forwarder.
func Rank(network [32]byte, key [33]byte, period uint64) [32]byte {
	b := make([]byte, 0, len(ForwarderLabel)+32+33+8)
	b = append(b, ForwarderLabel...)
	b = append(b, network[:]...)
	b = append(b, key[:]...)
	b = binary.BigEndian.AppendUint64(b, period)
	return sha256.Sum256(b)
}

// PeriodNumber is the period a moment falls in: its unix time in seconds
// divided by the network's period in whole seconds, rounded down.
func PeriodNumber(unixSeconds uint64, period time.Duration) uint64 {
	return unixSeconds / uint64(max(period/time.Second, 1)) //nolint:gosec // at least 1
}

// cover is the latest expiry of a grant of key's that holds all of p, or 0.
func (t *Table) cover(key [33]byte, p netip.Prefix) uint64 {
	var exp uint64
	for _, h := range t.grants[key] {
		if h.prefix.Addr().BitLen() == p.Addr().BitLen() && h.prefix.Bits() <= p.Bits() && h.prefix.Contains(p.Addr()) {
			exp = max(exp, h.expiry)
		}
	}
	return exp
}

func unix(now time.Time) uint64 { return uint64(max(now.Unix(), 0)) } //nolint:gosec // not negative

// End is when this gateway's part in the network ends: the last of its own
// grants, which is no later than the static file's end. After it the
// gateway may sign for nothing and nothing is delivered to it.
func (t *Table) End() time.Time {
	var end uint64
	for _, h := range t.grants[t.self] {
		end = max(end, h.expiry)
	}
	return time.Unix(int64(min(end, t.expiry, 1<<62)), 0) //nolint:gosec // bounded
}

// Expiry is when the static file ends: nothing is granted or reached after.
func (t *Table) Expiry() time.Time { return time.Unix(int64(min(t.expiry, 1<<62)), 0) } //nolint:gosec // bounded

// Member reports whether key holds a live grant.
func (t *Table) Member(key [33]byte, now time.Time) bool {
	at := unix(now)
	for _, h := range t.grants[key] {
		if at < h.expiry {
			return true
		}
	}
	return false
}

// Holders lists the keys that hold a live grant, in key order.
func (t *Table) Holders(now time.Time) [][33]byte {
	var out [][33]byte
	for k := range t.grants {
		if t.Member(k, now) {
			out = append(out, k)
		}
	}
	slices.SortFunc(out, func(a, b [33]byte) int { return bytes.Compare(a[:], b[:]) })
	return out
}

// Granted reports whether key may sign for a packet from src: src is inside
// a prefix a live grant gives it.
func (t *Table) Granted(key [33]byte, src netip.Addr, now time.Time) bool {
	at := unix(now)
	for _, h := range t.grants[key] {
		if at < h.expiry && h.prefix.Contains(src) {
			return true
		}
	}
	return false
}

// Peers lists the gateways of other sites that have a route and a locator
// this gateway can use, in key order. No gateway of this gateway's own site
// is among them, whether it counts for the forwarder or not.
func (t *Table) Peers() []Peer { return t.peers }

// Prefixes lists the prefixes other sites' gateways hold a live route for,
// and those this gateway itself reaches by peering: what this gateway
// installs in the network's routing table.
func (t *Table) Prefixes(now time.Time) []netip.Prefix {
	at := unix(now)
	var out []netip.Prefix
	for p, rs := range t.routes {
		live, local := false, false
		for _, r := range rs {
			if at < r.expiry {
				live = true
				// What this gateway reaches by peering is not its site's:
				// the site sends it here, to cross.
				crosses := r.peered && r.gateway == t.self
				local = local || (r.local && !crosses)
			}
		}
		if live && !local {
			out = append(out, p)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].String() < out[j].String() })
	return out
}

// Next says where a packet for dst goes. flow is the packet's FlowHash; up
// reports whether a link to a gateway can carry a batch now. The longest
// prefix with a live route decides; with none, a destination the file names
// at all (a route that has ended, or anyone's grant) has no path, and only
// one it does not name goes to the topic. Among its gateways that are up, the
// highest preference wins, and of several with that preference the flow
// picks one: the same one for every packet of the flow, and when a gateway
// stops, only its flows move.
func (t *Table) Next(dst netip.Addr, flow uint64, now time.Time, up func([33]byte) bool) ([33]byte, Verdict) {
	gw, verdict, _ := t.Lookup(dst, flow, now, up)
	return gw, verdict
}

// Lookup is Next, and also says whether the prefix that decided is one the
// network reaches by peering: another network's, which a packet that came
// from a third network must never be sent on to.
func (t *Table) Lookup(dst netip.Addr, flow uint64, now time.Time, up func([33]byte) bool) (gw [33]byte, verdict Verdict, peered bool) {
	var none [33]byte
	if dst.IsMulticast() {
		return none, Topic, false
	}
	at := unix(now)
	named := false
	for _, n := range t.bits {
		if n > dst.BitLen() {
			continue
		}
		p, err := dst.Prefix(n)
		if err != nil {
			continue
		}
		rs := t.routes[p]
		named = named || len(rs) > 0
		live := false
		var best *route
		var bestScore uint64
		for i := range rs {
			r := &rs[i]
			if at >= r.expiry {
				continue
			}
			live = true
			peered = peered || r.peered
			if r.local {
				return none, Local, r.peered
			}
			if !up(r.gateway) {
				continue
			}
			score := mix(flow ^ r.salt)
			if best == nil || r.pref > best.pref || (r.pref == best.pref && score > bestScore) {
				best, bestScore = r, score
			}
		}
		if best != nil {
			return best.gateway, Unicast, peered
		}
		if live {
			return none, NoPath, peered
		}
	}
	// What the static file names is never sent in the clear: a destination
	// inside any route of the file, ended or not, or inside any member's
	// grant, has no path until a sealed one exists. Only what no route and
	// no grant covers goes to the topic.
	if named {
		return none, NoPath, false
	}
	// This gateway's own grant is looked for first: a prefix it shares with
	// another gateway of its site is its site's, whatever else holds it.
	var who uint8
	for _, n := range t.hbits {
		if n > dst.BitLen() {
			break
		}
		if p, err := dst.Prefix(n); err == nil {
			who |= t.held[p]
		}
	}
	switch {
	case who&heldSelf != 0:
		return none, Local, false
	case who&heldOther != 0:
		return none, NoPath, false
	}
	return none, Topic, false
}

// mix is the finalizer of SplitMix64.
func mix(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ x>>31
}

// FlowHash is the hash a sender shares load by: the inner source and
// destination, the upper-layer protocol and, where the packet shows them,
// its ports (the flow label is not read). Every packet of a flow gives the same value, so a flow keeps
// to one gateway and its packets keep their order. A fragment shows no
// ports that its later fragments would also show, so no fragment's ports
// are read.
func (t *Table) FlowHash(in packet.Info) uint64 {
	h := t.seed ^ 0xcbf29ce484222325
	add := func(b []byte) {
		for _, c := range b {
			h = (h ^ uint64(c)) * 0x100000001b3
		}
	}
	s, d := in.Src.As16(), in.Dst.As16()
	add(s[:])
	add(d[:])
	add([]byte{in.Proto})
	if in.HasPorts && !in.Fragment {
		add([]byte{byte(in.SrcPort >> 8), byte(in.SrcPort), byte(in.DstPort >> 8), byte(in.DstPort)})
	}
	return mix(h)
}

// MinMTU is the least inner size limit a network may have: IPv6's minimum
// link MTU.
const MinMTU = 1280

// TooBig is the ICMPv6 "packet too big" message (RFC 4443 section 3.2)
// that answers pkt, an IPv6 packet larger than mtu, from the gateway's
// address from. It reports false when no answer is due: pkt is an ICMPv6
// error or redirect, or its source is not an address an answer can go to.
func TooBig(pkt []byte, in packet.Info, mtu int, from netip.Addr) ([]byte, bool) {
	return icmpError(pkt, in, 2, uint32(mtu), from) //nolint:gosec // an MTU
}

// HopLimit is the ICMPv6 "hop limit exceeded in transit" message (RFC 4443
// section 3.3) that answers pkt, an IPv6 packet whose hop limit ran out at
// this gateway, from the gateway's address from. It reports false when no
// answer is due, as TooBig does.
func HopLimit(pkt []byte, in packet.Info, from netip.Addr) ([]byte, bool) {
	return icmpError(pkt, in, 3, 0, from)
}

// icmpError writes the ICMPv6 error of one type, with code 0 and the four
// bytes after the checksum set to word, that answers pkt.
func icmpError(pkt []byte, in packet.Info, typ byte, word uint32, from netip.Addr) ([]byte, bool) {
	if in.Version != 6 || len(pkt) < 40 || !from.Is6() || from.Is4In6() {
		return nil, false
	}
	if in.Src.IsUnspecified() || in.Src.IsMulticast() || in.Src.IsLoopback() {
		return nil, false
	}
	// A fragment after the first shows no upper-layer header: it may be a
	// piece of an error, and it is never answered.
	if in.Later {
		return nil, false
	}
	// An error is never answered with an error (RFC 4443 section 2.4 (e)).
	if in.Proto == packet.ProtoICMPv6 && (len(pkt) <= in.L4 || pkt[in.L4] < 128 || pkt[in.L4] == 137) {
		return nil, false
	}
	quoted := min(len(pkt), MinMTU-40-8)
	b := make([]byte, 40+8+quoted)
	b[0] = 0x60
	binary.BigEndian.PutUint16(b[4:], uint16(8+quoted)) //nolint:gosec // at most 1240
	b[6], b[7] = packet.ProtoICMPv6, 64
	s, d := from.As16(), in.Src.As16()
	copy(b[8:], s[:])
	copy(b[24:], d[:])
	b[40] = typ
	binary.BigEndian.PutUint32(b[44:], word)
	copy(b[48:], pkt[:quoted])
	sum := packet.Checksum16(0, b[8:40])
	sum = packet.Checksum16(sum+uint32(len(b)-40)+packet.ProtoICMPv6, b[40:]) //nolint:gosec // at most 1240
	binary.BigEndian.PutUint16(b[42:], ^uint16(sum))                          //nolint:gosec // folded to 16 bits
	return b, true
}
