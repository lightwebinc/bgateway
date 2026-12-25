package fwd

import (
	"net/netip"
	"time"
)

// The Internet border: one gateway the owner marked in its grant (bvpc
// grant key 11) publishes a default route (::/0). Members send it what is
// for addresses outside the network, and take sources outside the network
// from it alone; it alone signs for such sources and takes packets for
// such destinations.

// Internet reports whether key may sign for, or be sent, a packet from or
// to a: key holds a live grant that marks it as the network's Internet
// border, and a lies outside the network: no grant of the network, ended
// or not, holds it, no route of the network names it, and no peering
// imports it.
func (t *Table) Internet(key [33]byte, a netip.Addr, now time.Time) bool {
	if unix(now) >= t.internet[key] {
		return false
	}
	return t.Outside(a)
}

// InternetBorder reports whether key holds a live grant that marks it as
// the network's Internet border.
func (t *Table) InternetBorder(key [33]byte, now time.Time) bool { return unix(now) < t.internet[key] }

// Outside reports whether an address lies outside the network: no grant
// of the network, ended or not, holds it, no route of the network names
// it, and no peering imports it. A multicast address is never outside.
func (t *Table) Outside(a netip.Addr) bool {
	if a.IsMulticast() || t.Imported(a) {
		return false
	}
	for _, n := range t.hbits {
		if n > a.BitLen() {
			break
		}
		if p, err := a.Prefix(n); err == nil && t.held[p] != 0 {
			return false
		}
	}
	for _, n := range t.bits {
		if n > a.BitLen() {
			continue
		}
		if p, err := a.Prefix(n); err == nil && len(t.routes[p]) > 0 {
			return false
		}
	}
	return true
}

// pick chooses among routes for one prefix as Lookup does: a live local
// route keeps the packet here; else the highest preference among the
// gateways that are up, the flow choosing among equals.
func (t *Table) pick(rs []route, flow, at uint64, up func([33]byte) bool) ([33]byte, Verdict) {
	var none [33]byte
	live := false
	var best *route
	var bestScore uint64
	for i := range rs {
		r := &rs[i]
		if at >= r.expiry {
			continue
		}
		live = true
		if r.local {
			return none, Local
		}
		if !up(r.gateway) {
			continue
		}
		score := mix(flow ^ r.salt)
		if best == nil || r.pref > best.pref || (r.pref == best.pref && score > bestScore) {
			best, bestScore = r, score
		}
	}
	switch {
	case best != nil:
		return best.gateway, Unicast
	case live:
		return none, NoPath
	}
	return none, Topic
}

// defaultLive reports whether a default route is live; defaultLocal
// whether one of those is this gateway's or its site's.
func (t *Table) defaultLive(at uint64) bool {
	for _, r := range t.out {
		if at < r.expiry {
			return true
		}
	}
	return false
}

func (t *Table) defaultLocal(at uint64) bool {
	for _, r := range t.out {
		if at < r.expiry && r.local {
			return true
		}
	}
	return false
}
