package fwd

import (
	"net/netip"
	"time"
)

// Peering is what a peering record says of another network: either one
// owner's record as it is held now, or, in a table, the two owners' records
// of one peering taken together.
type Peering struct {
	// Peer is the other network.
	Peer [32]byte
	// Import lists the peer's prefixes this network accepts.
	Import []netip.Prefix
	// Export lists this network's prefixes the peer may reach. Empty opens
	// nothing. In a table it is this network's record's list.
	Export []netip.Prefix
	// Borders are the gateway keys that may carry between the two. In a
	// table they are the keys both records name.
	Borders [][33]byte
	// Expiry is when the record ends, in unix seconds. In a table it is
	// the earlier of the two records' ends.
	Expiry uint64
	// Clash says, in a table, that both records are in force and the
	// peering is not acted on: its prefixes clash with the network's own,
	// with what the peer imports, or with another peer's. Such a peering
	// carries nothing and gives no route.
	Clash bool
}

// Live reports whether the peering has not ended.
func (p *Peering) Live(now time.Time) bool { return p != nil && unix(now) < p.Expiry }

// Clashes reports whether the table holds a peering with a network that is
// in force and not acted on because its prefixes clash.
func (t *Table) Clashes(peer [32]byte, now time.Time) bool {
	p := t.peering(peer)
	return p.Live(now) && p.Clash
}

// Names reports whether the peering names a gateway as a border.
func (p *Peering) Names(key [33]byte) bool {
	for _, b := range p.Borders {
		if b == key {
			return true
		}
	}
	return false
}

// Accepts reports whether an address is inside the import list.
func (p *Peering) Accepts(a netip.Addr) bool {
	for _, ip := range p.Import {
		if ip.Contains(a) {
			return true
		}
	}
	return false
}

// Exports reports whether a destination address is inside the export
// list: the peer may send to it. An empty list opens nothing. It is
// bvpc's Peering.ExportsAddr on the list as the forwarding path holds it.
func (p *Peering) Exports(a netip.Addr) bool {
	a = a.Unmap()
	for _, ep := range p.Export {
		if ep.Contains(a) {
			return true
		}
	}
	return false
}

// holds reports whether all of a prefix is inside the import list.
func (p *Peering) holds(x netip.Prefix) bool {
	for _, ip := range p.Import {
		if ip.Addr().BitLen() == x.Addr().BitLen() && ip.Bits() <= x.Bits() && ip.Contains(x.Addr()) {
			return true
		}
	}
	return false
}

// peering is the table's peering with a network, ended or not, or nil.
func (t *Table) peering(peer [32]byte) *Peering {
	for i := range t.peerings {
		if t.peerings[i].Peer == peer {
			return &t.peerings[i]
		}
	}
	return nil
}

// Peering is the peering in force with a network, or nil: both owners'
// records were held when the table was made, they did not clash, and
// neither has ended.
func (t *Table) Peering(peer [32]byte, now time.Time) *Peering {
	if p := t.peering(peer); p.Live(now) && !p.Clash {
		return p
	}
	return nil
}

// Peerings is how many peerings the table was made with that are acted on.
func (t *Table) Peerings() int {
	k := 0
	for i := range t.peerings {
		if !t.peerings[i].Clash {
			k++
		}
	}
	return k
}

// Border reports whether key holds a live grant with the role border: the
// standing a gateway needs to carry between two peered networks.
func (t *Table) Border(key [33]byte, now time.Time) bool { return unix(now) < t.border[key] }

// Carries reports whether key may sign for a packet from src that it
// carried in from a peer network: a peering in force names key as a
// border, key holds a live grant with the role border, and src is inside
// the prefixes this network imports from that peer. It says nothing of
// key's own grant (Granted).
func (t *Table) Carries(key [33]byte, src netip.Addr, now time.Time) bool {
	if !t.Border(key, now) {
		return false
	}
	for i := range t.peerings {
		if p := &t.peerings[i]; p.Live(now) && !p.Clash && p.Names(key) && p.Accepts(src) {
			return true
		}
	}
	return false
}

// Imported reports whether an address is inside a prefix this network
// imports under any peering it was made with, in force or not: an address
// that is another network's, whatever else the table says of it.
func (t *Table) Imported(a netip.Addr) bool {
	for i := range t.peerings {
		if t.peerings[i].Accepts(a) {
			return true
		}
	}
	return false
}
