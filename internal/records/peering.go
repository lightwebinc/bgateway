package records

import (
	"crypto/sha256"
	"fmt"
	"maps"
	"net/netip"
	"sort"
	"strings"
	"time"

	"github.com/lightwebinc/bvpc/vrec"

	"github.com/lightwebinc/bgateway/internal/fwd"
)

// ownPeering is one of this network's peering records in force, and the
// same as the forwarding path reads it.
type ownPeering struct {
	rec *vrec.Peering
	fwd *fwd.Peering
}

// agreement is a peering record as the forwarding path reads it.
func agreement(p *vrec.Peering) *fwd.Peering {
	a := &fwd.Peering{Peer: p.Peer, Borders: p.Borders, Expiry: p.Expiry}
	for _, ip := range p.Import {
		a.Import = append(a.Import, ip.Prefix)
	}
	for _, ep := range p.Export {
		a.Export = append(a.Export, ep.Prefix)
	}
	return a
}

// publish sets what Peering and Agreement answer to the peering records
// held now, and tells whoever asked to be told. The caller holds mu.
func (s *Source) publish() {
	own := make(map[[32]byte]ownPeering, len(s.peerings))
	for _, p := range s.peerings {
		own[p.Peer] = ownPeering{rec: p, fwd: agreement(p)}
	}
	s.own.Store(&own)
	if s.onPeerings != nil {
		s.onPeerings()
	}
}

// Peering is this network's own peering record about a peer as it is held
// this moment, or nil: withdrawn, replaced or dropped at its expiry, it is
// gone at once. It may have ended by the caller's clock. For a Source
// that follows a network for one record (Config.PeerOf), it is that record.
func (s *Source) Peering(peer [32]byte) *vrec.Peering { return (*s.own.Load())[peer].rec }

// Agreement is Peering as the forwarding path reads it. It locks nothing:
// a border gateway asks for every packet that would cross.
func (s *Source) Agreement(peer [32]byte) *fwd.Peering { return (*s.own.Load())[peer].fwd }

// OnPeerings sets who is told when this network's own peering records
// change. It is called with the records locked and must not wait: Kick
// does not.
func (s *Source) OnPeerings(f func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onPeerings = f
}

// Kick says that another network's peering record about this one may have
// changed: what is in force here is worked out again by Run, at once. It
// never waits.
func (s *Source) Kick() {
	s.stale.Store(true)
	s.nudge()
}

// wanted reports whether a carrier holds, unchecked, the one record a
// Source with Config.PeerOf keeps: the peering record about that network.
func (s *Source) wanted(proof []byte) bool {
	e, err := vrec.Peek(proof)
	if err != nil || e.Kind != vrec.KindPeering {
		return false
	}
	rec, err := e.Record()
	if err != nil {
		return false
	}
	p, ok := rec.(*vrec.Peering)
	return ok && p.Peer == *s.cfg.PeerOf
}

// bothSides are the peering records a check reads: this network's own in
// force and, for each, the peer's record about this network when
// Config.Theirs has it. The caller holds mu.
func (s *Source) bothSides() map[vrec.Name]*vrec.Peering {
	if s.cfg.Theirs == nil || len(s.peerings) == 0 {
		return s.peerings
	}
	out := maps.Clone(s.peerings)
	for _, p := range s.peerings {
		// A record filed under a name that is not its own is not read, so
		// one that names other networks gives nothing.
		if t := s.cfg.Theirs(p.Peer); t != nil && t.Network == p.Peer && t.Peer == s.cfg.Network {
			out[vrec.Name{Network: t.Network, Kind: vrec.KindPeering, Peer: t.Peer}] = t
		}
	}
	return out
}

// pairs are the peerings in force that may be acted on: both owners'
// records held and neither ended, at least one gateway named by both, and
// no clash. usable says which peers they are with. hashes are what the
// pairs were worked out from, for the table's own hash, and clashes is how
// many peerings are in force and not acted on because their prefixes
// clash. The caller holds mu.
//
// A peering clashes when a prefix this network imports under it overlaps
// one this network has granted, one the peer imports from this network
// under the same peering, or one this network imports from another peer.
// Translation at the border is not built: such a pair carries nothing.
func (s *Source) pairs(st *vrec.State, now time.Time) (out []fwd.Peering, usable map[[32]byte]bool, hashes [][32]byte, clashes uint64) {
	usable = map[[32]byte]bool{}
	var said []string
	for n, ours := range s.peerings {
		hashes = append(hashes, s.names[n].Hash)
		theirs := st.Peerings[vrec.Name{Network: ours.Peer, Kind: vrec.KindPeering, Peer: s.cfg.Network}]
		if theirs == nil {
			continue
		}
		if b, err := theirs.Encode(); err == nil {
			h := sha256.Sum256(b)
			// Not this network's record: marked so, to be no record's hash.
			h[0] ^= 0xff
			hashes = append(hashes, h)
		}
		if !inForce(ours, theirs, now) {
			continue
		}
		pair := fwd.Peering{Peer: ours.Peer, Expiry: min(ours.Expiry, theirs.Expiry)}
		for _, k := range ours.Borders {
			if theirs.Names(k) {
				pair.Borders = append(pair.Borders, k)
			}
		}
		for _, ip := range ours.Import {
			pair.Import = append(pair.Import, ip.Prefix)
		}
		for _, ep := range ours.Export {
			pair.Export = append(pair.Export, ep.Prefix)
		}
		if why := s.clash(st, ours, theirs, now); why != "" {
			// The table holds it too, marked: a border counts what it
			// refuses for it.
			clashes++
			said = append(said, fmt.Sprintf("with %x: %s", ours.Peer[:8], why))
			pair.Clash = true
		} else {
			usable[ours.Peer] = true
		}
		out = append(out, pair)
	}
	sort.Slice(out, func(i, j int) bool { return string(out[i].Peer[:]) < string(out[j].Peer[:]) })
	sort.Strings(said)
	if msg := strings.Join(said, "; "); msg != s.saidClash {
		s.saidClash = msg
		if msg == "" {
			s.cfg.Logf("records: no peering clashes any longer")
		} else {
			s.cfg.Logf("records: PEERING NOT ACTED ON, THE PREFIXES CLASH: %s: nothing crosses and no route by it is used until an owner changes its record", msg)
		}
	}
	return out, usable, hashes, clashes
}

// inForce reports whether a peering is in force: the peer's record about
// this network is held, both are live and they name a common border.
func inForce(ours, theirs *vrec.Peering, now time.Time) bool {
	if theirs == nil || !vrec.Live(ours, now) || !vrec.Live(theirs, now) {
		return false
	}
	for _, k := range ours.Borders {
		if theirs.Names(k) {
			return true
		}
	}
	return false
}

// clash says why a peering's prefixes clash, or "". The caller holds mu.
//
// Another of this network's peerings counts only when it is in force
// (inForce): a record no peer answers (a wrong network id, or one withdrawn
// on the other side), or one with no common border, carries nothing, so it
// blocks nothing.
func (s *Source) clash(st *vrec.State, ours, theirs *vrec.Peering, now time.Time) string {
	over := func(a netip.Prefix, bs []vrec.Prefix) (netip.Prefix, bool) {
		for _, b := range bs {
			if a.Overlaps(b.Prefix) {
				return b.Prefix, true
			}
		}
		return netip.Prefix{}, false
	}
	for _, ip := range ours.Import {
		for _, g := range s.grants {
			if !vrec.Live(g, now) {
				continue
			}
			if p, ok := over(ip.Prefix, g.Prefixes); ok {
				return fmt.Sprintf("%v of the import list overlaps %v granted to %x", ip.Prefix, p, g.Member[:8])
			}
		}
		if p, ok := over(ip.Prefix, theirs.Import); ok {
			return fmt.Sprintf("%v of the import list overlaps %v that the peer imports from this network", ip.Prefix, p)
		}
		for _, other := range s.peerings {
			if other == ours || !vrec.Live(other, now) {
				continue
			}
			if !inForce(other, st.Peerings[vrec.Name{Network: other.Peer, Kind: vrec.KindPeering, Peer: s.cfg.Network}], now) {
				continue
			}
			if p, ok := over(ip.Prefix, other.Import); ok {
				return fmt.Sprintf("%v of the import list overlaps %v imported from %x", ip.Prefix, p, other.Peer[:8])
			}
		}
	}
	return ""
}
