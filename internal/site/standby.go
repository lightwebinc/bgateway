package site

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bgateway/internal/fwd"
	"github.com/lightwebinc/bgateway/internal/link"
	"github.com/lightwebinc/bgateway/internal/record"
)

// One forwarder per site, by publisher (docs/site.md): what each gateway of
// a site tells the others it can open, and what a gateway that stands back
// keeps in case the forwarder is gone.

// StateLabel opens what a site state's tag hashes.
const StateLabel = "bgateway site state v1"

// DefaultStandby is how many bytes of packets a network keeps of batches it
// left to its site's forwarder: what three full queues hold.
const DefaultStandby = 3 * DefaultQueue * fwd.MinMTU

// MaxStandby is the most a network's standby bound may be set to.
const MaxStandby = 1 << 30

// StandbyBound is the bytes the network keeps for a forwarder at most.
func (n *Network) StandbyBound() int { return n.standby.max }

// standbySlack is how much longer than three probe intervals a packet is
// kept: the time to notice that the forwarder is gone.
var standbySlack = 2 * time.Second

// tagOf names a topic batch a gateway can open: the first 16 bytes of the
// SHA-256 of StateLabel, the network, the publisher's key, the txid of the
// sheet the batch's stamp is on, and the batch's key reference (20 bytes of
// zero for a batch in the clear).
func tagOf(network [32]byte, pub [33]byte, sheet chainhash.Hash, ref [record.KeyRefSuite2]byte) (t [record.SiteStateTag]byte) {
	b := make([]byte, 0, len(StateLabel)+32+33+32+record.KeyRefSuite2)
	b = append(b, StateLabel...)
	b = append(b, network[:]...)
	b = append(b, pub[:]...)
	b = append(b, sheet[:]...)
	b = append(b, ref[:]...)
	h := sha256.Sum256(b)
	copy(t[:], h[:])
	return t
}

// told is what a gateway of this gateway's site last said it can open.
type told struct {
	at     time.Time
	period uint32
	tags   [][record.SiteStateTag]byte
}

// probeOf is the probe interval a statement on p's link is held to: the one
// in force on the link, or this gateway's own while the peer states none.
func (n *Network) probeOf(p *peer) time.Duration {
	return max(p.g.Interval(), n.cfg.Probe)
}

// tells reports whether p has said, within the last two probe intervals and
// under the same period length as this gateway's, that it can open the
// batch tag names.
func (n *Network) tells(p *peer, tag *[record.SiteStateTag]byte, now time.Time) bool {
	st := p.state.Load()
	if st == nil || uint64(st.period) != uint64(time.Duration(n.period.Load())/time.Second) || now.Sub(st.at) >= 2*n.probeOf(p) { //nolint:gosec // a period is not negative
		return false
	}
	_, found := slices.BinarySearchFunc(st.tags, *tag, func(a, b [record.SiteStateTag]byte) int { return bytes.Compare(a[:], b[:]) })
	return found
}

// lowest is the gateway of this gateway's site that ranks lowest for a
// batch made at the unix time made, of those that rank below this gateway
// and are live: the table counts them for the site (fwd.Table.Mate), the
// link is proven up, and they are members. With a tag, only those that say
// they can open the batch it names. Nil is none: this gateway forwards.
func (n *Network) lowest(made uint64, now time.Time, tag *[record.SiteStateTag]byte) *peer {
	v := n.view.Load()
	if len(v.mates) == 0 {
		return nil
	}
	period := fwd.PeriodNumber(made, time.Duration(n.period.Load()))
	rank := fwd.Rank(n.network, n.cfg.Identity, period)
	var best *peer
	for _, p := range v.mates {
		if !p.up() || !v.table.Mate(p.key, now) || !n.Member(p.key, now) {
			continue
		}
		r := fwd.Rank(n.network, p.key, period)
		if bytes.Compare(r[:], rank[:]) >= 0 || (tag != nil && !n.tells(p, tag, now)) {
			continue
		}
		best, rank = p, r
	}
	return best
}

// opened is what this gateway has taken from one publisher on the topic.
type opened struct {
	sheets [2]chainhash.Hash // the sheets of its last batches, newest first
	seen   time.Time
}

// canOpen remembers, for each publisher, the sheets of the batches this
// gateway checked and took from it.
type canOpen struct {
	mu sync.Mutex
	m  map[[33]byte]*opened
}

// note takes in a checked batch of pub's on sheet.
func (c *canOpen) note(pub [33]byte, sheet chainhash.Hash, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	o := c.m[pub]
	if o == nil {
		if c.m == nil {
			c.m = map[[33]byte]*opened{}
		}
		o = &opened{}
		c.m[pub] = o
	}
	if o.seen = now; o.sheets[0] != sheet {
		o.sheets[0], o.sheets[1] = sheet, o.sheets[0]
	}
}

// openTags lists what this gateway can open now, lowest first: for each
// publisher it has taken a batch from within two periods and holds a
// member, each sheet of those batches it still holds, with each period key
// of the publisher's it holds and, in clear mode, with no key.
func (n *Network) openTags(now time.Time) [][record.SiteStateTag]byte {
	type known struct {
		pub    [33]byte
		sheets [2]chainhash.Hash
	}
	var ks []known
	n.can.mu.Lock()
	for pub, o := range n.can.m {
		if now.Sub(o.seen) > 2*time.Duration(n.period.Load()) {
			delete(n.can.m, pub)
			continue
		}
		ks = append(ks, known{pub, o.sheets})
	}
	n.can.mu.Unlock()
	var tags [][record.SiteStateTag]byte
	for _, k := range ks {
		if !n.Member(k.pub, now) {
			continue
		}
		refs := n.keys.refs(k.pub, now)
		if n.clearMode() {
			refs = append(refs, [record.KeyRefSuite2]byte{})
		}
		for _, sheet := range k.sheets {
			if sheet == (chainhash.Hash{}) || !n.chk.Holds(sheet) {
				continue
			}
			for _, ref := range refs {
				tags = append(tags, tagOf(n.network, k.pub, sheet, ref))
			}
		}
	}
	slices.SortFunc(tags, func(a, b [record.SiteStateTag]byte) int { return bytes.Compare(a[:], b[:]) })
	tags = slices.Compact(tags)
	if len(tags) > record.MaxSiteStateTags {
		// The rest is not said, so nobody stands back for it.
		n.Counters.SiteStateOver.Add(1)
		tags = tags[:record.MaxSiteStateTags]
	}
	return tags
}

// stateTurn tells each gateway of this gateway's site what this gateway can
// open: when that changed, on a new stream, and otherwise once a probe
// interval, a little ahead of the probe it takes the place of. It is called
// once a turn of the schedule, so a change is said within a turn. Then the
// packets kept for a forwarder are looked over.
func (n *Network) stateTurn(ctx context.Context, now time.Time) {
	v := n.view.Load()
	if n.chk != nil && len(v.mates) > 0 {
		st := record.SiteState{Period: uint32(min(time.Duration(n.period.Load())/time.Second, 1<<32-1)), Tags: n.openTags(now)} //nolint:gosec // bounded
		for _, p := range v.mates {
			cur := p.cur.Load()
			if cur == nil || !p.up() {
				continue
			}
			every := n.probeOf(p)
			same := p.toldOn == cur && p.toldPeriod == st.Period && slices.Equal(p.toldTags, st.Tags)
			if same && now.Sub(p.toldAt) < every-min(every/4, 2*sealEvery) {
				continue
			}
			if !p.toldTried.IsZero() && now.Sub(p.toldTried) < every && now.Sub(p.toldTried) >= 0 {
				continue // a send that failed may have cost its stamp
			}
			sent, err := p.g.Tell(ctx, &st)
			switch {
			case sent:
				p.toldOn, p.toldPeriod, p.toldTags, p.toldAt, p.toldTried = cur, st.Period, st.Tags, now, time.Time{}
				n.Counters.SiteStatesSent.Add(1)
			case errors.Is(err, link.ErrStamps):
				n.fail(err)
				return
			case err != nil:
				p.toldTried = now
				n.Counters.SiteStateErrors.Add(1)
			}
		}
	}
	n.standbyTurn(v, now)
}

// kept is the packets of one batch this gateway left to a forwarder.
type kept struct {
	winner, signer [33]byte
	at             time.Time
	pkts           [][]byte
	size           int
}

func (k *kept) zero() {
	for _, p := range k.pkts {
		clear(p)
	}
	k.pkts = nil
}

// standby holds, in memory only, the packets of the batches this gateway
// left to its site's forwarder: the newest, up to max bytes.
type standby struct {
	mu    sync.Mutex
	q     []kept
	bytes int
	max   int
}

// hold takes the packets of a batch left to winner. When they do not fit,
// the oldest kept go, and are counted.
func (n *Network) hold(winner, signer [33]byte, pkts [][]byte, now time.Time) {
	s := &n.standby
	k := kept{winner: winner, signer: signer, at: now, pkts: pkts}
	for _, p := range pkts {
		k.size += len(p)
	}
	if k.size > s.max {
		if s.max > 0 {
			n.Counters.StandbyDropped.Add(uint64(len(pkts)))
		}
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.bytes+k.size > s.max {
		n.Counters.StandbyDropped.Add(uint64(len(s.q[0].pkts)))
		s.bytes -= s.q[0].size
		s.q[0].zero()
		s.q = s.q[1:]
	}
	s.q = append(s.q, k)
	s.bytes += k.size
}

// standbyTurn looks over what is kept. Packets kept for a forwarder that
// was declared dead, or whose statement went stale, are delivered: the
// forwarder may have delivered some of them, so the site can see those
// twice. Packets kept for a forwarder whose statement is fresh stay for
// three probe intervals and a little more. All others are destroyed: their
// forwarder's stream ended without dying, or it is no longer of the site.
func (n *Network) standbyTurn(v *view, now time.Time) {
	s := &n.standby
	s.mu.Lock()
	var due []kept
	left := s.q[:0]
	for _, k := range s.q {
		p := v.peers[k.winner]
		var st *told
		if p != nil && p.control {
			st = p.state.Load()
		}
		switch {
		case p == nil || !p.control:
			k.zero()
		case p.dead.Load() || (st != nil && now.Sub(st.at) >= 2*n.probeOf(p)) || (st == nil && now.Sub(k.at) <= standbySlack):
			// Silent, or its stream just ended: it may not have
			// delivered this.
			due = append(due, k)
		case st == nil || now.Sub(k.at) > 3*n.probeOf(p)+standbySlack:
			k.zero()
		default:
			left = append(left, k)
			continue
		}
		s.bytes -= k.size
	}
	clear(s.q[len(left):])
	s.q = left
	s.mu.Unlock()
	for i := range due {
		n.Counters.StandbyDelivered.Add(uint64(len(due[i].pkts)))
		n.deliver(due[i].signer, due[i].pkts, nil)
		due[i].zero()
	}
}

// drop destroys everything kept.
func (s *standby) drop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.q {
		s.q[i].zero()
	}
	s.q, s.bytes = nil, 0
}
