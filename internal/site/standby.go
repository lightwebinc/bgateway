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
	at     time.Time // when it arrived, by this gateway's clock
	made   time.Time // when the peer made it, by the peer's clock
	period uint32
	tags   [][record.SiteStateTag]byte
}

// probeOf is the probe interval a statement on p's link is held to: the one
// in force on the link, or this gateway's own while the peer states none.
func (n *Network) probeOf(p *peer) time.Duration {
	return max(p.g.Interval(), n.cfg.Probe)
}

// names reports whether the statement names tag under the period length
// this gateway runs.
func (n *Network) names(st *told, tag *[record.SiteStateTag]byte) bool {
	if uint64(st.period) != uint64(time.Duration(n.period.Load())/time.Second) { //nolint:gosec // a period is not negative
		return false
	}
	_, found := slices.BinarySearchFunc(st.tags, *tag, func(a, b [record.SiteStateTag]byte) int { return bytes.Compare(a[:], b[:]) })
	return found
}

// tells reports whether p has said, within the last two probe intervals and
// under the same period length as this gateway's, that it can open the
// batch tag names.
func (n *Network) tells(p *peer, tag *[record.SiteStateTag]byte, now time.Time) bool {
	st := p.state.Load()
	return st != nil && now.Sub(st.at) < 2*n.probeOf(p) && n.names(st, tag)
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

// stateSheets is how many sheets of one publisher's a gateway remembers,
// stateWindow how many probe intervals a batch of a publisher's on a sheet
// counts for, and stateBurst how many statements changes may cause at once:
// after those, one a probe interval.
const (
	stateSheets = 8
	stateWindow = 3
	stateBurst  = 4
)

// sheetSeen is a sheet this gateway took a batch on, and when it last did.
type sheetSeen struct {
	sheet chainhash.Hash
	seen  time.Time
}

// canOpen remembers, for each publisher, the sheets of the batches this
// gateway checked and took from it, and when: at most stateSheets each.
type canOpen struct {
	mu sync.Mutex
	m  map[[33]byte][]sheetSeen
}

// note takes in a checked batch of pub's on sheet.
func (c *canOpen) note(pub [33]byte, sheet chainhash.Hash, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.m == nil {
		c.m = map[[33]byte][]sheetSeen{}
	}
	o := c.m[pub]
	oldest := 0
	for i := range o {
		if o[i].sheet == sheet {
			o[i].seen = now
			return
		}
		if o[i].seen.Before(o[oldest].seen) {
			oldest = i
		}
	}
	if len(o) < stateSheets {
		c.m[pub] = append(o, sheetSeen{sheet, now})
		return
	}
	o[oldest] = sheetSeen{sheet, now}
}

// openTags names the batches this gateway can open now and delivers: for
// each publisher it delivered a checked batch of within window (not one it
// only kept for another gateway),
// and that is a member, each sheet of those batches it still holds, under
// each key of the publisher's it holds (and in the clear, while the topic
// is). What is older than the longest window any link has is forgotten.
func (n *Network) openTags(now time.Time, window, longest time.Duration) [][record.SiteStateTag]byte {
	type known struct {
		pub   [33]byte
		sheet chainhash.Hash
	}
	var ks []known
	n.can.mu.Lock()
	for pub, o := range n.can.m {
		live := o[:0]
		for _, t := range o {
			if now.Sub(t.seen) >= longest {
				continue
			}
			live = append(live, t)
			if now.Sub(t.seen) < window {
				ks = append(ks, known{pub, t.sheet})
			}
		}
		if len(live) == 0 {
			delete(n.can.m, pub)
			continue
		}
		n.can.m[pub] = live
	}
	n.can.mu.Unlock()
	var tags [][record.SiteStateTag]byte
	refs := map[[33]byte][][record.KeyRefSuite2]byte{}
	for _, k := range ks {
		if !n.Member(k.pub, now) || !n.chk.Holds(k.sheet) {
			continue
		}
		rs, ok := refs[k.pub]
		if !ok {
			rs = n.keys.refs(k.pub, now)
			if n.clearMode() {
				rs = append(rs, [record.KeyRefSuite2]byte{})
			}
			refs[k.pub] = rs
		}
		for _, ref := range rs {
			tags = append(tags, tagOf(n.network, k.pub, k.sheet, ref))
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

// hearing reports whether this gateway took in everything its topic
// brought since the last turn, as far as it can tell: no delivery record
// was dropped for want of room, no delivery connection was closed to make
// room, and where the gateway listens for delivery records, a connection is
// there. A gateway that is not hearing says it can open nothing, so the
// others of its site deliver. The schedule's loop alone calls it.
func (n *Network) hearing() bool {
	full, gone := n.Counters.InQueueFull.Load(), n.Counters.TopicEvicted.Load()
	conns, listens := n.feeds.len(), n.cfg.Plane.Deliver != "" || n.cfg.DeliverListener != nil
	if l := n.lane.Load(); l != nil {
		gone += l.Counters.Evicted.Load()
		conns += l.feeds.len()
		listens = true
	}
	ok := full == n.heardFull && gone == n.heardGone && (!listens || conns > 0)
	n.heardFull, n.heardGone = full, gone
	return ok
}

// stateTurn tells each gateway of this gateway's site what this gateway can
// open: when that changed, on a new stream, and otherwise once a probe
// interval, a little ahead of the probe it takes the place of. It is called
// once a turn of the schedule, so a change is said within a turn, while the
// changes come no faster than stateBurst and then one a probe interval: a
// change that waits is said with the next statement, and until then the
// others deliver more than they need to, or keep what they leave. Then the
// packets kept for a forwarder are looked over.
func (n *Network) stateTurn(ctx context.Context, now time.Time) {
	v := n.view.Load()
	if n.chk != nil && len(v.mates) > 0 {
		hears := n.hearing()
		if !hears {
			n.Counters.SiteStateDeaf.Add(1)
		}
		var longest time.Duration
		for _, p := range v.mates {
			longest = max(longest, stateWindow*n.probeOf(p))
		}
		period := uint32(min(time.Duration(n.period.Load())/time.Second, 1<<32-1)) //nolint:gosec // bounded
		byWindow := map[time.Duration][][record.SiteStateTag]byte{}
		for _, p := range v.mates {
			cur := p.cur.Load()
			if cur == nil || !p.up() {
				continue
			}
			every := n.probeOf(p)
			// A turn in which this gateway was not hearing is owed to
			// each gateway it had told something: the next statement to
			// it names nothing, however long it has to wait.
			if !hears && (len(p.toldTags) > 0 || p.toldOn != cur) {
				p.owe = true
			}
			var tags [][record.SiteStateTag]byte
			if !p.owe {
				var ok bool
				if tags, ok = byWindow[stateWindow*every]; !ok {
					tags = n.openTags(now, stateWindow*every, longest)
					byWindow[stateWindow*every] = tags
				}
			}
			fresh := p.toldOn != cur
			due := now.Sub(p.toldAt) >= every-min(every/4, 2*sealEvery)
			if !fresh && !due && p.toldPeriod == period && slices.Equal(p.toldTags, tags) {
				continue
			}
			if !p.toldTried.IsZero() && now.Sub(p.toldTried) < every && now.Sub(p.toldTried) >= 0 {
				continue // a send that failed may have cost its stamp
			}
			if fresh {
				p.changes, p.changesAt = stateBurst, now
			} else if d := now.Sub(p.changesAt); d > 0 {
				p.changes, p.changesAt = min(stateBurst, p.changes+float64(d)/float64(every)), now
			}
			change := !fresh && !due
			if change && p.changes < 1 {
				n.Counters.SiteStatesHeld.Add(1)
				continue
			}
			st := record.SiteState{Period: period, Tags: tags}
			sent, err := p.g.Tell(ctx, &st)
			switch {
			case sent:
				p.toldOn, p.toldPeriod, p.toldTags, p.toldAt, p.toldTried, p.owe = cur, period, tags, now, time.Time{}, false
				if change {
					p.changes--
				}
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

// kept is the packets of one batch this gateway left to a forwarder, the
// tag the forwarder had named, and when the batch was taken here.
type kept struct {
	winner, signer [33]byte
	tag            [record.SiteStateTag]byte
	made           uint64 // when the batch was made, in unix seconds: it picks the period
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
	mu     sync.Mutex
	q      []kept
	bytes  int
	max    int
	closed bool // the network is stopping: nothing more is kept
	// flushing is held while everything kept is delivered at a stop, so
	// that the device is not closed under it.
	flushing sync.Mutex
}

// hold takes the packets of a batch made at made and left to winner, which
// had named tag. When they do not fit, the oldest kept are delivered to
// make room, and counted: nothing said they were delivered elsewhere. It
// reports false for a batch larger than everything it may keep: the caller
// delivers that one, as a network that keeps nothing delivers all.
func (n *Network) hold(winner, signer [33]byte, tag [record.SiteStateTag]byte, made uint64, pkts [][]byte, now time.Time) bool {
	s := &n.standby
	k := kept{winner: winner, signer: signer, tag: tag, made: made, at: now, pkts: pkts}
	for _, p := range pkts {
		k.size += len(p)
	}
	if k.size > s.max {
		return false
	}
	var out []kept
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false
	}
	for s.bytes+k.size > s.max {
		out = append(out, s.q[0])
		s.bytes -= s.q[0].size
		s.q[0] = kept{}
		s.q = s.q[1:]
	}
	s.q = append(s.q, k)
	s.bytes += k.size
	s.mu.Unlock()
	for i := range out {
		n.Counters.StandbyForced.Add(uint64(len(out[i].pkts)))
		n.deliver(out[i].signer, out[i].pkts, nil)
		out[i].zero()
	}
	return true
}

// confirmed reports whether a gateway of the site that ranks below this
// one for the batch has said, since the batch was taken here, that it
// delivered batches under its tag: a statement that names the tag, that it
// made after, and that arrived after.
func (n *Network) confirmed(v *view, k *kept) bool {
	period := fwd.PeriodNumber(k.made, time.Duration(n.period.Load()))
	own := fwd.Rank(n.network, n.cfg.Identity, period)
	for _, p := range v.mates {
		st := p.state.Load()
		if st == nil || !st.made.After(k.at) || !st.at.After(k.at) || !n.names(st, &k.tag) {
			continue
		}
		if r := fwd.Rank(n.network, p.key, period); bytes.Compare(r[:], own[:]) < 0 {
			return true
		}
	}
	return false
}

// standbyTurn looks over what is kept. A batch is destroyed only when the
// forwarder it was left to, or another gateway of the site that ranks below
// this one for it, has since said that it delivers such batches (confirmed).
// Until then it waits, and it
// is delivered when anything says the forwarder may not have taken it: its
// stream ended, its statement is two probe intervals old or no longer names
// the tag, it is no longer of the site, or three probe intervals and a
// little more have passed. The forwarder may have delivered it all the
// same, so the site can see it twice.
func (n *Network) standbyTurn(v *view, now time.Time) {
	s := &n.standby
	s.mu.Lock()
	var due []kept
	left := s.q[:0]
	for _, k := range s.q {
		p := v.peers[k.winner]
		var st *told
		if p != nil {
			st = p.state.Load() // only a gateway of the site ever has one
		}
		switch {
		case n.confirmed(v, &k):
			k.zero()
		case st == nil || now.Sub(st.at) >= 2*n.probeOf(p) || !n.names(st, &k.tag) || now.Sub(k.at) > stateWindow*n.probeOf(p)+standbySlack:
			due = append(due, k)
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

// standbyFlush delivers everything kept, and keeps nothing from then on:
// the network is stopping, or is no longer a member, and nothing says the
// forwarder delivered what was left to it.
func (n *Network) standbyFlush() {
	s := &n.standby
	s.flushing.Lock()
	defer s.flushing.Unlock()
	s.mu.Lock()
	due := s.q
	s.q, s.bytes, s.closed = nil, 0, true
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
