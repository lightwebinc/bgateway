package site

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lightwebinc/bgateway/internal/fabric"
	"github.com/lightwebinc/bgateway/internal/link"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/seal"
)

// Sealing to the topic (docs/topic-sealing.md): the sender's schedule of
// period keys and their handover, and the keys held of other senders.
const (
	// MaxPeriod is the longest period a network runs by: the longest life
	// of one period key.
	MaxPeriod = 24 * time.Hour
	// KeyOverlap is how long a period key is held after its period ended:
	// the clock difference allowed for, and a batch's travel and repair.
	KeyOverlap = 2 * time.Minute
	// MaxLead is the longest a period's secret is drawn and handed ahead of
	// the period; a short period has half its length.
	MaxLead = 2 * time.Minute
	// MaxSenderKeys bounds the period keys held for one sender.
	MaxSenderKeys = 8
)

// sealEvery is how often the schedule is looked over and keys handed.
var sealEvery = time.Second

// leadOf is how far ahead of its end a period's successor is drawn.
func leadOf(length time.Duration) time.Duration { return min(MaxLead, length/2) }

// keyID names a period key held: the sender, then its key reference.
type keyID [33 + record.KeyRefSuite2]byte

func idOf(pub [33]byte, ref [record.KeyRefSuite2]byte) keyID {
	var id keyID
	copy(id[:], pub[:])
	copy(id[33:], ref[:])
	return id
}

// heldKey is one sender's key for one period, as this gateway holds it: it
// opens, and cannot seal.
type heldKey struct {
	store    *keyStore
	key      *seal.TopicKey
	notAfter time.Time
}

// Open opens a body under the key, unless it was destroyed meanwhile.
func (h *heldKey) Open(seq uint64, aad, sealed []byte) ([]byte, error) {
	h.store.mu.RLock()
	defer h.store.mu.RUnlock()
	return h.key.Open(seq, aad, sealed)
}

// keyStore holds the period keys other senders handed this gateway.
type keyStore struct {
	mu      sync.RWMutex
	m       map[keyID]*heldKey
	dropped *atomic.Uint64
}

// find is the key a sealed batch names, or nil: one lookup.
func (s *keyStore) find(pub [33]byte, ref [record.KeyRefSuite2]byte, now time.Time) fabric.Opener {
	s.mu.RLock()
	h := s.m[idOf(pub, ref)]
	s.mu.RUnlock()
	if h == nil || now.After(h.notAfter.Add(KeyOverlap)) {
		return nil
	}
	return h
}

// drop destroys one key. The caller holds mu.
func (s *keyStore) drop(id keyID) {
	s.m[id].key.Forget()
	delete(s.m, id)
	s.dropped.Add(1)
}

// sweep destroys every key whose period ended longer ago than the overlap.
func (s *keyStore) sweep(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, h := range s.m {
		if now.After(h.notAfter.Add(KeyOverlap)) {
			s.drop(id)
		}
	}
}

// forget destroys every key of one sender.
func (s *keyStore) forget(pub [33]byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id := range s.m {
		if [33]byte(id[:33]) == pub {
			s.drop(id)
		}
	}
}

// clear destroys every key.
func (s *keyStore) clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id := range s.m {
		s.drop(id)
	}
}

func (s *keyStore) len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.m)
}

// take judges a handover from pub, the link's peer, and holds the key it
// gives (docs/topic-sealing.md, section 6.4, steps 4 to 9).
func (s *keyStore) take(pub [33]byte, network [32]byte, h *record.Handover, now time.Time) link.Verdict {
	end := time.Unix(int64(h.NotAfter), 0)
	switch {
	case end.After(now.Add(2 * MaxPeriod)):
		return link.HandoverBad
	case !end.After(now):
		return link.HandoverLate
	}
	k, err := seal.OpenOnly(&h.Hand, seal.TopicNames{Publisher: pub, Network: network, Run: h.Run, Period: h.Period})
	if err != nil {
		return link.HandoverBad
	}
	id := idOf(pub, h.KeyRef())
	s.mu.Lock()
	defer s.mu.Unlock()
	if cur := s.m[id]; cur != nil {
		same := cur.key.Equal(k) && cur.notAfter.Equal(end)
		k.Forget()
		if same {
			return link.HandoverKept
		}
		return link.HandoverConflict
	}
	// At most MaxSenderKeys for one sender: the key that ends first goes,
	// then the lowest run id, then the lowest period.
	var first keyID
	held := 0
	for o, hk := range s.m {
		if [33]byte(o[:33]) != pub {
			continue
		}
		if now.After(hk.notAfter.Add(KeyOverlap)) {
			s.drop(o)
			continue
		}
		f := s.m[first]
		if held == 0 || hk.notAfter.Before(f.notAfter) || (hk.notAfter.Equal(f.notAfter) && bytes.Compare(o[:], first[:]) < 0) {
			first = o
		}
		held++
	}
	if held >= MaxSenderKeys {
		s.drop(first)
	}
	s.m[id] = &heldKey{store: s, key: k, notAfter: end}
	return link.HandoverTaken
}

// sending is this gateway's run on the network and its schedule. T(p) is
// start, T(p+1) is end; once the next period's secret is drawn, T(p+2) is
// nextEnd.
type sending struct {
	mu         sync.Mutex
	run        *seal.TopicSender
	start, end time.Time
	length     time.Duration // L(p)
	prepared   bool
	nextLength time.Duration // L(p+1), fixed when its secret is drawn
	nextEnd    time.Time
	last       time.Time // the latest the clock has read
}

// clearMode reports whether packets travel on the topic in the clear: the
// owner and the operator both allow it. Otherwise the topic is sealed.
func (n *Network) clearMode() bool { return n.cfg.ClearTopic && n.clear.Load() }

// endRun destroys the run. The caller holds send.mu.
func (n *Network) endRun() {
	if n.send.run != nil {
		n.send.run.Destroy()
		n.send.run = nil
	}
}

// advance brings the schedule to now and returns the run to seal under: it
// starts a run when there is none, draws the next period's secret at its
// lead time, steps at the period's end, and starts over when the clock has
// lost the schedule. The caller holds send.mu.
func (n *Network) advance(now time.Time) (*seal.TopicSender, error) {
	sd := &n.send
	for range 2 {
		if sd.run != nil {
			after := sd.nextEnd // T(p+2)
			if !sd.prepared {
				after = sd.end.Add(time.Duration(n.period.Load()))
			}
			if now.Before(sd.last.Add(-link.Skew)) || !now.Before(after) {
				n.endRun()
			}
		}
		if sd.run == nil {
			run, err := seal.NewTopicSender(n.cfg.Identity, n.network, &n.seq)
			if err != nil {
				return nil, err
			}
			sd.run, sd.start, sd.length, sd.prepared, sd.last = run, now, time.Duration(n.period.Load()), false, now
			sd.end = now.Add(sd.length)
			n.Counters.RunsStarted.Add(1)
		}
		if now.After(sd.last) {
			sd.last = now
		}
		var err error
		if !sd.prepared && !now.Before(sd.end.Add(-leadOf(sd.length))) {
			if err = sd.run.Prepare(); err == nil {
				sd.prepared, sd.nextLength = true, time.Duration(n.period.Load())
				sd.nextEnd = sd.end.Add(sd.nextLength)
			}
		}
		if err == nil && !now.Before(sd.end) {
			if err = sd.run.Step(); err == nil {
				sd.start, sd.end, sd.length, sd.prepared = sd.end, sd.nextEnd, sd.nextLength, false
			}
		}
		if err == nil {
			return sd.run, nil
		}
		if !errors.Is(err, seal.ErrPeriod) {
			return nil, err
		}
		n.endRun() // the run has no further period: a new one
	}
	return nil, seal.ErrPeriod
}

// sealBody seals one packets body under the run's current period key. The
// run draws the seq. A wrapped count or a spent key seals nothing and ends
// the run: the next batch starts a new one.
func (n *Network) sealBody(plain []byte) (seq uint64, ref, body []byte, err error) {
	n.send.mu.Lock()
	defer n.send.mu.Unlock()
	run, err := n.advance(n.cfg.Now())
	if err != nil {
		return 0, nil, nil, err
	}
	seq, ref, body, err = run.Seal(record.Magic2, record.TypeIPPackets, plain)
	if errors.Is(err, seal.ErrSeq) || errors.Is(err, seal.ErrSpent) {
		n.endRun()
	}
	return seq, ref, body, err
}

// unixCeil is t in unix seconds, rounded up.
func unixCeil(t time.Time) uint32 {
	s := t.Unix()
	if t.Nanosecond() > 0 {
		s++
	}
	return uint32(min(max(s, 0), 1<<32-1)) //nolint:gosec // bounded
}

// sealTurn is one turn of the schedule: keys whose time has passed are
// destroyed, the run is brought to now, and every member with a proven link
// is handed what it was not yet handed on its stream: the current period's
// secret, unless the period ends within a minute, and the next one's once
// it is drawn.
func (n *Network) sealTurn(ctx context.Context) {
	now := n.cfg.Now()
	n.keys.sweep(now)
	if n.pub == nil {
		return
	}
	var hs []record.Handover
	defer func() {
		for i := range hs {
			clear(hs[i].Hand[:])
		}
	}()
	n.send.mu.Lock()
	if n.clearMode() {
		n.endRun() // nothing is sealed in clear mode: no run, no handover
		n.send.mu.Unlock()
		return
	}
	run, err := n.advance(now)
	if err == nil {
		// Each secret is copied once, into the handover that is cleared
		// when this turn ends.
		hs = make([]record.Handover, 2)
		k := 0
		if n.send.end.Sub(now) > link.Skew {
			if p, ok := run.Current(&hs[k].Hand); ok {
				hs[k].Run, hs[k].Period, hs[k].NotAfter = run.Run(), p, unixCeil(n.send.end)
				k++
			}
		}
		if p, ok := run.Next(&hs[k].Hand); ok {
			hs[k].Run, hs[k].Period, hs[k].NotAfter = run.Run(), p, unixCeil(n.send.nextEnd)
			k++
		}
		hs = hs[:k]
	}
	n.send.mu.Unlock()
	if len(hs) == 0 {
		return
	}
	// One view of the peers and the table, and one reading of the group,
	// for the whole turn: this gateway and every peer are judged by the
	// same membership. Read apart, a change between the two could hand a
	// secret where no state of the group allowed it.
	v := n.view.Load()
	m := n.membersOf(v.table, now)
	if !m.holds(n.cfg.Identity) {
		return
	}
	for _, p := range v.peers {
		// A link is made on the grant and the route alone: the group is
		// asked here.
		if !p.up() || !m.holds(p.key) {
			continue
		}
		// A handover can wait on its peer for seconds, so the view the
		// turn began with may be old by the time this peer's turn comes.
		// It is taken again here: the peer must still be this link, and
		// one fresh membership must hold this gateway and the peer both.
		// A change during one peer's handovers is what is left: that peer
		// can still receive up to two period keys (current and next).
		fv := n.view.Load()
		if fv.peers[p.key] != p {
			continue
		}
		if fm := n.membersOf(fv.table, n.cfg.Now()); !fm.holds(n.cfg.Identity) || !fm.holds(p.key) {
			continue
		}
		for i := range hs {
			sent, err := p.g.Hand(ctx, &hs[i])
			switch {
			case sent:
				n.Counters.HandoversSent.Add(1)
			case errors.Is(err, link.ErrStamps):
				n.fail(err)
				return
			case err != nil:
				// The link waits an interval before it tries this peer
				// again: a write that keeps failing costs one stamp an
				// interval.
				n.Counters.HandoverErrors.Add(1)
			}
		}
	}
}

// sealLoop runs the schedule until ctx ends, then destroys every key.
func (n *Network) sealLoop(ctx context.Context) {
	t := time.NewTicker(sealEvery)
	defer t.Stop()
	for {
		n.sealTurn(ctx)
		select {
		case <-ctx.Done():
			n.forgetKeys()
			return
		case <-t.C:
		}
	}
}

// forgetKeys destroys the run and every key held of other senders.
func (n *Network) forgetKeys() {
	n.send.mu.Lock()
	n.endRun()
	n.send.mu.Unlock()
	n.keys.clear()
}
