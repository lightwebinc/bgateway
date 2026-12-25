package transit

import (
	"encoding/hex"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/lightwebinc/bcommon/door"

	"github.com/lightwebinc/bgateway/internal/link"
	"github.com/lightwebinc/bgateway/internal/policy"
)

// Transit paid (program 39 S7 item 4): a station carries for a neighbor
// only while the neighbor's channel with it is funded. Each neighbor names
// the one channel it pays the station on (a flow5-v1 channel whose payer
// is the neighbor's identity key), and the door asks the funded-state feed
// of the station's bflow station for that channel, never the payer's other
// channels:
//
//	feed (the channel's own state)   door           station
//	funded                           Pass           carries
//	throttled (lapsed)               Slow           the feed's bucket, per neighbor
//	dropped, or not listed           Stop           refuses (transit_refused_unfunded)
//	no fresh feed                    Slow           never newly stopped by an outage
//	  ... but stopped before         Stop           staleness never lifts a stop
//
// The door is asked for the neighbor a hop carrier came from and for the
// neighbor it goes to: the neighbor pays for its carriage both ways, so an
// unfunded neighbor neither sends through the station nor is sent to. A
// neighbor slowed shares one bucket for both ways; the other neighbors'
// buckets are their own.

// Verdict is the door's answer for one neighbor.
type Verdict uint8

// Door verdicts.
const (
	Pass Verdict = iota
	Slow
	Stop
)

func (v Verdict) String() string {
	switch v {
	case Pass:
		return "pass"
	case Slow:
		return "slow"
	case Stop:
		return "stop"
	}
	return "invalid"
}

// DoorCounters count the door's verdicts.
type DoorCounters struct {
	Funded  atomic.Uint64 // passed: the channel is funded
	Slow    atomic.Uint64 // slowed: the channel lapsed, or no fresh feed
	Stopped atomic.Uint64 // stopped: the channel is dropped, not listed, or was stopped before the feed went stale
}

// Door judges a station's neighbors on their channels.
type Door struct {
	d        *door.Door
	f        *policy.Funded
	channels map[[33]byte][32]byte
	now      func() time.Time
	Counters DoorCounters
}

// feedLinks is the door's channel source: the feed held, for flow5-v1
// channels.
type feedLinks struct{ f *policy.Funded }

func (s feedLinks) Channel(key [33]byte, ch [32]byte) door.ChannelAnswer {
	a := s.f.PayerOf(key, ch, policy.LinkSchema)
	if !a.Have {
		return door.ChannelAnswer{}
	}
	out := door.ChannelAnswer{State: door.ChannelUnknown, At: a.GeneratedAt, Window: a.Window}
	if !a.Listed {
		return out
	}
	switch a.State {
	case policy.FeedFunded:
		out.State = door.ChannelFunded
	case policy.FeedThrottled:
		out.State = door.ChannelLapsed
	default:
		out.State = door.ChannelStopped
	}
	return out
}

// NewDoor makes a door over the feed f holds (the caller applies each feed
// it reads to f) for the neighbors' channels: every neighbor the station
// has must name one, or it is stopped. now is the door's clock (nil is
// time.Now).
func NewDoor(f *policy.Funded, channels map[[33]byte][32]byte, now func() time.Time) (*Door, error) {
	if f == nil {
		return nil, fmt.Errorf("%w: a door needs a funded rule", link.ErrConfig)
	}
	if now == nil {
		now = time.Now
	}
	bound := policy.MaxStaleWindows*policy.MaxCreditWindow + time.Second
	d, err := door.New(door.Config{Channels: feedLinks{f}, ChannelMaxAge: bound, Period: bound, Now: now})
	if err != nil {
		return nil, err
	}
	cp := make(map[[33]byte][32]byte, len(channels))
	for k, v := range channels {
		cp[k] = v
	}
	return &Door{d: d, f: f, channels: cp, now: now}, nil
}

// Judge is the verdict on a neighbor now.
func (d *Door) Judge(key [33]byte) Verdict {
	ch, ok := d.channels[key]
	if !ok {
		d.Counters.Stopped.Add(1)
		return Stop
	}
	g, st := d.d.AdmitChannel(hex.EncodeToString(key[:]), key[:], ch)
	switch {
	case st == door.StatusOK, st == door.StatusProofEnding && !g.Slow:
		d.Counters.Funded.Add(1)
		return Pass
	case st == door.StatusProofEnding:
		d.Counters.Slow.Add(1)
		return Slow
	case st == door.StatusProofUnknown:
		// Staleness never lifts a stop: a channel the last fresh feed did
		// not list as this neighbor's, or listed stopped, stays stopped
		// until a fresh feed shows it funded.
		if a := d.f.PayerOf(key, ch, policy.LinkSchema); a.Have && (!a.Listed || a.State == policy.FeedDropped) {
			d.Counters.Stopped.Add(1)
			return Stop
		}
		d.Counters.Slow.Add(1)
		return Slow
	}
	d.Counters.Stopped.Add(1)
	return Stop
}

// Admit is whether n bytes may cross to or from a neighbor now: Pass
// always, Slow while the neighbor's bucket has room, Stop never.
func (d *Door) Admit(key [33]byte, n int) (bool, Verdict) {
	switch v := d.Judge(key); v {
	case Pass:
		return true, v
	case Slow:
		return d.f.Take(key, n, d.now()), v
	default:
		return false, v
	}
}
