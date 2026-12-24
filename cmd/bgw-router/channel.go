package main

import (
	"encoding/hex"
	"sync/atomic"
	"time"

	"github.com/lightwebinc/bcommon/door"

	"github.com/lightwebinc/bgateway/internal/policy"
)

// Channel senders (program 39 S4, docs/bflow-seam.md "Channel senders"): a
// publisher the funded rule registers a channel for is admitted by
// bcommon's door, on proof kind 2, the channel id. The door asks a channel
// source, here the funded-state feed's channels member as last applied (the
// channel's own state and payer, never the payer's aggregate), and refuses
// whatever the feed cannot vouch for now. Its answer becomes the funded
// rule's state for the batch:
//
//	door                          rule        router
//	OK, or ending and not slow    funded      forwards
//	ending, slow (lapsed)         throttled   the feed's bucket (slow)
//	refused (stopped, unknown)    dropped     refuses, reason unfunded (stop)
//	unknown (no fresh feed)       throttled   never newly stopped by an outage
//	  ... but stopped before      dropped     a stop is never lifted by staleness
//
// A payment shows in the next feed as funded, and the publisher is
// forwarded again on its next batch.

// Channel decision results, for the metrics.
const (
	chanFunded = iota
	chanSlow
	chanStopped
	chanStale
	numChanResults
)

var chanResultNames = [numChanResults]string{"funded", "slow", "stopped", "stale"}

// feedChannels is the door's channel source: the feed held by the funded
// rule. It answers from memory.
type feedChannels struct{ f *policy.Funded }

func (s feedChannels) Channel(key [33]byte, ch [32]byte) door.ChannelAnswer {
	a := s.f.Payer(key, ch)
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

// channelDoor judges registered publishers through the door.
type channelDoor struct {
	d       *door.Door
	f       *policy.Funded
	regs    int
	results [numChanResults]atomic.Uint64
}

// newChannelDoor installs a door of channels alone as the funded rule's
// judge. Each answer stands for the rule's credit window times the
// channel's stale_windows (the door's own bound is set above any such
// hold). now is the door's clock (nil
// is time.Now).
func newChannelDoor(f *policy.Funded, now func() time.Time) (*channelDoor, error) {
	bound := policy.MaxStaleWindows*policy.MaxCreditWindow + time.Second
	d, err := door.New(door.Config{Channels: feedChannels{f}, ChannelMaxAge: bound, Period: bound, Now: now})
	if err != nil {
		return nil, err
	}
	cd := &channelDoor{d: d, f: f, regs: f.Channels()}
	f.SetJudge(cd.judge)
	return cd, nil
}

func (cd *channelDoor) judge(pub [33]byte, ch [32]byte) policy.FeedState {
	g, st := cd.d.AdmitChannel(hex.EncodeToString(pub[:]), pub[:], ch)
	switch {
	case st == door.StatusOK, st == door.StatusProofEnding && !g.Slow:
		cd.results[chanFunded].Add(1)
		return policy.FeedFunded
	case st == door.StatusProofEnding:
		cd.results[chanSlow].Add(1)
		return policy.FeedThrottled
	case st == door.StatusProofUnknown:
		cd.results[chanStale].Add(1)
		// Staleness never lifts a stop: a channel the last fresh feed did
		// not show paid by this publisher, or showed stopped, stays stopped
		// until a fresh feed shows it funded (ruling of 2026-12-23).
		if a := cd.f.Payer(pub, ch); a.Have && (!a.Listed || a.State == policy.FeedDropped) {
			return policy.FeedDropped
		}
		return policy.FeedThrottled
	}
	cd.results[chanStopped].Add(1)
	return policy.FeedDropped
}

func (cd *channelDoor) writeMetrics(w func(format string, args ...any)) {
	w("# HELP bgw_router_channel_publishers Publishers the funded rule registers a channel for (admitted by the door on their channel).\n# TYPE bgw_router_channel_publishers gauge\nbgw_router_channel_publishers %d\n", cd.regs)
	w("# HELP bgw_router_channel_decisions_total Door decisions on registered publishers' batches, per result (funded: forwarded; slow: a lapsed channel, throttled; stopped: refused, unfunded; stale: no fresh feed, throttled).\n# TYPE bgw_router_channel_decisions_total counter\n")
	for i, n := range chanResultNames {
		w("bgw_router_channel_decisions_total{result=%q} %d\n", n, cd.results[i].Load())
	}
}
