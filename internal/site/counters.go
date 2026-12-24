package site

import (
	"reflect"
	"strings"
	"sync/atomic"
	"unicode"

	"github.com/lightwebinc/bgateway/internal/fabric"
)

// snake writes a field name in lower case with underscores.
func snake(s string) string {
	s = strings.ReplaceAll(s, "IPv6", "Ipv6")
	var b strings.Builder
	for i, r := range s {
		if unicode.IsUpper(r) && i > 0 {
			b.WriteByte('_')
		}
		b.WriteRune(unicode.ToLower(r))
	}
	return b.String()
}

// add sums every counter of v (a pointer to a struct of atomic.Uint64)
// into out, under prefix.
func add(out map[string]uint64, prefix string, v any) {
	rv := reflect.ValueOf(v).Elem()
	for i := range rv.NumField() {
		if c, ok := rv.Field(i).Addr().Interface().(*atomic.Uint64); ok {
			out[prefix+snake(rv.Type().Field(i).Name)] += c.Load()
		}
	}
}

// Snapshot is every counter of the network by name: its own, its links'
// summed over the gateways it has a link with ("link_..."), and the
// topic's ("topic_...", refusals by reason).
func (n *Network) Snapshot() map[string]uint64 {
	if n.dead.Load() {
		// A fault stopped the network and may have left a lock held:
		// nothing is read that needs one.
		return map[string]uint64{"panics": n.Counters.Panics.Load()}
	}
	out := map[string]uint64{}
	add(out, "", &n.Counters)
	var up, mates, matesUp uint64
	// The view is read under statMu, as retire's bookkeeping is done: a
	// link that is ending is counted once, here or among the retired.
	n.statMu.Lock()
	peers := n.view.Load().peers
	for k, v := range n.retired {
		out[k] += v
	}
	for p := range n.leaving {
		add(out, "link_", &p.g.Counters)
	}
	n.statMu.Unlock()
	for _, p := range peers {
		add(out, "link_", &p.g.Counters)
		switch {
		case p.control:
			mates++
			if p.up() {
				matesUp++
			}
		case p.up():
			up++
		}
	}
	// A link with a gateway of this gateway's own site is counted apart: it
	// carries nothing.
	out["links"], out["links_up"] = uint64(len(peers))-mates, up
	out["site_links"], out["site_links_up"] = mates, matesUp
	now := n.cfg.Now()
	if n.forwards(uint64(max(now.Unix(), 0)), now) { //nolint:gosec // not negative
		out["forwarder"] = 1
	} else {
		out["forwarder"] = 0
	}
	n.standby.mu.Lock()
	out["standby_bytes"] = uint64(n.standby.bytes) //nolint:gosec // a count
	n.standby.mu.Unlock()
	// The bounds: what waits now, and what is being checked.
	all, most := n.queuedNow()
	out["out_queued"], out["out_queued_max"] = uint64(all), uint64(most)                   //nolint:gosec // counts
	out["in_queued"] = uint64(len(n.inbox) + len(n.inboxCtl))                              //nolint:gosec // a count
	out["topic_conns"] = uint64(n.feeds.len())                                             //nolint:gosec // a count
	out["checks_busy"], out["openings_busy"] = uint64(len(n.slots)), uint64(len(n.checks)) //nolint:gosec // counts
	t := n.table()
	out["site_unbound"], out["routes_two_sites"] = uint64(len(t.Unbound())), uint64(t.TwoSites()) //nolint:gosec // counts
	out["peerings"] = uint64(t.Peerings())                                                        //nolint:gosec // a count
	if n.chk != nil {
		out["topic_accepted"] = n.chk.Counters.Accepted.Load()
		out["topic_sheets"] = n.chk.Counters.Sheets.Load()
		for _, r := range fabric.Reasons() {
			if r == fabric.Closed {
				continue // counted as topic_closed
			}
			out["topic_refused_"+r.String()] = n.chk.Counters.Refused[r].Load()
		}
		out["topic_keys"] = uint64(n.keys.len()) //nolint:gosec // a count
	}
	return out
}
