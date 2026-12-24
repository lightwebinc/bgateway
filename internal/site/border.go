package site

import (
	"bytes"
	"net/netip"
	"time"

	"github.com/lightwebinc/bgateway/internal/fwd"
	"github.com/lightwebinc/bgateway/internal/policy/packet"
)

// A border gateway is one gateway process that runs two networks whose
// owners peer: a network block for each, with its own home, its own key and
// its own table. A packet crosses from one table to the other inside the
// process, and leaves in a new batch signed with the gateway's stamp in the
// network it enters: the first sender's proof ends here, and this gateway
// answers for what it passes.
//
// It is never a transit hop for anything else. A packet crosses from
// network X to network Y only when all of this holds, checked for each
// packet against the records held that moment:
//
//   - both owners' peering records are in force, each naming the other
//     network and naming this gateway's key in X and its key in Y as
//     borders;
//   - this gateway holds a live grant with the role border in X and in Y;
//   - the peering's prefixes do not clash;
//   - the destination is inside a prefix X imports from Y;
//   - the source is its signer's own in X (inside a grant of X, never a
//     prefix X itself imports), and inside a prefix Y imports from X;
//   - the destination is inside a prefix Y exports to X: Y's peering
//     record has an export list, and one without lets nothing cross
//     (bvpc vrec.Crosses);
//   - the destination is Y's own: Y's table reaches it by a grant, not by a
//     prefix Y imports from a third network.
//
// The crossing is a routed hop: the hop limit goes down by one, and Y's
// inner size limit applies. Only unicast crosses, and only what came on a
// link or from the site: a batch of the topic never does.

// Join tells the networks of one gateway of each other, so that a packet
// may cross between two of them whose owners peer. Only a network with
// Config.Agreement set takes part. It is called before any of them runs.
func Join(nets ...*Network) {
	var in []*Network
	for _, n := range nets {
		if n != nil && n.cfg.Agreement != nil {
			in = append(in, n)
		}
	}
	for i, n := range in {
		others := append(append([]*Network{}, in[:i]...), in[i+1:]...)
		n.others.Store(&others)
	}
}

// peerFor is the network of this gateway that a packet for dst would cross
// to: one this network holds a peering record about whose import list has
// dst, and whose peering names this gateway as a border by either of its
// keys in either owner's record. Nil is none: the packet is this network's
// alone, and a gateway that runs both networks without being a border of
// their peering forwards it by the route record, to the border.
func (n *Network) peerFor(dst netip.Addr) *Network {
	others := n.others.Load()
	if others == nil || dst.IsMulticast() {
		return nil
	}
	for _, o := range *others {
		if a := n.cfg.Agreement(o.network); a != nil && a.Accepts(dst) && n.namedBorder(o, a) {
			return o
		}
	}
	return nil
}

// namedBorder reports whether a record of the peering between n and o
// names one of this gateway's two keys as a border. Whether the crossing
// is then allowed is cross's question; this one only picks who answers it.
func (n *Network) namedBorder(o *Network, ax *fwd.Peering) bool {
	x, y := n.cfg.Identity, o.cfg.Identity
	if ax.Names(x) || ax.Names(y) {
		return true
	}
	ay := o.cfg.Agreement(n.network)
	return ay != nil && (ay.Names(x) || ay.Names(y))
}

// crossable reports whether packets may cross between n and o now, and if
// not whether that is for a clash of prefixes.
func (n *Network) crossable(o *Network, ax, ay *fwd.Peering, now time.Time) (ok, clash bool) {
	xt, yt := n.table(), o.table()
	x, y := n.cfg.Identity, o.cfg.Identity
	switch {
	case !ax.Live(now) || !ay.Live(now):
		// One of the two records was withdrawn or has ended: at once, with
		// no table built.
		return false, false
	case !ax.Names(x) || !ay.Names(x) || !ax.Names(y) || !ay.Names(y):
		return false, false
	case !xt.Border(x, now) || !yt.Border(y, now):
		return false, false
	case xt.Clashes(o.network, now) || yt.Clashes(n.network, now):
		return false, true
	case xt.Peering(o.network, now) == nil || yt.Peering(n.network, now) == nil:
		return false, false
	}
	return true, false
}

// cross passes one packet that arrived in n, signed there by signer, to
// o's table, or counts why not. fromSite says it came from n's own site,
// not on a link. It reports whether the packet was handed to o: what n's
// meter counts for the link it came on.
func (n *Network) cross(o *Network, signer [33]byte, pkt []byte, in packet.Info, now time.Time, fromSite bool) bool {
	c := &n.Counters
	ax, ay := n.cfg.Agreement(o.network), o.cfg.Agreement(n.network)
	if ok, clash := n.crossable(o, ax, ay, now); !ok {
		if clash {
			c.CrossClash.Add(1)
		} else {
			c.CrossNoPeering.Add(1)
		}
		return false
	}
	// The far side's rule, kept here: in o this gateway signs only for
	// sources o imports from n. And never for one n itself imported: what
	// came in from a third network does not go on.
	if !n.table().Granted(signer, in.Src, now) || !ay.Accepts(in.Src) {
		c.CrossSource.Add(1)
		return false
	}
	if len(pkt) < 8 || pkt[7] <= 1 {
		c.CrossHopLimit.Add(1)
		if ans, ok := fwd.HopLimit(pkt, in, n.cfg.Address); ok {
			n.icmp(ans, fromSite, now)
		}
		return false
	}
	if mtu := int(o.mtu.Load()); len(pkt) > mtu {
		c.CrossTooBig.Add(1)
		if ans, ok := fwd.TooBig(pkt, in, mtu, n.cfg.Address); ok {
			n.icmp(ans, fromSite, now)
		}
		return false
	}
	ov := o.view.Load()
	gw, verdict := ov.table.Next(in.Dst, ov.table.FlowHash(in), now, func(k [33]byte) bool {
		p := ov.peers[k]
		return p != nil && p.up()
	})
	if ov.table.Imported(in.Dst) {
		// Not transitive: the destination is inside a prefix o imports by
		// a peering of its own, in force or not, clashing or not, so it is
		// a third network's. Every route by peering lies inside such a
		// prefix, so this one test covers them all.
		c.CrossTransit.Add(1)
		return false
	}
	if !ay.Exports(in.Dst) {
		// The far owner opens only its export list to this network: with
		// none, nothing crosses (vrec.Crosses, ErrExport).
		c.CrossNotExported.Add(1)
		return false
	}
	out := bytes.Clone(pkt)
	out[7]--
	switch {
	case verdict == fwd.Unicast:
		// It waits in o's queue for that gateway and leaves in o's next
		// batch to it: o's stamp, o's stamps a second, o's link at the meter.
		select {
		case ov.peers[gw].q <- out:
			c.CrossOut.Add(1)
			o.Counters.CrossIn.Add(1)
		default:
			o.Counters.OutQueueFull.Add(1)
			return false
		}
	case verdict == fwd.Local && ov.table.Granted(o.cfg.Identity, in.Dst, now):
		// This gateway's own site in o.
		c.CrossOut.Add(1)
		o.Counters.CrossIn.Add(1)
		if err := o.cfg.Device.Emit(out); err != nil {
			o.Counters.InEmitErrors.Add(1)
		} else {
			o.Counters.CrossDelivered.Add(1)
		}
	default:
		// No gateway of o's is up for it, or o names it nowhere: nothing
		// that crossed goes to a topic.
		c.CrossNoPath.Add(1)
		return false
	}
	return true
}

// icmp sends an ICMPv6 error of this gateway's back toward the source of
// a packet that could not cross: to the site's device, or through this
// network's table to the gateway the source is behind. It is held to the
// rate of the "packet too big" answers.
func (n *Network) icmp(ans []byte, toSite bool, now time.Time) {
	if !n.tooBigAllowed(now) {
		return
	}
	if toSite {
		_ = n.cfg.Device.Emit(ans)
		return
	}
	if in, err := packet.Parse(ans); err == nil {
		n.forward(n.view.Load(), ans, in, now)
	}
}
