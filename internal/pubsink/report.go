package pubsink

import (
	"fmt"
	"io"
	"math"
	"slices"
	"sort"
	"strings"
	"text/tabwriter"
)

// ClockNote is the report's standing statement about what a latency number
// means.
const ClockNote = "Latency is arrival_us (sink clock) minus created_us (publisher clock). " +
	"Across hosts it is only as good as the clock sync between them: run chrony on both and " +
	"record the offset (chronyc tracking) before and after; an error of the offset's size is in every number. " +
	"A same-host run shares one clock and measures only the local path, not the plane."

// RepairNote says what the sink cannot see.
const RepairNote = "Repair is not visible on the delivery lane: a repaired batch shows only as latency in the tail. " +
	"Read the edge listener's NACK and repair counters for the run window to attribute the tail. " +
	"NACK repair is never disabled for these runs."

// Percentiles summarises a sample in microseconds (nearest rank).
type Percentiles struct {
	N                             int
	Min, P50, P90, P99, P999, Max int64
}

func percentiles(v []int64) Percentiles {
	if len(v) == 0 {
		return Percentiles{}
	}
	s := slices.Clone(v)
	slices.Sort(s)
	rank := func(q float64) int64 {
		i := int(math.Ceil(q*float64(len(s)))) - 1
		return s[max(0, min(i, len(s)-1))]
	}
	return Percentiles{N: len(s), Min: s[0], P50: rank(0.50), P90: rank(0.90), P99: rank(0.99), P999: rank(0.999), Max: s[len(s)-1]}
}

// Group is one batch size's results.
type Group struct {
	// Packets is the configured batch size (the phase's maxPackets), or the
	// batch's packet count for logs that predate max_packets.
	Packets        int
	Sent, Received int // batches (Received counts first arrivals of sent batches)
	Lost           int
	Refused        int            // received batches no verify accepted (verify ran)
	Trips          map[string]int // what closed the sent batches: packets, bytes, wait, flush
	Size           Percentiles    // packets actually in the sent batches
	Source         Percentiles    // created minus the oldest packet's generation time
	Atomic         int            // sent batches that carried their tree (first of a tree)
	Latency        Percentiles
	Window         Percentiles // time the oldest packet waited in the batcher
	Queue          Percentiles // time the closed batch waited for Build
	PacketBytes    int64       // sum over sent batches
	RecordBytes    int64       // submission record bytes, sum over sent batches
	// Delivered is the bytes a consumer's lane carries per batch: the 36-byte
	// delivery header plus the payload, summed over received batches.
	Delivered       int64
	DeliveredPacket int64 // packet bytes of the received batches
}

// Overhead is delivered lane bytes over packet bytes, minus one: the lane's
// cost of carrying the packets (the plane's 92-byte frame header and any
// fragmentation are not on the lane and are not counted).
func (g *Group) Overhead() float64 {
	if g.DeliveredPacket == 0 {
		return 0
	}
	return float64(g.Delivered)/float64(g.DeliveredPacket) - 1
}

// Report is the joined result of a run.
type Report struct {
	Sent            int // batches in the send log
	Received        int // batch lines in the receive log (with duplicates)
	Matched         int // distinct sent batches received
	Lost            int
	Duplicates      int // receive lines beyond the first per batch
	Reordered       int // first arrivals whose seq is below one already seen from that publisher
	Unknown         int // received batches the send log does not know
	ContentMismatch int // first arrivals whose ContentID differs from the sent one
	TopicMismatch   int // first arrivals with topic_ok 0
	RecvErrors      int // objects the sink could not read
	VerifyOK        int
	VerifyFail      int
	VerifySkip      int
	// VerifyReasons counts failed verifies by reason (tree_miss, script, ...).
	VerifyReasons map[string]int
	// Parked counts receive lines a parking verifier held for their tree;
	// of those, ParkedVerified verified after the wait, ParkExpired were
	// refused as tree_miss when the tree did not arrive in time, ParkFull
	// were evicted by a park bound, and ParkedRefused failed verification
	// for another reason once released. ParkWait is the time they waited.
	Parked, ParkedVerified, ParkedRefused, ParkExpired, ParkFull int
	ParkWait                                                     Percentiles
	// Verified is distinct sent batches that arrived and that some verify
	// accepted; Refused is those that arrived and none accepted. Both are
	// zero when no verify ran. Sent minus Verified is lost or refused.
	Verified, Refused int
	// OutpointReuse is sent batches spending a (tree, vout) that an earlier
	// sent batch in the same logs spent: a router refuses them as a postage
	// double spend.
	OutpointReuse int
	Phases        []PhaseEntry
	// Warnings are measurement problems the numbers alone would hide.
	Warnings        []string
	NegativeLatency int      // arrivals stamped before their created time (clock skew)
	LostSeqs        []uint64 // the first 32 lost seqs
	Latency         Percentiles
	VerifyUs        Percentiles // over verifies that passed only
	ByEncoding      map[string]Percentiles
	Groups          []Group
	SendHosts       []string
	RecvHosts       []string
}

// SameHost reports whether both logs name the same single host.
func (r *Report) SameHost() bool {
	return len(r.SendHosts) == 1 && len(r.RecvHosts) == 1 && r.SendHosts[0] == r.RecvHosts[0]
}

type batchKey struct {
	pub string
	seq uint64
}

// JoinReaders parses a send log and a receive log and joins them.
func JoinReaders(send, recv io.Reader) (*Report, error) {
	s, err := ParseLogs(send)
	if err != nil {
		return nil, fmt.Errorf("send log: %w", err)
	}
	r, err := ParseLogs(recv)
	if err != nil {
		return nil, fmt.Errorf("receive log: %w", err)
	}
	return Join(s, r), nil
}

// Join matches receive lines to send lines by (publisher, seq).
func Join(send, recv *Logs) *Report {
	rep := &Report{ByEncoding: map[string]Percentiles{}, VerifyReasons: map[string]int{}, Phases: slices.Clone(send.Phases)}
	rep.SendHosts = hosts(send.Headers, logKindSend)
	rep.RecvHosts = hosts(recv.Headers, logKindRecv)

	sent := make(map[batchKey]*SendEntry, len(send.Sends))
	for i := range send.Sends {
		e := &send.Sends[i]
		sent[batchKey{e.Pub, e.Seq}] = e
	}
	rep.Sent = len(sent)
	rep.RecvErrors = len(recv.Errs)
	type outpoint struct {
		tree string
		vout uint32
	}
	spent := map[outpoint]bool{}
	for _, e := range send.Sends {
		o := outpoint{e.Tree, e.Vout}
		if spent[o] {
			rep.OutpointReuse++
		}
		spent[o] = true
	}
	size := func(e *SendEntry) int {
		if e.MaxPackets > 0 {
			return e.MaxPackets
		}
		return e.Packets
	}

	recvs := slices.Clone(recv.Recvs)
	sort.SliceStable(recvs, func(i, j int) bool { return recvs[i].ArrivalUs < recvs[j].ArrivalUs })

	groups := map[int]*Group{}
	group := func(n int) *Group {
		g := groups[n]
		if g == nil {
			g = &Group{Packets: n, Trips: map[string]int{}}
			groups[n] = g
		}
		return g
	}
	sizes := map[int][]int64{}
	source := map[int][]int64{}
	for _, e := range sent {
		n := size(e)
		g := group(n)
		g.Sent++
		g.Trips[e.Trip]++
		sizes[n] = append(sizes[n], int64(e.Packets))
		source[n] = append(source[n], e.SourceUs)
		g.PacketBytes += int64(e.PacketBytes)
		g.RecordBytes += int64(e.RecordBytes)
		if e.Encoding == EncodingAtomic {
			g.Atomic++
		}
	}

	seen := map[batchKey]bool{}
	verifyRan := map[batchKey]bool{}
	verifyOK := map[batchKey]bool{}
	highest := map[string]uint64{}
	var all, verify, parkWait []int64
	lat := map[int][]int64{}
	win := map[int][]int64{}
	queue := map[int][]int64{}
	byEnc := map[string][]int64{}
	for i := range recvs {
		e := &recvs[i]
		rep.Received++
		k := batchKey{e.Pub, e.Seq}
		if e.ParkedUs > 0 {
			rep.Parked++
			parkWait = append(parkWait, e.ParkedUs)
			switch {
			case e.Verify == "ok":
				rep.ParkedVerified++
			case e.VerifyReason == ReasonTreeMiss:
				rep.ParkExpired++
			case e.VerifyReason == ReasonParkFull:
				rep.ParkFull++
			default:
				rep.ParkedRefused++
			}
		}
		switch e.Verify {
		case "ok":
			rep.VerifyOK++
			verify = append(verify, e.VerifyNs/1000)
			verifyRan[k], verifyOK[k] = true, true
		case "fail":
			rep.VerifyFail++
			reason := e.VerifyReason
			if reason == "" {
				reason = "unknown"
			}
			rep.VerifyReasons[reason]++
			verifyRan[k] = true
		default:
			rep.VerifySkip++
		}
		if seen[k] {
			rep.Duplicates++
			continue
		}
		seen[k] = true
		if h, ok := highest[e.Pub]; ok && e.Seq < h {
			rep.Reordered++
		}
		if e.Seq > highest[e.Pub] {
			highest[e.Pub] = e.Seq
		}
		if !e.TopicOK {
			rep.TopicMismatch++
		}
		s := sent[k]
		if s == nil {
			rep.Unknown++
			continue
		}
		rep.Matched++
		if s.ContentID != e.ContentID {
			rep.ContentMismatch++
		}
		d := int64(e.ArrivalUs) - int64(s.CreatedUs)
		if d < 0 {
			rep.NegativeLatency++
		}
		n := size(s)
		all = append(all, d)
		lat[n] = append(lat[n], d)
		win[n] = append(win[n], s.WindowUs)
		queue[n] = append(queue[n], s.QueueUs)
		byEnc[s.Encoding] = append(byEnc[s.Encoding], d)
		g := group(n)
		g.Received++
		g.Delivered += int64(36 + e.PayloadBytes)
		g.DeliveredPacket += int64(e.PacketBytes)
	}
	for k, e := range sent {
		switch {
		case !seen[k]:
			rep.Lost++
			group(size(e)).Lost++
		case verifyOK[k]:
			rep.Verified++
		case verifyRan[k]:
			rep.Refused++
			group(size(e)).Refused++
		}
	}
	if rep.Lost > 0 {
		var lost []uint64
		for k := range sent {
			if !seen[k] {
				lost = append(lost, k.seq)
			}
		}
		slices.Sort(lost)
		rep.LostSeqs = lost[:min(len(lost), 32)]
	}
	rep.Latency = percentiles(all)
	rep.VerifyUs = percentiles(verify)
	rep.ParkWait = percentiles(parkWait)
	for enc, v := range byEnc {
		rep.ByEncoding[enc] = percentiles(v)
	}
	for n, g := range groups {
		g.Latency = percentiles(lat[n])
		g.Window = percentiles(win[n])
		g.Queue = percentiles(queue[n])
		g.Size = percentiles(sizes[n])
		g.Source = percentiles(source[n])
		rep.Groups = append(rep.Groups, *g)
	}
	sort.Slice(rep.Groups, func(i, j int) bool { return rep.Groups[i].Packets < rep.Groups[j].Packets })
	rep.warn()
	return rep
}

// warn fills Warnings.
func (r *Report) warn() {
	for _, g := range r.Groups {
		if w := g.Trips[TripWait.String()]; g.Packets > 1 && 2*w > g.Sent {
			r.Warnings = append(r.Warnings, fmt.Sprintf(
				"%d-packet phase: %d of %d batches closed on wait (median %d packets), so this size was not measured: -batch-wait is shorter than %d packets take to arrive at the offered rate",
				g.Packets, w, g.Sent, g.Size.P50, g.Packets))
		}
	}
	for _, p := range r.Phases {
		if p.OfferedPPS > 0 && p.AchievedPPS < 0.95*p.OfferedPPS {
			r.Warnings = append(r.Warnings, fmt.Sprintf(
				"%d-packet phase: the source achieved %.0f pps of %.0f offered (up to %s behind schedule): the publisher could not keep up, and the source column shows the delay",
				p.MaxPackets, p.AchievedPPS, p.OfferedPPS, us(p.MaxLagUs)))
		}
	}
	if r.OutpointReuse > 0 {
		r.Warnings = append(r.Warnings, fmt.Sprintf(
			"%d sent batches spend a tree output another batch in these logs already spent: a router refuses them as double spends (runs that shared a -seed)",
			r.OutpointReuse))
	}
	if n := r.VerifyReasons[ReasonTreeMiss]; n > 0 {
		if r.Parked > 0 {
			r.Warnings = append(r.Warnings, fmt.Sprintf(
				"%d verifies failed as tree_miss: a txid-only batch whose tree's Atomic batch did not arrive within the park's age (lost, or repaired later than the wait); %d more waited and verified", n, r.ParkedVerified))
		} else {
			r.Warnings = append(r.Warnings, fmt.Sprintf(
				"%d verifies failed as tree_miss: a txid-only batch arrived before its tree's Atomic batch (reordering, or the Atomic batch was lost or repaired late)", n))
		}
	}
}

func hosts(hs []Header, kind string) []string {
	var out []string
	for _, h := range hs {
		if h.Kind == kind && !slices.Contains(out, h.Host) {
			out = append(out, h.Host)
		}
	}
	slices.Sort(out)
	return out
}

func us(v int64) string {
	switch {
	case v >= 10_000_000 || v <= -10_000_000:
		return fmt.Sprintf("%.2fs", float64(v)/1e6)
	case v >= 10_000 || v <= -10_000:
		return fmt.Sprintf("%.2fms", float64(v)/1e3)
	}
	return fmt.Sprintf("%dus", v)
}

// Write prints the report as text.
func (r *Report) Write(w io.Writer) error {
	var b strings.Builder
	fmt.Fprintf(&b, "bgateway R1 plane measurement\n\n")
	fmt.Fprintf(&b, "send hosts: %s   receive hosts: %s\n", strings.Join(r.SendHosts, ","), strings.Join(r.RecvHosts, ","))
	if r.SameHost() {
		fmt.Fprintf(&b, "SAME-HOST RUN: this measures only the local path.\n")
	} else {
		fmt.Fprintf(&b, "CROSS-HOST RUN: latency depends on clock sync (chrony) between the hosts.\n")
	}
	fmt.Fprintf(&b, "\nbatches sent %d, receive lines %d, matched %d\n", r.Sent, r.Received, r.Matched)
	lossPct := 0.0
	if r.Sent > 0 {
		lossPct = 100 * float64(r.Lost) / float64(r.Sent)
	}
	fmt.Fprintf(&b, "lost %d (%.3f%%), duplicates %d, reordered %d, unknown %d\n", r.Lost, lossPct, r.Duplicates, r.Reordered, r.Unknown)
	fmt.Fprintf(&b, "content id mismatches %d, topic mismatches %d, unreadable objects %d\n", r.ContentMismatch, r.TopicMismatch, r.RecvErrors)
	if len(r.LostSeqs) > 0 {
		fmt.Fprintf(&b, "first lost seqs: %v\n", r.LostSeqs)
	}
	if r.NegativeLatency > 0 {
		fmt.Fprintf(&b, "WARNING: %d arrivals precede their created time: the clocks disagree by at least that much\n", r.NegativeLatency)
	}
	fmt.Fprintf(&b, "verify ok %d, fail %d, skipped %d\n", r.VerifyOK, r.VerifyFail, r.VerifySkip)
	if r.VerifyOK+r.VerifyFail > 0 {
		bad := r.Sent - r.Verified
		pct := 0.0
		if r.Sent > 0 {
			pct = 100 * float64(bad) / float64(r.Sent)
		}
		fmt.Fprintf(&b, "delivered and verified %d; lost or refused %d (%.3f%%): lost %d, refused %d\n", r.Verified, bad, pct, r.Lost, r.Refused)
	}
	if len(r.VerifyReasons) > 0 {
		reasons := make([]string, 0, len(r.VerifyReasons))
		for k := range r.VerifyReasons {
			reasons = append(reasons, k)
		}
		slices.Sort(reasons)
		fmt.Fprintf(&b, "verify failures by reason:")
		for _, k := range reasons {
			fmt.Fprintf(&b, " %s %d", k, r.VerifyReasons[k])
		}
		fmt.Fprintf(&b, "\n")
	}
	if r.Parked > 0 {
		w := r.ParkWait
		fmt.Fprintf(&b, "parked for their tree %d: verified after the wait %d, refused after the wait %d, expired as tree_miss %d, park_full %d; wait p50 %s p99 %s max %s\n",
			r.Parked, r.ParkedVerified, r.ParkedRefused, r.ParkExpired, r.ParkFull, us(w.P50), us(w.P99), us(w.Max))
	}
	if r.VerifyUs.N > 0 {
		v := r.VerifyUs
		fmt.Fprintf(&b, "verify cost (passed verifies only, n=%d) p50 %s p90 %s p99 %s p99.9 %s max %s\n", v.N, us(v.P50), us(v.P90), us(v.P99), us(v.P999), us(v.Max))
	}
	for _, p := range r.Phases {
		offered := "max"
		if p.OfferedPPS > 0 {
			offered = fmt.Sprintf("%.0f", p.OfferedPPS)
		}
		fmt.Fprintf(&b, "phase %d-packet: offered %s pps, achieved %.0f pps over %d packets\n", p.MaxPackets, offered, p.AchievedPPS, p.Packets)
	}
	for _, w := range r.Warnings {
		fmt.Fprintf(&b, "WARNING: %s\n", w)
	}

	fmt.Fprintf(&b, "\nlatency by batch size (created to arrival)\n")
	tw := tabwriter.NewWriter(&b, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintf(tw, "packets\tsent\trecv\tlost\trefused\tatomic\tsize p50\twait trips\tp50\tp90\tp99\tp99.9\tmax\twindow p50\twindow p99\tpub queue p99\tsource p99\tlane bytes/batch\tlane overhead\t\n")
	for _, g := range r.Groups {
		l := g.Latency
		per := int64(0)
		if g.Received > 0 {
			per = g.Delivered / int64(g.Received)
		}
		fmt.Fprintf(tw, "%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%d\t%.1f%%\t\n",
			g.Packets, g.Sent, g.Received, g.Lost, g.Refused, g.Atomic, g.Size.P50, g.Trips[TripWait.String()], us(l.P50), us(l.P90), us(l.P99), us(l.P999), us(l.Max),
			us(g.Window.P50), us(g.Window.P99), us(g.Queue.P99), us(g.Source.P99), per, 100*g.Overhead())
	}
	l := r.Latency
	fmt.Fprintf(tw, "all\t%d\t%d\t%d\t%d\t\t\t\t%s\t%s\t%s\t%s\t%s\t\t\t\t\t\t\t\n", r.Sent, r.Matched, r.Lost, r.Refused, us(l.P50), us(l.P90), us(l.P99), us(l.P999), us(l.Max))
	if err := tw.Flush(); err != nil {
		return err
	}
	if len(r.ByEncoding) > 0 {
		fmt.Fprintf(&b, "\nlatency by encoding\n")
		encs := make([]string, 0, len(r.ByEncoding))
		for e := range r.ByEncoding {
			encs = append(encs, e)
		}
		slices.Sort(encs)
		for _, e := range encs {
			p := r.ByEncoding[e]
			fmt.Fprintf(&b, "  %-6s n=%d p50 %s p99 %s max %s\n", e, p.N, us(p.P50), us(p.P99), us(p.Max))
		}
	}
	fmt.Fprintf(&b, "\nNotes\n- %s\n- %s\n- Window is how long a batch's oldest packet waited for the batch to close; pub queue is how long a closed batch waited for the publisher to build it. Neither is inside the latency column, which starts at created (when the build began). Source is created minus when the batch's oldest packet was generated: window, queue and any time the source spent behind the publisher.\n- Packets is the phase's configured maxPackets; size p50 is what the batches actually held and wait trips how many closed on maxWait instead.\n- Latency covers every first arrival, refused or not; refused counts arrivals no verify accepted.\n- Lane overhead counts the 36-byte delivery header and the submission record; the plane's frame header and fragmentation are not on the lane.\n", ClockNote, RepairNote)
	_, err := io.WriteString(w, b.String())
	return err
}
