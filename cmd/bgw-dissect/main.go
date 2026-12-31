// Command bgw-dissect reads a capture of a consumer's BEEF lane and shows,
// layer by layer, how each bgateway carrier arrived: the outer IPv6/TCP
// segments the edge sent, the BRC-149 delivery and submission records, the
// BEEF, the carrier transaction and the stamp it spends, the batch record
// in the carrier's output, and the inner IP packets it carries.
//
// It reassembles each TCP flow in the capture by sequence number and finds
// the records by the topic's TopicID, so the capture may start in the middle
// of the edge's long-lived connection.
//
// Usage:
//
//	tcpdump -i LANE_IF -w lane.pcap 'tcp port 18821'     # on the lane host
//	bgw-dissect -pcap lane.pcap -topic tm_bgw_ping_a_xxxxxx [-n 1] [-inner tcp]
//
// Flags:
//
//	-pcap    classic pcap of the lane (pcapng is refused; editcap -F pcap converts)
//	-topic   the topic whose records to show
//	-n       records to show (0 = all)
//	-inner   show only records whose inner packets include this protocol:
//	         tcp, udp or icmp6 (empty = any)
//	-match   show only records whose inner packets contain this text
//	         (e.g. "GET /")
//	-redact  print the outer addresses as "edge" and "lane" (for sharing)
//	-color   auto, always or never
//
// It verifies nothing (the router does); it only decodes.
package main

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/netip"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/pubsink"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/stamp"
	"github.com/lightwebinc/bgateway/internal/version"
)

func main() {
	log.SetFlags(0)
	log.SetPrefix("bgw-dissect: ")
	var pcap, topic, inner, match, color string
	var n int
	var redact bool
	flag.StringVar(&pcap, "pcap", "", "classic pcap of the lane")
	flag.StringVar(&topic, "topic", "", "the topic whose records to show")
	flag.IntVar(&n, "n", 1, "records to show (0 = all)")
	flag.StringVar(&inner, "inner", "", "only records carrying this inner protocol: tcp, udp or icmp6")
	flag.StringVar(&match, "match", "", "only records whose inner packets contain this text")
	flag.BoolVar(&redact, "redact", false, `print the outer addresses as "edge" and "lane"`)
	flag.StringVar(&color, "color", "auto", "auto, always or never")
	showVersion := flag.Bool("version", false, "print the version and exit")
	flag.Usage = func() {
		fmt.Fprint(flag.CommandLine.Output(), "usage: bgw-dissect -pcap FILE -topic NAME [flags]\n\nFlags:\n")
		flag.PrintDefaults()
	}
	flag.Parse()
	if *showVersion {
		fmt.Println(version.String("bgw-dissect"))
		return
	}
	if pcap == "" || topic == "" {
		log.Fatal("-pcap and -topic are required")
	}
	proto := map[string]byte{"": 0, "tcp": 6, "udp": 17, "icmp6": 58}
	want, ok := proto[inner]
	if !ok {
		log.Fatalf("-inner %q: want tcp, udp or icmp6", inner)
	}
	fi, _ := os.Stdout.Stat()
	st := style{redact: redact, on: color == "always" || (color == "auto" && fi != nil && fi.Mode()&os.ModeCharDevice != 0)}
	flows, err := readFlows(pcap)
	if err != nil {
		log.Fatal(err)
	}
	id := objfmt.TopicID(topic)
	shown := 0
	for _, f := range flows {
		for _, r := range f.records(id) {
			if want != 0 && !r.carries(want) || match != "" && !bytes.Contains(r.raw, []byte(match)) {
				continue
			}
			shown++
			r.print(os.Stdout, st, shown)
			if n > 0 && shown >= n {
				return
			}
		}
	}
	if shown == 0 {
		log.Fatalf("no matching records for topic %s in %d TCP flows", topic, len(flows))
	}
}

// segment is one outer TCP segment with payload.
type segment struct {
	ts           time.Time
	src, dst     netip.Addr
	sport, dport uint16
	seq          uint32
	flags        byte
	hop          byte
	payload      []byte
}

type flowKey struct {
	src, dst     netip.Addr
	sport, dport uint16
}

type flow struct {
	key  flowKey
	segs []*segment
	// stream is the reassembled payload from the first captured segment.
	stream []byte
	starts []int // stream offset where segs[i] begins
}

func readFlows(path string) ([]*flow, error) {
	fh, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer fh.Close()
	r, err := pubsink.NewPcapReader(fh)
	if err != nil {
		return nil, err
	}
	r.AnySize = true
	byKey := map[flowKey]*flow{}
	var order []*flow
	for {
		pkt, err := r.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		s, ok := parseSegment(pkt)
		if !ok || len(s.payload) == 0 {
			continue
		}
		s.ts = time.UnixMicro(r.LastTime)
		k := flowKey{s.src, s.dst, s.sport, s.dport}
		f := byKey[k]
		if f == nil {
			f = &flow{key: k}
			byKey[k] = f
			order = append(order, f)
		}
		f.segs = append(f.segs, s)
	}
	for _, f := range order {
		f.assemble()
	}
	return order, nil
}

// parseSegment reads an IPv6 packet whose next header is TCP.
func parseSegment(p []byte) (*segment, bool) {
	if len(p) < 60 || p[0]>>4 != 6 || p[6] != 6 {
		return nil, false
	}
	t := p[40:]
	off := int(t[12]>>4) * 4
	if off < 20 || off > len(t) {
		return nil, false
	}
	return &segment{
		src: netip.AddrFrom16([16]byte(p[8:24])), dst: netip.AddrFrom16([16]byte(p[24:40])),
		sport: binary.BigEndian.Uint16(t), dport: binary.BigEndian.Uint16(t[2:]),
		seq: binary.BigEndian.Uint32(t[4:]), flags: t[13], hop: p[7],
		payload: t[off:],
	}, true
}

// assemble orders the segments by sequence (relative to the first) and
// joins the contiguous run, dropping retransmitted overlap.
func (f *flow) assemble() {
	base := f.segs[0].seq
	sort.SliceStable(f.segs, func(i, j int) bool { return f.segs[i].seq-base < f.segs[j].seq-base })
	var next uint32
	var kept []*segment
	for i, s := range f.segs {
		rel := s.seq - base
		if i > 0 && rel > next {
			break // a gap: the capture missed a segment
		}
		skip := int(next - rel)
		if i == 0 {
			skip = 0
		}
		if skip >= len(s.payload) {
			continue
		}
		f.starts = append(f.starts, len(f.stream))
		kept = append(kept, s)
		f.stream = append(f.stream, s.payload[skip:]...)
		next = rel + uint32(len(s.payload))
	}
	f.segs = kept
}

// segsFor returns the segments that carried stream[off:off+n].
func (f *flow) segsFor(off, n int) []*segment {
	var out []*segment
	for i, s := range f.segs {
		end := len(f.stream)
		if i+1 < len(f.starts) {
			end = f.starts[i+1]
		}
		if f.starts[i] < off+n && end > off {
			out = append(out, s)
		}
	}
	return out
}

// rec is one delivery record found in a flow.
type rec struct {
	flow   *flow
	off, n int
	raw    []byte
}

func (f *flow) records(id [32]byte) []*rec {
	var out []*rec
	for i := 0; ; {
		j := bytes.Index(f.stream[i:], id[:])
		if j < 0 {
			return out
		}
		off := i + j
		tid, _, n, err := objfmt.DecodeBEEFDelivery(f.stream[off:])
		if err != nil || tid != id {
			i = off + 1
			continue
		}
		out = append(out, &rec{flow: f, off: off, n: n, raw: f.stream[off : off+n]})
		i = off + n
	}
}

// batchOf reads the batch record and its packets out of a carrier, as the
// router's checker does, judging nothing.
func batchOf(tx *transaction.Transaction) (postage.Peek, *record.Batch, [][]byte, error) {
	pk, err := postage.PeekCarrier(tx.Bytes(), stamp.MaxProof, stamp.Profile())
	if err != nil {
		return pk, nil, nil, err
	}
	b, err := record.DecodeBatch(pk.Payload)
	if err != nil {
		return pk, nil, nil, err
	}
	if b.Type != record.TypeIPPackets || b.Suite != record.SuiteNone {
		return pk, b, nil, nil // sealed, or not packets: nothing to show inside
	}
	pkts, err := record.DecodePackets(b.Body)
	return pk, b, pkts, err
}

// carries reports whether any inner packet has next header proto.
func (r *rec) carries(proto byte) bool {
	_, payload, _, _ := objfmt.DecodeBEEFDelivery(r.raw)
	obj, _, err := objfmt.SplitBEEFPayload(payload)
	if err != nil {
		return false
	}
	tx, _, _, err := carrier.DecodeBEEFWithID(obj, carrier.MaxObjectAuthenticated)
	if err != nil {
		return false
	}
	_, _, pkts, err := batchOf(tx)
	if err != nil {
		return false
	}
	for _, pk := range pkts {
		if len(pk) >= 40 && pk[6] == proto {
			return true
		}
	}
	return false
}

type style struct{ on, redact bool }

func (s style) c(code, t string) string {
	if !s.on {
		return t
	}
	return "\x1b[" + code + "m" + t + "\x1b[0m"
}
func (s style) head(t string) string { return s.c("1;36", t) }
func (s style) key(t string) string  { return s.c("1;33", t) }
func (s style) dim(t string) string  { return s.c("2", t) }
func (s style) hot(t string) string  { return s.c("1;32", t) }

func (r *rec) print(w io.Writer, st style, num int) {
	_, payload, _, _ := objfmt.DecodeBEEFDelivery(r.raw)
	segs := r.flow.segsFor(r.off, r.n)
	s0 := segs[0]
	p := func(depth int, format string, a ...any) {
		fmt.Fprintf(w, "%s%s\n", strings.Repeat("  ", depth), fmt.Sprintf(format, a...))
	}
	layer := func(depth int, name, detail string) {
		p(depth, "%s %s  %s", st.dim("└─"), st.head(name), detail)
	}
	p(0, "%s", st.key(fmt.Sprintf("━━ record %d, captured %s UTC ━━", num, s0.ts.UTC().Format("2006-01-02 15:04:05.000000"))))

	// 1. The outer segments.
	src, dst := s0.src.String(), s0.dst.String()
	if st.redact {
		src, dst = "[edge]", "[consumer lane]"
	}
	layer(0, "IPv6", fmt.Sprintf("%s → %s  hop limit %d", src, dst, s0.hop))
	layer(1, "TCP", fmt.Sprintf("%d → %d  seq %d  flags %s  %d segment(s), %d record bytes", s0.sport, s0.dport, s0.seq, tcpFlags(s0.flags), len(segs), r.n))

	// 2. BRC-149 delivery and submission records.
	layer(2, "BRC-149 delivery record", fmt.Sprintf("TopicID %s…  payload %d bytes", hex.EncodeToString(r.raw[:8]), len(payload)))
	obj, topics, err := objfmt.SplitBEEFPayload(payload)
	if err != nil {
		p(3, "not a submission record: %v", err)
		return
	}
	layer(3, "BRC-149 submission record", fmt.Sprintf("tag %s  version %d  topic %q", st.hot(fmt.Sprintf("0x%X", payload[:2])), payload[2], strings.Join(topics, ",")))

	// 3. The BEEF.
	tx, txid, beef, err := carrier.DecodeBEEFWithID(obj, carrier.MaxObjectAuthenticated)
	if err != nil {
		p(4, "BEEF: %v", err)
		return
	}
	kind := map[uint32]string{transaction.BEEF_V1: "BEEF V1 (BRC-62)", transaction.BEEF_V2: "BEEF V2 (BRC-96)"}[beef.Version]
	if binary.LittleEndian.Uint32(obj) == transaction.ATOMIC_BEEF {
		kind = "Atomic BEEF (BRC-95), inner " + kind
	}
	layer(4, "BEEF", fmt.Sprintf("%s  magic %s  %d bytes  %d transaction(s)  %d BUMP(s)", kind, st.hot(hex.EncodeToString(obj[:4])), len(obj), len(beef.Transactions), len(beef.BUMPs)))
	in := tx.Inputs[0]
	for h, e := range beef.Transactions {
		if h == *txid {
			continue
		}
		switch e.Transaction {
		case nil:
			p(6, "%s sheet %s  (txid only: the router holds it)", st.dim("·"), h)
		default:
			proof := "no BUMP"
			if e.Transaction.MerklePath != nil {
				proof = fmt.Sprintf("BUMP to block %d, %d levels", e.Transaction.MerklePath.BlockHeight, len(e.Transaction.MerklePath.Path))
			}
			p(6, "%s sheet %s  %d outputs, %s", st.dim("·"), h, len(e.Transaction.Outputs), proof)
		}
	}

	// 4. The carrier transaction.
	layer(5, "BSV transaction (carrier)", "txid "+st.hot(txid.String()))
	p(7, "version %d  locktime %d  %d input  %d output  %d bytes", tx.Version, tx.LockTime, len(tx.Inputs), len(tx.Outputs), len(tx.Bytes()))
	p(7, "input 0   spends %s:%d  nSequence %d", in.SourceTXID, in.SourceTxOutIndex, in.SequenceNumber)
	if u := in.UnlockingScript; u != nil && len(*u) > 2 {
		sig := hex.EncodeToString((*u)[1 : 1+(*u)[0]])
		p(7, "          unlocking: ECDSA signature %s…%s", sig[:16], sig[len(sig)-6:])
	}
	pc, b, pkts, err := batchOf(tx)
	if err != nil {
		p(7, "not a carrier of a batch: %v", err)
		return
	}
	p(7, "output 0  %d sat  carries a %d-byte batch record; the input spends stamp %s:%d", tx.Outputs[0].Satoshis, len(pc.Payload), pc.Sheet, pc.Vout)

	// 5. The batch record in output 0.
	layer(6, "bgateway batch record", fmt.Sprintf("version 2  publisher %s…  network %s…  seq %d  created %s  type %d  suite %d  %d packet(s)",
		hex.EncodeToString(b.Publisher[:8]), hex.EncodeToString(b.Network[:8]), b.Seq,
		time.UnixMicro(int64(b.Created)).UTC().Format("15:04:05.000000"), b.Type, b.Suite, len(pkts)))
	if pkts == nil {
		p(7, "the body is sealed or is not packets: %d bytes", len(b.Body))
	}

	// 6. The inner packets.
	for _, pk := range pkts {
		innerPacket(w, st, 7, pk)
	}
	fmt.Fprintln(w)
}

func innerPacket(w io.Writer, st style, depth int, pk []byte) {
	ind := strings.Repeat("  ", depth)
	if len(pk) < 40 || pk[0]>>4 != 6 {
		fmt.Fprintf(w, "%s%s %s  %d bytes\n", ind, st.dim("└─"), st.head("inner packet"), len(pk))
		return
	}
	src, dst := netip.AddrFrom16([16]byte(pk[8:24])), netip.AddrFrom16([16]byte(pk[24:40]))
	fmt.Fprintf(w, "%s%s %s  %s → %s  hop limit %d  %d bytes\n", ind, st.dim("└─"), st.hot("inner IPv6"), src, dst, pk[7], len(pk))
	l4 := pk[40:]
	ind += "  "
	switch nh := pk[6]; {
	case nh == 6 && len(l4) >= 20:
		off := int(l4[12]>>4) * 4
		data := ""
		if off <= len(l4) && len(l4) > off {
			data = fmt.Sprintf("  data %q", clip(l4[off:], 48))
		}
		fmt.Fprintf(w, "%s%s %s  %d → %d  seq %d  ack %d  flags %s%s\n", ind, st.dim("└─"), st.hot("inner TCP"),
			binary.BigEndian.Uint16(l4), binary.BigEndian.Uint16(l4[2:]), binary.BigEndian.Uint32(l4[4:]), binary.BigEndian.Uint32(l4[8:]), tcpFlags(l4[13]), data)
	case nh == 17 && len(l4) >= 8:
		fmt.Fprintf(w, "%s%s %s  %d → %d  data %q\n", ind, st.dim("└─"), st.hot("inner UDP"), binary.BigEndian.Uint16(l4), binary.BigEndian.Uint16(l4[2:]), clip(l4[8:], 48))
	case nh == 58 && len(l4) >= 8:
		kind := map[byte]string{128: "echo request", 129: "echo reply"}[l4[0]]
		if kind == "" {
			kind = fmt.Sprintf("type %d", l4[0])
		}
		fmt.Fprintf(w, "%s%s %s  %s  id %d  seq %d\n", ind, st.dim("└─"), st.hot("inner ICMPv6"), kind, binary.BigEndian.Uint16(l4[4:]), binary.BigEndian.Uint16(l4[6:]))
	default:
		fmt.Fprintf(w, "%s%s next header %d\n", ind, st.dim("└─"), nh)
	}
}

func clip(b []byte, n int) string {
	if len(b) > n {
		return string(b[:n]) + "…"
	}
	return string(b)
}

func tcpFlags(f byte) string {
	var s []string
	for i, n := range []string{"FIN", "SYN", "RST", "PSH", "ACK", "URG"} {
		if f&(1<<i) != 0 {
			s = append(s, n)
		}
	}
	return "[" + strings.Join(s, " ") + "]"
}
