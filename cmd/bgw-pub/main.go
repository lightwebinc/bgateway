// Command bgw-pub is the measurement publisher. It makes IPv6/UDP packets
// (synthetic, or read from a classic pcap), batches them under the batch
// window, mints one carrier per batch from a lab funding tree,
// and writes each as a BRC-149 submission record under one topic to the
// plane's TCP ingress (the open port 8725, or the BEEF lane 8728). It writes
// one send log line per batch; bgw-sink writes the matching receive log and
// "bgw-sink report" joins them.
//
// The funding trees live on a synthetic lab chain (internal/lab): their
// BUMPs are real Merkle paths of -lab-depth levels to ground headers that no
// node knows, so a receiver can measure SPV cost but cannot anchor trust.
//
// Usage:
//
//	bgw-pub -addr '[::1]:8725' -topic tm_bgw_lab -batch-packets 1,8,16,64 \
//	        -packet-size 1280 -rate 2000 -count 20000 -log send.log
//
// Flags:
//
//	-addr           ingress TCP address: the open port (8725) or the BEEF lane (8728)
//	-topic          the one topic every submission names (1 to 64 bytes)
//	-batch-packets  batch size in packets (maxPackets); a comma list runs one phase per size
//	-batch-bytes    batch packet-byte bound (maxBytes)
//	-batch-wait     batch time bound from its first packet (maxWait)
//	-packet-size    synthetic IPv6/UDP packet size in bytes (64, 512, 1280, or 56 to 9000)
//	-pcap           read packets from this classic pcap instead (reopened per phase)
//	-tun            read the packets the kernel routes into this TUN device instead
//	                (Linux, CAP_NET_ADMIN; one phase, unpaced, until interrupted
//	                unless -count is set): with bgw-router -emit tun: on the far
//	                side, a live IP path such as a ping
//	-rate           packets per second offered to the batcher (0 = as fast as possible)
//	-count          packets per phase (0 = until interrupted; one phase only)
//	-log            send log path ("-" = stdout)
//	-lab-depth      synthetic BUMP depth (Merkle path levels) of the lab trees
//	-tree-outputs   funding outputs per lab tree (M)
//	-mode           batch record mode: strip, beef or either
//	-limit          object bound: open (1 MiB) or authenticated (8 MiB)
//	-seq-start      first batch seq (0 = the current unix microseconds, unique across runs)
//	-identity       label the lab identity key is derived from
//	-seed           run seed for the lab chain and funder key (0 = random per run; the send
//	                log header records it). Two runs with the same seed and -identity mint
//	                the same trees and spend the same outpoints, which a router refuses
//	                as double spends: never reuse a seed across runs a router will see.
//	-phase-gap      pause between phases
//	-tree-every     also carry the tree (Atomic BEEF) in every Nth batch of a tree,
//	                not only its first (0 = the first batch only)
//	-tree-listen    serve this publisher's own trees at GET /tree/<txid> as Atomic
//	                BEEF on this address (empty = off), for a router's
//	                -tree-fetch-url; it keeps serving treeLinger after the run
//	-deliver        LAB ONLY: write each submission as the BRC-149 delivery record
//	                the plane would hand a consumer (pubsink.Relay's framing), straight
//	                to a router's -listen, with no plane in between
//	-v2             publish record version 2 on the home's version 2 sheets
//	                (bgw-pub chain mint -v2); needs -chain-home. -mode is
//	                ignored, -src certified is refused, and an empty -src is
//	                2001:db8::1
//	-chain-home     LAB ONLY: spend funding trees minted on a regtest chain you run
//	                and kept in this home directory (bgw-pub chain init, fund,
//	                mint; fund is coinbase: only on a regtest chain you run
//	                (development and tests)) instead of minting lab trees;
//	                never mines and never mints
//	-trace          write one line per published carrier to stderr: its txid,
//	                the tree output it spends, and each inner packet
//	-src            the synthetic packets' IPv6 source: an address, or "certified"
//	                (with -chain-home, the default): the certified address of the
//	                tree each batch spends
//
// "bgw-pub chain COMMAND" makes and keeps the real-chain trees: init, fund,
// mint, prove, status and headers (chain.go).
package main

import (
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/emit"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/link"
	"github.com/lightwebinc/bgateway/internal/pktinfo"
	"github.com/lightwebinc/bgateway/internal/pubsink"
	"github.com/lightwebinc/bgateway/internal/realtree"
	"github.com/lightwebinc/bgateway/internal/record"
)

type config struct {
	addr, topic, pcap, tun, logPath, mode, limit, identity string
	treeListen, chainHome, src                             string
	phases                                                 []int
	batchBytes, packetSize, count, labDepth, treeOuts      int
	treeEvery                                              int
	v2                                                     bool
	batchWait, phaseGap                                    time.Duration
	rate                                                   float64
	seqStart, seed                                         uint64
	deliver, trace                                         bool
}

// treeLinger is how long -tree-listen keeps serving after the last batch:
// longer than a router's default park age, so a fetch for the last trees
// is still answered.
const treeLinger = 3 * time.Second

func main() {
	log.SetFlags(0)
	log.SetPrefix("bgw-pub: ")
	if len(os.Args) > 1 && (os.Args[1] == "chain" || os.Args[1] == "register") {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		sub := chainMain
		if os.Args[1] == "register" {
			sub = registerMain
		}
		code := sub(ctx, os.Args[2:], os.Stdout, os.Stderr)
		stop()
		os.Exit(code)
	}
	var c config
	var phases string
	flag.StringVar(&c.addr, "addr", "[::1]:8725", "ingress TCP address: the open port (8725) or the BEEF lane (8728)")
	flag.StringVar(&c.topic, "topic", "tm_bgw_lab", "the one topic every submission names")
	flag.StringVar(&phases, "batch-packets", "8", "batch size in packets (maxPackets); a comma list runs one phase per size, e.g. 1,8,16,64")
	flag.IntVar(&c.batchBytes, "batch-bytes", pubsink.MaxBatchBytes, "batch packet-byte bound (maxBytes)")
	flag.DurationVar(&c.batchWait, "batch-wait", 5*time.Millisecond, "batch time bound from its first packet (maxWait)")
	flag.IntVar(&c.packetSize, "packet-size", 1280, "synthetic IPv6/UDP packet size in bytes")
	flag.StringVar(&c.pcap, "pcap", "", "read packets from this classic pcap file instead of making them")
	flag.StringVar(&c.tun, "tun", "", "read the packets the kernel routes into this TUN device instead (Linux; unpaced, -count 0 by default)")
	flag.Float64Var(&c.rate, "rate", 1000, "packets per second offered to the batcher (0 = as fast as possible)")
	flag.IntVar(&c.count, "count", 1000, "packets per phase (0 = until interrupted, one phase only)")
	flag.StringVar(&c.logPath, "log", "bgw-send.log", `send log path ("-" = stdout)`)
	flag.IntVar(&c.labDepth, "lab-depth", lab.DefaultDepth, "synthetic BUMP depth of the lab funding trees")
	flag.IntVar(&c.treeOuts, "tree-outputs", pubsink.DefaultTreeOutputs, "funding outputs per lab tree (M)")
	flag.StringVar(&c.mode, "mode", "strip", "batch record mode: strip, beef or either")
	flag.StringVar(&c.limit, "limit", "open", "object bound: open (1 MiB) or authenticated (8 MiB)")
	flag.Uint64Var(&c.seqStart, "seq-start", 0, "first batch seq (0 = current unix microseconds)")
	flag.StringVar(&c.identity, "identity", "bgw-pub lab publisher", "label the lab identity key is derived from")
	flag.Uint64Var(&c.seed, "seed", 0, "run seed for the lab chain and funder key (0 = random per run)")
	flag.DurationVar(&c.phaseGap, "phase-gap", 2*time.Second, "pause between phases")
	flag.IntVar(&c.treeEvery, "tree-every", 0, "also carry the tree (Atomic BEEF) in every Nth batch of a tree (0 = the first batch only)")
	flag.StringVar(&c.treeListen, "tree-listen", "", "serve this publisher's own trees at GET /tree/<txid> (Atomic BEEF) on this address (empty = off)")
	flag.BoolVar(&c.deliver, "deliver", false, "LAB ONLY: write delivery records straight to a router's -listen (no plane)")
	flag.StringVar(&c.chainHome, "chain-home", "", "LAB ONLY: spend the funding trees minted on a regtest chain you run and kept in this home (bgw-pub chain mint) instead of lab trees; never mines or mints")
	flag.BoolVar(&c.v2, "v2", false, "publish record version 2: each batch on a stamp of the home's version 2 sheets (bgw-pub chain mint -v2); needs -chain-home. -tree-every and -tree-listen then carry and serve sheets; -mode is ignored and -src certified is refused")
	flag.BoolVar(&c.trace, "trace", false, "write one line per published carrier to stderr: its txid, the tree output it spends, and each inner packet")
	flag.StringVar(&c.src, "src", "", `the synthetic packets' IPv6 source: an address, or "certified" (the certified address of the tree each batch spends; needs -chain-home, where it is the default unless -v2)`)
	flag.Usage = func() {
		fmt.Fprintf(flag.CommandLine.Output(), "usage: bgw-pub [flags]\n       bgw-pub chain COMMAND [flags]   (lab chain trees: init, fund, register, cert, mint, prove, status, headers)\n       bgw-pub register [flags]        (a station's certified-address registration, paid by a BRC-100 wallet)\n\nFlags:\n")
		flag.PrintDefaults()
	}
	flag.Parse()
	if c.chainHome != "" {
		var labOnly []string
		flag.Visit(func(f *flag.Flag) {
			switch f.Name {
			case "lab-depth", "tree-outputs", "seed", "identity":
				labOnly = append(labOnly, "-"+f.Name)
			}
		})
		if len(labOnly) > 0 {
			log.Fatalf("%s shape lab trees and do not apply with -chain-home (its trees are minted by bgw-pub chain mint)", strings.Join(labOnly, ", "))
		}
	}

	if c.tun != "" {
		// A live source: take packets as they come, until interrupted.
		c.rate = 0
		set := false
		flag.Visit(func(f *flag.Flag) { set = set || f.Name == "count" })
		if !set {
			c.count = 0
		}
	}
	for _, f := range strings.Split(phases, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(f))
		if err != nil {
			log.Fatalf("-batch-packets %q: %v", phases, err)
		}
		c.phases = append(c.phases, n)
	}
	if err := run(c); err != nil {
		log.Fatal(err)
	}
}

func run(c config) error {
	if len(c.phases) > 1 && c.count == 0 {
		return errors.New("-count 0 (until interrupted) needs a single -batch-packets value")
	}
	if c.labDepth < 1 || c.labDepth > lab.MaxDepth {
		return fmt.Errorf("-lab-depth %d outside 1 to %d", c.labDepth, lab.MaxDepth)
	}
	if c.rate < 0 {
		return errors.New("-rate must not be negative")
	}
	if c.treeEvery < 0 {
		return errors.New("-tree-every must not be negative")
	}
	mode, err := parseMode(c.mode)
	if err != nil {
		return err
	}
	limit, err := parseLimit(c.limit)
	if err != nil {
		return err
	}
	policies := make([]pubsink.Policy, len(c.phases))
	for i, n := range c.phases {
		policies[i] = pubsink.Policy{MaxPackets: n, MaxBytes: c.batchBytes, MaxWait: c.batchWait}
		if err := policies[i].Validate(); err != nil {
			return err
		}
	}
	if c.tun != "" && c.pcap != "" {
		return errors.New("-tun and -pcap are two packet sources: give one")
	}
	if c.tun != "" && len(c.phases) > 1 {
		return errors.New("-tun is a live source: give a single -batch-packets value")
	}
	if c.pcap == "" && c.tun == "" {
		if _, err := pubsink.NewSyntheticSource(c.packetSize); err != nil {
			return err
		}
	}
	file := c.pcap
	if file == "" {
		file = c.tun
	}
	certified := c.src == "certified" || (c.src == "" && c.chainHome != "" && file == "" && !c.v2)
	switch {
	case c.v2 && c.chainHome == "":
		return errors.New("-v2 needs -chain-home: version 2 batches are sent on the home's sheets")
	case c.v2 && certified:
		return errors.New(`-v2: a sheet carries no address; give -src the station's certified address (bgw-pub chain cert prints it)`)
	case certified && c.chainHome == "":
		return errors.New(`-src certified needs -chain-home: only a real-chain tree carries a certified address`)
	case certified && file != "":
		return errors.New(`-pcap and -tun cannot take the certified source address; give -src an address or leave it empty`)
	case !certified && c.src != "":
		if file != "" {
			return errors.New("-src sets the synthetic packets' source; it does not apply to -pcap or -tun")
		}
		a, err := netip.ParseAddr(c.src)
		if err != nil || !a.Is6() || a.Is4In6() {
			return fmt.Errorf("-src %q: want an IPv6 address or certified", c.src)
		}
	}
	if c.seqStart == 0 {
		c.seqStart = uint64(time.Now().UnixMicro())
	}
	for c.seed == 0 {
		var b [8]byte
		if _, err := crand.Read(b[:]); err != nil {
			return err
		}
		c.seed = binary.BigEndian.Uint64(b[:])
	}
	for _, pol := range policies {
		if w := fillTime(pol.MaxPackets, c.rate); w > 0 && pol.MaxWait < w*6/5 {
			log.Printf("WARNING: %d-packet batches need about %v to fill at %.0f pps but -batch-wait is %v: most will close on wait with fewer packets, so the %d-packet size is not measured (raise -batch-wait above %v)",
				pol.MaxPackets, w, c.rate, pol.MaxWait, pol.MaxPackets, w*6/5)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var logw io.Writer = os.Stdout
	if c.logPath != "-" {
		f, err := os.OpenFile(c.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		defer f.Close()
		logw = f
	}
	var trees *pubsink.TreeStore
	if c.treeListen != "" {
		trees = pubsink.NewTreeStore(0)
		_, stopTrees, err := serveTrees(c.treeListen, trees)
		if err != nil {
			return err
		}
		defer func() {
			log.Printf("serving trees %v more for late fetches", treeLinger)
			select {
			case <-ctx.Done():
			case <-time.After(treeLinger):
			}
			stopTrees()
		}()
	}
	var pub publisher
	if c.v2 {
		h, err := realtree.Open(c.chainHome)
		if err != nil {
			return err
		}
		defer h.Close()
		stamps := h.Stamps()
		if stamps.Left() == 0 {
			return fmt.Errorf("%w in %s: no version 2 sheet with stamps left (bgw-pub chain mint -v2 mints one)", realtree.ErrNoTree, c.chainHome)
		}
		// A clean end gives back what was reserved and not used.
		defer func() {
			if err := stamps.Release(); err != nil {
				log.Printf("give back unused stamps: %v", err)
			}
		}()
		var id [33]byte
		copy(id[:], h.Signer().Identity.Compressed())
		p2, err := pubsink.NewPublisher2(pubsink.Publisher2Config{
			Wallet: h.Wallet(), Originator: realtree.Originator, Identity: id, Topic: c.topic, Stamps: stamps,
			Limit: limit, SeqStart: c.seqStart, SheetEvery: c.treeEvery, Sheets: trees, Log: logw,
		})
		if err != nil {
			return err
		}
		pub = p2
		log.Printf("record version 2 on sheets from %s, publisher %x, %d stamps", h.Dir(), id, stamps.Left())
	} else {
		p1, err := newPublisher1(ctx, c, mode, limit, logw, trees, certified)
		if err != nil {
			return err
		}
		defer p1.close()
		pub = p1
	}
	return runPhases(ctx, c, policies, pub)
}

// publisher is what a run needs of a publisher, of either record version.
type publisher interface {
	Fits(pubsink.Policy) error
	Build(ctx context.Context, b *pubsink.Batch) (*pubsink.Sent, error)
	Commit(ctx context.Context, w io.Writer, s *pubsink.Sent) error
	LogPhase(pubsink.PhaseEntry) error
	Trees() int
	// Hint says what to change when an object does not fit.
	Hint() string
}

// publisher1 is a version 1 publisher and what must be closed after it.
type publisher1 struct {
	*pubsink.Publisher
	close func()
}

// Hint says what to change when an object does not fit.
func (*publisher1) Hint() string { return "lower -batch-bytes or -tree-outputs" }

func newPublisher1(ctx context.Context, c config, mode record.Mode, limit int, logw io.Writer, trees *pubsink.TreeStore, certified bool) (*publisher1, error) {
	out := &publisher1{close: func() {}}
	pc := pubsink.PublisherConfig{
		Topic:       c.topic,
		Mode:        mode,
		TreeOutputs: c.treeOuts,
		Limit:       limit,
		SeqStart:    c.seqStart,
		Log:         logw,
		Seed:        c.seed,
		TreeEvery:   c.treeEvery,
		Trees:       trees,
	}
	if c.chainHome != "" {
		h, err := realtree.Open(c.chainHome)
		if err != nil {
			return nil, err
		}
		out.close = h.Close
		// The home's wallet signs: the lab key never leaves it.
		pc.Signer, pc.Source, pc.CertifiedSource = h.Wallet(), h.Source(), certified
		pc.TreeOutputs = 0
		log.Printf("real-chain trees from %s, publisher %x", h.Dir(), h.Wallet().IdentityKey().Compressed())
	} else {
		pc.Identity, pc.Chain = lab.Key(c.identity), lab.NewChain(c.seed, c.labDepth)
	}
	p, err := pubsink.NewPublisher(ctx, pc)
	if err != nil {
		out.close()
		return nil, err
	}
	out.Publisher = p
	return out, nil
}

// runPhases runs the phases.
func runPhases(ctx context.Context, c config, policies []pubsink.Policy, pub publisher) error {
	for _, pol := range policies {
		if err := pub.Fits(pol); err != nil {
			return fmt.Errorf("%w (%s)", err, pub.Hint())
		}
	}
	log.Printf("run seed %d, seq start %d", c.seed, c.seqStart)
	w := &writer{addr: c.addr}
	if c.deliver {
		w.deliverTopic = c.topic
		log.Printf("WARNING: -deliver writes delivery records straight to %s: no plane, lab only", c.addr)
	}
	defer w.close()

	var tot totals
	for i, pol := range policies {
		if i > 0 && ctx.Err() == nil {
			select {
			case <-ctx.Done():
			case <-time.After(c.phaseGap):
			}
		}
		if ctx.Err() != nil {
			break
		}
		log.Printf("phase %d: %d-packet batches, %d packets at %.0f pps to %s topic %s", i+1, pol.MaxPackets, c.count, c.rate, c.addr, c.topic)
		if err := phase(ctx, c, pol, pub, w, &tot); err != nil && !errors.Is(err, context.Canceled) {
			logDone(&tot, pub, w)
			return err
		}
	}
	logDone(&tot, pub, w)
	return nil
}

func logDone(tot *totals, pub publisher, w *writer) {
	log.Printf("done: batches %d, packets %d, packet bytes %d, submission bytes %d, trees %d, build failures %d, dropped packets %d, rewrites %d",
		tot.batches, tot.packets, tot.packetBytes, tot.wireBytes, pub.Trees(), tot.buildFail, tot.dropped, w.retries)
}

// serveTrees serves store at addr until the returned stop is called, and
// returns the address it listens on. Only trees this publisher built are in
// the store.
func serveTrees(addr string, store *pubsink.TreeStore) (net.Addr, func(), error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, nil, fmt.Errorf("-tree-listen: %w", err)
	}
	mux := http.NewServeMux()
	mux.Handle(pubsink.TreePath, store)
	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       time.Minute,
		MaxHeaderBytes:    8 << 10,
	}
	go func() { _ = srv.Serve(ln) }()
	log.Printf("serving trees at http://%s%s<txid>", ln.Addr(), pubsink.TreePath)
	return ln.Addr(), func() { _ = srv.Close() }, nil
}

type totals struct {
	batches, packets, buildFail, dropped int
	packetBytes, wireBytes               int64
}

func phase(parent context.Context, c config, pol pubsink.Policy, pub publisher, w *writer, tot *totals) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	next, closeSrc, err := source(ctx, c)
	if err != nil {
		return err
	}
	defer closeSrc()
	b, err := pubsink.NewBatcher(pol)
	if err != nil {
		return err
	}
	in := make(chan pubsink.Packet, 1024)
	out := make(chan *pubsink.Batch, 64)
	feedErr := make(chan error, 1)
	var fs feedStats
	go func() { feedErr <- feed(ctx, in, next, c.rate, c.count, &fs) }()
	go func() { _ = b.RunStamped(ctx, in, out, func([]byte, error) { tot.dropped++ }) }()
	for bt := range out {
		s, err := pub.Build(ctx, bt)
		if err != nil {
			tot.buildFail++
			log.Printf("build batch of %d packets: %v", len(bt.Packets), err)
			if errors.Is(err, pubsink.ErrObject) {
				return fmt.Errorf("%w (%s)", err, pub.Hint())
			}
			if errors.Is(err, realtree.ErrNoTree) || errors.Is(err, link.ErrStamps) {
				// A real-chain run never mints, and a home that cannot
				// reserve stamps hands out no more: it stops here.
				return err
			}
			continue
		}
		if err := w.commit(ctx, pub, s); err != nil {
			return err
		}
		if c.trace {
			traceSent(s, bt)
		}
		tot.batches++
		tot.packets += s.Entry.Packets
		tot.packetBytes += int64(s.Entry.PacketBytes)
		tot.wireBytes += int64(s.Entry.RecordBytes)
	}
	ferr := <-feedErr
	ph := fs.entry(pol.MaxPackets, c.rate)
	if err := pub.LogPhase(ph); err != nil {
		return err
	}
	log.Printf("phase %d-packet: offered %.0f pps, achieved %.0f pps over %d packets, at most %v behind schedule",
		pol.MaxPackets, c.rate, ph.AchievedPPS, ph.Packets, time.Duration(ph.MaxLagUs)*time.Microsecond)
	if c.rate > 0 && ph.AchievedPPS < 0.95*c.rate {
		log.Printf("WARNING: the source fell behind the offered rate: the send log's source_us carries the delay")
	}
	if ferr != nil && !errors.Is(ferr, context.Canceled) {
		return ferr
	}
	return parent.Err()
}

// traceSent writes the -trace line for one published carrier.
func traceSent(s *pubsink.Sent, bt *pubsink.Batch) {
	e := s.Entry
	var b strings.Builder
	fmt.Fprintf(&b, "%s publish carrier %s spends tree %s:%d, %s %d bytes, seq %d",
		time.Now().UTC().Format("15:04:05.000"), s.Carrier, e.Tree, e.Vout, e.Encoding, e.RecordBytes, e.Seq)
	for _, p := range bt.Packets {
		b.WriteString("\n    ")
		b.WriteString(pktinfo.Summary(p))
	}
	log.Print(b.String())
}

// fillTime is how long maxPackets packets take to arrive at rate (0 when
// unpaced or a single packet).
func fillTime(maxPackets int, rate float64) time.Duration {
	if rate <= 0 || maxPackets <= 1 {
		return 0
	}
	return time.Duration(float64(maxPackets-1) / rate * float64(time.Second))
}

// feedStats is what feed achieved. It is written by feed alone and read
// after feed returns.
type feedStats struct {
	n           int
	first, last time.Time
	maxLag      time.Duration
}

func (f *feedStats) entry(maxPackets int, rate float64) pubsink.PhaseEntry {
	e := pubsink.PhaseEntry{MaxPackets: maxPackets, OfferedPPS: rate, Packets: f.n, MaxLagUs: f.maxLag.Microseconds()}
	if f.n > 1 {
		el := f.last.Sub(f.first)
		e.ElapsedUs = el.Microseconds()
		if el > 0 {
			e.AchievedPPS = float64(f.n-1) / el.Seconds()
		}
	}
	return e
}

// feed offers count packets (0 = unbounded) at rate packets per second and
// closes in. It paces against the phase's start, so a slow moment is caught
// up rather than lost. Each packet is stamped when it is generated, before
// any wait for the batcher, so time a packet spends behind a publisher that
// cannot keep up shows as the batch's source delay; st records the achieved
// rate and the worst lag behind schedule.
func feed(ctx context.Context, in chan<- pubsink.Packet, next func() ([]byte, error), rate float64, count int, st *feedStats) error {
	defer close(in)
	start := time.Now()
	for i := 0; count == 0 || i < count; i++ {
		var due time.Time
		if rate > 0 {
			due = start.Add(time.Duration(float64(i) * float64(time.Second) / rate))
			if d := time.Until(due); d > 200*time.Microsecond {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(d):
				}
			}
		}
		p, err := next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		gen := time.Now()
		if st.n == 0 {
			st.first = gen
		}
		st.n++
		st.last = gen
		if !due.IsZero() {
			st.maxLag = max(st.maxLag, gen.Sub(due))
		}
		select {
		case in <- pubsink.Packet{Data: p, Gen: gen}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// source is the phase's packet source. A TUN read blocks, so the TUN is
// closed when ctx ends, which ends the read.
func source(ctx context.Context, c config) (func() ([]byte, error), func(), error) {
	if c.tun != "" {
		t, err := emit.OpenTUN(c.tun)
		if err != nil {
			return nil, nil, err
		}
		stop := context.AfterFunc(ctx, func() { _ = t.Close() })
		log.Printf("reading packets from TUN %s", c.tun)
		return func() ([]byte, error) {
			buf := make([]byte, 9000)
			n, err := t.Read(buf)
			if errors.Is(err, os.ErrClosed) {
				return nil, io.EOF
			}
			return buf[:n], err
		}, func() { stop(); _ = t.Close() }, nil
	}
	if c.pcap == "" {
		src, err := pubsink.NewSyntheticSource(c.packetSize)
		if err != nil {
			return nil, nil, err
		}
		if a, err := netip.ParseAddr(c.src); err == nil {
			src.Src = a
		}
		return func() ([]byte, error) { return src.Next(), nil }, func() {}, nil
	}
	f, err := os.Open(c.pcap)
	if err != nil {
		return nil, nil, err
	}
	r, err := pubsink.NewPcapReader(f)
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	return r.Next, func() {
		log.Printf("pcap %s: %+v", c.pcap, r.Stats)
		_ = f.Close()
	}, nil
}

// writer holds the ingress connection, redialling on a failed write.
type writer struct {
	addr    string
	conn    net.Conn
	retries int
	// deliverTopic, when set, wraps each submission as a delivery record.
	deliverTopic string
}

// deliveryWriter wraps each Write (one whole submission record) as the
// BRC-149 delivery record a consumer electing topic receives.
type deliveryWriter struct {
	w     io.Writer
	topic string
}

func (d deliveryWriter) Write(p []byte) (int, error) {
	if _, err := d.w.Write(objfmt.EncodeBEEFDelivery(objfmt.TopicID(d.topic), p)); err != nil {
		return 0, err
	}
	return len(p), nil
}

const maxAttempts = 5

func (w *writer) commit(ctx context.Context, pub publisher, s *pubsink.Sent) error {
	backoff := 100 * time.Millisecond
	for attempt := 1; ; attempt++ {
		if w.conn == nil {
			d := net.Dialer{Timeout: 5 * time.Second}
			conn, err := d.DialContext(ctx, "tcp", w.addr)
			if err != nil {
				if ctx.Err() != nil || attempt >= maxAttempts {
					return fmt.Errorf("dial %s: %w", w.addr, err)
				}
				log.Printf("dial %s: %v (retry in %v)", w.addr, err, backoff)
				if !sleep(ctx, backoff) {
					return ctx.Err()
				}
				backoff = min(2*backoff, 5*time.Second)
				continue
			}
			w.conn = conn
		}
		_ = w.conn.SetWriteDeadline(time.Now().Add(30 * time.Second))
		var out io.Writer = w.conn
		if w.deliverTopic != "" {
			out = deliveryWriter{w.conn, w.deliverTopic}
		}
		err := pub.Commit(ctx, out, s)
		if err == nil {
			return nil
		}
		if !errors.Is(err, pubsink.ErrWrite) {
			return err // after a good write: do not resend
		}
		w.close()
		w.retries++
		if attempt >= maxAttempts {
			return err
		}
		log.Printf("seq %d: %v; redialling", s.Entry.Seq, err)
	}
}

func (w *writer) close() {
	if w.conn != nil {
		_ = w.conn.Close()
		w.conn = nil
	}
}

func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

func parseMode(s string) (record.Mode, error) {
	switch s {
	case "strip":
		return record.ModeStripEmit, nil
	case "beef":
		return record.ModeBEEFThrough, nil
	case "either":
		return record.ModeEither, nil
	}
	return 0, fmt.Errorf("-mode %q: want strip, beef or either", s)
}

func parseLimit(s string) (int, error) {
	switch s {
	case "open":
		return carrier.MaxObjectOpen, nil
	case "authenticated":
		return carrier.MaxObjectAuthenticated, nil
	}
	return 0, fmt.Errorf("-limit %q: want open or authenticated", s)
}
