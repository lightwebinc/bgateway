// bgw-link runs one end of a unicast link between two gateways: IP packets
// in sealed batches, each on a stamp the other end checks from headers.
// LAB ONLY for now: the home is a lab home (bgw-pub chain init), funded by
// mining on a chain you run.
//
//	bgw-link -home DIR -peer HEX -headers FILE -seen FILE -listen ADDR   (one end)
//	bgw-link -home DIR -peer HEX -headers FILE -seen FILE -dial ADDR     (the other)
//
// Each end needs sheets in its home (bgw-pub chain mint) and
// the headers of the blocks that mined both ends' sheets (bgw-pub chain
// headers). What arrives is trusted for nothing: a batch is delivered only
// when its stamp checks, once, and its body opens.
//
// Packets come from -tun (and delivered packets go back into it), or are
// made here (-count, -rate, -packet-size) and delivered packets counted.
// On exit one JSON line on stdout gives every counter.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lightwebinc/bcommon/bca"
	"github.com/lightwebinc/bcommon/guard"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bcommon/verify"

	"github.com/lightwebinc/bgateway/internal/certspend"
	"github.com/lightwebinc/bgateway/internal/emit"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/link"
	"github.com/lightwebinc/bgateway/internal/linksock"
	"github.com/lightwebinc/bgateway/internal/pubsink"
	"github.com/lightwebinc/bgateway/internal/realtree"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/stamp"
	"github.com/lightwebinc/bgateway/internal/stampslog"
	"github.com/lightwebinc/bgateway/internal/version"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

type config struct {
	home, peer, topic, listen, dial, headers, seen, tun string
	minValue                                            uint64
	maxAge                                              uint
	period, wait, stats, retry, linger                  time.Duration
	clear                                               bool
	count, packetSize, batch, pad                       int
	rate                                                float64
	topicProof, source                                  string
	certs                                               certFiles
	certified, allowOneChain                            bool
	chain                                               certFiles
	labBits                                             int
	mss                                                 int
}

// certFiles is -cert given more than once.
type certFiles []string

func (c *certFiles) String() string     { return strings.Join(*c, ",") }
func (c *certFiles) Set(s string) error { *c = append(*c, s); return nil }

// summary is the one line written on exit.
type summary struct {
	Sent              uint64 `json:"batches_sent"`
	SentPackets       uint64 `json:"packets_sent"`
	NoOffer           uint64 `json:"sends_without_offer"`
	TunDropped        uint64 `json:"tun_dropped"`
	SendErrors        uint64 `json:"send_errors"`
	StampsLeft        int    `json:"stamps_left"`
	Forwarded         uint64 `json:"batches_delivered"`
	Packets           uint64 `json:"packets_delivered"`
	Offers            uint64 `json:"offers_taken"`
	OfferKept         uint64 `json:"offers_passed_over"`
	Duplicates        uint64 `json:"duplicates"`
	DoubleUse         uint64 `json:"double_use"`
	Stale             uint64 `json:"stale"`
	Refused           uint64 `json:"refused"`
	NotAllowed        uint64 `json:"not_allowed"`
	WrongNet          uint64 `json:"wrong_network"`
	Clear             uint64 `json:"clear_refused"`
	Unopened          uint64 `json:"unopened"`
	BadBody           uint64 `json:"bad_body"`
	BadOffer          uint64 `json:"bad_offer"`
	OtherOffer        uint64 `json:"other_offer"`
	Parked            uint64 `json:"parked"`
	ParkFull          uint64 `json:"park_full"`
	ParkAged          uint64 `json:"park_aged"`
	Skipped           uint64 `json:"skipped"`
	SyncFailed        uint64 `json:"sync_failed"`
	AskDropped        uint64 `json:"replies_dropped"`
	EmitErrors        uint64 `json:"emit_errors"`
	Certs             uint64 `json:"certificates_taken"`
	CertRefused       uint64 `json:"certificates_refused"`
	StampsPruned      uint64 `json:"stamps_pruned"`
	StampsPruneErrors uint64 `json:"stamps_prune_errors"`
	CertEarly         uint64 `json:"certificates_early"`
	CertDropped       uint64 `json:"certificates_dropped"`
	NotIPv6           uint64 `json:"not_ipv6"`
	OutsidePrefix     uint64 `json:"outside_prefix"`
	ForgedSource      uint64 `json:"forged_source"`
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	var c config
	fs := flag.NewFlagSet("bgw-link", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&c.home, "home", "", "the lab home directory holding this gateway's identity and sheets (required)")
	fs.StringVar(&c.peer, "peer", "", "the other gateway's identity key, 66 hex characters: the one publisher allowed (required)")
	fs.StringVar(&c.topic, "topic", "tm_bgw_link", "the network's topic name; the network is its TopicID. A provable name (tm_pt_...) needs -topic-proof, and turns on the network's prefix: a packet is delivered only from a source inside it")
	fs.StringVar(&c.topicProof, "topic-proof", "", "the ownership proof of a provable topic (bgw-pub chain topic): checked once, at start, against -headers")
	fs.Var(&c.certs, "cert", "a certificate of an inner address of this gateway's (bgw-pub chain cert -out), shown to the peer on every stream; repeat for more")
	fs.BoolVar(&c.certified, "certified", false, "deliver a packet only from an address the peer has shown a certificate for; -headers must hold whole headers")
	fs.Var(&c.chain, "chain", "with -certified: a node's asset API (asset:http://node:8090) asked whether a certificate's registration is unspent; repeat, at least 2")
	fs.BoolVar(&c.allowOneChain, "allow-one-chain", false, "with -certified: take one -chain node's \"unspent\"")
	fs.IntVar(&c.labBits, "lab-bits", 0, "LAB ONLY: check the peer's certificates under the lab work rule with this many leading zero header bits (0 = the real rule)")
	fs.StringVar(&c.source, "source", "", "with -count: the made packets' source address (default: a documentation address)")
	fs.StringVar(&c.listen, "listen", "", "accept the peer's stream on this TCP address, one at a time")
	fs.StringVar(&c.dial, "dial", "", "open the stream to the peer at this TCP address")
	fs.IntVar(&c.mss, "mss", linksock.DefaultMSS, "the stream's TCP segment size, both ways: the default crosses a path that drops ICMP \"packet too big\"; 0 leaves it to path MTU discovery")
	fs.StringVar(&c.headers, "headers", "", `file of "HEIGHT MERKLE_ROOT_HEX" or "HEIGHT HEADER_HEX" lines: the blocks this gateway trusts (required)`)
	fs.StringVar(&c.seen, "seen", "", "the record of stamps used: a file this gateway alone holds (required)")
	fs.Uint64Var(&c.minValue, "min-value", 1, "least face value of a stamp, in satoshis")
	fs.UintVar(&c.maxAge, "max-age", 144, "how many blocks below the tip a sheet may lie (0 = any)")
	fs.DurationVar(&c.period, "period", link.DefaultPeriod, "how often a new one-time key is offered; the same at both ends")
	fs.BoolVar(&c.clear, "allow-clear", false, "deliver a batch that is not sealed")
	fs.StringVar(&c.tun, "tun", "", "read packets from this TUN device and write delivered packets to it (Linux)")
	fs.IntVar(&c.count, "count", 0, "packets to make and send when there is no -tun (0 = send nothing)")
	fs.Float64Var(&c.rate, "rate", 1000, "made packets per second (0 = as fast as the link takes them)")
	fs.IntVar(&c.packetSize, "packet-size", 1280, "made IPv6/UDP packet size in bytes")
	fs.IntVar(&c.batch, "batch-packets", 8, "packets in a batch")
	fs.DurationVar(&c.wait, "batch-wait", 5*time.Millisecond, "longest a packet waits for its batch to fill")
	fs.IntVar(&c.pad, "pad", 0, "zero bytes of padding inside each sealed body")
	fs.DurationVar(&c.stats, "stats", 0, "write the counters to stderr this often (0 = only on exit)")
	fs.DurationVar(&c.retry, "retry", 5*time.Second, "wait between tries to connect; every stream costs one stamp for its offer")
	fs.DurationVar(&c.linger, "linger", time.Second, "with -count, how long to stay up after the last packet is sent")
	showVersion := fs.Bool("version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if *showVersion {
		fmt.Fprintln(stdout, version.String("bgw-link"))
		return 0
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "bgw-link: unexpected argument %q\n", fs.Arg(0))
		return 2
	}
	if err := serve(ctx, c, stdout, stderr); err != nil {
		fmt.Fprintf(stderr, "bgw-link: %v\n", err)
		return 1
	}
	return 0
}

func serve(ctx context.Context, c config, stdout, stderr io.Writer) error {
	switch {
	case c.home == "" || c.peer == "" || c.headers == "" || c.seen == "":
		return errors.New("-home, -peer, -headers and -seen are required")
	case (c.listen == "") == (c.dial == ""):
		return errors.New("exactly one of -listen and -dial is required")
	case c.batch < 1 || c.batch > record.MaxPackets:
		return fmt.Errorf("-batch-packets must be 1 to %d", record.MaxPackets)
	case c.retry < time.Second:
		return errors.New("-retry must be at least 1s: every stream costs a stamp")
	case c.mss != 0 && (c.mss < linksock.MinMSS || c.mss > linksock.MaxMSS):
		return fmt.Errorf("-mss is 0 or %d to %d", linksock.MinMSS, linksock.MaxMSS)
	case c.maxAge > 1<<31:
		return errors.New("-max-age is out of range")
	case c.period < 2*link.Skew:
		return fmt.Errorf("-period must be at least %s: a sender stops %s before an offer ends", 2*link.Skew, link.Skew)
	case c.tun != "" && c.count > 0:
		return errors.New("-tun and -count are two sources of packets: give one")
	case c.count < 0 || c.pad < 0:
		return errors.New("-count and -pad must not be negative")
	case c.labBits < 0 || c.labBits > 256:
		return errors.New("-lab-bits must be 0 to 256")
	case !c.certified && (len(c.chain) > 0 || c.allowOneChain):
		return errors.New("-chain and -allow-one-chain go with -certified")
	}
	var spends *certspend.View
	if c.certified {
		var err error
		if spends, err = certspend.Parse(c.chain, c.allowOneChain); err != nil {
			return fmt.Errorf("-certified needs -chain: %w", err)
		}
	}
	provable := strings.HasPrefix(c.topic, postage.TopicPrefix)
	if provable != (c.topicProof != "") {
		return fmt.Errorf("a provable topic (%s...) and -topic-proof go together", postage.TopicPrefix)
	}
	var src *pubsink.SyntheticSource
	if c.count > 0 {
		var err error
		if src, err = pubsink.NewSyntheticSource(c.packetSize); err != nil {
			return err
		}
		if c.source != "" {
			a, err := netip.ParseAddr(c.source)
			if err != nil || !a.Is6() || a.Is4In6() {
				return fmt.Errorf("-source %q is not an IPv6 address", c.source)
			}
			src.Src = a
		}
	}
	var peer [33]byte
	pb, err := hex.DecodeString(c.peer)
	if err != nil || len(pb) != 33 {
		return errors.New("-peer is not 66 hex characters")
	}
	if _, err := guard.ParsePubKey(pb); err != nil {
		return fmt.Errorf("-peer: %w", err)
	}
	copy(peer[:], pb)
	tracker, err := lab.LoadHeaders(c.headers)
	if err != nil {
		return fmt.Errorf("-headers: %w", err)
	}
	h, err := realtree.Open(c.home)
	if err != nil {
		return err
	}
	defer h.Close()
	seen, err := stampslog.Open(c.seen, func(m string) { _, _ = fmt.Fprintln(stderr, "bgw-link: -seen: "+m) })
	if err != nil {
		return fmt.Errorf("-seen: %w", err)
	}
	defer seen.Close()
	// The record keeps no stamp older than -max-age: it is pruned at start
	// and on a period, so it does not grow for the life of the link.
	// Counted in the summary: stamps_pruned, stamps_prune_errors.
	var pruned, pruneErrors atomic.Uint64
	if n, err := stampslog.Forget(ctx, seen, tracker, uint32(c.maxAge)); err != nil { //nolint:gosec // bounded above
		return fmt.Errorf("-seen: %w", err)
	} else if n > 0 {
		pruned.Add(uint64(n)) //nolint:gosec // a count
		_, _ = fmt.Fprintf(stderr, "bgw-link: forgot %d stamps used on sheets older than -max-age; %d kept\n", n, seen.Len())
	}
	defer stampslog.Start(ctx, seen, tracker, uint32(c.maxAge), 0, func(n int, err error) { //nolint:gosec // bounded above
		if err != nil {
			pruneErrors.Add(1)
			_, _ = fmt.Fprintf(stderr, "bgw-link: -seen: %v\n", err)
			return
		}
		pruned.Add(uint64(n)) //nolint:gosec // a count
	})()

	var out emit.Emitter = &emit.Discard{}
	var tun *emit.TUN
	if c.tun != "" {
		if tun, err = emit.OpenTUN(c.tun); err != nil {
			return err
		}
		defer tun.Close()
		out = tun
	}
	var emitErrors atomic.Uint64
	var id [33]byte
	copy(id[:], h.Signer().Identity.Compressed())
	stamps := h.Stamps()
	defer stamps.Settle() // before the home closes
	// A sheet the peer would refuse as too old is not spent: the peer is
	// taken to hold the same headers and the same -max-age.
	if c.maxAge > 0 {
		var oldest uint32
		if tip, _ := tracker.CurrentHeight(ctx); tip > uint32(c.maxAge) { //nolint:gosec // bounded above
			oldest = tip - uint32(c.maxAge) //nolint:gosec // bounded above
		}
		if n := stamps.Since(oldest); n > 0 {
			fmt.Fprintf(stderr, "bgw-link: %d stamps are in sheets mined below height %d, older than -max-age: not used\n", n, oldest)
		}
	}
	if stamps.Left() == 0 {
		return fmt.Errorf("%w in %s: no sheet with stamps left that is young enough (bgw-pub chain mint mints one)", realtree.ErrNoTree, c.home)
	}
	network := sha256.Sum256([]byte(c.topic))
	var prefix netip.Prefix
	if provable {
		// The name is proven once, here: the proof's sheet is mined under a
		// header this gateway holds, and its owner signed for this topic.
		proof, err := os.ReadFile(c.topicProof)
		if err != nil {
			return fmt.Errorf("-topic-proof: %w", err)
		}
		topic, code, why := (&postage.Verifier{Headers: tracker, MaxBytes: stamp.MaxProof}).ProveTopic(ctx, proof, &network)
		if code != verify.Verified {
			return fmt.Errorf("-topic-proof does not prove %s: %s (%s)", c.topic, code, why)
		}
		// Until an owner can grant its network to others, one end of the
		// link must be the owner: a proof is public, and without this any
		// two gateways could run on anyone's name and prefix.
		if topic.Owner != id && topic.Owner != peer {
			return fmt.Errorf("-topic-proof proves %s to %x, which is neither this gateway nor -peer", c.topic, topic.Owner)
		}
		if prefix, err = bca.PrefixV1.Network(network); err != nil {
			return err
		}
		fmt.Fprintf(stderr, "bgw-link: topic %s is proven to %x by sheet %s at height %d; the network's prefix is %s\n",
			topic.Name, topic.Owner, topic.Sheet, topic.Height, prefix)
	}
	var shown [][]byte
	for _, f := range c.certs {
		b, err := os.ReadFile(f)
		if err != nil {
			return fmt.Errorf("-cert: %w", err)
		}
		cert, err := bca.ParseCert(b, link.MaxCert)
		if err != nil {
			return fmt.Errorf("-cert %s: %w", f, err)
		}
		addr, err := bca.Generate(cert)
		if err != nil {
			return fmt.Errorf("-cert %s: %w", f, err)
		}
		if cert.PublicKey != id {
			return fmt.Errorf("-cert %s certifies %s to another key than this home's", f, addr)
		}
		if prefix.IsValid() && !prefix.Contains(addr) {
			return fmt.Errorf("-cert %s certifies %s, outside the network's prefix %s: the peer would refuse it", f, addr, prefix)
		}
		shown = append(shown, b)
	}
	certParams := bca.Mainnet(bca.FromStore(tracker))
	if c.labBits > 0 {
		// The lab rule asks far less work than the real one: only on a
		// lab chain.
		if err := lab.Regtest(tracker); err != nil {
			return fmt.Errorf("-lab-bits is for a lab chain only: %w", err)
		}
		certParams = bca.Lab(bca.FromStore(tracker), c.labBits)
	}
	if spends != nil {
		certParams.Spends = spends
	}
	g, err := link.New(link.Config{
		Wallet: h.Wallet(), Originator: "bgateway", Identity: id, Peer: peer,
		Network: network, Prefix: prefix, Certified: c.certified, CertParams: certParams, Certs: shown,
		Verifier: &postage.Verifier{Headers: tracker, MaxBytes: stamp.MaxProof,
			Policy: postage.Policy{MinValue: c.minValue, MaxAge: uint32(c.maxAge), MinConf: 1, Seen: seen}}, //nolint:gosec // bounded above
		Stamps: stamps, AllowClear: c.clear, Period: c.period, Answer: c.listen != "",
		Deliver: func(pkts [][]byte) {
			for _, p := range pkts {
				if err := out.Emit(p); err != nil {
					emitErrors.Add(1)
				}
			}
		},
	})
	if err != nil {
		return err
	}
	defer g.Close()
	fmt.Fprintf(stderr, "bgw-link: identity %x, network %s, %d stamps\n", id, c.topic, stamps.Left())

	ctx0 := ctx
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var sent, sentPackets, noOffer, tunDropped, sendErrors atomic.Uint64
	// fatal is the error that ends the run: no stamps left, or a
	// reservation that cannot be written.
	var fatal atomic.Pointer[error]
	fail := func(err error) {
		fatal.CompareAndSwap(nil, &err)
		cancel()
	}
	var streams sync.WaitGroup
	report := func() summary {
		var s summary
		k := &g.Counters
		s.Sent, s.SentPackets = sent.Load(), sentPackets.Load()
		s.NoOffer, s.SendErrors, s.TunDropped = noOffer.Load(), sendErrors.Load(), tunDropped.Load()
		s.StampsLeft = stamps.Left()
		s.Forwarded, s.Packets, s.Offers, s.OfferKept = k.Forwarded.Load(), k.Packets.Load(), k.Offers.Load(), k.OfferKept.Load()
		s.Duplicates, s.DoubleUse, s.Stale, s.Refused = k.Duplicates.Load(), k.DoubleUse.Load(), k.Stale.Load(), k.Refused.Load()
		s.NotAllowed, s.WrongNet, s.Clear, s.Unopened = k.NotAllowed.Load(), k.WrongNet.Load(), k.Clear.Load(), k.Unopened.Load()
		s.BadBody, s.BadOffer, s.Parked, s.ParkFull = k.BadBody.Load(), k.BadOffer.Load(), k.Parked.Load(), k.ParkFull.Load()
		s.OtherOffer = k.OtherOffer.Load()
		s.ParkAged = k.ParkAged.Load()
		s.Skipped, s.SyncFailed, s.AskDropped = k.Skipped.Load(), k.SyncFailed.Load(), k.AskDropped.Load()
		s.EmitErrors = emitErrors.Load()
		s.Certs, s.CertRefused, s.CertEarly, s.CertDropped = k.Certs.Load(), k.CertRefused.Load(), k.CertEarly.Load(), k.CertDropped.Load()
		s.NotIPv6, s.OutsidePrefix, s.ForgedSource = k.NotIPv6.Load(), k.OutsidePrefix.Load(), k.ForgedSource.Load()
		s.StampsPruned, s.StampsPruneErrors = pruned.Load(), pruneErrors.Load()
		return s
	}
	if c.stats > 0 {
		go func() {
			t := time.NewTicker(c.stats)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					_ = json.NewEncoder(stderr).Encode(report())
				}
			}
		}()
	}

	// The stream: one at a time, a wait between tries.
	streams.Add(1)
	go func() {
		defer streams.Done()
		var ln net.Listener
		if c.listen != "" {
			var err error
			if ln, err = (&net.ListenConfig{Control: linksock.Control(c.mss)}).Listen(ctx, "tcp", c.listen); err != nil {
				fail(err)
				return
			}
			fmt.Fprintf(stderr, "bgw-link: listening on %s\n", ln.Addr())
			context.AfterFunc(ctx, func() { _ = ln.Close() })
		}
		wait := c.retry
		for ctx.Err() == nil {
			var conn net.Conn
			var err error
			taken := g.Counters.Offers.Load()
			if ln != nil {
				conn, err = ln.Accept()
			} else {
				conn, err = (&net.Dialer{Timeout: 10 * time.Second, Control: linksock.Control(c.mss)}).DialContext(ctx, "tcp", c.dial)
			}
			if err == nil {
				fmt.Fprintf(stderr, "bgw-link: stream with %s\n", conn.RemoteAddr())
				err = g.Run(ctx, conn)
				_ = conn.Close()
			}
			if ctx.Err() != nil {
				return
			}
			if spent(err) {
				fail(err)
				return
			}
			switch heard := g.Counters.Offers.Load() != taken; {
			case heard:
				wait = c.retry
			case ln != nil:
				// Whoever it was proved nothing and cost nothing: the peer
				// is not kept waiting for it.
				fmt.Fprintf(stderr, "bgw-link: stream ended with no offer of the peer's: %v\n", err)
				continue
			case conn != nil:
				// The peer took no offer of ours (other headers, another
				// network or limit, a clock apart, the wrong key), and each
				// try costs a stamp: wait longer each time, up to a period.
				wait = min(2*wait, max(c.retry, c.period))
				fmt.Fprintf(stderr, "bgw-link: the peer took no offer of ours; each try costs a stamp\n")
			}
			fmt.Fprintf(stderr, "bgw-link: stream ended: %v; next try in %s\n", err, wait)
			select {
			case <-ctx.Done():
			case <-time.After(wait):
			}
		}
	}()

	// The packets.
	send := func(batch [][]byte) {
		for ctx.Err() == nil {
			err := g.Send(ctx, batch, c.pad)
			switch {
			case err == nil:
				sent.Add(1)
				sentPackets.Add(uint64(len(batch)))
				return
			case errors.Is(err, link.ErrNoOffer), errors.Is(err, link.ErrNotRunning):
				if tun != nil {
					noOffer.Add(1)
					return // live traffic is dropped, not queued
				}
				select { // made packets wait for the link
				case <-ctx.Done():
				case <-time.After(20 * time.Millisecond):
				}
			default:
				sendErrors.Add(1)
				fmt.Fprintf(stderr, "bgw-link: send: %v\n", err)
				if spent(err) {
					fail(err)
				}
				return
			}
		}
	}
	switch {
	case tun != nil:
		go func() {
			context.AfterFunc(ctx, func() { _ = tun.Close() })
			pkts := make(chan []byte, 1024)
			go func() {
				defer close(pkts)
				for {
					buf := make([]byte, record.MaxPacketSize)
					n, err := tun.Read(buf)
					if err != nil {
						return
					}
					select {
					case pkts <- buf[:n]:
					default: // the link is slower than the traffic: drop
						tunDropped.Add(1)
					}
				}
			}()
			batchLoop(ctx, pkts, c.batch, c.wait, send)
		}()
		<-ctx.Done()
	case c.count > 0:
		pkts := make(chan []byte, c.batch)
		go func() {
			defer close(pkts)
			var gap time.Duration
			if c.rate > 0 {
				gap = time.Duration(float64(time.Second) / c.rate)
			}
			next := time.Now()
			for i := 0; i < c.count && ctx.Err() == nil; i++ {
				if gap > 0 {
					if d := time.Until(next); d > 0 {
						select {
						case <-ctx.Done():
							return
						case <-time.After(d):
						}
					}
					next = next.Add(gap)
				}
				select {
				case pkts <- src.Next():
				case <-ctx.Done():
					return
				}
			}
		}()
		batchLoop(ctx, pkts, c.batch, c.wait, send)
		select {
		case <-ctx.Done():
		case <-time.After(c.linger):
		}
	default:
		<-ctx.Done()
	}
	cancel()
	streams.Wait() // the stream is done with the home and the record before they close
	if fatal.Load() == nil {
		// A clean end: what was reserved and not used goes back.
		if err := stamps.Release(); err != nil {
			fmt.Fprintf(stderr, "bgw-link: %v\n", err)
		}
	}
	if err := json.NewEncoder(stdout).Encode(report()); err != nil {
		return err
	}
	if e := fatal.Load(); e != nil {
		return *e
	}
	if n := uint64(c.count); c.tun == "" && ctx0.Err() == nil && sentPackets.Load() < n { //nolint:gosec // not negative
		return fmt.Errorf("%d of %d packets sent", sentPackets.Load(), n)
	}
	return nil
}

// spent reports an error after which no stamp can be had: none left, or a
// reservation that could not be written. Trying again would only cost the
// peer its stamps.
func spent(err error) bool {
	return errors.Is(err, link.ErrStamps)
}

// batchLoop gathers packets into batches of up to n, none waiting longer
// than wait, and hands each to send. It returns when in is closed or ctx
// ends, after sending what it holds.
func batchLoop(ctx context.Context, in <-chan []byte, n int, wait time.Duration, send func([][]byte)) {
	var cur [][]byte
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	flush := func() {
		if len(cur) > 0 {
			send(cur)
			cur = nil
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case p, ok := <-in:
			if !ok {
				flush()
				return
			}
			if len(cur) == 0 {
				timer.Reset(wait)
			}
			if cur = append(cur, p); len(cur) >= n {
				timer.Stop()
				flush()
			}
		case <-timer.C:
			flush()
		}
	}
}
