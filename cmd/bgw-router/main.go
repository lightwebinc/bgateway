// Command bgw-router is the bgateway router: it reads BRC-149 delivery
// records for tm_bgw_<network>, checks each batch (the stamp it spends, on a
// sheet proven against the trusted headers, used once; internal/fabric),
// applies policy B, and emits the inner packets: strip-and-emit onto a TUN
// device, or as UDP datagram payloads to a fixed address for tests and the
// lab. BEEF-through is an interface only and answers "not built".
//
// Input is a TCP listener (a plane consumer's delivery stream, back-to-back
// delivery records) or a file of records. Counters are served in Prometheus
// text format on -metrics.
//
// Usage:
//
//	bgw-router -policy router.json -headers headers.txt -listen 127.0.0.1:8740 \
//	           -stamps-log stamps.log -emit udp:127.0.0.1:9000 -metrics 127.0.0.1:9740
//
// Flags:
//
//	-policy         policy B document (JSON, docs/configuration.md); required
//	-listen         TCP address to read delivery streams from
//	-in             file of delivery records to read instead ("-" = stdin)
//	-emit           udp:HOST:PORT, tun:NAME (Linux) or discard
//	-metrics        address to serve /metrics on (empty = off)
//	-trace          one line per record to stderr: each refusal, and each
//	                checked batch with its inner packets and their fate
//	-headers        file of lines the router trusts: "HEIGHT MERKLE_ROOT_HEX", or
//	                "HEIGHT HEADER_HEX" (the whole 80-byte header, which a
//	                certificate needs)
//	-stamps-log     the file that records the stamps used; required with
//	                -listen. The sheets held are kept in FILE.sheets beside it
//	-stamps-sync    how often that record is written through
//	-stamps-max-age how many blocks below the tip a stamp's sheet may lie;
//	                older stamps are refused and their records pruned
//	-cert           a publisher's certificate of an inner address, for
//	                certified inner_src rules; repeat for more
//	-bca-lab-bits   LAB ONLY: check certificates under the lab proof-of-work
//	                rule with this minimum (0 = the paper's rule)
//	-trust-any-root lab measurement only: accept every Merkle root (SPV cost is
//	                still paid, trust is not anchored)
//	-backend        ECDSA backend: default, decred, or bdk (with -tags bdk)
//	-limit          object bound: open (1 MiB) or authenticated (8 MiB)
//	-meter-publishers
//	                publishers metered under their own label (the rest are
//	                "other"; 0 meters every publisher as "other"; at most 1024)
//	-max-conns      concurrent delivery connections
//	-idle-timeout   wait for a record header before closing a connection (0 = none)
//	-record-timeout read the rest of a record within this (0 = none)
//	-max-inflight   bytes held by records in flight across connections
//	-park-max-age   how long a batch whose sheet is not held waits for it
//	                before it is refused as sheet_miss (0 = the default, 2s, sized
//	                from the measured repair tail)
//	-park-max, -park-max-bytes, -park-max-per-publisher, -park-max-per-tree
//	                the park's bounds (0 = the default); a batch evicted by
//	                one is refused as park_full
//	-tree-fetch-url on a miss, GET <url>/tree/<txid> (the sheet, Atomic BEEF)
//	                while the batches wait
//	-tree-fetch-timeout
//	                bound on one sheet fetch (0 = the default, 1s)
//	-tree-fetch-attempts
//	                fetches of one sheet while its batches wait, the first and
//	                its retries after a backoff that doubles (0 = the default, 3)
//	-usage-listen   loopback address to serve the bflow usage tap on (GET
//	                /v1/usage and /v1/bflow/usage; empty = off; docs/bflow-seam.md)
//	-usage-period   usage tap period, whole seconds, aligned to the unix epoch
//	-usage-ring     usage tap records held
//	-usage-ring-bytes
//	                bytes the usage tap's records may hold
//	-usage-max-keys (publisher, topic, destination class) keys metered per
//	                epoch (at most 2048); a batch that needs a key past it
//	                is shed with reason unmetered
//	-funded-feed    bflow's funded-state feed: http://<loopback IP>:<port>/v1/funded
//	                or a file; needs a policy with a "funded" rule
//	-funded-poll    funded-state feed poll interval
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	cbca "github.com/lightwebinc/bcommon/bca"
	"github.com/lightwebinc/bcommon/postage"

	"github.com/lightwebinc/bgateway/internal/backends"
	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/certspend"
	"github.com/lightwebinc/bgateway/internal/emit"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/park"
	"github.com/lightwebinc/bgateway/internal/policy"
	"github.com/lightwebinc/bgateway/internal/stamp"
	"github.com/lightwebinc/bgateway/internal/stampslog"
	"github.com/lightwebinc/bgateway/internal/treesource"
	"github.com/lightwebinc/bgateway/internal/version"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdin, os.Stderr))
}

type config struct {
	policy, listen, in, emit, metrics, headers, backend, limit string
	trustAny, trace, version                                   bool
	maxConns, bcaLabBits, meterPublishers                      int
	idleTimeout, recordTimeout                                 time.Duration
	maxInFlight                                                int64
	parkMaxAge, treeFetchTimeout                               time.Duration
	parkMax, parkMaxPerPub, parkMaxPerTree                     int
	treeFetchAttempts                                          int
	parkMaxBytes                                               int64
	treeFetchURL                                               string
	usageListen, fundedFeed                                    string
	usagePeriod, fundedPoll                                    time.Duration
	usageRing, usageRingBytes, usageMaxKeys                    int
	stampsLog                                                  string
	stampsSync                                                 time.Duration
	stampsMaxAge                                               uint
	stampsPruneEvery                                           time.Duration // 0 = stampslog.DefaultEvery; no flag
	sheetsEvery                                                time.Duration // 0 = DefaultSheetsEvery; no flag
	certs                                                      certFiles
	chain                                                      certFiles
	allowOneChain                                              bool
}

// certFiles is -cert given more than once.
type certFiles []string

func (c *certFiles) String() string     { return strings.Join(*c, ",") }
func (c *certFiles) Set(s string) error { *c = append(*c, s); return nil }

// defaults is the configuration the flags start from: every bound at its
// package default. Tests build on it so a zero field never means "none".
func defaults() config {
	return config{
		emit: "discard", backend: "default", limit: "open",
		meterPublishers: DefaultMeterPublishers,
		maxConns:        DefaultMaxConns, idleTimeout: DefaultIdleTimeout, recordTimeout: DefaultRecordTimeout,
		maxInFlight: DefaultMaxInFlight,
		parkMaxAge:  park.DefaultMaxAge, parkMax: park.DefaultMaxEntries, parkMaxBytes: park.DefaultMaxBytes,
		parkMaxPerPub: park.DefaultMaxPerPublisher, parkMaxPerTree: park.DefaultMaxPerTree,
		treeFetchTimeout: treesource.DefaultFetchTimeout, usagePeriod: DefaultUsagePeriod, stampsSync: DefaultStampsSync, stampsMaxAge: DefaultStampsMaxAge,
		treeFetchAttempts: DefaultFetchAttempts,
		usageRing:         DefaultUsageRing, usageRingBytes: DefaultUsageRingByte,
		usageMaxKeys: DefaultUsageMaxKeys, fundedPoll: DefaultFundedPoll,
	}
}

const usageHead = `bgw-router: check bgateway batches from the BEEF plane and emit their inner packets.

It reads BRC-149 delivery records (from -listen or -in), checks each batch
(the stamp it spends, on a sheet proven against -headers, used once),
applies the policy B document, rewrites (NPTv6, DSCP, hop limit) and emits.
A policy whose inner_src rule is certified needs -cert: each inner source
must then be an address its publisher holds a certificate for. BEEF-through
is not built; a policy that selects it counts the batch under
bgw_router_beef_through_errors_total.

Flags:
`

func run(ctx context.Context, args []string, stdin io.Reader, stderr io.Writer) int {
	c, err := parseArgs(args, stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if c.version {
		fmt.Fprintln(os.Stdout, version.String("bgw-router"))
		return 0
	}
	if err := serve(ctx, c, stdin, stderr); err != nil {
		fmt.Fprintln(stderr, "bgw-router:", err)
		return 1
	}
	return 0
}

// parseArgs reads the flags into a configuration (flag.ErrHelp for -h).
func parseArgs(args []string, stderr io.Writer) (config, error) {
	fs := flag.NewFlagSet("bgw-router", flag.ContinueOnError)
	fs.SetOutput(stderr)
	c := defaults()
	fs.StringVar(&c.policy, "policy", "", "policy B document (JSON, docs/configuration.md); required")
	fs.StringVar(&c.listen, "listen", "", "TCP address to read delivery-record streams from")
	fs.StringVar(&c.in, "in", "", "file of back-to-back delivery records to read instead of -listen (\"-\" = stdin)")
	fs.StringVar(&c.emit, "emit", "discard", "where inner packets go: udp:HOST:PORT, tun:NAME (Linux), or discard")
	fs.StringVar(&c.metrics, "metrics", "", "address to serve Prometheus text on at /metrics (empty = off)")
	fs.StringVar(&c.headers, "headers", "", "file of \"HEIGHT MERKLE_ROOT_HEX\" or \"HEIGHT HEADER_HEX\" lines: the blocks this router trusts (a certificate needs whole headers)")
	fs.IntVar(&c.bcaLabBits, "bca-lab-bits", 0, "LAB ONLY: check certificates under the lab proof-of-work rule with this minimum of leading zero header bits (0 = the paper's rule); needs -cert")
	fs.BoolVar(&c.trace, "trace", false, "write one line per record to stderr: each refusal, and each checked batch with its inner packets and what became of them")
	fs.BoolVar(&c.trustAny, "trust-any-root", false, "LAB MEASUREMENT ONLY: accept every Merkle root; SPV cost is paid but trust is not anchored")
	fs.StringVar(&c.backend, "backend", "default", "ECDSA backend: default, decred, or bdk (built with -tags bdk)")
	fs.StringVar(&c.limit, "limit", "open", "object bound: open (1 MiB) or authenticated (8 MiB)")
	fs.IntVar(&c.maxConns, "max-conns", DefaultMaxConns, "concurrent delivery connections; one past it is closed at once")
	fs.DurationVar(&c.idleTimeout, "idle-timeout", DefaultIdleTimeout, "close a delivery connection that sends no record header for this long (0 = never)")
	fs.DurationVar(&c.recordTimeout, "record-timeout", DefaultRecordTimeout, "close a delivery connection that does not finish a record this long after its header (0 = never)")
	fs.Int64Var(&c.maxInFlight, "max-inflight", DefaultMaxInFlight, "bytes held by records being read or handled, across every connection (raised to one whole record)")
	fs.IntVar(&c.meterPublishers, "meter-publishers", DefaultMeterPublishers, fmt.Sprintf("publishers metered under their own label, by checked bytes; the rest are \"other\" (0 = every publisher is \"other\", at most %d)", maxMeterPublishers))
	fs.DurationVar(&c.parkMaxAge, "park-max-age", park.DefaultMaxAge, fmt.Sprintf("how long a batch whose sheet is not held waits for it (a batch that carries it, or a fetch) before it is refused as sheet_miss; sized from the measured repair tail (0 = the default, at most %v)", capParkMaxAge))
	fs.IntVar(&c.parkMax, "park-max", park.DefaultMaxEntries, fmt.Sprintf("batches parked at once; past it the oldest is refused as park_full (0 = the default, at most %d)", capMaxParked))
	fs.Int64Var(&c.parkMaxBytes, "park-max-bytes", park.DefaultMaxBytes, fmt.Sprintf("bytes the parked batches may hold (0 = the default, at most %d)", capMaxParkedBytes))
	fs.IntVar(&c.parkMaxPerPub, "park-max-per-publisher", park.DefaultMaxPerPublisher, "parked batches one publisher may hold (at most -park-max; 0 = the default)")
	fs.IntVar(&c.parkMaxPerTree, "park-max-per-tree", park.DefaultMaxPerTree, "parked batches waiting for one sheet (at most -park-max; 0 = the default)")
	fs.StringVar(&c.treeFetchURL, "tree-fetch-url", "", "on a miss, fetch the sheet with GET <url>/tree/<txid> (Atomic BEEF) while the batches wait; the sheet gets the full check before use (empty = no fetch)")
	fs.DurationVar(&c.treeFetchTimeout, "tree-fetch-timeout", treesource.DefaultFetchTimeout, fmt.Sprintf("bound on one sheet fetch, response included (0 = the default, at most %v)", capParkMaxAge))
	fs.IntVar(&c.treeFetchAttempts, "tree-fetch-attempts", DefaultFetchAttempts, fmt.Sprintf("fetches of one sheet while its batches wait: the first and its retries, after a backoff that doubles (0 = the default, at most %d)", capFetchAttempts))
	fs.Var(&c.chain, "chain", "with -cert: a node's asset API (asset:http://node:8090) asked whether each certificate's registration is unspent; repeat, at least 2")
	fs.BoolVar(&c.allowOneChain, "allow-one-chain", false, "with -cert: take one -chain node's \"unspent\"")
	fs.Var(&c.certs, "cert", "a certificate of an inner address of a publisher's (bgw-pub chain cert -out), checked at start, for certified inner_src rules; repeat for more (needs -headers with whole headers)")
	fs.StringVar(&c.stampsLog, "stamps-log", "", "the file that records the stamps used, so a restart does not take a batch twice; required with -listen")
	fs.UintVar(&c.stampsMaxAge, "stamps-max-age", DefaultStampsMaxAge, "how many blocks below the tip a stamp's sheet may lie: older stamps are refused, and their records are pruned from -stamps-log so it does not grow for the life of the gateway (0 = any age, nothing pruned)")
	fs.DurationVar(&c.stampsSync, "stamps-sync", DefaultStampsSync, "how often the record of stamps used is written through to disk; a stop forgets the stamps used since the last write")
	fs.StringVar(&c.usageListen, "usage-listen", "", "loopback address to serve the bflow usage tap on: GET /v1/usage (JSON lines of gateway-v1 leaves) and /v1/bflow/usage (bflow's tap document); empty = off")
	fs.DurationVar(&c.usagePeriod, "usage-period", DefaultUsagePeriod, "usage tap period: whole seconds, aligned to the unix epoch (match the bflow contract's interval_sec)")
	fs.IntVar(&c.usageRing, "usage-ring", DefaultUsageRing, fmt.Sprintf("usage tap records held (at most %d)", capUsageRing))
	fs.IntVar(&c.usageRingBytes, "usage-ring-bytes", DefaultUsageRingByte, "bytes the usage tap's records may hold (the newest record is always kept)")
	fs.IntVar(&c.usageMaxKeys, "usage-max-keys", DefaultUsageMaxKeys, fmt.Sprintf("(publisher, topic, destination class) keys the usage tap meters per epoch; past it, a batch that needs a new key is shed (reason unmetered) and counted as overflow (at most %d)", capUsageMaxKeys))
	fs.StringVar(&c.fundedFeed, "funded-feed", "", "bflow's funded-state feed, polled: http://<loopback IP>:<port>/v1/funded or a file; needs a policy with a \"funded\" rule")
	fs.DurationVar(&c.fundedPoll, "funded-poll", DefaultFundedPoll, "funded-state feed poll interval")
	fs.Usage = func() {
		fmt.Fprint(stderr, usageHead)
		fs.PrintDefaults()
	}
	fs.BoolVar(&c.version, "version", false, "print the version and exit")
	err := fs.Parse(args)
	return c, err
}

// build assembles a Router from the configuration.
func build(c config, stderr io.Writer) (*Router, error) {
	if c.policy == "" {
		return nil, errors.New("-policy is required")
	}
	if !backends.Install(backends.Name(c.backend)) {
		return nil, fmt.Errorf("-backend %q is not compiled in (have %v)", c.backend, backends.Available())
	}
	var maxObj int
	switch c.limit {
	case "open":
		maxObj = carrier.MaxObjectOpen
	case "authenticated":
		maxObj = carrier.MaxObjectAuthenticated
	default:
		return nil, fmt.Errorf("-limit %q is not open or authenticated", c.limit)
	}
	var tracker chaintracker.ChainTracker
	var err error
	switch {
	case c.trustAny && c.headers != "":
		return nil, errors.New("-trust-any-root and -headers are exclusive")
	case c.trustAny:
		fmt.Fprintln(stderr, "bgw-router: WARNING: -trust-any-root accepts every Merkle root; for lab measurement only")
		tracker = anyRoot{}
	case c.headers != "":
		if tracker, err = loadHeaders(c.headers); err != nil {
			return nil, err
		}
	default:
		return nil, errors.New("one of -headers or -trust-any-root is required")
	}
	var store *lab.HeaderStore
	if s, ok := tracker.(*lab.HeaderStore); ok {
		store = s
	}
	var checker policy.CertChecker
	var certs *certSet
	switch {
	case c.bcaLabBits < 0:
		return nil, errors.New("-bca-lab-bits must not be negative")
	case len(c.certs) == 0 && c.bcaLabBits != 0:
		return nil, errors.New("-bca-lab-bits needs -cert")
	case len(c.certs) == 0 && (len(c.chain) > 0 || c.allowOneChain):
		return nil, errors.New("-chain and -allow-one-chain go with -cert")
	case len(c.certs) > 0 && store == nil:
		return nil, errors.New("-cert needs -headers with whole headers, not -trust-any-root: a certificate is bound to its block's header")
	case len(c.certs) > 0:
		params := cbca.Mainnet(cbca.FromStore(store))
		if c.bcaLabBits > 0 {
			// The lab rule asks far less work than the real one: only on
			// a lab chain.
			if err := lab.Regtest(store); err != nil {
				return nil, fmt.Errorf("-bca-lab-bits is for a lab chain only: %w", err)
			}
			fmt.Fprintln(stderr, "bgw-router: WARNING: -bca-lab-bits checks certificates under the lab proof-of-work rule, not the paper's work")
			params = cbca.Lab(cbca.FromStore(store), c.bcaLabBits)
		}
		spends, err := certspend.Parse(c.chain, c.allowOneChain)
		if err != nil {
			return nil, fmt.Errorf("-cert needs -chain: %w", err)
		}
		params.Spends = spends
		if certs, err = loadCerts(context.Background(), c.certs, params); err != nil {
			return nil, err
		}
		checker = certs
	}
	pol, err := loadPolicy(c.policy, checker)
	if err != nil {
		return nil, err
	}
	rw, err := emit.NewRewriter(pol.Config().Rewrite)
	if err != nil {
		return nil, err
	}
	if c.maxConns < 0 || c.maxInFlight < 0 || c.idleTimeout < 0 || c.recordTimeout < 0 || c.meterPublishers < 0 ||
		c.parkMaxAge < 0 || c.parkMax < 0 || c.parkMaxBytes < 0 || c.parkMaxPerPub < 0 || c.parkMaxPerTree < 0 || c.treeFetchTimeout < 0 ||
		c.treeFetchAttempts < 0 {
		return nil, errors.New("limits must not be negative")
	}
	if c.meterPublishers > maxMeterPublishers {
		return nil, fmt.Errorf("-meter-publishers %d is above %d", c.meterPublishers, maxMeterPublishers)
	}
	for _, b := range []struct {
		flag     string
		val, cap int64
	}{
		{"-park-max", int64(c.parkMax), capMaxParked},
		{"-park-max-bytes", c.parkMaxBytes, capMaxParkedBytes},
		{"-park-max-age", int64(c.parkMaxAge), int64(capParkMaxAge)},
		{"-tree-fetch-timeout", int64(c.treeFetchTimeout), int64(capParkMaxAge)},
		{"-tree-fetch-attempts", int64(c.treeFetchAttempts), capFetchAttempts},
	} {
		if b.val > b.cap {
			return nil, fmt.Errorf("%s %d is above %d", b.flag, b.val, b.cap)
		}
	}
	switch {
	case c.stampsLog == "" && c.listen != "":
		return nil, errors.New("-listen needs -stamps-log: without it a restart would take a batch twice")
	case c.stampsMaxAge > 1<<31:
		return nil, errors.New("-stamps-max-age is out of range")
	case c.stampsSync <= 0:
		return nil, errors.New("-stamps-sync must be above zero")
	}
	// A claim the park gives its own share is one the policy's allow list
	// names (the intake adds publishers a batch of whose passed here); the
	// sheet source fetches for no other.
	var src treesource.TreeSource
	var httpSrc *treesource.HTTPTreeSource
	if c.treeFetchURL != "" {
		if httpSrc, err = treesource.NewHTTPTreeSource(treesource.HTTPOptions{Base: c.treeFetchURL, Timeout: c.treeFetchTimeout, MaxResponse: int64(maxObj), Known: pol.Listed}); err != nil {
			return nil, fmt.Errorf("-tree-fetch-url: %w", err)
		}
		src = httpSrc
	}
	out, err := openEmitter(c.emit)
	if err != nil {
		return nil, err
	}
	r := NewRouter(pol, rw, out, nil, maxObj)
	if c.trace {
		r.SetTrace(os.Stderr)
	}
	r.httpSrc = httpSrc
	r.certs = certs
	r.SetMeterPublishers(c.meterPublishers)
	r.SetLimits(Limits{MaxConns: c.maxConns, IdleTimeout: c.idleTimeout, RecordTimeout: c.recordTimeout, MaxInFlight: c.maxInFlight})
	if err := bflowSeams(r, c); err != nil {
		_ = out.Close()
		return nil, err
	}
	if err := openIntake(r, c, tracker, src, pol.Listed, maxObj); err != nil {
		_ = out.Close()
		return nil, err
	}
	return r, nil
}

// intake gives r its intake: the checker, the park and the record of stamps
// used.
func openIntake(r *Router, c config, tracker chaintracker.ChainTracker, src treesource.TreeSource, known func([33]byte) bool, maxObj int) error {
	var seen postage.Seen = &memSeen{m: map[postage.Outpoint][32]byte{}}
	var lg *stampslog.Record
	var sheets string
	if c.stampsLog != "" {
		var err error
		if lg, err = stampslog.Open(c.stampsLog, func(m string) { _, _ = fmt.Fprintln(os.Stderr, "bgw-router: -stamps-log: "+m) }); err != nil {
			return fmt.Errorf("-stamps-log: %w", err)
		}
		seen, sheets = lg, c.stampsLog+sheetsFile
	}
	in, err := newIntake(r, intakeOptions{
		Verifier: &postage.Verifier{Headers: tracker, MaxBytes: stamp.MaxProof,
			Policy: postage.Policy{MinValue: 1, MinConf: 1, MaxAge: uint32(c.stampsMaxAge), Seen: seen}}, //nolint:gosec // bounded in parse,
		Log: lg, Source: src, Known: known, MaxObject: min(maxObj, stamp.MaxProof),
		Park: park.Options{
			MaxAge: c.parkMaxAge, MaxEntries: c.parkMax, MaxBytes: c.parkMaxBytes,
			MaxPerPublisher: c.parkMaxPerPub, MaxPerTree: c.parkMaxPerTree,
		},
		FetchTimeout: c.treeFetchTimeout, Attempts: c.treeFetchAttempts, SyncEvery: c.stampsSync,
		MaxAge: uint32(c.stampsMaxAge), PruneEvery: c.stampsPruneEvery, //nolint:gosec // bounded in parse
		SheetsPath: sheets, SheetsEvery: c.sheetsEvery,
	})
	if err != nil {
		if lg != nil {
			_ = lg.Close()
		}
		return err
	}
	r.in = in
	return nil
}

// bflowSeams sets up the usage tap and the funded-state feed input.
func bflowSeams(r *Router, c config) error {
	if c.usageListen != "" {
		if err := checkLoopback(c.usageListen); err != nil {
			return fmt.Errorf("-usage-listen: %w", err)
		}
		if c.usageRing < 0 || c.usageRingBytes < 0 || c.usageMaxKeys < 0 {
			return errors.New("usage tap bounds must not be negative")
		}
		tap, err := newUsageTap(usageConfig{Period: c.usagePeriod, MaxKeys: c.usageMaxKeys, RingSize: c.usageRing, RingBytes: c.usageRingBytes},
			r.meter.classes.names, r.p.ID())
		if err != nil {
			return err
		}
		r.usage = tap
	}
	switch {
	case c.fundedFeed != "":
		ff, err := newFundedFeed(c.fundedFeed, r.p.Funded())
		if err != nil {
			return err
		}
		if c.fundedPoll < 0 {
			return errors.New("-funded-poll must not be negative")
		}
		if r.p.Funded().Channels() > 0 {
			if ff.channels, err = newChannelDoor(r.p.Funded(), nil); err != nil {
				return err
			}
		}
		r.feed = ff
	case r.p.Funded() != nil:
		return errors.New("the policy has a \"funded\" rule, which needs -funded-feed (bflow's funded-state feed)")
	}
	return nil
}

func serve(ctx context.Context, c config, stdin io.Reader, stderr io.Writer) error {
	if (c.listen == "") == (c.in == "") {
		return errors.New("exactly one of -listen or -in is required")
	}
	r, err := build(c, stderr)
	if err != nil {
		return err
	}
	defer r.out.Close()
	var extra []func(io.Writer)
	if r.httpSrc != nil {
		extra = append(extra, func(w io.Writer) { writeTreeFetchMetrics(w, r.httpSrc) })
	}
	extra = append(extra, r.in.writeMetrics)
	if r.certs != nil {
		extra = append(extra, r.certs.writeMetrics)
	}
	stopSeams, err := startSeams(ctx, r, c, stderr)
	if err != nil {
		return err
	}
	defer stopSeams()
	if r.usage != nil {
		extra = append(extra, func(w io.Writer) { r.usage.writeMetrics(printer(w)) })
	}
	if r.feed != nil {
		extra = append(extra, func(w io.Writer) { r.feed.writeMetrics(printer(w)) })
	}
	if c.metrics != "" {
		ln, err := net.Listen("tcp", c.metrics)
		if err != nil {
			return err
		}
		srv := metricsServer(r, extra...)
		go func() { _ = srv.Serve(ln) }()
		defer srv.Close()
	}
	if c.in != "" {
		rd := stdin
		if c.in != "-" {
			f, err := os.Open(c.in)
			if err != nil {
				return err
			}
			defer f.Close()
			rd = f
		}
		err := r.ReadStream(ctx, rd)
		// Parked batches finish (released or expired) within the park's
		// age; wait for them so the counters are whole.
		dctx, cancel := context.WithTimeout(ctx, r.in.park.Options().MaxAge+c.treeFetchTimeout+time.Second)
		_ = r.in.drain(dctx)
		cancel()
		closeIntake(r, c)
		r.WriteMetrics(stderr)
		for _, f := range extra {
			f(stderr)
		}
		return err
	}
	ln, err := net.Listen("tcp", c.listen)
	if err != nil {
		return err
	}
	err = r.Serve(ctx, ln)
	closeIntake(r, c)
	return err
}

// closeIntake shuts the intake's asynchronous side down: fetches in flight
// are canceled, what is still parked is refused now, and it waits (bounded)
// for every release and fetch to finish, so nothing is metered or emitted
// after the counters are written.
func closeIntake(r *Router, c config) {
	ctx, cancel := context.WithTimeout(context.Background(), c.treeFetchTimeout+time.Second)
	defer cancel()
	if err := r.in.close(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "bgw-router: closing the record of stamps used:", err)
	}
}

// writeTreeFetchMetrics writes the HTTP sheet source's counters.
func writeTreeFetchMetrics(w io.Writer, s *treesource.HTTPTreeSource) {
	bw := bufio.NewWriter(w)
	defer bw.Flush()
	st := s.Stats()
	fmt.Fprintf(bw, "# HELP bgw_router_tree_fetch_http_total HTTP sheet fetch calls, by result.\n# TYPE bgw_router_tree_fetch_http_total counter\n")
	for _, kv := range []struct {
		result string
		v      uint64
	}{
		{"found", st.Found}, {"miss", st.Misses}, {"error", st.Errors}, {"shared", st.Shared},
		{"negative_cached", st.NegativeHits}, {"rate_limited", st.RateLimited}, {"global_limited", st.GlobalLimit},
	} {
		fmt.Fprintf(bw, "bgw_router_tree_fetch_http_total{result=%q} %d\n", kv.result, kv.v)
	}
	fmt.Fprintf(bw, "# HELP bgw_router_tree_fetch_http_requests_total HTTP sheet fetch requests sent.\n# TYPE bgw_router_tree_fetch_http_requests_total counter\nbgw_router_tree_fetch_http_requests_total %d\n", st.Requests)
}

// startSeams serves the usage tap, rolls its periods and polls the
// funded-state feed until ctx ends or the returned stop runs.
func startSeams(ctx context.Context, r *Router, c config, stderr io.Writer) (func(), error) {
	ctx, cancel := context.WithCancel(ctx)
	var stops []func()
	stop := func() {
		cancel()
		for _, f := range stops {
			f()
		}
	}
	if r.usage != nil {
		ln, err := net.Listen("tcp", c.usageListen)
		if err != nil {
			stop()
			return nil, err
		}
		srv := &http.Server{Handler: r.usage.handler(), ReadHeaderTimeout: 5 * time.Second}
		go func() { _ = srv.Serve(ln) }()
		stops = append(stops, func() { _ = srv.Close() })
		fmt.Fprintf(stderr, "bgw-router: usage tap on http://%s%s (period %v)\n", ln.Addr(), usageTapPath, r.usage.period)
		go func() {
			t := time.NewTicker(max(r.usage.period/8, 100*time.Millisecond))
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					r.usage.roll()
				}
			}
		}()
	}
	if r.feed != nil {
		go r.feed.run(ctx, c.fundedPoll, stderr)
	}
	if r.certs != nil {
		go r.certs.run(ctx)
	}
	return stop, nil
}

// printer adapts a writer to the seams' metric writers.
func printer(w io.Writer) func(string, ...any) {
	return func(format string, args ...any) { fmt.Fprintf(w, format, args...) }
}

// metricsServer serves the router's counters, then each extra writer's.
func metricsServer(r *Router, extra ...func(io.Writer)) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		r.WriteMetrics(w)
		for _, f := range extra {
			f(w)
		}
	})
	return &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
}

func openEmitter(spec string) (emit.Emitter, error) {
	kind, arg, _ := strings.Cut(spec, ":")
	switch kind {
	case "discard":
		return &emit.Discard{}, nil
	case "udp":
		return emit.NewUDP(arg)
	case "tun":
		return emit.OpenTUN(arg)
	}
	return nil, fmt.Errorf("-emit %q is not udp:HOST:PORT, tun:NAME or discard", spec)
}

// loadPolicy loads the policy with the certificates as its CertChecker. With
// none (no -cert), a policy with a certified inner_src rule is refused with
// a message naming -cert.
func loadPolicy(path string, checker policy.CertChecker) (*policy.Policy, error) {
	if checker != nil {
		return policy.Load(path, checker)
	}
	pol, err := policy.Load(path, nil)
	if err == nil {
		return pol, nil
	}
	// A certified rule is the only thing a checker changes: when the policy
	// loads with one, that rule was the refusal.
	if _, cerr := policy.Load(path, refuseAll{}); cerr == nil {
		return nil, fmt.Errorf("policy %s has a certified inner_src rule, which needs -cert (the publishers' certificates, with -headers) to check inner sources against: %w", path, err)
	}
	return nil, err
}

// refuseAll certifies nothing; loadPolicy uses it only to classify an error.
type refuseAll struct{}

func (refuseAll) Certified([33]byte, netip.Addr) bool { return false }

// Upper bounds on the park and fetch flags, so that no invocation makes the
// park unbounded in practice.
const (
	capMaxParked      = 1 << 20
	capMaxParkedBytes = 1 << 30
	capFetchAttempts  = 16
	// capParkMaxAge bounds how long a batch may be held for its sheet (and
	// one fetch): far past any measured repair tail.
	capParkMaxAge = time.Minute
)

// DefaultFetchAttempts is how many times one sheet is fetched while its
// batches wait.
const DefaultFetchAttempts = 3

// loadHeaders reads a -headers file (lab.LoadHeaders).
func loadHeaders(path string) (*lab.HeaderStore, error) { return lab.LoadHeaders(path) }

// anyRoot accepts every root: lab measurement only.
type anyRoot struct{}

func (anyRoot) IsValidRootForHeight(context.Context, *chainhash.Hash, uint32) (bool, error) {
	return true, nil
}

func (anyRoot) CurrentHeight(context.Context) (uint32, error) { return 0, nil }
