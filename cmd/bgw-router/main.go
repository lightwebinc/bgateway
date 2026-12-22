// Command bgw-router is the bgateway router: it reads BRC-149 delivery
// records for tm_bgw_<network>, verifies each
// batch (tree BUMP and derivation once per tree, the spent set, the carrier's
// non-finality, ONE input signature), applies policy B, and emits the inner
// packets: strip-and-emit onto a TUN device, or as UDP datagram payloads to a
// fixed address for tests and the lab. BEEF-through is an interface only and
// answers "not built".
//
// Input is a TCP listener (a plane consumer's delivery stream, back-to-back
// delivery records) or a file of records. Counters are served in Prometheus
// text format on -metrics.
//
// Usage:
//
//	bgw-router -policy router.json -headers headers.txt -listen 127.0.0.1:8740 \
//	           -emit udp:127.0.0.1:9000 -metrics 127.0.0.1:9740
//
// Flags:
//
//	-policy         policy B document (JSON, docs/configuration.md); required
//	-listen         TCP address to read delivery streams from
//	-in             file of delivery records to read instead ("-" = stdin)
//	-emit           udp:HOST:PORT, tun:NAME (Linux) or discard
//	-metrics        address to serve /metrics on (empty = off)
//	-trace          one line per record to stderr: each refusal, and each
//	                verified carrier with its inner packets and their fate
//	-headers        file of lines the router trusts: "HEIGHT MERKLE_ROOT_HEX", or
//	                "HEIGHT HEADER_HEX" (the whole 80-byte header, which binds a
//	                certified address's header as well as its root)
//	-flows          flow descriptor file, or directory of *.json descriptors:
//	                the publishers' BCA parameters; needed by a policy with a
//	                certified inner_src rule (version 1; -cert under -v2)
//	-bca-lab-bits   LAB ONLY: certify under the lab proof-of-work rule with this
//	                minimum (0 = the paper's rule, 16*(sec+2) zero bits)
//	-trust-any-root lab measurement only: accept every Merkle root (SPV cost is
//	                still paid, trust is not anchored)
//	-sig-path       direct (sighash plus one ECDSA verify) or interpreter
//	-backend        ECDSA backend: default, decred, or bdk (with -tags bdk)
//	-limit          object bound: open (1 MiB) or authenticated (8 MiB)
//	-max-trees      tree cache size (evicted trees are retired, not re-verified;
//	                at most 1048576)
//	-max-trees-per-publisher
//	                trees one publisher may hold; past it, its own least recently
//	                used tree is evicted
//	-max-pending    pending trees (verified, no signed carrier yet) held (at
//	                most 1048576)
//	-max-pending-bytes
//	                estimated bytes the pending trees may hold (at most 1 GiB)
//	-max-pending-per-publisher
//	                pending trees one publisher may hold; past it, its own least
//	                recently used pending tree is evicted (the three pending
//	                bounds: 0 = the default)
//	-meter-publishers
//	                publishers metered under their own label (the rest are
//	                "other"; 0 meters every publisher as "other"; at most 1024)
//	-max-conns      concurrent delivery connections
//	-idle-timeout   wait for a record header before closing a connection (0 = none)
//	-record-timeout read the rest of a record within this (0 = none)
//	-max-inflight   bytes held by records in flight across connections
//	-park-max-age   how long a txid-only batch whose tree is unknown waits for
//	                its tree before it is refused as tree_miss (0 = the
//	                default, 2s, sized from the measured repair tail)
//	-park-max, -park-max-bytes, -park-max-per-publisher, -park-max-per-tree
//	                the park's bounds (0 = the default); a batch evicted by
//	                one is refused as park_full
//	-tree-fetch-url on a tree miss, GET <url>/tree/<txid> (Atomic BEEF) while
//	                the batches wait; with -flows, the descriptors' trees
//	                are asked first
//	-tree-fetch-timeout
//	                bound on one tree fetch (0 = the default, 1s)
//	-tree-fetch-queue
//	                trees waiting for a fetch slot when every one is busy (one
//	                entry per txid; 0 = the default, 64)
//	-tree-fetch-attempts
//	                fetches of one tree while its batches wait, the first and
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
//	-v2             read record version 2 (docs/configuration.md, "Record
//	                version 2"): the park and fetch flags then apply to sheets
//	-stamps-log     with -v2, the file that records the stamps used;
//	                required with -listen
//	-stamps-sync    with -v2, how often that record is written through
//	-cert           with -v2, a publisher's certificate of an inner address,
//	                for certified inner_src rules; repeat for more
package main

import (
	"bufio"
	"bytes"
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
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	cbca "github.com/lightwebinc/bcommon/bca"
	"github.com/lightwebinc/bcommon/postage"

	"github.com/lightwebinc/bgateway/internal/backends"
	"github.com/lightwebinc/bgateway/internal/bca"
	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/emit"
	"github.com/lightwebinc/bgateway/internal/flowdesc"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/policy"
	"github.com/lightwebinc/bgateway/internal/stamp"
	"github.com/lightwebinc/bgateway/internal/treesource"
	"github.com/lightwebinc/bgateway/internal/verify"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdin, os.Stderr))
}

type config struct {
	policy, listen, in, emit, metrics, headers, sigPath, backend, limit string
	flows                                                               string
	trustAny, trace                                                     bool
	maxTrees, maxTreesPerPub, maxConns, bcaLabBits                      int
	maxPending, maxPendingPerPub, meterPublishers                       int
	idleTimeout, recordTimeout                                          time.Duration
	maxInFlight, maxPendingBytes                                        int64
	parkMaxAge, treeFetchTimeout                                        time.Duration
	parkMax, parkMaxPerPub, parkMaxPerTree                              int
	treeFetchQueue, treeFetchAttempts                                   int
	parkMaxBytes                                                        int64
	treeFetchURL                                                        string
	usageListen, fundedFeed                                             string
	usagePeriod, fundedPoll                                             time.Duration
	usageRing, usageRingBytes, usageMaxKeys                             int
	v2                                                                  bool
	stampsLog                                                           string
	stampsSync                                                          time.Duration
	certs                                                               certFiles
}

// certFiles is -cert given more than once.
type certFiles []string

func (c *certFiles) String() string     { return strings.Join(*c, ",") }
func (c *certFiles) Set(s string) error { *c = append(*c, s); return nil }

// defaults is the configuration the flags start from: every bound at its
// package default. Tests build on it so a zero field never means "none".
func defaults() config {
	return config{
		emit: "discard", sigPath: "direct", backend: "default", limit: "open",
		maxTrees: verify.DefaultMaxTrees, maxTreesPerPub: verify.DefaultMaxPerPublisher,
		maxPending: verify.DefaultMaxPending, maxPendingPerPub: verify.DefaultMaxPendingPerPublisher,
		maxPendingBytes: verify.DefaultMaxPendingBytes, meterPublishers: DefaultMeterPublishers,
		maxConns: DefaultMaxConns, idleTimeout: DefaultIdleTimeout, recordTimeout: DefaultRecordTimeout,
		maxInFlight: DefaultMaxInFlight,
		parkMaxAge:  verify.DefaultParkMaxAge, parkMax: verify.DefaultMaxParked, parkMaxBytes: verify.DefaultMaxParkedBytes,
		parkMaxPerPub: verify.DefaultMaxParkedPerPublisher, parkMaxPerTree: verify.DefaultMaxParkedPerTree,
		treeFetchTimeout: treesource.DefaultFetchTimeout, usagePeriod: DefaultUsagePeriod, stampsSync: DefaultStampsSync,
		treeFetchQueue: verify.DefaultFetchQueue, treeFetchAttempts: verify.DefaultFetchAttempts,
		usageRing: DefaultUsageRing, usageRingBytes: DefaultUsageRingByte,
		usageMaxKeys: DefaultUsageMaxKeys, fundedPoll: DefaultFundedPoll,
	}
}

const usageHead = `bgw-router: verify bgateway batches from the BEEF plane and emit their inner packets.

It reads BRC-149 delivery records (from -listen or -in), verifies each batch
(the tree's BUMP and derivation once per tree, the per-tree spent set, the
carrier's non-finality and ONE input signature), applies the policy B
document, rewrites (NPTv6, DSCP, hop limit) and emits. A policy whose
inner_src rule is certified needs -flows: each inner source must then be a
Bitcoin-Certified Address its publisher's flow descriptor names under the
batch's own funding tree. BEEF-through is not
built; a policy that selects it counts the batch under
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
	fs.StringVar(&c.headers, "headers", "", "file of \"HEIGHT MERKLE_ROOT_HEX\" or \"HEIGHT HEADER_HEX\" lines: the blocks this router trusts (whole headers bind certified addresses)")
	fs.StringVar(&c.flows, "flows", "", "flow descriptor file, or directory of *.json descriptors: the publishers' BCA parameters, for certified inner_src rules (needs -headers)")
	fs.IntVar(&c.bcaLabBits, "bca-lab-bits", 0, "LAB ONLY: certify addresses under the lab proof-of-work rule with this minimum of leading zero header bits (0 = the paper's rule)")
	fs.BoolVar(&c.trace, "trace", false, "write one line per record to stderr: each refusal, and each verified carrier with its inner packets and what became of them")
	fs.BoolVar(&c.trustAny, "trust-any-root", false, "LAB MEASUREMENT ONLY: accept every Merkle root; SPV cost is paid but trust is not anchored")
	fs.StringVar(&c.sigPath, "sig-path", "direct", "signature path: direct (FORKID sighash plus one ECDSA verify) or interpreter (go-sdk script engine)")
	fs.StringVar(&c.backend, "backend", "default", "ECDSA backend: default, decred, or bdk (built with -tags bdk)")
	fs.StringVar(&c.limit, "limit", "open", "object bound: open (1 MiB) or authenticated (8 MiB)")
	fs.IntVar(&c.maxTrees, "max-trees", verify.DefaultMaxTrees, fmt.Sprintf("funding trees held; an evicted tree is retired and its carriers refused (at most %d)", capMaxTrees))
	fs.IntVar(&c.maxTreesPerPub, "max-trees-per-publisher", verify.DefaultMaxPerPublisher, "funding trees one publisher may hold; past it, that publisher's least recently used tree is evicted")
	fs.IntVar(&c.maxConns, "max-conns", DefaultMaxConns, "concurrent delivery connections; one past it is closed at once")
	fs.DurationVar(&c.idleTimeout, "idle-timeout", DefaultIdleTimeout, "close a delivery connection that sends no record header for this long (0 = never)")
	fs.DurationVar(&c.recordTimeout, "record-timeout", DefaultRecordTimeout, "close a delivery connection that does not finish a record this long after its header (0 = never)")
	fs.Int64Var(&c.maxInFlight, "max-inflight", DefaultMaxInFlight, "bytes held by records being read or handled, across every connection (raised to one whole record)")
	fs.IntVar(&c.maxPending, "max-pending", verify.DefaultMaxPending, "pending trees held: trees whose BUMP and derivation verified but that no signed carrier has spent yet (0 = the default, at most "+strconv.Itoa(capMaxPending)+")")
	fs.Int64Var(&c.maxPendingBytes, "max-pending-bytes", verify.DefaultMaxPendingBytes, fmt.Sprintf("estimated bytes the pending trees may hold; a tree larger than this is never held pending (0 = the default, at most %d)", capMaxPendingBytes))
	fs.IntVar(&c.maxPendingPerPub, "max-pending-per-publisher", verify.DefaultMaxPendingPerPublisher, "pending trees one publisher may hold (at most -max-pending); past it, that publisher's least recently used pending tree is evicted (0 = the default)")
	fs.IntVar(&c.meterPublishers, "meter-publishers", DefaultMeterPublishers, fmt.Sprintf("publishers metered under their own label, by verified bytes; the rest are \"other\" (0 = every publisher is \"other\", at most %d)", maxMeterPublishers))
	fs.DurationVar(&c.parkMaxAge, "park-max-age", verify.DefaultParkMaxAge, fmt.Sprintf("how long a txid-only batch whose tree is not known yet waits for it (the tree-carrying batch, or a fetch) before it is refused as tree_miss; sized from the measured repair tail (0 = the default, at most %v)", capParkMaxAge))
	fs.IntVar(&c.parkMax, "park-max", verify.DefaultMaxParked, fmt.Sprintf("batches parked at once; past it the oldest is refused as park_full (0 = the default, at most %d)", capMaxParked))
	fs.Int64Var(&c.parkMaxBytes, "park-max-bytes", verify.DefaultMaxParkedBytes, fmt.Sprintf("bytes the parked batches may hold (0 = the default, at most %d)", capMaxParkedBytes))
	fs.IntVar(&c.parkMaxPerPub, "park-max-per-publisher", verify.DefaultMaxParkedPerPublisher, "parked batches one claimed publisher may hold (at most -park-max; 0 = the default)")
	fs.IntVar(&c.parkMaxPerTree, "park-max-per-tree", verify.DefaultMaxParkedPerTree, "parked batches waiting for one tree (at most -park-max; 0 = the default)")
	fs.StringVar(&c.treeFetchURL, "tree-fetch-url", "", "on a tree miss, fetch GET <url>/tree/<txid> (Atomic BEEF) while the batches wait; the tree gets the full tree check before use (empty = no HTTP fetch)")
	fs.DurationVar(&c.treeFetchTimeout, "tree-fetch-timeout", treesource.DefaultFetchTimeout, fmt.Sprintf("bound on one tree fetch, response included (0 = the default, at most %v)", capParkMaxAge))
	fs.IntVar(&c.treeFetchQueue, "tree-fetch-queue", verify.DefaultFetchQueue, fmt.Sprintf("trees waiting for a fetch slot when every one is busy, one entry per txid; past it a fetch is dropped (0 = the default, at most %d)", capFetchQueue))
	fs.IntVar(&c.treeFetchAttempts, "tree-fetch-attempts", verify.DefaultFetchAttempts, fmt.Sprintf("fetches of one tree while its batches wait: the first and its retries, after a backoff that doubles (0 = the default, at most %d)", capFetchAttempts))
	fs.BoolVar(&c.v2, "v2", false, "read record version 2: each object is checked as a batch on a stamp of a sheet (internal/fabric). The park and fetch flags then apply to sheets; -sig-path, -max-trees* and -max-pending* do not apply, and a policy with a certified inner_src rule needs -cert")
	fs.Var(&c.certs, "cert", "with -v2, a certificate of an inner address of a publisher's (bgw-pub chain cert -out), checked at start, for certified inner_src rules; repeat for more (needs -headers with whole headers)")
	fs.StringVar(&c.stampsLog, "stamps-log", "", "with -v2, the file that records the stamps used, so a restart does not take a batch twice; required with -listen")
	fs.DurationVar(&c.stampsSync, "stamps-sync", DefaultStampsSync, "with -v2, how often the record of stamps used is written through to disk; a stop forgets the stamps used since the last write")
	fs.StringVar(&c.usageListen, "usage-listen", "", "loopback address to serve the bflow usage tap on: GET /v1/usage (JSON lines of bgw-v1 leaves) and /v1/bflow/usage (bflow's tap document); empty = off")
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
	err := fs.Parse(args)
	return c, err
}

// build assembles a Router from the configuration.
func build(c config, stderr io.Writer) (*Router, error) {
	r, _, err := assemble(c, stderr)
	return r, err
}

// assemble is build, also returning the BCA adapter (nil without -flows).
func assemble(c config, stderr io.Writer) (*Router, *bca.Adapter, error) {
	if c.policy == "" {
		return nil, nil, errors.New("-policy is required")
	}
	if !backends.Install(backends.Name(c.backend)) {
		return nil, nil, fmt.Errorf("-backend %q is not compiled in (have %v)", c.backend, backends.Available())
	}
	path, err := verify.ParsePath(c.sigPath)
	if err != nil {
		return nil, nil, err
	}
	var maxObj int
	switch c.limit {
	case "open":
		maxObj = carrier.MaxObjectOpen
	case "authenticated":
		maxObj = carrier.MaxObjectAuthenticated
	default:
		return nil, nil, fmt.Errorf("-limit %q is not open or authenticated", c.limit)
	}
	var tracker chaintracker.ChainTracker
	switch {
	case c.trustAny && c.headers != "":
		return nil, nil, errors.New("-trust-any-root and -headers are exclusive")
	case c.trustAny:
		fmt.Fprintln(stderr, "bgw-router: WARNING: -trust-any-root accepts every Merkle root; for lab measurement only")
		tracker = anyRoot{}
	case c.headers != "":
		if tracker, err = loadHeaders(c.headers); err != nil {
			return nil, nil, err
		}
	default:
		return nil, nil, errors.New("one of -headers or -trust-any-root is required")
	}
	var store *lab.HeaderStore
	if s, ok := tracker.(*lab.HeaderStore); ok {
		store = s
	}
	adapter, flows, err := loadFlows(c, store, stderr)
	if err != nil {
		return nil, nil, err
	}
	var checker policy.CertChecker
	if adapter != nil {
		checker = adapter
	}
	var certs *certs2
	switch {
	case len(c.certs) > 0 && !c.v2:
		return nil, nil, errors.New("-cert needs -v2 (version 1 certifies through -flows)")
	case len(c.certs) > 0 && store == nil:
		return nil, nil, errors.New("-cert needs -headers with whole headers, not -trust-any-root: a certificate is bound to its block's header")
	case len(c.certs) > 0 && c.bcaLabBits < 0:
		return nil, nil, errors.New("-bca-lab-bits must not be negative")
	case len(c.certs) > 0:
		params := cbca.Mainnet(cbca.FromStore(store))
		if c.bcaLabBits > 0 {
			fmt.Fprintln(stderr, "bgw-router: WARNING: -bca-lab-bits checks certificates under the lab proof-of-work rule, not the paper's work")
			params = cbca.Lab(cbca.FromStore(store), c.bcaLabBits)
		}
		if certs, err = loadCerts2(context.Background(), c.certs, params); err != nil {
			return nil, nil, err
		}
		checker = certs
	}
	pol, err := loadPolicy(c.policy, checker, c.v2)
	if err != nil {
		return nil, nil, err
	}
	rw, err := emit.NewRewriter(pol.Config().Rewrite)
	if err != nil {
		return nil, nil, err
	}
	if c.maxConns < 0 || c.maxTrees < 0 || c.maxTreesPerPub < 0 || c.maxInFlight < 0 || c.idleTimeout < 0 || c.recordTimeout < 0 ||
		c.maxPending < 0 || c.maxPendingBytes < 0 || c.maxPendingPerPub < 0 || c.meterPublishers < 0 ||
		c.parkMaxAge < 0 || c.parkMax < 0 || c.parkMaxBytes < 0 || c.parkMaxPerPub < 0 || c.parkMaxPerTree < 0 || c.treeFetchTimeout < 0 ||
		c.treeFetchQueue < 0 || c.treeFetchAttempts < 0 {
		return nil, nil, errors.New("limits must not be negative")
	}
	if c.meterPublishers > maxMeterPublishers {
		return nil, nil, fmt.Errorf("-meter-publishers %d is above %d", c.meterPublishers, maxMeterPublishers)
	}
	for _, b := range []struct {
		flag     string
		val, cap int64
	}{
		{"-max-trees", int64(c.maxTrees), capMaxTrees},
		{"-max-pending", int64(c.maxPending), capMaxPending},
		{"-max-pending-bytes", c.maxPendingBytes, capMaxPendingBytes},
		{"-park-max", int64(c.parkMax), capMaxParked},
		{"-park-max-bytes", c.parkMaxBytes, capMaxParkedBytes},
		{"-park-max-age", int64(c.parkMaxAge), int64(capParkMaxAge)},
		{"-tree-fetch-timeout", int64(c.treeFetchTimeout), int64(capParkMaxAge)},
		{"-tree-fetch-queue", int64(c.treeFetchQueue), capFetchQueue},
		{"-tree-fetch-attempts", int64(c.treeFetchAttempts), capFetchAttempts},
	} {
		if b.val > b.cap {
			return nil, nil, fmt.Errorf("%s %d is above %d", b.flag, b.val, b.cap)
		}
	}
	// A claim is known when the policy's allow list or a flow descriptor
	// names it, or (the verifier adds this) it holds a verified tree. The
	// HTTP source asks the verifier, built below, before any fetch.
	listed := flowPublishers(flows)
	known := func(pub [33]byte) bool {
		if _, ok := listed[pub]; ok {
			return true
		}
		return pol.Listed(pub)
	}
	var v *verify.Verifier
	src, httpSrc, err := treeSources(c, flows, maxObj, func(pub [33]byte) bool { return v.KnownClaim(pub) })
	if err != nil {
		return nil, nil, err
	}
	cache := verify.NewTreeCache(c.maxTrees, 0)
	cache.SetMaxPerPublisher(c.maxTreesPerPub)
	o := verify.Options{
		Tracker:   tracker,
		Path:      path,
		MaxObject: maxObj,
		Cache:     cache,
		Pending:   verify.NewPendingCache(c.maxPending, c.maxPendingPerPub, c.maxPendingBytes),
		Admit:     pol.AdmitPublisher,
		Park: verify.ParkOptions{
			MaxAge: c.parkMaxAge, MaxEntries: c.parkMax, MaxBytes: c.parkMaxBytes,
			MaxPerPublisher: c.parkMaxPerPub, MaxPerTree: c.parkMaxPerTree,
		},
		Source:        src,
		FetchQueue:    c.treeFetchQueue,
		FetchAttempts: c.treeFetchAttempts,
		Known:         known,
	}
	v, err = verify.New(o)
	if err != nil {
		return nil, nil, err
	}
	out, err := openEmitter(c.emit)
	if err != nil {
		return nil, nil, err
	}
	r := NewRouter(v, pol, rw, out, nil)
	if c.trace {
		r.SetTrace(os.Stderr)
	}
	r.httpSrc = httpSrc
	r.certs = certs
	r.SetMeterPublishers(c.meterPublishers)
	r.SetLimits(Limits{MaxConns: c.maxConns, IdleTimeout: c.idleTimeout, RecordTimeout: c.recordTimeout, MaxInFlight: c.maxInFlight})
	if err := bflowSeams(r, c); err != nil {
		_ = out.Close()
		return nil, nil, err
	}
	if c.v2 {
		if err := version2(r, c, tracker, src, known, maxObj); err != nil {
			_ = out.Close()
			return nil, nil, err
		}
	} else if c.stampsLog != "" {
		_ = out.Close()
		return nil, nil, errors.New("-stamps-log needs -v2")
	}
	return r, adapter, nil
}

// version2 gives r the version 2 intake.
func version2(r *Router, c config, tracker chaintracker.ChainTracker, src verify.TreeSource, known func([33]byte) bool, maxObj int) error {
	switch {
	case c.flows != "":
		return errors.New("-v2: -flows is version 1's; give the publishers' certificates with -cert")
	case c.stampsLog == "" && c.listen != "":
		return errors.New("-v2 with -listen needs -stamps-log: without it a restart would take a batch twice")
	case c.stampsSync <= 0:
		return errors.New("-stamps-sync must be above zero")
	}
	var seen postage.Seen = &memSeen{m: map[postage.Outpoint][32]byte{}}
	var lg *postage.Log
	if c.stampsLog != "" {
		var err error
		if lg, err = postage.OpenLog(c.stampsLog); err != nil {
			return fmt.Errorf("-stamps-log: %w", err)
		}
		seen = lg
	}
	in, err := newIntake2(r, intake2Options{
		Verifier: &postage.Verifier{Headers: tracker, MaxBytes: stamp.MaxProof,
			Policy: postage.Policy{MinValue: 1, MinConf: 1, Seen: seen}},
		Log: lg, Source: src, Known: known, MaxObject: min(maxObj, stamp.MaxProof),
		Park: verify.ParkOptions{
			MaxAge: c.parkMaxAge, MaxEntries: c.parkMax, MaxBytes: c.parkMaxBytes,
			MaxPerPublisher: c.parkMaxPerPub, MaxPerTree: c.parkMaxPerTree,
		},
		FetchTimeout: c.treeFetchTimeout, Attempts: c.treeFetchAttempts, SyncEvery: c.stampsSync,
	})
	if err != nil {
		if lg != nil {
			_ = lg.Close()
		}
		return err
	}
	r.v2 = in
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
	r, adapter, err := assemble(c, stderr)
	if err != nil {
		return err
	}
	defer r.out.Close()
	var extra []func(io.Writer)
	if adapter != nil {
		extra = append(extra, func(w io.Writer) { writeBCAMetrics(w, adapter) })
	}
	if r.httpSrc != nil {
		extra = append(extra, func(w io.Writer) { writeTreeFetchMetrics(w, r.httpSrc) })
	}
	if r.v2 != nil {
		extra = append(extra, r.v2.writeMetrics)
	}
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
		var rd io.Reader = stdin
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
		dctx, cancel := context.WithTimeout(ctx, r.v.ParkOptions().MaxAge+c.treeFetchTimeout+time.Second)
		_ = r.v.Drain(dctx)
		if r.v2 != nil {
			_ = r.v2.drain(dctx)
		}
		cancel()
		closeVerifier(r, c)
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
	closeVerifier(r, c)
	return err
}

// closeVerifier shuts the verifier's asynchronous side down: fetches in
// flight are canceled, what is still parked is refused now, and it waits
// (bounded) for every release and fetch to finish, so nothing is metered or
// emitted after the counters are written.
func closeVerifier(r *Router, c config) {
	ctx, cancel := context.WithTimeout(context.Background(), c.treeFetchTimeout+time.Second)
	defer cancel()
	_ = r.v.Close(ctx)
	if r.v2 != nil {
		if err := r.v2.close(ctx); err != nil {
			fmt.Fprintln(os.Stderr, "bgw-router: record of stamps used:", err)
		}
	}
}

// treeSources builds the tree source a miss asks: the flow descriptors'
// registering trees (-flows), then GET <-tree-fetch-url>/tree/<txid>. It
// returns nil when neither is configured.
func treeSources(c config, flows *flowdesc.Store, maxObj int, known func([33]byte) bool) (verify.TreeSource, *treesource.HTTPTreeSource, error) {
	var ss treesource.Sources
	if flows != nil {
		fs, err := treesource.NewFlowDescTreeSource(flows)
		if err != nil {
			return nil, nil, fmt.Errorf("-flows: %w", err)
		}
		if fs.Len() > 0 {
			ss = append(ss, fs)
		}
	}
	var hs *treesource.HTTPTreeSource
	if c.treeFetchURL != "" {
		var err error
		if hs, err = treesource.NewHTTPTreeSource(treesource.HTTPOptions{Base: c.treeFetchURL, Timeout: c.treeFetchTimeout, MaxResponse: int64(maxObj), Known: known}); err != nil {
			return nil, nil, fmt.Errorf("-tree-fetch-url: %w", err)
		}
		ss = append(ss, hs)
	}
	switch len(ss) {
	case 0:
		return nil, nil, nil
	case 1:
		return ss[0], hs, nil
	}
	return ss, hs, nil
}

// flowPublishers is the set of publishers the flow descriptors name (nil
// without -flows); it is read only once built.
func flowPublishers(flows *flowdesc.Store) map[[33]byte]struct{} {
	if flows == nil {
		return nil
	}
	out := make(map[[33]byte]struct{})
	for _, d := range flows.Descriptors() {
		out[d.Publisher] = struct{}{}
	}
	return out
}

// writeTreeFetchMetrics writes the HTTP tree source's counters.
func writeTreeFetchMetrics(w io.Writer, s *treesource.HTTPTreeSource) {
	bw := bufio.NewWriter(w)
	defer bw.Flush()
	st := s.Stats()
	fmt.Fprintf(bw, "# HELP bgw_router_tree_fetch_http_total HTTP tree fetch calls, by result.\n# TYPE bgw_router_tree_fetch_http_total counter\n")
	for _, kv := range []struct {
		result string
		v      uint64
	}{
		{"found", st.Found}, {"miss", st.Misses}, {"error", st.Errors}, {"shared", st.Shared},
		{"negative_cached", st.NegativeHits}, {"rate_limited", st.RateLimited}, {"global_limited", st.GlobalLimit},
	} {
		fmt.Fprintf(bw, "bgw_router_tree_fetch_http_total{result=%q} %d\n", kv.result, kv.v)
	}
	fmt.Fprintf(bw, "# HELP bgw_router_tree_fetch_http_requests_total HTTP tree fetch requests sent.\n# TYPE bgw_router_tree_fetch_http_requests_total counter\nbgw_router_tree_fetch_http_requests_total %d\n", st.Requests)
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

// loadPolicy loads the policy with the BCA adapter as its CertChecker. With
// no adapter (no -flows), a policy with a certified inner_src rule is refused
// with a message naming -flows.
func loadPolicy(path string, checker policy.CertChecker, v2 bool) (*policy.Policy, error) {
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
		if v2 {
			return nil, fmt.Errorf("policy %s has a certified inner_src rule, which under -v2 needs -cert (the publishers' certificates, with -headers) to check inner sources against: %w", path, err)
		}
		return nil, fmt.Errorf("policy %s has a certified inner_src rule, which needs -flows (the publishers' flow descriptors, with -headers) to check inner sources against: %w", path, err)
	}
	return nil, err
}

// refuseAll certifies nothing; loadPolicy uses it only to classify an error.
type refuseAll struct{}

func (refuseAll) Certified([33]byte, chainhash.Hash, carrier.Registration, netip.Addr) bool {
	return false
}

// loadFlows reads -flows into a BCA adapter whose checker binds every
// certified header to the router's own -headers (bca.Params.Chain), and
// returns the descriptors too (their trees answer tree misses). Both are
// nil without -flows.
func loadFlows(c config, store *lab.HeaderStore, stderr io.Writer) (*bca.Adapter, *flowdesc.Store, error) {
	if c.flows == "" {
		if c.bcaLabBits != 0 && len(c.certs) == 0 {
			return nil, nil, errors.New("-bca-lab-bits needs -flows, or -cert under -v2")
		}
		return nil, nil, nil
	}
	if store == nil {
		return nil, nil, errors.New("-flows needs -headers: a certified address's header is checked against the headers this router trusts, which -trust-any-root does not hold")
	}
	params := bca.Mainnet
	if c.bcaLabBits != 0 {
		params = bca.Lab(c.bcaLabBits)
		if _, err := params.RequiredZeroBits(0); err != nil {
			return nil, nil, fmt.Errorf("-bca-lab-bits: %w", err)
		}
		fmt.Fprintln(stderr, "bgw-router: WARNING: -bca-lab-bits certifies under the lab proof-of-work rule; an address then costs a registering tree mined on this router's header chain, not the paper's work")
	}
	params.Chain = store
	fs, err := flowdesc.Load(c.flows)
	if err != nil {
		return nil, nil, fmt.Errorf("-flows: %w", err)
	}
	for _, d := range fs.Descriptors() {
		for _, reg := range d.Registrations {
			h, ok := store.Header(reg.BUMP.BlockHeight)
			switch {
			case !ok:
				fmt.Fprintf(stderr, "bgw-router: WARNING: -headers holds no whole header at height %d, where publisher %x registered tree %s; its addresses will be refused\n", reg.BUMP.BlockHeight, d.Publisher, reg.Txid)
			case !bytes.Equal(h.Bytes(), reg.Header):
				fmt.Fprintf(stderr, "bgw-router: WARNING: -headers holds another header at height %d than publisher %x's descriptor for tree %s; its addresses will be refused\n", reg.BUMP.BlockHeight, d.Publisher, reg.Txid)
			}
		}
	}
	a, err := bca.NewAdapter(fs, bca.NewCertChecker(params, 0))
	if err != nil {
		return nil, nil, fmt.Errorf("-flows: %w", err)
	}
	return a, fs, nil
}

// writeBCAMetrics writes the adapter's counters in Prometheus text format.
func writeBCAMetrics(w io.Writer, a *bca.Adapter) {
	bw := bufio.NewWriter(w)
	defer bw.Flush()
	counter := func(name, help string, v uint64) {
		fmt.Fprintf(bw, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, v)
	}
	certified, cached := a.CertifiedCount()
	st := a.Checker().Stats()
	counter("bgw_router_bca_certified_total", "Inner sources certified under a flow descriptor's BCA parameters.", certified)
	counter("bgw_router_bca_certified_cached_total", "Certified inner sources answered from the certified-address cache, with no hashing.", cached)
	counter("bgw_router_bca_full_verifies_total", "Registering transactions parsed and every BCA proof checked.", st.FullVerifies)
	counter("bgw_router_bca_cert_cache_hits_total", "Cold checks answered by a cert verified before (one SHA-256 pass).", st.CertHits)
	fmt.Fprintf(bw, "# HELP bgw_router_bca_refused_total Inner sources a certified rule refused, per reason.\n# TYPE bgw_router_bca_refused_total counter\n")
	for _, rs := range bca.AdapterReasons() {
		fmt.Fprintf(bw, "bgw_router_bca_refused_total{reason=%q} %d\n", rs.String(), a.Refused(rs))
	}
	fmt.Fprintf(bw, "# HELP bgw_router_bca_addresses Certified addresses the flow descriptors name.\n# TYPE bgw_router_bca_addresses gauge\nbgw_router_bca_addresses %d\n", a.Len())
}

// Upper bounds on the cache flags, so that no invocation makes a cache
// unbounded in practice.
const (
	capMaxTrees        = 1 << 20
	capMaxPending      = 1 << 20
	capMaxPendingBytes = 1 << 30
	capMaxParked       = 1 << 20
	capMaxParkedBytes  = 1 << 30
	capFetchQueue      = 4096
	capFetchAttempts   = 16
	// capParkMaxAge bounds how long a batch may be held for its tree (and
	// one fetch): far past any measured repair tail.
	capParkMaxAge = time.Minute
)

// loadHeaders reads a -headers file (lab.LoadHeaders).
func loadHeaders(path string) (*lab.HeaderStore, error) { return lab.LoadHeaders(path) }

// anyRoot accepts every root: lab measurement only.
type anyRoot struct{}

func (anyRoot) IsValidRootForHeight(context.Context, *chainhash.Hash, uint32) (bool, error) {
	return true, nil
}

func (anyRoot) CurrentHeight(context.Context) (uint32, error) { return 0, nil }
