package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/bca"
	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/headers"
	"github.com/lightwebinc/bcommon/jsonwallet"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/publish"
	"github.com/lightwebinc/bcommon/walletfund"

	"github.com/lightwebinc/bgateway/internal/realtree"
)

const chainUsage = `usage: bgw-pub chain COMMAND [flags]

LAB ONLY: bgateway sheets minted on a regtest chain you run (a Teranode
regtest node), kept in a home directory outside any repository. There is no
mainnet or testnet path: the pool is funded by mining, or by a wallet on
that chain (the node must be a regtest chain, and the wallet and the header
source must both hold the node's own block).

  init     create the home: a lab identity key and an empty coin pool (0700)
  fund     -from-wallet: a BRC-100 wallet on the lab's chain pays the home's
           funding key, and the payment is taken once it mines (-take takes
           one that mined too late, by its txid; -forget stops waiting for
           one that never mined). Or
           coinbase: only on a regtest chain you run (development and tests).
           Mines blocks paying the home's funding key (generatetoaddress);
           a coinbase is spendable once 100 blocks bury it
  register mint the station's one registration (bcommon bca): its
           certified addresses, under a key of its own, apart from any sheet;
           pay its fee from the pool, settle it, wait for its proof and verify
           the first address against the real header; -forget ends one that
           will never mine
  cert     write the station's certificate for one of its addresses
  mint     mint one sheet of stamps under a key of its own, pay its fee
           from the pool, settle it and wait for its proof; with
           -topic-sheet, a sheet whose stamps prove topics
  topic    prove a topic of the home's topic sheet to the home's identity:
           print its name (tm_pt_...) and write its ownership proof
  prove    wait again for the proof of a sheet or registration whose mint
           stopped after it was settled, and finish it (sheets first);
           -forget ends a sheet that will never mine
  status   the home's identity, coin and sheets
  headers  export whole headers for a height range as a router's -headers file

Publishing from the home's sheets: bgw-pub -chain-home DIR [flags].
"bgw-pub chain COMMAND -h" lists a command's flags.
`

// chainMain runs "bgw-pub chain ...".
func chainMain(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "-help" || args[0] == "--help" || args[0] == "help" {
		fmt.Fprint(stderr, chainUsage)
		if len(args) == 0 {
			return 2
		}
		return 0
	}
	cmds := map[string]func(context.Context, []string, io.Writer, io.Writer) error{
		"init":     chainInit,
		"fund":     chainFund,
		"mint":     chainMint,
		"register": chainRegister,
		"cert":     chainCert,
		"topic":    chainTopic,
		"prove":    chainProve,
		"status":   chainStatus,
		"headers":  chainHeaders,
	}
	f, ok := cmds[args[0]]
	if !ok {
		fmt.Fprintf(stderr, "bgw-pub chain: unknown command %q\n\n%s", args[0], chainUsage)
		return 2
	}
	if err := f(ctx, args[1:], stdout, stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintf(stderr, "bgw-pub chain %s: %v\n", args[0], err)
		return 1
	}
	return 0
}

// nodeFlags are the endpoints a chain command talks to. None has a default.
type nodeFlags struct {
	home, rpc, rpcAuth, asset, settle string
}

func (nf *nodeFlags) register(fs *flag.FlagSet, rpc, asset, settle bool) {
	fs.StringVar(&nf.home, "home", "", "the lab home directory (required; created 0700 by init, outside any repository)")
	if rpc {
		fs.StringVar(&nf.rpc, "rpc", "", "the node's JSON-RPC URL")
		fs.StringVar(&nf.rpcAuth, "rpc-auth", "", `file holding the node's RPC credentials as one line "user:password", mode 0600 (default: the home's rpc-auth file when there is one); never printed`)
	}
	if asset {
		fs.StringVar(&nf.asset, "asset", "", "the node's asset API base URL")
	}
	if settle {
		fs.StringVar(&nf.settle, "settle", "", "where a sheet is settled: arcade:URL (an ARC-compatible arcade: POST /tx, GET /tx/{id}) or rpc (the node's sendrawtransaction at -rpc)")
	}
}

// node builds the endpoints the flags name, checking the ones a command
// needs are there.
func (nf *nodeFlags) node(needRPC, needAsset, needSettle bool) (realtree.Node, error) {
	var n realtree.Node
	if needRPC || nf.rpc != "" {
		if nf.rpc == "" {
			return n, errors.New("-rpc is required")
		}
		user, pass, err := nf.credentials()
		if err != nil {
			return n, err
		}
		n.RPC = &nodeapi.RPC{URL: nf.rpc, User: user, Pass: pass, ID: "bgateway"}
	}
	if needAsset || nf.asset != "" {
		if nf.asset == "" {
			return n, errors.New("-asset is required")
		}
		n.Asset = &nodeapi.Asset{Base: nf.asset}
	}
	if needSettle {
		kind, addr, _ := strings.Cut(nf.settle, ":")
		switch {
		case kind == "arcade" && addr != "":
			n.Settler = &publish.Arcade{Base: addr}
		case kind == "rpc" && addr == "":
			if n.RPC == nil {
				return n, errors.New("-settle rpc needs -rpc")
			}
			n.Settler = &publish.RPCSettler{RPC: n.RPC}
		default:
			return n, errors.New("-settle must be arcade:URL or rpc")
		}
	}
	return n, nil
}

// forgetNode is the endpoints a -forget asks: the node, and the broadcaster
// when -settle names one.
func (nf *nodeFlags) forgetNode(stderr io.Writer) (realtree.Node, error) {
	kind, _, _ := strings.Cut(nf.settle, ":")
	if kind == "arcade" {
		return nf.node(false, true, true)
	}
	if nf.settle != "" && nf.settle != "rpc" {
		return realtree.Node{}, errors.New("-settle must be arcade:URL or rpc")
	}
	if nf.settle == "" {
		fmt.Fprintln(stderr, "bgw-pub: no broadcaster asked: one that still holds the transaction could send it yet (-settle arcade:URL asks it)")
	}
	return nf.node(false, true, false)
}

func forgotten(w io.Writer, what, txid string, returned bool) {
	fmt.Fprintf(w, "%s %s is forgotten; its fee coin %s\n", what, txid, map[bool]string{true: "is back in the pool", false: "was spent elsewhere and is not returned"}[returned])
}

// credentials reads -rpc-auth, or the home's rpc-auth file when there is
// one. No credentials at all is allowed (a node without auth).
func (nf *nodeFlags) credentials() (string, string, error) {
	path := nf.rpcAuth
	if path == "" && nf.home != "" {
		p := filepath.Join(nf.home, realtree.RPCAuthFile)
		if _, err := os.Stat(p); err == nil {
			path = p
		}
	}
	if path == "" {
		return "", "", nil
	}
	return realtree.ReadRPCAuth(path)
}

func newFlagSet(name, usage string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet("bgw-pub chain "+name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprintf(stderr, "usage: bgw-pub chain %s\n\n", usage)
		fs.PrintDefaults()
	}
	return fs
}

func parseChainFlags(fs *flag.FlagSet, args []string) error {
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	return nil
}

func chainInit(_ context.Context, args []string, stdout, stderr io.Writer) error {
	var nf nodeFlags
	fs := newFlagSet("init", "init -home DIR", stderr)
	nf.register(fs, false, false, false)
	if err := parseChainFlags(fs, args); err != nil {
		return err
	}
	h, err := realtree.Init(nf.home)
	if err != nil {
		return err
	}
	defer h.Close()
	fmt.Fprintf(stdout, "created %s\n", h.Dir())
	return printIdentity(h, stdout)
}

func printIdentity(h *realtree.Home, w io.Writer) error {
	addr, err := h.FundAddress()
	if err != nil {
		return err
	}
	fmt.Fprintf(w, "identity key %s\nfund address %s\n", hex.EncodeToString(h.Wallet().IdentityKey().Compressed()), addr)
	return nil
}

func chainFund(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	var nf nodeFlags
	fs := newFlagSet("fund", "fund -home DIR -asset URL -from-wallet URL -sats N -header-source SPEC\n       fund -home DIR -asset URL -take TXID -header-source SPEC\n       fund -home DIR -asset URL -forget TXID\n       fund -home DIR -rpc URL -asset URL -blocks N\n\nFrom a wallet on the lab's chain, or coinbase: only on a regtest chain you run (development and tests)", stderr)
	nf.register(fs, true, true, false)
	blocks := fs.Int("blocks", 0, fmt.Sprintf("coinbase: only on a regtest chain you run (development and tests). Blocks to mine to the home's funding key (1 to %d); a coinbase matures after 100 more blocks, whoever mines them", realtree.MaxFundBlocks))
	batch := fs.Int("batch", 30, "coinbase: only on a regtest chain you run (development and tests). Blocks per generatetoaddress call")
	fromWallet := fs.String("from-wallet", "", "a BRC-100 wallet on the lab's chain that pays the home (json+http://127.0.0.1:PORT for a desktop wallet's JSON interface, http://127.0.0.1:PORT for the wallet wire; this host only); nothing is mined and no node credentials are needed")
	sats := fs.Uint64("sats", 0, "with -from-wallet: satoshis the wallet pays the home's funding key")
	headerSource := fs.String("header-source", "", "with -from-wallet or -take: where the payment's proof is checked, in bcommon's header source form (a header daemon: chaintracks:http://127.0.0.1:8090/chaintracks/v2)")
	take := fs.String("take", "", "take a mined payment to the home's funding key into the pool by its txid: one -from-wallet made and could not take; needs -header-source")
	forget := fs.String("forget", "", "stop waiting for a payment -from-wallet made that never reached a block (dropped, or the chain was reset), by its txid; refused while the node shows it mined")
	timeout := fs.Duration("timeout", defaultChainTimeout, "with -from-wallet: how long to wait for the payment's proof")
	poll := fs.Duration("poll", 5*time.Second, "with -from-wallet: how often to ask the node whether the payment mined")
	if err := parseChainFlags(fs, args); err != nil {
		return err
	}
	// Three ways to put coin in the pool, each with flags of its own: a
	// flag of another way is an error, not ignored.
	set := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })
	way := map[string][]string{
		"-blocks":      {"rpc", "rpc-auth", "blocks", "batch"},
		"-from-wallet": {"from-wallet", "sats", "header-source", "timeout", "poll"},
		"-take":        {"take", "header-source"},
		"-forget":      {"forget"},
	}
	chosen := ""
	for _, name := range []string{"-blocks", "-from-wallet", "-take", "-forget"} {
		if set[name[1:]] {
			if chosen != "" {
				return fmt.Errorf("%s and %s are two ways to fund: give one", chosen, name)
			}
			chosen = name
		}
	}
	if chosen == "" {
		return errors.New("-from-wallet, -take, -forget or -blocks is required: funding is a deliberate step")
	}
	for name := range set {
		if name != "home" && name != "asset" && !slices.Contains(way[chosen], name) {
			return fmt.Errorf("-%s does not go with %s", name, chosen)
		}
	}
	switch chosen {
	case "-from-wallet":
		if *sats == 0 || *headerSource == "" || *timeout <= 0 || *poll <= 0 {
			return errors.New("-from-wallet needs -sats and -header-source, and -timeout and -poll above zero")
		}
		if *fromWallet == "" {
			return errors.New("-from-wallet needs the wallet's URL")
		}
		return chainFundWallet(ctx, &nf, *fromWallet, *headerSource, "", *sats, *timeout, *poll, stdout, stderr)
	case "-take":
		if *headerSource == "" || !isTxid(*take) {
			return errors.New("-take needs a txid (64 hex characters) and -header-source")
		}
		return chainFundWallet(ctx, &nf, "", *headerSource, *take, 0, 0, 0, stdout, stderr)
	case "-forget":
		if !isTxid(*forget) {
			return errors.New("-forget needs a txid (64 hex characters)")
		}
		n, err := nf.node(false, true, false)
		if err != nil {
			return err
		}
		h, err := realtree.Open(nf.home)
		if err != nil {
			return err
		}
		defer h.Close()
		if err := h.ForgetFund(ctx, n, *forget); err != nil {
			return err
		}
		fmt.Fprintf(stdout, "payment %s is no longer waited for\n", strings.ToLower(*forget))
		return nil
	}
	if *blocks < 1 {
		return errors.New("-blocks must be at least 1")
	}
	n, err := nf.node(true, true, false)
	if err != nil {
		return err
	}
	h, err := realtree.Open(nf.home)
	if err != nil {
		return err
	}
	defer h.Close()
	res, err := h.Fund(ctx, n, *blocks, *batch)
	if res != nil {
		fmt.Fprintf(stdout, "mined %d block(s), tip %d -> %d, coinbase outputs added %d\n", len(res.Blocks), res.TipBefore, res.TipAfter, res.Added)
		for _, b := range res.Blocks {
			fmt.Fprintf(stdout, "  block %s\n", b)
		}
		ps := h.Pool(res.TipAfter)
		fmt.Fprintf(stdout, "pool: %d output(s), %d sat, spendable %d sat, immature %d", ps.Outputs, ps.Balance, ps.Spendable, ps.Immature)
		if ps.MaturesAt > 0 {
			fmt.Fprintf(stdout, " (next matures at height %d)", ps.MaturesAt)
		}
		fmt.Fprintln(stdout)
	}
	return err
}

// walletTimeout bounds the wallet's createAction: a spend may wait on its
// user's approval.
const walletTimeout = 5 * time.Minute

// openWallet is the BRC-100 wallet at url. Tests replace it.
var openWallet = func(url string) (wallet.Interface, error) {
	return jsonwallet.Open(realtree.Originator, url, walletTimeout)
}

// chainFundWallet funds the home from the wallet at url, or, with a txid,
// takes a payment already made.
func chainFundWallet(ctx context.Context, nf *nodeFlags, url, source, txid string, sats uint64, timeout, poll time.Duration, stdout, stderr io.Writer) error {
	n, err := nf.node(false, true, false)
	if err != nil {
		return err
	}
	hc, err := headers.NewSource(source)
	if err != nil {
		return fmt.Errorf("-header-source: %w", err)
	}
	// The lab's chain is regtest: a source that serves header fields is
	// checked against each header's own target, not mainnet's floor, and
	// the public chains' API is no source for it.
	if hc.Kind == headers.WhatsOnChain {
		return errors.New("-header-source: a lab home's headers come from the lab's own chain, not a public chain's API")
	}
	if hc.Kind != headers.Native {
		hc.Network = headers.Regtest
	}
	var w wallet.Interface
	if txid == "" {
		// A wallet on this host only: the gated form for a wallet on
		// another machine is not for a lab home.
		if strings.HasPrefix(url, "auth+") {
			return errors.New("-from-wallet: a wallet on this host only (json+http://127.0.0.1:PORT or http://127.0.0.1:PORT)")
		}
		if w, err = openWallet(url); err != nil {
			return fmt.Errorf("-from-wallet: %w", err)
		}
	}
	h, err := realtree.Open(nf.home)
	if err != nil {
		return err
	}
	defer h.Close()
	const later = "once it has a block, take it with: bgw-pub chain fund -home %s -asset %s -header-source %s -take %s"
	var res *realtree.WalletFund
	if txid != "" {
		res, err = h.TakeFund(ctx, n, hc, txid)
	} else {
		fmt.Fprintf(stderr, "bgw-pub: checking that node, wallet and header source are on one chain, then asking the wallet to pay %d sat to the home (it may ask you to approve)\n", sats)
		res, err = h.FundFromWallet(ctx, n, w, hc, sats, realtree.MintParams{Timeout: timeout, Poll: poll, Note: func(f string, a ...any) {
			fmt.Fprintf(stderr, "bgw-pub: "+f+"\n", a...)
		}})
	}
	var pending *walletfund.PendingError
	zero := strings.Repeat("0", 64)
	switch {
	case errors.Is(err, realtree.ErrPendingFund) && slices.Contains(h.PendingFunds(), zero):
		return fmt.Errorf("%w; nothing was paid now; an earlier payment the wallet gave no name for is waiting (%s): find its txid in the wallet, take it with bgw-pub chain fund -home %s -asset %s -header-source %s -take TXID, then end the wait with -forget %s",
			err, strings.Join(h.PendingFunds(), ", "), nf.home, nf.asset, source, zero)
	case txid != "" && (errors.Is(err, bwallet.ErrPaysNothing) || errors.Is(err, bwallet.ErrSpent)) && !slices.Contains(h.PendingFunds(), strings.ToLower(txid)):
		return fmt.Errorf("%w; it is no longer waited for", err)
	case errors.Is(err, realtree.ErrPendingFund):
		return fmt.Errorf("%w; nothing was paid now; "+later+"; if it never reached a block, bgw-pub chain fund -forget stops the wait",
			err, nf.home, nf.asset, source, strings.Join(h.PendingFunds(), " or "))
	case errors.Is(err, realtree.ErrNotRecorded) && errors.As(err, &pending):
		return fmt.Errorf("the wallet made payment %s and it could NOT be written to the home as waiting (%w): do not run -from-wallet again before it is taken, or it is paid twice; "+later,
			pending.Txid, pending.Err, nf.home, nf.asset, source, pending.Txid)
	case errors.As(err, &pending) && strings.Trim(pending.Txid, "0") == "":
		return fmt.Errorf("the wallet made a payment and named no transaction (%w): find its txid in the wallet, take it once it has a block with bgw-pub chain fund -home %s -asset %s -header-source %s -take TXID, then end the wait with -forget %s; until then no second payment is made",
			pending.Err, nf.home, nf.asset, source, strings.Repeat("0", 64))
	case errors.As(err, &pending):
		return fmt.Errorf("the wallet made payment %s and it is not in the pool (%w): it is written down in the home as waiting, and is not paid again; "+later,
			pending.Txid, pending.Err, nf.home, nf.asset, source, pending.Txid)
	case err != nil && res != nil && res.Txid != "" && txid == "":
		return fmt.Errorf("the wallet made payment %s and it was not taken: %w; if it can be taken later: "+later, res.Txid, err, nf.home, nf.asset, source, res.Txid)
	case err != nil:
		return err
	}
	fmt.Fprintf(stdout, "payment %s mined at height %d: %d output(s) added, %d sat\n", res.Txid, res.Height, res.Added, res.Sats)
	ps := h.Pool(res.Height)
	fmt.Fprintf(stdout, "pool: %d output(s), %d sat, spendable %d sat, immature %d\n", ps.Outputs, ps.Balance, ps.Spendable, ps.Immature)
	return nil
}

// isTxid is 64 hex characters.
func isTxid(s string) bool {
	b, err := hex.DecodeString(s)
	return err == nil && len(b) == 32
}

func chainStatus(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	var nf nodeFlags
	fs := newFlagSet("status", "status -home DIR [-asset URL]", stderr)
	nf.register(fs, false, true, false)
	if err := parseChainFlags(fs, args); err != nil {
		return err
	}
	h, err := realtree.Open(nf.home)
	if err != nil {
		return err
	}
	defer h.Close()
	fmt.Fprintf(stdout, "home %s\n", h.Dir())
	if err := printIdentity(h, stdout); err != nil {
		return err
	}
	var tip uint32
	if nf.asset != "" {
		n, err := nf.node(false, true, false)
		if err != nil {
			return err
		}
		best, err := n.Asset.BestHeader(ctx)
		if err != nil {
			return fmt.Errorf("node tip: %w", err)
		}
		tip = best.Height
		fmt.Fprintf(stdout, "node tip %d\n", tip)
	}
	ps := h.Pool(tip)
	fmt.Fprintf(stdout, "pool: %d output(s), %d sat", ps.Outputs, ps.Balance)
	if tip > 0 {
		fmt.Fprintf(stdout, ", spendable %d sat, immature %d", ps.Spendable, ps.Immature)
		if ps.MaturesAt > 0 {
			fmt.Fprintf(stdout, " (next matures at height %d)", ps.MaturesAt)
		}
	}
	fmt.Fprintln(stdout)
	for _, id := range h.PendingFunds() {
		fmt.Fprintf(stdout, "wallet payment %s is waiting to be taken (chain fund -take)\n", id)
	}
	if r, ok := h.Registration(); ok {
		state := "proven"
		if !r.Proven() {
			state = "PENDING (bgw-pub chain prove)"
		}
		fmt.Fprintf(stdout, "registration %s %s height %d block %s prefix %s, %d modifiers, fee %d, zero bits %d\n",
			r.Txid, state, r.Height, r.Block, r.Prefix, len(r.Modifiers), r.Fee, r.ZeroBits)
	}
	for _, t := range h.Trees() {
		state := "proven"
		if !t.Proven() {
			state = "PENDING (bgw-pub chain prove)"
		}
		kind := "sheet"
		switch {
		case t.Interest:
			kind = "topic sheet"
		case t.SheetKey == "":
			kind = "retired tree (never spent)"
		}
		fmt.Fprintf(stdout, "%s %s %s height %d block %s stamps %d x %d sat, fee %d, reserved %d, topic %s, zero bits %d\n",
			kind, t.Txid, state, t.Height, t.Block, t.Outputs, t.Satoshis, t.Fee, t.Reserved, t.Topic, t.ZeroBits)
	}
	return nil
}

// defaultChainTimeout bounds a mint's wait for its proof.
const defaultChainTimeout = 10 * time.Minute

// DefaultPrefix is the /64 a registration names when -prefix is not given: documentation space (RFC 3849), inside the 2001:db8::/48 the
// synthetic packets' destination sits in.
var DefaultPrefix = netip.MustParsePrefix("2001:db8:0:1::/64")

// mintFlags are mint's and prove's shared flags.
type mintFlags struct {
	outputs, labBits int
	sats             uint64
	topic            string
	timeout, poll    time.Duration
	topicSheet       bool
}

func (mf *mintFlags) register(fs *flag.FlagSet, all bool) {
	if all {
		fs.IntVar(&mf.outputs, "outputs", 64, fmt.Sprintf("stamps in the sheet (1 to %d)", realtree.MaxSheetOutputs))
		fs.Uint64Var(&mf.sats, "sats", 1, "satoshis in each stamp")
		fs.StringVar(&mf.topic, "topic", "tm_bgw_lab", "the topic the sheet is kept under")
		fs.BoolVar(&mf.topicSheet, "topic-sheet", false, "mint a topic sheet: topic interest stamps (bcommon postage) that prove this home's topics (chain topic), one a proof; never spent by a publishing run or the link")
	} else {
		fs.IntVar(&mf.labBits, "lab-bits", 1, "LAB ONLY: verify a pending registration's first address under the lab work rule with this many leading zero header bits (a router's -bca-lab-bits must not ask for more)")
	}
	fs.DurationVar(&mf.timeout, "timeout", defaultChainTimeout, "how long to wait for the proof")
	fs.DurationVar(&mf.poll, "poll", 5*time.Second, "how often to ask the node whether it mined")
}

func (mf *mintFlags) params(stderr io.Writer, mint bool) (realtree.MintParams, error) {
	p := realtree.MintParams{
		Outputs: mf.outputs, Satoshis: mf.sats, Topic: mf.topic,
		LabBits: mf.labBits, Timeout: mf.timeout, Poll: mf.poll, Interest: mf.topicSheet,
		Note: func(format string, args ...any) { fmt.Fprintf(stderr, "bgw-pub: "+format+"\n", args...) },
	}
	if mint {
		if mf.outputs > realtree.MaxSheetOutputs {
			return p, fmt.Errorf("a sheet holds at most %d stamps", realtree.MaxSheetOutputs)
		}
		var k [16]byte
		if _, err := rand.Read(k[:]); err != nil {
			return p, err
		}
		p.SheetKey = &k
	}
	return p, nil
}

func printTree(w io.Writer, t *realtree.TreeRecord) {
	if t.Interest {
		fmt.Fprintf(w, "topic sheet %s\n  height %d, block %s\n  stamps %d x %d sat, fee %d sat: one proves a topic (chain topic)\n",
			t.Txid, t.Height, t.Block, t.Outputs, t.Satoshis, t.Fee)
		return
	}
	fmt.Fprintf(w, "sheet %s\n  height %d, block %s\n  stamps %d x %d sat, fee %d sat, topic %s\n",
		t.Txid, t.Height, t.Block, t.Outputs, t.Satoshis, t.Fee, t.Topic)
	fmt.Fprint(w, sheetLine(t))
}

func chainRegister(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	var nf nodeFlags
	var prefix string
	var modifiers, labBits int
	var timeout, poll time.Duration
	fs := newFlagSet("register", "register -home DIR -asset URL -settle arcade:URL|rpc [-rpc URL] [flags]", stderr)
	nf.register(fs, true, true, true)
	fs.StringVar(&prefix, "prefix", DefaultPrefix.String(), "the /64 the station's certified addresses sit in")
	fs.IntVar(&modifiers, "modifiers", 8, "modifiers the registration commits to (1 to 32): one address each")
	fs.IntVar(&labBits, "lab-bits", 1, "LAB ONLY: verify the first address under the lab work rule with this many leading zero header bits")
	fs.DurationVar(&timeout, "timeout", defaultChainTimeout, "how long to wait for the registration's proof")
	fs.DurationVar(&poll, "poll", 5*time.Second, "how often to ask the node whether it mined")
	forget := fs.Bool("forget", false, "end a pending registration that will never mine (dropped, double-spent, or the chain reset); refused while the node shows it mined or holds it, or the broadcaster at -settle holds it; needs only -home and -asset, and -settle arcade:URL when it was settled there")
	if err := parseChainFlags(fs, args); err != nil {
		return err
	}
	if *forget {
		n, err := nf.forgetNode(stderr)
		if err != nil {
			return err
		}
		h, err := realtree.Open(nf.home)
		if err != nil {
			return err
		}
		defer h.Close()
		r, _ := h.Registration()
		returned, err := h.ForgetRegistration(ctx, n)
		if err != nil {
			return err
		}
		forgotten(stdout, "registration", r.Txid, returned)
		return nil
	}
	pfx, err := netip.ParsePrefix(prefix)
	if err != nil {
		return fmt.Errorf("-prefix: %w", err)
	}
	n, err := nf.node(false, true, true)
	if err != nil {
		return err
	}
	h, err := realtree.Open(nf.home)
	if err != nil {
		return err
	}
	defer h.Close()
	r, err := h.Register(ctx, n, realtree.RegisterParams{
		Prefix: pfx, Modifiers: modifiers, LabBits: labBits, Timeout: timeout, Poll: poll,
		Note: func(format string, args ...any) { fmt.Fprintf(stderr, "bgw-pub: "+format+"\n", args...) },
	})
	if r != nil && r.Proven() {
		fmt.Fprintf(stdout, "registration %s\n  height %d, block %s\n  prefix %s, %d modifiers, fee %d sat\n", r.Txid, r.Height, r.Block, r.Prefix, len(r.Modifiers), r.Fee)
		if _, addr, cerr := h.Certificate(0, 0); cerr == nil {
			fmt.Fprintf(stdout, "  first certified address %s\n", addr)
		}
	}
	return err
}

func chainCert(_ context.Context, args []string, stdout, stderr io.Writer) error {
	var home, out string
	var mod, count int
	fs := newFlagSet("cert", "cert -home DIR [-modifier N] [-count C] [-out FILE]", stderr)
	fs.StringVar(&home, "home", "", "the lab home directory (required)")
	fs.IntVar(&mod, "modifier", 0, "which committed modifier: one address each")
	fs.IntVar(&count, "count", 0, "the collision count (0 to 2), for an address duplicate address detection found in use")
	fs.StringVar(&out, "out", "", "write the certificate's bytes to this file (mode 0644); without it they are printed in hex")
	if err := parseChainFlags(fs, args); err != nil {
		return err
	}
	if count < 0 || count > 2 {
		return errors.New("-count must be 0, 1 or 2")
	}
	h, err := realtree.Open(home)
	if err != nil {
		return err
	}
	defer h.Close()
	c, addr, err := h.Certificate(mod, uint8(count))
	if err != nil {
		return err
	}
	b, err := c.MarshalBinary()
	if err != nil {
		return err
	}
	if out == "" {
		fmt.Fprintf(stdout, "address %s\ncertificate %s\n", addr, hex.EncodeToString(b))
		return nil
	}
	if err := os.WriteFile(out, b, 0o644); err != nil { //nolint:gosec // a certificate is public
		return err
	}
	fmt.Fprintf(stdout, "address %s\ncertificate %s (%d bytes)\n", addr, out, len(b))
	return nil
}

// chainTopic proves one topic of the home's topic sheet.
func chainTopic(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	var home, out string
	var n uint
	fs := newFlagSet("topic", "topic -home DIR -out FILE [-n N]", stderr)
	fs.StringVar(&home, "home", "", "the lab home directory (required)")
	fs.UintVar(&n, "n", 0, "which topic of the sheet: each number is another network. A topic proven before is written again; a new one uses a stamp of the oldest topic sheet with one left, and the name printed says which sheet")
	fs.StringVar(&out, "out", "", "write the ownership proof to this file (mode 0644; required): a gateway's -topic-proof")
	if err := parseChainFlags(fs, args); err != nil {
		return err
	}
	if out == "" {
		return errors.New("-out is required")
	}
	if n > 1<<32-1 {
		return errors.New("-n is out of range")
	}
	h, err := realtree.Open(home)
	if err != nil {
		return err
	}
	defer h.Close()
	name, proof, err := h.TopicProof(ctx, uint32(n))
	if err != nil {
		return err
	}
	if err := os.WriteFile(out, proof, 0o644); err != nil { //nolint:gosec // a proof is public
		return err
	}
	id := sha256.Sum256([]byte(name))
	pfx, err := bca.PrefixV1.Network(id)
	if err != nil {
		return err
	}
	fmt.Fprintf(stdout, "topic %s\nprefix %s\nproof %s (%d bytes)\n", name, pfx, out, len(proof))
	return nil
}

func chainMint(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	var nf nodeFlags
	var mf mintFlags
	fs := newFlagSet("mint", "mint -home DIR -asset URL -settle arcade:URL|rpc [-rpc URL] [flags]", stderr)
	nf.register(fs, true, true, true)
	mf.register(fs, true)
	if err := parseChainFlags(fs, args); err != nil {
		return err
	}
	p, err := mf.params(stderr, true)
	if err != nil {
		return err
	}
	n, err := nf.node(false, true, true)
	if err != nil {
		return err
	}
	h, err := realtree.Open(nf.home)
	if err != nil {
		return err
	}
	defer h.Close()
	t, err := h.Mint(ctx, n, p)
	if t != nil {
		printTree(stdout, t)
	}
	return err
}

func chainProve(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	var nf nodeFlags
	var mf mintFlags
	fs := newFlagSet("prove", "prove -home DIR -asset URL [flags]\n       prove -home DIR -asset URL -forget TXID [-settle arcade:URL]", stderr)
	nf.register(fs, false, true, false)
	mf.register(fs, false)
	fs.StringVar(&nf.settle, "settle", "", "with -forget: the broadcaster the sheet was settled at (arcade:URL), asked whether it still holds it")
	forget := fs.String("forget", "", "end a pending sheet that will never mine (dropped, double-spent, or the chain reset), by its txid, so another can be minted; refused while the node shows it mined or holds it, or the broadcaster at -settle holds it")
	if err := parseChainFlags(fs, args); err != nil {
		return err
	}
	if isSet(fs, "forget") {
		return chainForget(ctx, fs, &nf, *forget, stdout, stderr)
	}
	if isSet(fs, "settle") {
		return errors.New("-settle goes with -forget")
	}
	p, err := mf.params(stderr, false)
	if err != nil {
		return err
	}
	n, err := nf.node(false, true, false)
	if err != nil {
		return err
	}
	h, err := realtree.Open(nf.home)
	if err != nil {
		return err
	}
	defer h.Close()
	done, err := h.Prove(ctx, n, p)
	for i := range done {
		printTree(stdout, &done[i])
	}
	if err == nil && len(done) == 0 {
		fmt.Fprintln(stdout, "no pending sheet or registration")
	}
	return err
}

// chainForget is prove -forget.
func chainForget(ctx context.Context, fs *flag.FlagSet, nf *nodeFlags, txid string, stdout, stderr io.Writer) error {
	if !isTxid(txid) {
		return errors.New("-forget needs a txid (64 hex characters)")
	}
	for _, name := range []string{"timeout", "poll", "lab-bits"} {
		if isSet(fs, name) {
			return fmt.Errorf("-%s does not go with -forget", name)
		}
	}
	n, err := nf.forgetNode(stderr)
	if err != nil {
		return err
	}
	h, err := realtree.Open(nf.home)
	if err != nil {
		return err
	}
	defer h.Close()
	returned, err := h.ForgetTree(ctx, n, txid)
	if err != nil {
		return err
	}
	forgotten(stdout, "sheet", strings.ToLower(txid), returned)
	return nil
}

func chainHeaders(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	var nf nodeFlags
	fs := newFlagSet("headers", "headers -asset URL -from HEIGHT [-to HEIGHT] [-out FILE]", stderr)
	fs.StringVar(&nf.asset, "asset", "", "the node's asset API base URL (required)")
	from := fs.Uint64("from", 0, "the lowest height to export (required)")
	to := fs.Uint64("to", 0, "the highest height to export (0 = the node's tip)")
	out := fs.String("out", "-", `the headers file to write ("-" = stdout); written only when every header checks`)
	if err := parseChainFlags(fs, args); err != nil {
		return err
	}
	if *from == 0 {
		return errors.New("-from is required")
	}
	n, err := nf.node(false, true, false)
	if err != nil {
		return err
	}
	if *to == 0 {
		best, err := n.Asset.BestHeader(ctx)
		if err != nil {
			return fmt.Errorf("node tip: %w", err)
		}
		*to = uint64(best.Height)
	}
	if *from > math.MaxUint32 || *to > math.MaxUint32 {
		return errors.New("-from and -to are 32-bit heights")
	}
	var buf strings.Builder
	sum, err := realtree.ExportHeaders(ctx, n, uint32(*from), uint32(*to), &buf)
	if err != nil {
		return err
	}
	if *out == "-" {
		if _, err := io.WriteString(stdout, buf.String()); err != nil {
			return err
		}
	} else if err := os.WriteFile(*out, []byte(buf.String()), 0o644); err != nil {
		return err
	}
	hist := make([]string, 0, len(sum.ZeroBits))
	for zb := sum.MinZeroBits; zb <= sum.MaxZeroBits; zb++ {
		if c := sum.ZeroBits[zb]; c > 0 {
			hist = append(hist, fmt.Sprintf("%d:%d", zb, c))
		}
	}
	nbits := make([]string, len(sum.DistinctBits))
	for i, b := range sum.DistinctBits {
		nbits[i] = fmt.Sprintf("%08x", b)
	}
	fmt.Fprintf(stderr, "bgw-pub: exported %d whole headers, heights %d to %d; nBits %s; header hash leading zero bits min %d, max %d (bits:headers %s); a router's -bca-lab-bits at most %d certifies under every one\n",
		sum.Count, sum.From, sum.To, strings.Join(nbits, ","), sum.MinZeroBits, sum.MaxZeroBits, strings.Join(hist, " "), sum.MinZeroBits)
	return nil
}

// sheetLine names a sheet's stamp key.
func sheetLine(t *realtree.TreeRecord) string {
	if t.SheetKey == "" {
		return ""
	}
	if t.Interest {
		return "  topic sheet, stamp key id " + t.SheetKey + "\n"
	}
	return "  stamp key id " + t.SheetKey + "\n"
}
