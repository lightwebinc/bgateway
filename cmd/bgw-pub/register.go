package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"strings"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/bca"
	"github.com/lightwebinc/bcommon/headers"
	"github.com/lightwebinc/bcommon/nodeapi"

	"github.com/lightwebinc/bgateway/internal/realtree"
)

const registerUsage = `usage: bgw-pub register -wallet URL -dir DIR -prefix P/64 [-modifiers N]
       bgw-pub register -wallet URL -dir DIR -finish -header-source SPEC [-spends SPEC]

A station's certified-address registration (bcommon bca), paid by a BRC-100
wallet on this host: its identity key is the station's, and the wallet asks
its user to approve the payment (one output of 1 sat and its fee). Nothing
here holds a key or a coin.

The first form makes the registration: random modifiers, the registration
output signed by the wallet under its own key, and the wallet's payment,
kept in DIR/registration.json. The file is written before the wallet is
asked to pay and is never to be removed once it may have: its modifiers are
the only way to the addresses. Once the payment is mined, -finish reads it
and its proof from the wallet (finding it in the wallet's basket by its
modifiers when the wallet named no transaction), the block's header from
-header-source (the proof from -spends when the wallet has none yet),
checks on the chain that the output is unspent (-spends),
has the wallet sign once for the registration's outpoint (which every
certificate carries, so a copy of the lock in someone else's transaction
certifies nothing), and writes a certificate for every modifier
(DIR/cert-N.bin), each checked under the paper's rule against that header.

Flags:
`

// registrationFile is the registration's record in -dir.
const registrationFile = "registration.json"

// registrationBasket is the wallet basket the registration output is kept in.
const registrationBasket = "bgateway registration"

// walletRegistration is what -dir holds: enough to finish and to certify
// again later. The modifiers are not secret (every certificate shows one),
// but without them no certificate can be made.
type walletRegistration struct {
	Identity  string   `json:"identity"`
	Prefix    string   `json:"prefix"`
	Modifiers []string `json:"modifiers"`
	// Asked is set once the wallet has been asked to pay: from then on the
	// file is kept whatever the wallet answered.
	Asked bool   `json:"asked,omitempty"`
	Txid  string `json:"txid,omitempty"`
	Vout  uint32 `json:"vout,omitempty"`
	Tx    string `json:"tx,omitempty"`
	// Acceptance is the registration key's signature over Txid:Vout, hex:
	// the wallet's word that this output is its registration.
	Acceptance string   `json:"acceptance,omitempty"`
	BUMP       string   `json:"bump,omitempty"`
	Height     uint32   `json:"height,omitempty"`
	Header     string   `json:"header,omitempty"`
	Addresses  []string `json:"addresses,omitempty"`
}

func registerMain(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("bgw-pub register", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprint(stderr, registerUsage)
		fs.PrintDefaults()
	}
	url := fs.String("wallet", "", "the BRC-100 wallet that pays and signs (json+http://127.0.0.1:PORT for a desktop wallet's JSON interface, http://127.0.0.1:PORT for the wallet wire; this host only)")
	dir := fs.String("dir", "", "where the registration is kept (created 0700)")
	prefix := fs.String("prefix", "", "the /64 the addresses sit in")
	mods := fs.Int("modifiers", 8, fmt.Sprintf("modifiers committed to, one address each (1 to %d)", bca.MaxModifiers))
	finish := fs.Bool("finish", false, "finish a mined registration: read its proof, check it, write the certificates")
	source := fs.String("header-source", "", "with -finish: where the block's header is read, in bcommon's header source form (woc:main, chaintracks:URL ...); one that serves header fields")
	spends := fs.String("spends", "", "with -finish: where the chain is asked whether the registration output is unspent, and for its proof when the wallet has none yet: woc:main, woc:test or asset:URL (a node's asset API). Default: WhatsOnChain of the header source's network when that is woc")
	labBits := fs.Int("lab-bits", 0, "with -finish: check under the lab rule of this many zero bits on a regtest chain, not the paper's rule (tests and the lab)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	var err error
	switch {
	case fs.NArg() > 0:
		err = fmt.Errorf("unexpected argument %q", fs.Arg(0))
	case *url == "" || *dir == "":
		err = errors.New("-wallet and -dir are required")
	case strings.HasPrefix(*url, "auth+"):
		err = errors.New("-wallet: a wallet on this host only (json+http://127.0.0.1:PORT or http://127.0.0.1:PORT)")
	case *finish && (*prefix != "" || isSet(fs, "modifiers")):
		err = errors.New("-prefix and -modifiers make a registration; -finish finishes one")
	case !*finish && (*source != "" || *labBits != 0 || *spends != ""):
		err = errors.New("-header-source, -spends and -lab-bits go with -finish")
	case *finish:
		err = registerFinish(ctx, *url, *dir, *source, *spends, *labBits, stdout, stderr)
	default:
		err = registerMake(ctx, *url, *dir, *prefix, *mods, stdout, stderr)
	}
	if err != nil {
		fmt.Fprintf(stderr, "bgw-pub register: %v\n", err)
		return 1
	}
	return 0
}

func isSet(fs *flag.FlagSet, name string) bool {
	set := false
	fs.Visit(func(f *flag.Flag) { set = set || f.Name == name })
	return set
}

func registerMake(ctx context.Context, url, dir, prefix string, n int, stdout, stderr io.Writer) error {
	pfx, err := netip.ParsePrefix(prefix)
	switch {
	case prefix == "":
		return errors.New("-prefix is required: the /64 the addresses sit in")
	case err != nil:
		return fmt.Errorf("-prefix: %w", err)
	case !pfx.Addr().Is6() || pfx.Addr().Is4In6() || pfx.Bits() != bca.PrefixSize*8 || pfx.Masked() != pfx:
		return fmt.Errorf("-prefix %v is not an IPv6 /64", pfx)
	case n < 1 || n > bca.MaxModifiers:
		return fmt.Errorf("-modifiers %d, want 1 to %d", n, bca.MaxModifiers)
	}
	path := filepath.Join(dir, registrationFile)
	if _, err := os.Stat(path); err == nil {
		return fmt.Errorf("%s exists: a station registers once (finish it with -finish)", path)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	w, err := openWallet(url)
	if err != nil {
		return fmt.Errorf("-wallet: %w", err)
	}
	pk, err := w.GetPublicKey(ctx, wallet.GetPublicKeyArgs{IdentityKey: true}, realtree.Originator)
	if err != nil {
		return fmt.Errorf("the wallet's identity key: %w", err)
	}
	mt, err := bca.GenerateModifiers(rand.Reader, n)
	if err != nil {
		return err
	}
	a := pfx.Addr().As16()
	reg := bca.NewRegistration(pk.PublicKey, mt.Root(), [bca.PrefixSize]byte(a[:bca.PrefixSize]))
	fmt.Fprintln(stderr, "bgw-pub: asking the wallet to sign the registration")
	lock, err := reg.Lock(ctx, w, realtree.Originator)
	if err != nil {
		return fmt.Errorf("the registration's lock: %w", err)
	}
	rec := walletRegistration{Identity: hex.EncodeToString(pk.PublicKey.Compressed()), Prefix: pfx.String(), Asked: true}
	for i := range mt.Len() {
		m := mt.Modifier(i)
		rec.Modifiers = append(rec.Modifiers, hex.EncodeToString(m[:]))
	}
	// The modifiers are written before anything is paid: a registration
	// whose modifiers are lost certifies nothing.
	if err := writeRegistration(path, &rec); err != nil {
		return err
	}
	fmt.Fprintln(stderr, "bgw-pub: asking the wallet to pay the registration (1 sat and its fee); it may ask you to approve")
	no := false
	res, err := w.CreateAction(ctx, wallet.CreateActionArgs{
		Description: "certified address registration",
		Outputs: []wallet.CreateActionOutput{{
			LockingScript: lock.Bytes(), Satoshis: 1,
			OutputDescription: "certified address registration", Basket: registrationBasket,
		}},
		Options: &wallet.CreateActionOptions{RandomizeOutputs: &no, AcceptDelayedBroadcast: &no},
	}, realtree.Originator)
	if err != nil {
		// An error does not prove nothing was paid: a call that timed out
		// may have been signed and broadcast all the same.
		return fmt.Errorf("the wallet's payment: %w. It may have paid anyway: keep %s, and run -finish, which looks for this registration in the wallet's %q basket; only if the wallet shows no such payment once it has settled may the file be removed to start again", err, path, registrationBasket)
	}
	// The txid first, before anything else is read: the wallet has paid. A
	// wallet that names none (all zeros) leaves it to -finish's search.
	if res.Txid == (chainhash.Hash{}) {
		return fmt.Errorf("the wallet paid and named no transaction: keep %s, and run -finish once it is mined; it finds the registration in the wallet's %q basket", path, registrationBasket)
	}
	rec.Txid = res.Txid.String()
	if err := writeRegistration(path, &rec); err != nil {
		return fmt.Errorf("the wallet paid %s and it could NOT be written to %s (%w): note the txid, and do not register again", rec.Txid, path, err)
	}
	if tx, err := transaction.NewTransactionFromBEEF(res.Tx); err == nil && tx.TxID().String() == rec.Txid {
		if _, vout, err := bca.FindRegistration(tx); err == nil {
			rec.Vout, rec.Tx = vout, tx.Hex()
			if err := writeRegistration(path, &rec); err != nil {
				return fmt.Errorf("the wallet paid %s; its transaction could not be written to %s (%w); -finish reads it from the wallet", rec.Txid, path, err)
			}
		} else {
			fmt.Fprintf(stderr, "bgw-pub: the wallet's transaction %s holds no registration as it was returned (%v); -finish checks it again from the wallet\n", rec.Txid, err)
		}
	} else {
		fmt.Fprintf(stderr, "bgw-pub: the wallet paid %s but returned no transaction that reads back (%v); -finish reads it from the wallet\n", rec.Txid, err)
	}
	fmt.Fprintf(stdout, "registration %s paid for %v, %d modifiers, identity %s\nonce it is mined: bgw-pub register -wallet %s -dir %s -finish -header-source SPEC\n",
		rec.Txid, pfx, n, rec.Identity, url, dir)
	return nil
}

// spendView is where -finish asks whether the registration output is
// unspent: -spends, or WhatsOnChain of the header source's network.
func spendView(spec string, hc *headers.Client) (nodeapi.Chain, error) {
	if spec == "" {
		if hc.Kind != headers.WhatsOnChain {
			return nil, errors.New("-spends is required with this -header-source: where the chain says whether the output is unspent (woc:main, woc:test or asset:URL)")
		}
		spec = "woc:" + hc.Network
	}
	kind, rest, _ := strings.Cut(spec, ":")
	switch kind {
	case "woc":
		return nodeapi.NewWoC(rest, "")
	case "asset":
		if !strings.HasPrefix(rest, "http://") && !strings.HasPrefix(rest, "https://") {
			return nil, fmt.Errorf("-spends %q: asset:URL needs an http or https URL", spec)
		}
		return &nodeapi.Asset{Base: rest}, nil
	}
	return nil, fmt.Errorf("-spends %q: want woc:main, woc:test or asset:URL", spec)
}

func registerFinish(ctx context.Context, url, dir, source, spends string, labBits int, stdout, stderr io.Writer) error {
	if source == "" {
		return errors.New("-finish needs -header-source")
	}
	if labBits < 0 || labBits > 256 {
		return fmt.Errorf("-lab-bits %d, want 1 to 256", labBits)
	}
	path := filepath.Join(dir, registrationFile)
	rec, err := readRegistration(path)
	if err != nil {
		return err
	}
	if !rec.Asked {
		return fmt.Errorf("%s records no payment asked for: nothing to finish", path)
	}
	hc, err := headers.NewSource(source)
	if err != nil {
		return fmt.Errorf("-header-source: %w", err)
	}
	if hc.Kind == headers.Native {
		return errors.New("-header-source: a native source serves no header fields; give one that does (woc:main, chaintracks:URL ...)")
	}
	if labBits > 0 {
		if hc.Kind == headers.WhatsOnChain {
			return errors.New("-lab-bits: the lab's headers come from the lab's own chain, not a public chain's API")
		}
		hc.Network = headers.Regtest
	}
	sv, err := spendView(spends, hc)
	if err != nil {
		return err
	}
	params := bca.Mainnet(bca.FromClient(hc))
	if labBits > 0 {
		params = bca.Lab(bca.FromClient(hc), labBits)
	}
	params.Spends = sv
	key, err := identityKey(rec.Identity)
	if err != nil {
		return err
	}
	pfx, err := netip.ParsePrefix(rec.Prefix)
	if err != nil {
		return fmt.Errorf("%s: prefix: %w", path, err)
	}
	w, err := openWallet(url)
	if err != nil {
		return fmt.Errorf("-wallet: %w", err)
	}
	pk, err := w.GetPublicKey(ctx, wallet.GetPublicKeyArgs{IdentityKey: true}, realtree.Originator)
	if err != nil {
		return fmt.Errorf("the wallet's identity key: %w", err)
	}
	if !pk.PublicKey.IsEqual(key) {
		return fmt.Errorf("the wallet's identity key %x is not the registration's %s", pk.PublicKey.Compressed(), rec.Identity)
	}
	want, err := rec.expected(key, pfx)
	if err != nil {
		return err
	}
	tx, vout, proof, err := walletProof(ctx, w, rec.Txid, want)
	if err != nil {
		return err
	}
	if rec.Txid == "" {
		fmt.Fprintf(stderr, "bgw-pub: found the registration in the wallet's basket: %s\n", tx.TxID())
	}
	rec.Txid, rec.Vout, rec.Tx = tx.TxID().String(), vout, tx.Hex()
	if err := writeRegistration(path, &rec); err != nil {
		return err
	}
	if proof == nil {
		// A wallet may hold a mined payment for a while without its proof.
		// The chain's is as good: it is checked against the header below,
		// as the wallet's would be.
		var perr error
		if proof, _, perr = sv.Proof(ctx, rec.Txid); perr != nil || proof == nil {
			return fmt.Errorf("no proof of %s yet, from the wallet or from -spends (%v): it is not mined; try again later", rec.Txid, perr)
		}
		fmt.Fprintf(stderr, "bgw-pub: the wallet holds no proof of %s yet; using the chain's\n", rec.Txid)
	}
	hdr, err := bca.FromClient(hc).Header(ctx, proof.BlockHeight)
	if err != nil {
		return fmt.Errorf("the header at height %d: %w", proof.BlockHeight, err)
	}
	root, err := proof.ComputeRoot(tx.TxID())
	if err != nil || *root != hdr.MerkleRoot {
		return fmt.Errorf("the proof of %s does not reach the header at height %d (%v): the source and the wallet are on different chains, or the block was replaced", rec.Txid, proof.BlockHeight, err)
	}
	header := [bca.HeaderSize]byte(hdr.Bytes())
	raw := tx.Bytes()
	// The acceptance, once: the wallet signs for the outpoint it paid, which
	// was matched above against the record's own modifiers, prefix and
	// identity, and for no other.
	if rec.Acceptance == "" {
		fmt.Fprintln(stderr, "bgw-pub: asking the wallet to sign for the registration's outpoint; it may ask you to approve")
		acc, err := bca.SignOutpoint(ctx, w, realtree.Originator, *tx.TxID(), vout)
		if err != nil {
			return fmt.Errorf("the wallet's signature for %s:%d: %w", rec.Txid, vout, err)
		}
		rec.Acceptance = hex.EncodeToString(acc)
		if err := writeRegistration(path, &rec); err != nil {
			return err
		}
	}
	acc, err := hex.DecodeString(rec.Acceptance)
	if err != nil {
		return fmt.Errorf("%s: acceptance: %w", path, err)
	}
	var addrs []string
	certs := make([][]byte, len(rec.Modifiers))
	for i := range rec.Modifiers {
		c, addr, err := realtree.NewCertificate(raw, proof, header, pfx, rec.Modifiers, key, acc, i, 0)
		if err != nil {
			return err
		}
		if err := bca.Verify(ctx, addr, key, c, params); err != nil {
			return fmt.Errorf("address %d (%s) does not verify: %w", i, addr, err)
		}
		if certs[i], err = c.MarshalBinary(); err != nil {
			return err
		}
		addrs = append(addrs, addr.String())
	}
	for i, b := range certs {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("cert-%d.bin", i)), b, 0o600); err != nil {
			return err
		}
	}
	rec.Addresses = addrs
	rec.BUMP, rec.Height, rec.Header = proof.Hex(), proof.BlockHeight, hex.EncodeToString(header[:])
	if err := writeRegistration(path, &rec); err != nil {
		return err
	}
	fmt.Fprintf(stderr, "bgw-pub: registration %s mined at height %d (header hash %s)\n", rec.Txid, rec.Height, hdr.Hash())
	for i, a := range rec.Addresses {
		fmt.Fprintf(stdout, "%d %s %s\n", i, a, filepath.Join(dir, fmt.Sprintf("cert-%d.bin", i)))
	}
	return nil
}

// expected is the registration the record's identity, modifiers and prefix
// make: what the wallet's output must carry.
func (r *walletRegistration) expected(key *ec.PublicKey, pfx netip.Prefix) (bca.Registration, error) {
	mods := make([]bca.Modifier, len(r.Modifiers))
	for i, s := range r.Modifiers {
		b, err := hex.DecodeString(s)
		if err != nil || len(b) != bca.ModifierSize {
			return bca.Registration{}, fmt.Errorf("registration modifier %d is not %d bytes of hex", i, bca.ModifierSize)
		}
		mods[i] = bca.Modifier(b)
	}
	tree, err := bca.NewModifierTree(mods)
	if err != nil {
		return bca.Registration{}, err
	}
	a := pfx.Addr().As16()
	return bca.NewRegistration(key, tree.Root(), [bca.PrefixSize]byte(a[:bca.PrefixSize])), nil
}

// walletProof is the registration transaction, its output and its proof
// (nil when the wallet holds none yet) from the wallet's basket: the one
// named by txid, or, with no txid, the one whose registration is want. The
// output must be in the basket; that it is unspent on the chain is Verify's
// to check.
func walletProof(ctx context.Context, w wallet.Interface, txid string, want bca.Registration) (*transaction.Transaction, uint32, *transaction.MerklePath, error) {
	limit := uint32(10000)
	res, err := w.ListOutputs(ctx, wallet.ListOutputsArgs{
		Basket: registrationBasket, Include: wallet.OutputIncludeEntireTransactions, Limit: &limit,
	}, realtree.Originator)
	if err != nil {
		return nil, 0, nil, fmt.Errorf("the wallet's %q basket: %w", registrationBasket, err)
	}
	beef, err := transaction.NewBeefFromBytes(res.BEEF)
	if len(res.Outputs) > 0 && err != nil {
		return nil, 0, nil, fmt.Errorf("the wallet's transactions: %w", err)
	}
	var found *transaction.Transaction
	var foundVout uint32
	var foundProof *transaction.MerklePath
	for _, o := range res.Outputs {
		id := o.Outpoint.Txid.String()
		if txid != "" && id != txid {
			continue
		}
		tx := beef.FindTransaction(id)
		if tx == nil {
			continue
		}
		reg, vout, err := bca.FindRegistration(tx)
		if err != nil || vout != o.Outpoint.Index || reg.IdentityHash != want.IdentityHash || reg.ModifierRoot != want.ModifierRoot || reg.Prefix != want.Prefix {
			if txid != "" {
				return nil, 0, nil, fmt.Errorf("the wallet's %s does not carry this registration at output %d (%v)", id, o.Outpoint.Index, err)
			}
			continue
		}
		if txid != "" {
			return tx, vout, beef.FindBump(id), nil
		}
		// With no txid to go by, one match only: a second output carrying
		// the same registration is a copy of the lock, and which of the two
		// the wallet paid is not for this search to guess.
		if found != nil {
			return nil, 0, nil, fmt.Errorf("the wallet's %q basket holds this registration twice (%s and %s): write the txid the wallet paid into the record's \"txid\" and run -finish again", registrationBasket, found.TxID(), id)
		}
		found, foundVout, foundProof = tx, vout, beef.FindBump(id)
	}
	if found != nil {
		return found, foundVout, foundProof, nil
	}
	if txid != "" {
		return nil, 0, nil, fmt.Errorf("the wallet's %q basket does not hold %s: it was spent (its addresses are withdrawn) or never paid", registrationBasket, txid)
	}
	return nil, 0, nil, fmt.Errorf("the wallet's %q basket holds no output carrying this registration: if the wallet shows no such payment once it has settled, nothing was paid and the file may be removed to start again", registrationBasket)
}

func identityKey(s string) (*ec.PublicKey, error) {
	b, err := hex.DecodeString(s)
	if err != nil {
		return nil, fmt.Errorf("registration identity: %w", err)
	}
	return ec.PublicKeyFromBytes(b)
}

func readRegistration(path string) (walletRegistration, error) {
	var r walletRegistration
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return r, fmt.Errorf("no registration in %s: make one first (bgw-pub register without -finish)", filepath.Dir(path))
	}
	if err != nil {
		return r, err
	}
	if err := json.Unmarshal(b, &r); err != nil {
		return r, fmt.Errorf("%s: %w", path, err)
	}
	return r, nil
}

// writeRegistration writes r to path through a temporary file.
func writeRegistration(path string, r *walletRegistration) error {
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(b, '\n'), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
