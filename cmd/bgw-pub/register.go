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

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/bca"
	"github.com/lightwebinc/bcommon/headers"

	"github.com/lightwebinc/bgateway/internal/realtree"
)

const registerUsage = `usage: bgw-pub register -wallet URL -dir DIR -prefix P/64 [-modifiers N]
       bgw-pub register -wallet URL -dir DIR -finish -header-source SPEC

A station's certified-address registration (bcommon bca), paid by a BRC-100
wallet on this host: its identity key is the station's, and the wallet asks
its user to approve the payment (one output of 1 sat and its fee). Nothing
here holds a key or a coin.

The first form makes the registration: random modifiers, the registration
output signed by the wallet under its own key, and the wallet's payment,
kept in DIR/registration.json. Once the payment is mined, -finish reads its
proof from the wallet, the block's header from -header-source, and writes a
certificate for every modifier (DIR/cert-N.bin), each checked under the
paper's rule against that header.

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
	Txid      string   `json:"txid,omitempty"`
	Tx        string   `json:"tx,omitempty"`
	BUMP      string   `json:"bump,omitempty"`
	Height    uint32   `json:"height,omitempty"`
	Header    string   `json:"header,omitempty"`
	Addresses []string `json:"addresses,omitempty"`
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
	case !*finish && (*source != "" || *labBits != 0):
		err = errors.New("-header-source and -lab-bits go with -finish")
	case *finish:
		err = registerFinish(ctx, *url, *dir, *source, *labBits, stdout, stderr)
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
	rec := walletRegistration{Identity: hex.EncodeToString(pk.PublicKey.Compressed()), Prefix: pfx.String()}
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
		return fmt.Errorf("the wallet's payment: %w (nothing is recorded as paid; %s may be removed to start again)", err, path)
	}
	tx, err := transaction.NewTransactionFromBEEF(res.Tx)
	if err != nil || tx.TxID().String() != res.Txid.String() {
		return fmt.Errorf("the wallet paid %s but its transaction does not read back (%v): keep %s, and finish once it is mined", res.Txid, err, path)
	}
	if _, vout, err := bca.FindRegistration(tx); err != nil || vout != 0 {
		return fmt.Errorf("the wallet's transaction %s holds no registration at output 0 (output %d, %v)", res.Txid, vout, err)
	}
	rec.Txid, rec.Tx = res.Txid.String(), tx.Hex()
	if err := writeRegistration(path, &rec); err != nil {
		return fmt.Errorf("the wallet paid %s and it could NOT be written to %s (%w): note the txid, and do not register again", rec.Txid, path, err)
	}
	fmt.Fprintf(stdout, "registration %s paid for %v, %d modifiers, identity %s\nonce it is mined: bgw-pub register -wallet %s -dir %s -finish -header-source SPEC\n",
		rec.Txid, pfx, n, rec.Identity, url, dir)
	return nil
}

func registerFinish(ctx context.Context, url, dir, source string, labBits int, stdout, stderr io.Writer) error {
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
	if rec.Txid == "" {
		return fmt.Errorf("%s records no payment: nothing to finish", path)
	}
	hc, err := headers.NewSource(source)
	if err != nil {
		return fmt.Errorf("-header-source: %w", err)
	}
	if hc.Kind == headers.Native {
		return errors.New("-header-source: a native source serves no header fields; give one that does (woc:main, chaintracks:URL ...)")
	}
	params := bca.Mainnet(bca.FromClient(hc))
	if labBits > 0 {
		if hc.Kind == headers.WhatsOnChain {
			return errors.New("-lab-bits: the lab's headers come from the lab's own chain, not a public chain's API")
		}
		hc.Network = headers.Regtest
		params = bca.Lab(bca.FromClient(hc), labBits)
	}
	key, err := identityKey(rec.Identity)
	if err != nil {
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
	if !pk.PublicKey.IsEqual(key) {
		return fmt.Errorf("the wallet's identity key %x is not the registration's %s", pk.PublicKey.Compressed(), rec.Identity)
	}
	tx, proof, err := walletProof(ctx, w, rec.Txid)
	if err != nil {
		return err
	}
	hdr, err := bca.FromClient(hc).Header(ctx, proof.BlockHeight)
	if err != nil {
		return fmt.Errorf("the header at height %d: %w", proof.BlockHeight, err)
	}
	root, err := proof.ComputeRoot(tx.TxID())
	if err != nil || *root != hdr.MerkleRoot {
		return fmt.Errorf("the wallet's proof of %s does not reach the header at height %d (%v): the source and the wallet are on different chains, or the block was replaced", rec.Txid, proof.BlockHeight, err)
	}
	pfx, err := netip.ParsePrefix(rec.Prefix)
	if err != nil {
		return fmt.Errorf("%s: prefix: %w", path, err)
	}
	header := [bca.HeaderSize]byte(hdr.Bytes())
	raw := tx.Bytes()
	rec.Addresses = nil
	for i := range rec.Modifiers {
		c, addr, err := realtree.NewCertificate(raw, proof, header, pfx, rec.Modifiers, key, i, 0)
		if err != nil {
			return err
		}
		if err := bca.Verify(ctx, addr, key, c, params); err != nil {
			return fmt.Errorf("address %d (%s) does not verify: %w", i, addr, err)
		}
		b, err := c.MarshalBinary()
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("cert-%d.bin", i)), b, 0o600); err != nil {
			return err
		}
		rec.Addresses = append(rec.Addresses, addr.String())
	}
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

// walletProof is the registration transaction and its proof, as the wallet
// holds them: its output must still be in the wallet's basket (a spent one
// withdrew the addresses) and the wallet must hold its block's proof.
func walletProof(ctx context.Context, w wallet.Interface, txid string) (*transaction.Transaction, *transaction.MerklePath, error) {
	limit := uint32(10000)
	res, err := w.ListOutputs(ctx, wallet.ListOutputsArgs{
		Basket: registrationBasket, Include: wallet.OutputIncludeEntireTransactions, Limit: &limit,
	}, realtree.Originator)
	if err != nil {
		return nil, nil, fmt.Errorf("the wallet's %q basket: %w", registrationBasket, err)
	}
	held := false
	for _, o := range res.Outputs {
		held = held || (o.Outpoint.Txid.String() == txid && o.Outpoint.Index == 0)
	}
	if !held {
		return nil, nil, fmt.Errorf("the wallet's %q basket does not hold %s.0: it was spent (its addresses are withdrawn) or never paid", registrationBasket, txid)
	}
	beef, err := transaction.NewBeefFromBytes(res.BEEF)
	if err != nil {
		return nil, nil, fmt.Errorf("the wallet's transactions: %w", err)
	}
	tx := beef.FindTransaction(txid)
	if tx == nil {
		return nil, nil, fmt.Errorf("the wallet did not return %s", txid)
	}
	proof := beef.FindBump(txid)
	if proof == nil {
		return nil, nil, fmt.Errorf("the wallet holds no proof of %s yet: it is not mined, or the wallet has not caught up; try again later", txid)
	}
	return tx, proof, nil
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
