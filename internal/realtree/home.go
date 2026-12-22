package realtree

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/bcommon/bwallet"

	"github.com/lightwebinc/bgateway/internal/tags"
)

// FundKeyID is the key id the home's funding key is derived under, inside
// bgateway's own protocol ([1, "bgateway"], counterparty self). bcommon's
// registry assigns it to bgateway beside the protocol and the flow key id,
// provisional like them until first committed on chain.
const FundKeyID = "fund"

// Profile is the home wallet's profile: its funding key, basket, version and
// the legacy coin file name bwallet requires (none ever existed here).
var Profile = bwallet.Profile{
	FundProtocol:   tags.Protocol,
	FundKeyID:      FundKeyID,
	FundBasket:     "bgateway fund",
	Version:        "bgateway-lab-1",
	LegacyPoolFile: "bgateway-pool.json",
}

// Files in a home, beside bwallet's identity.json and wallet.json.
const (
	stateFile = "bgateway.json"
	lockFile  = "lock"
	// FlowsDir holds one flow descriptor per topic, for a router's -flows.
	FlowsDir = "flows"
	// RPCAuthFile is where a home keeps the node's RPC credentials, as one
	// line "user:password", mode 0600. It is read, never written, by this
	// package, and never printed.
	RPCAuthFile = "rpc-auth"
	// stateVersion is the state file's schema version.
	stateVersion = 1
	// stateVersionSheets is the version of a state file that holds a
	// version 2 sheet (TreeRecord.SheetKey).
	stateVersionSheets = 2
	// stateVersionPending is the version of a state file that holds a
	// wallet payment waiting to be taken (state.PendingFunds).
	stateVersionPending = 3
	// stateVersionStampFile is the version of a state file whose sheets'
	// reservations are kept in stampFile beside it (state.StampFile).
	stateVersionStampFile = 4
	// stateVersionTopic is the version of a state file that holds a topic
	// sheet (TreeRecord.Interest): a build from before it would hand the
	// sheet's stamps to the link as batch stamps.
	stateVersionTopic = 6
	// stampFile holds how many stamps of each sheet are reserved: a small
	// file, written for every reservation where the state file, which
	// holds every sheet's transaction, would be written whole.
	stampFile = "stamps.json"
	// stampFileVersion is stampFile's schema version.
	stampFileVersion = 1
)

// Errors.
var (
	// ErrHome refuses a home directory: missing, not private, inside a
	// repository, or in use by another process.
	ErrHome = errors.New("realtree: home directory")
	// ErrNoTree is a Source with no tree left to spend.
	ErrNoTree = errors.New("realtree: no minted tree with outputs left")
)

// TreeRecord is one tree the home minted, as its state file keeps it.
type TreeRecord struct {
	Txid string `json:"txid"`
	// Tx is the raw tree, hex.
	Tx string `json:"tx"`
	// Pending is true between the tree's settlement and its proof. A pending
	// tree is not spent, and FeeInput is the pool coin it spends, returned to
	// the pool if the tree never reaches the network.
	Pending  bool            `json:"pending,omitempty"`
	FeeInput *bwallet.Output `json:"fee_input,omitempty"`
	// BUMP is the tree's proof, hex; Height and Block name the block that
	// mined it and Header is that block's whole 80-byte header, hex.
	BUMP   string `json:"bump,omitempty"`
	Height uint32 `json:"height,omitempty"`
	Block  string `json:"block,omitempty"`
	Header string `json:"header,omitempty"`
	// ZeroBits is the header hash's leading zero bits: the most a router's
	// -bca-lab-bits may ask of this tree's address.
	ZeroBits int `json:"zero_bits,omitempty"`
	// Outputs is M, Satoshis each funding output's value, Fee what the tree
	// paid.
	Outputs  int    `json:"outputs"`
	Satoshis uint64 `json:"satoshis"`
	Fee      uint64 `json:"fee"`
	// Topic is the descriptor the tree is registered in; Prefix the /64 its
	// registration names; Modifiers the committed modifiers, hex, in order;
	// Address the certified address of modifier 0 at collision count 0.
	Topic     string   `json:"topic"`
	Prefix    string   `json:"prefix"`
	Modifiers []string `json:"modifiers"`
	Address   string   `json:"address,omitempty"`
	// Reserved is how many of the tree's outputs, from 0, a publisher has
	// taken: outputs [0, Reserved) are never handed out again.
	Reserved int `json:"reserved"`
	// SheetKey, hex, is set on a version 2 sheet: the 16 bytes its stamps'
	// key is derived from. A version 1 tree has none.
	SheetKey string `json:"sheet_key,omitempty"`
	// Interest marks a topic sheet: its stamps are topic interest stamps
	// (bcommon postage), which prove topics (TopicProof) and carry no
	// batch.
	Interest bool      `json:"interest,omitempty"`
	Minted   time.Time `json:"minted"`
}

// Proven reports whether the record carries its proof and header.
func (r *TreeRecord) Proven() bool { return !r.Pending && r.BUMP != "" && r.Header != "" }

// Transaction parses the tree with its proof attached (when it has one).
func (r *TreeRecord) Transaction() (*transaction.Transaction, error) {
	tx, err := transaction.NewTransactionFromHex(r.Tx)
	if err != nil {
		return nil, fmt.Errorf("realtree: tree %s: %w", r.Txid, err)
	}
	if got := tx.TxID().String(); got != r.Txid {
		return nil, fmt.Errorf("realtree: tree %s: raw transaction hashes to %s", r.Txid, got)
	}
	if r.BUMP != "" {
		if tx.MerklePath, err = transaction.NewMerklePathFromHex(r.BUMP); err != nil {
			return nil, fmt.Errorf("realtree: tree %s proof: %w", r.Txid, err)
		}
	}
	return tx, nil
}

type state struct {
	Version int          `json:"version"`
	Trees   []TreeRecord `json:"trees"`
	// PendingFunds are wallet payments made to the home and not yet in its
	// pool, by txid (FundFromWallet, TakeFund).
	PendingFunds []string `json:"pending_funds,omitempty"`
	// StampFile says the sheets' reservations are kept in stampFile: a
	// sheet's reserved count is the larger of the two files'.
	StampFile bool `json:"stamp_file,omitempty"`
	// Registration is the station's one registration (Register).
	Registration *RegistrationRecord `json:"registration,omitempty"`
}

// Home is an open lab home: the embedded wallet (identity and coin pool),
// the minted trees, and a lock held while it is open, so two processes
// never take the same outputs.
type Home struct {
	dir    string
	wallet *bwallet.Embedded
	st     state
	unlock func()
}

// insideRepository returns the working tree dir sits in, if any: a home
// keeps a private key and must never be where a repository's tools (or a
// careless `git add`) can reach it.
func insideRepository(dir string) (string, bool) {
	for d := dir; ; {
		if _, err := os.Lstat(filepath.Join(d, ".git")); err == nil {
			return d, true
		}
		parent := filepath.Dir(d)
		if parent == d {
			return "", false
		}
		d = parent
	}
}

func absHome(dir string) (string, error) {
	if dir == "" {
		return "", fmt.Errorf("%w: no directory given", ErrHome)
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	if repo, in := insideRepository(abs); in {
		return "", fmt.Errorf("%w: %s is inside the repository at %s; a home keeps a private key and must live outside any repository", ErrHome, abs, repo)
	}
	return abs, nil
}

// Init creates a home at dir, mode 0700, with a new identity and an empty
// pool, and returns it open. The directory must not exist yet, or be empty
// and private already; Init never changes the mode of a directory it did
// not create. It refuses a directory inside a repository.
func Init(dir string) (*Home, error) {
	abs, err := absHome(dir)
	if err != nil {
		return nil, err
	}
	switch fi, err := os.Stat(abs); {
	case errors.Is(err, fs.ErrNotExist):
		if err := os.MkdirAll(abs, 0o700); err != nil {
			return nil, err
		}
	case err != nil:
		return nil, err
	case !fi.IsDir():
		return nil, fmt.Errorf("%w: %s is not a directory", ErrHome, abs)
	default:
		entries, err := os.ReadDir(abs)
		if err != nil {
			return nil, err
		}
		if len(entries) > 0 {
			return nil, fmt.Errorf("%w: %s exists and is not empty", ErrHome, abs)
		}
		if fi.Mode().Perm()&0o077 != 0 {
			return nil, fmt.Errorf("%w: %s is mode %v; a home holds a private key and must be 0700", ErrHome, abs, fi.Mode().Perm())
		}
	}
	if _, err := bwallet.Create(abs, Profile); err != nil {
		return nil, err
	}
	h, err := Open(abs)
	if err != nil {
		return nil, err
	}
	h.st.Version = stateVersion
	if err := h.save(); err != nil {
		h.Close()
		return nil, err
	}
	return h, nil
}

// Open opens an existing home, taking its lock. The directory must be
// private (no group or other permission bits) and outside any repository.
func Open(dir string) (*Home, error) {
	abs, err := absHome(dir)
	if err != nil {
		return nil, err
	}
	fi, err := os.Stat(abs)
	if err != nil {
		return nil, fmt.Errorf("%w: %w (create one with bgw-pub chain init)", ErrHome, err)
	}
	if !fi.IsDir() {
		return nil, fmt.Errorf("%w: %s is not a directory", ErrHome, abs)
	}
	if fi.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("%w: %s is mode %v; it holds a private key and must be 0700", ErrHome, abs, fi.Mode().Perm())
	}
	unlock, err := lockDir(filepath.Join(abs, lockFile))
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrHome, abs, err)
	}
	w, err := bwallet.Open(abs, Profile)
	if err != nil {
		unlock()
		return nil, err
	}
	w.Originator = "bgateway"
	h := &Home{dir: abs, wallet: w, unlock: unlock}
	if err := h.load(); err != nil {
		unlock()
		return nil, err
	}
	return h, nil
}

// Close releases the home's lock.
func (h *Home) Close() {
	if h != nil && h.unlock != nil {
		h.unlock()
		h.unlock = nil
	}
}

// Dir is the home's absolute path.
func (h *Home) Dir() string { return h.dir }

// Wallet is the home's embedded wallet: the lab identity and the coin pool.
func (h *Home) Wallet() *bwallet.Embedded { return h.wallet }

// Signer is the wallet as a bwallet.Signer, for the producer's Payer.
func (h *Home) Signer() *bwallet.Signer { return h.wallet.Signer() }

// Trees is a copy of every tree record, in minting order.
func (h *Home) Trees() []TreeRecord { return slices.Clone(h.st.Trees) }

// Tree returns the record for txid.
func (h *Home) tree(txid string) (*TreeRecord, bool) {
	for i := range h.st.Trees {
		if h.st.Trees[i].Txid == txid {
			return &h.st.Trees[i], true
		}
	}
	return nil, false
}

func (h *Home) load() error {
	raw, err := os.ReadFile(filepath.Join(h.dir, stateFile))
	if errors.Is(err, fs.ErrNotExist) {
		h.st = state{Version: stateVersion}
		return nil
	}
	if err != nil {
		return err
	}
	var st state
	if err := json.Unmarshal(raw, &st); err != nil {
		return fmt.Errorf("realtree: %s: %w", stateFile, err)
	}
	if st.Version < stateVersion || st.Version > stateVersionTopic {
		return fmt.Errorf("realtree: %s: version %d, want %d to %d", stateFile, st.Version, stateVersion, stateVersionTopic)
	}
	if st.StampFile {
		if err := loadStamps(filepath.Join(h.dir, stampFile), st.Trees); err != nil {
			return err
		}
	}
	h.st = st
	return nil
}

// stampState is stampFile's content: the reserved count of each sheet, by
// its txid.
type stampState struct {
	Version  int            `json:"version"`
	Reserved map[string]int `json:"reserved"`
}

// loadStamps raises each sheet's reserved count to what the stamp file
// holds. A home that says it keeps one and has none is refused: the stamps
// it handed out are not known. So is one whose stamp file holds less for a
// sheet than the state file: the stamp file is written first and lowered
// last, so that is not this home's own file as it was left (a copy from a
// backup, an edit). An old copy that still holds as much as the state file
// cannot be told from the true one.
func loadStamps(path string, trees []TreeRecord) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("realtree: the home keeps its stamp reservations in %s and it cannot be read: %w", stampFile, err)
	}
	var ss stampState
	if err := json.Unmarshal(raw, &ss); err != nil {
		return fmt.Errorf("realtree: %s: %w", stampFile, err)
	}
	if ss.Version != stampFileVersion {
		return fmt.Errorf("realtree: %s: version %d, want %d", stampFile, ss.Version, stampFileVersion)
	}
	for i := range trees {
		r := &trees[i]
		if r.SheetKey == "" {
			continue
		}
		n := ss.Reserved[r.Txid]
		if n < r.Reserved {
			return fmt.Errorf("realtree: %s holds %d reserved stamps for sheet %s and %s holds %d: it is not this home's own stamp file, and the stamps handed out are not known", stampFile, n, r.Txid, stateFile, r.Reserved)
		}
		r.Reserved = min(n, r.Outputs)
	}
	return nil
}

// saveStamps writes the sheets' reserved counts to the stamp file, and on
// the home's first use of it says so in the state file, after the stamp
// file is on disk.
func (h *Home) saveStamps() error {
	ss := stampState{Version: stampFileVersion, Reserved: map[string]int{}}
	for i := range h.st.Trees {
		if r := &h.st.Trees[i]; r.SheetKey != "" && r.Reserved > 0 {
			ss.Reserved[r.Txid] = r.Reserved
		}
	}
	raw, err := json.Marshal(&ss)
	if err != nil {
		return err
	}
	if err := writeAtomic(filepath.Join(h.dir, stampFile), append(raw, '\n'), 0o600); err != nil {
		return err
	}
	if h.st.StampFile {
		return nil
	}
	h.st.StampFile = true
	if err := h.save(); err != nil {
		h.st.StampFile = false
		return err
	}
	return nil
}

func (h *Home) save() error {
	// The version says what the file holds, so that a build from before a
	// field refuses the file where it would otherwise drop the field on its
	// next save: a sheet's key (and then spend the sheet as a tree), or a
	// wallet payment that is waiting (and then pay again).
	h.st.Version = stateVersion
	for i := range h.st.Trees {
		if h.st.Trees[i].SheetKey != "" {
			h.st.Version = stateVersionSheets
			break
		}
	}
	if len(h.st.PendingFunds) > 0 {
		h.st.Version = stateVersionPending
	}
	if h.st.StampFile {
		h.st.Version = stateVersionStampFile
	}
	if h.st.Registration != nil {
		h.st.Version = stateVersionRegistration
	}
	for i := range h.st.Trees {
		if h.st.Trees[i].Interest {
			h.st.Version = stateVersionTopic
			break
		}
	}
	raw, err := json.MarshalIndent(&h.st, "", "  ")
	if err != nil {
		return err
	}
	return writeAtomic(filepath.Join(h.dir, stateFile), append(raw, '\n'), 0o600)
}

// writeAtomic writes data to a temporary file beside path, syncs it and
// renames it over path, so a reader (or a crash) sees the old file or the
// new one, never half of one.
func writeAtomic(path string, data []byte, perm os.FileMode) (err error) {
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer func() {
		if err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
		}
	}()
	if err = f.Chmod(perm); err != nil {
		return err
	}
	if _, err = f.Write(data); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmp, path); err != nil {
		return err
	}
	// The rename is durable once its directory is: without this a power
	// loss could bring the old file back, and with it a reservation of
	// stamps already handed out.
	d, derr := os.Open(filepath.Dir(path))
	if derr != nil {
		return derr
	}
	derr = d.Sync()
	if cerr := d.Close(); derr == nil {
		derr = cerr
	}
	return derr
}
