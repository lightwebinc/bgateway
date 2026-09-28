package flowdesc

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/decred/dcrd/dcrec/secp256k1/v4"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/record"
)

// Version is the only descriptor schema version this package reads.
const Version = 1

// Bounds. The BCA ones equal internal/bca's (which imports this package, so
// they cannot be shared); bca's tests hold them equal.
const (
	// MaxFileSize bounds one descriptor file: one registering transaction at
	// MaxTxBytes, hex encoded, and the rest of the document.
	MaxFileSize = 2*MaxTxBytes + 4<<20
	// MaxStoreBytes bounds every descriptor file of a Store together.
	MaxStoreBytes = 64 << 20
	// MaxFiles bounds the descriptor files of a directory.
	MaxFiles = 1024
	// MaxDirEntries bounds the entries of a descriptor directory, of every
	// kind, that Load reads while looking for descriptors.
	MaxDirEntries = 16 * MaxFiles
	// MaxTrees bounds the funding trees one descriptor lists.
	MaxTrees = 1024
	// MaxRegistrations bounds the registering trees one descriptor carries.
	MaxRegistrations = 8
	// MaxAddresses bounds the certified addresses one descriptor carries:
	// every committed modifier at every collision count, for two
	// registering trees.
	MaxAddresses = 2 * MaxModifiers * (MaxCollisionCount + 1)
	// MaxTxBytes bounds a registering transaction (bca.MaxTxBytes).
	MaxTxBytes = carrier.MaxObjectAuthenticated
	// MaxBUMPBytes bounds a registering transaction's BUMP: MaxBUMPElements
	// elements of at most 9 + 1 + 32 bytes, and the header.
	MaxBUMPBytes = 64 << 10
	// MaxBUMPHeight is log2(Mmax), Mmax = 2^28 (bca.MaxTxProofHeight).
	MaxBUMPHeight = 28
	// MaxBUMPElements bounds the elements of a BUMP.
	MaxBUMPElements = 1024
	// HeaderSize is a block header's length.
	HeaderSize = 80
	// ModifierSize is a BCA modifier's length (bca.ModifierSize).
	ModifierSize = 16
	// MaxModifiers is Nmax (bca.MaxModifiers).
	MaxModifiers = 32
	// MaxModifierProofHeight is log2(Nmax) (bca.MaxModifierProofHeight).
	MaxModifierProofHeight = 5
	// MaxCollisionCount is RFC 3972's limit (bca.MaxCollisionCount).
	MaxCollisionCount = 2
	// PrefixBits is the subnet prefix's length.
	PrefixBits = 64
	// maxDepth bounds JSON nesting; the schema needs 5.
	maxDepth = 8
)

// ErrDescriptor wraps every refusal of this package.
var ErrDescriptor = errors.New("flowdesc: invalid flow descriptor")

// Descriptor is one publisher's flow descriptor.
type Descriptor struct {
	// Publisher is the compressed identity key.
	Publisher [33]byte
	// Topic is the flow's topic (tm_bgw_<network>).
	Topic string
	// Trees are the funding trees' txids.
	Trees []chainhash.Hash
	// Registrations are the registering trees the addresses are certified
	// under; each is one of Trees.
	Registrations []Registration
	// Addresses are the certified inner source addresses.
	Addresses []Address
}

// Registration is one registering tree's material.
type Registration struct {
	// Txid is SHA-256d of Tx (computed, not carried).
	Txid chainhash.Hash
	// Tx is the raw registering transaction.
	Tx []byte
	// Header is the 80-byte header of the block that mined Tx.
	Header []byte
	// BUMP is Tx's Merkle path in that block.
	BUMP *transaction.MerklePath
}

// ModifierProof is a modifier's RFC 6962 inclusion proof in the committed
// modifier tree (the shape of bca.ModifierProof).
type ModifierProof struct {
	Index uint8
	Size  uint8
	Path  [][32]byte
}

// Address is one certified inner source address and its BCA parameters.
type Address struct {
	// Addr is the IPv6 address.
	Addr netip.Addr
	// Prefix is its subnet prefix, a /64 holding Addr.
	Prefix netip.Prefix
	// Registration is the txid of the registering tree it is certified
	// under, one of the descriptor's Registrations.
	Registration chainhash.Hash
	// Modifier is the committed modifier in use.
	Modifier [ModifierSize]byte
	// CollisionCount is 0, 1 or 2.
	CollisionCount uint8
	// ModifierProof is Modifier's inclusion proof.
	ModifierProof ModifierProof
}

// PrefixBytes is the /64 as the eight bytes BCA hashes.
func (a *Address) PrefixBytes() [8]byte {
	b := a.Prefix.Addr().As16()
	return [8]byte(b[:8])
}

// Registration returns the registration whose txid is txid.
func (d *Descriptor) Registration(txid chainhash.Hash) (*Registration, bool) {
	for i := range d.Registrations {
		if d.Registrations[i].Txid == txid {
			return &d.Registrations[i], true
		}
	}
	return nil, false
}

// The wire form. Every key is ASCII lowercase letters and underscores;
// decode refuses any other spelling (see schemaKey).
type wireDescriptor struct {
	Version       int                `json:"version"`
	Publisher     string             `json:"publisher"`
	Topic         string             `json:"topic"`
	Trees         []string           `json:"trees"`
	Registrations []wireRegistration `json:"registrations"`
	Addresses     []wireAddress      `json:"addresses"`
}

type wireRegistration struct {
	Tx     string `json:"tx"`
	Header string `json:"header"`
	BUMP   string `json:"bump"`
}

type wireAddress struct {
	Address        string            `json:"address"`
	Prefix         string            `json:"prefix"`
	Registration   string            `json:"registration"`
	Modifier       string            `json:"modifier"`
	CollisionCount int               `json:"collision_count"`
	ModifierProof  wireModifierProof `json:"modifier_proof"`
}

type wireModifierProof struct {
	Index int      `json:"index"`
	Size  int      `json:"size"`
	Path  []string `json:"path"`
}

func refuse(format string, a ...any) error {
	return fmt.Errorf("%w: %s", ErrDescriptor, fmt.Sprintf(format, a...))
}

// decodeHex decodes s, whose decoded length must be exactly want (or, with
// want negative, at most -want), checking the length before decoding.
func decodeHex(field, s string, want int) ([]byte, error) {
	if len(s)%2 != 0 {
		return nil, refuse("%s: odd hex length", field)
	}
	n := len(s) / 2
	if want >= 0 && n != want {
		return nil, refuse("%s: %d bytes, want %d", field, n, want)
	}
	if want < 0 && n > -want {
		return nil, refuse("%s: %d bytes exceeds %d", field, n, -want)
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return nil, refuse("%s: %v", field, err)
	}
	return b, nil
}

func decodeTxid(field, s string) (chainhash.Hash, error) {
	if len(s) != 2*chainhash.HashSize {
		return chainhash.Hash{}, refuse("%s: txid is not %d hex characters", field, 2*chainhash.HashSize)
	}
	h, err := chainhash.NewHashFromHex(s)
	if err != nil {
		return chainhash.Hash{}, refuse("%s: %v", field, err)
	}
	return *h, nil
}

// schemaKey reports whether k is spelled only with the bytes the schema's
// keys use: ASCII lowercase letters and underscore. encoding/json matches a
// key to a field by Unicode simple case folding, so "Topic", and also
// "publi\u017fher" (U+017F folds to 's') or "\u212aey" (U+212A folds to 'k'),
// would each reach a field under a spelling that is not its tag; with every
// tag in this alphabet, a key in it either is a tag exactly or is unknown
// (and DisallowUnknownFields refuses it).
func schemaKey(k string) bool {
	if k == "" {
		return false
	}
	for i := 0; i < len(k); i++ {
		if c := k[i]; (c < 'a' || c > 'z') && c != '_' {
			return false
		}
	}
	return true
}

// checkKeys walks the document's tokens before it is decoded: it refuses
// duplicate keys, keys outside the schema's alphabet (see schemaKey; this
// covers every spelling encoding/json would fold onto a field, so two keys
// can never reach one field and leave the last value), null values
// (encoding/json would leave the field at its zero value), nesting beyond
// maxDepth, and trailing data.
func checkKeys(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	type frame struct {
		obj       bool
		expectKey bool
		keys      map[string]struct{}
	}
	var stack []*frame
	done := false
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return refuse("%v", err)
		}
		if done {
			return refuse("trailing data after the document")
		}
		var top *frame
		if len(stack) > 0 {
			top = stack[len(stack)-1]
		}
		if d, ok := tok.(json.Delim); ok {
			switch d {
			case '{', '[':
				if len(stack) >= maxDepth {
					return refuse("nesting deeper than %d", maxDepth)
				}
				if top != nil && top.obj {
					top.expectKey = true
				}
				f := &frame{obj: d == '{', expectKey: d == '{'}
				if f.obj {
					f.keys = map[string]struct{}{}
				}
				stack = append(stack, f)
			default:
				stack = stack[:len(stack)-1]
				done = len(stack) == 0
			}
			continue
		}
		if top == nil {
			return refuse("the document is not an object")
		}
		if tok == nil {
			return refuse("null value")
		}
		if top.obj && top.expectKey {
			k, _ := tok.(string)
			if !schemaKey(k) {
				return refuse("key %q is not lowercase ASCII letters and underscores", k)
			}
			if _, dup := top.keys[k]; dup {
				return refuse("duplicate key %q", k)
			}
			top.keys[k] = struct{}{}
			top.expectKey = false
			continue
		}
		if top.obj {
			top.expectKey = true
		}
	}
	if !done {
		return refuse("empty or unterminated document")
	}
	return nil
}

// Parse reads one descriptor document.
func Parse(data []byte) (*Descriptor, error) {
	if len(data) > MaxFileSize {
		return nil, refuse("document of %d bytes exceeds %d", len(data), MaxFileSize)
	}
	if err := checkKeys(data); err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var w wireDescriptor
	if err := dec.Decode(&w); err != nil {
		return nil, refuse("%v", err)
	}
	return fromWire(&w)
}

func fromWire(w *wireDescriptor) (*Descriptor, error) {
	if w.Version != Version {
		return nil, refuse("version %d, want %d", w.Version, Version)
	}
	d := &Descriptor{}
	pk, err := decodeHex("publisher", w.Publisher, 33)
	if err != nil {
		return nil, err
	}
	if pk[0] != 0x02 && pk[0] != 0x03 {
		return nil, refuse("publisher: not a compressed key")
	}
	if _, err := secp256k1.ParsePubKey(pk); err != nil {
		return nil, refuse("publisher: %v", err)
	}
	d.Publisher = [33]byte(pk)
	if w.Topic == "" || len(w.Topic) > record.MaxTopicLen {
		return nil, refuse("topic %q: 1 to %d bytes", w.Topic, record.MaxTopicLen)
	}
	d.Topic = w.Topic

	if len(w.Trees) < 1 || len(w.Trees) > MaxTrees {
		return nil, refuse("%d trees, want 1 to %d", len(w.Trees), MaxTrees)
	}
	trees := make(map[chainhash.Hash]struct{}, len(w.Trees))
	d.Trees = make([]chainhash.Hash, 0, len(w.Trees))
	for i, s := range w.Trees {
		h, err := decodeTxid(fmt.Sprintf("trees[%d]", i), s)
		if err != nil {
			return nil, err
		}
		if _, dup := trees[h]; dup {
			return nil, refuse("trees[%d]: %s listed twice", i, h)
		}
		trees[h] = struct{}{}
		d.Trees = append(d.Trees, h)
	}

	if len(w.Registrations) > MaxRegistrations {
		return nil, refuse("%d registrations exceed %d", len(w.Registrations), MaxRegistrations)
	}
	d.Registrations = make([]Registration, 0, len(w.Registrations))
	regs := make(map[chainhash.Hash]struct{}, len(w.Registrations))
	for i := range w.Registrations {
		r, err := registrationFromWire(fmt.Sprintf("registrations[%d]", i), &w.Registrations[i])
		if err != nil {
			return nil, err
		}
		if _, ok := trees[r.Txid]; !ok {
			return nil, refuse("registrations[%d]: tree %s is not one of the descriptor's trees", i, r.Txid)
		}
		if _, dup := regs[r.Txid]; dup {
			return nil, refuse("registrations[%d]: tree %s carried twice", i, r.Txid)
		}
		regs[r.Txid] = struct{}{}
		d.Registrations = append(d.Registrations, *r)
	}

	if len(w.Addresses) > MaxAddresses {
		return nil, refuse("%d addresses exceed %d", len(w.Addresses), MaxAddresses)
	}
	d.Addresses = make([]Address, 0, len(w.Addresses))
	type use struct {
		reg chainhash.Hash
		mod [ModifierSize]byte
		cc  uint8
	}
	addrs := make(map[netip.Addr]struct{}, len(w.Addresses))
	uses := make(map[use]struct{}, len(w.Addresses))
	for i := range w.Addresses {
		field := fmt.Sprintf("addresses[%d]", i)
		a, err := addressFromWire(field, &w.Addresses[i])
		if err != nil {
			return nil, err
		}
		if _, ok := regs[a.Registration]; !ok {
			return nil, refuse("%s: registration %s is not carried", field, a.Registration)
		}
		if _, dup := addrs[a.Addr]; dup {
			return nil, refuse("%s: %s listed twice", field, a.Addr)
		}
		u := use{a.Registration, a.Modifier, a.CollisionCount}
		if _, dup := uses[u]; dup {
			return nil, refuse("%s: modifier and collision count already used under this registration", field)
		}
		addrs[a.Addr], uses[u] = struct{}{}, struct{}{}
		d.Addresses = append(d.Addresses, *a)
	}
	return d, nil
}

// checkBUMPHead reads a BUMP's leading block height varint and tree height
// byte, refusing a height above MaxBUMPHeight before go-sdk sizes anything
// from it.
func checkBUMPHead(b []byte) error {
	if len(b) < 2 {
		return errors.New("truncated")
	}
	n := 1
	switch b[0] {
	case 0xfd:
		n = 3
	case 0xfe:
		n = 5
	case 0xff:
		n = 9
	}
	if len(b) <= n {
		return errors.New("truncated")
	}
	if h := b[n]; h == 0 || h > MaxBUMPHeight {
		return fmt.Errorf("tree height %d, want 1 to %d", h, MaxBUMPHeight)
	}
	return nil
}

func registrationFromWire(field string, w *wireRegistration) (_ *Registration, err error) {
	r := &Registration{}
	if r.Tx, err = decodeHex(field+".tx", w.Tx, -MaxTxBytes); err != nil {
		return nil, err
	}
	if len(r.Tx) == 0 {
		return nil, refuse("%s.tx: empty", field)
	}
	r.Txid = chainhash.DoubleHashH(r.Tx)
	if r.Header, err = decodeHex(field+".header", w.Header, HeaderSize); err != nil {
		return nil, err
	}
	raw, err := decodeHex(field+".bump", w.BUMP, -MaxBUMPBytes)
	if err != nil {
		return nil, err
	}
	if err := checkBUMPHead(raw); err != nil {
		return nil, refuse("%s.bump: %v", field, err)
	}
	if r.BUMP, err = parseBUMP(raw); err != nil {
		return nil, refuse("%s.bump: %v", field, err)
	}
	if !bytes.Equal(r.BUMP.Bytes(), raw) {
		return nil, refuse("%s.bump: does not re-encode to the bytes given (trailing or non-canonical data)", field)
	}
	n, found := 0, false
	for _, level := range r.BUMP.Path {
		n += len(level)
	}
	if n > MaxBUMPElements {
		return nil, refuse("%s.bump: %d elements exceed %d", field, n, MaxBUMPElements)
	}
	if len(r.BUMP.Path) > 0 {
		for _, e := range r.BUMP.Path[0] {
			if e != nil && e.Hash != nil && *e.Hash == r.Txid {
				found = true
				break
			}
		}
	}
	if !found {
		return nil, refuse("%s.bump: does not name the transaction %s at level 0", field, r.Txid)
	}
	return r, nil
}

// parseBUMP is go-sdk's parser under a recover, as a second layer behind the
// length and height checks.
func parseBUMP(b []byte) (mp *transaction.MerklePath, err error) {
	defer func() {
		if r := recover(); r != nil {
			mp, err = nil, fmt.Errorf("parse: %v", r)
		}
	}()
	return transaction.NewMerklePathFromBinary(b)
}

func addressFromWire(field string, w *wireAddress) (*Address, error) {
	a := &Address{}
	var err error
	if len(w.Address) > 64 {
		return nil, refuse("%s.address: too long", field)
	}
	if a.Addr, err = netip.ParseAddr(w.Address); err != nil {
		return nil, refuse("%s.address: %v", field, err)
	}
	if !a.Addr.Is6() || a.Addr.Is4In6() || a.Addr.Zone() != "" {
		return nil, refuse("%s.address: %s is not a plain IPv6 address", field, a.Addr)
	}
	if len(w.Prefix) > 64 {
		return nil, refuse("%s.prefix: too long", field)
	}
	if a.Prefix, err = netip.ParsePrefix(w.Prefix); err != nil {
		return nil, refuse("%s.prefix: %v", field, err)
	}
	if !a.Prefix.Addr().Is6() || a.Prefix.Addr().Is4In6() || a.Prefix.Bits() != PrefixBits || a.Prefix.Masked() != a.Prefix {
		return nil, refuse("%s.prefix: %s is not an IPv6 /%d with no host bits", field, a.Prefix, PrefixBits)
	}
	if !a.Prefix.Contains(a.Addr) {
		return nil, refuse("%s: %s is not under %s", field, a.Addr, a.Prefix)
	}
	if a.Registration, err = decodeTxid(field+".registration", w.Registration); err != nil {
		return nil, err
	}
	mod, err := decodeHex(field+".modifier", w.Modifier, ModifierSize)
	if err != nil {
		return nil, err
	}
	a.Modifier = [ModifierSize]byte(mod)
	if w.CollisionCount < 0 || w.CollisionCount > MaxCollisionCount {
		return nil, refuse("%s.collision_count: %d, want 0 to %d", field, w.CollisionCount, MaxCollisionCount)
	}
	a.CollisionCount = uint8(w.CollisionCount)
	p := &w.ModifierProof
	if p.Size < 1 || p.Size > MaxModifiers || p.Index < 0 || p.Index >= p.Size {
		return nil, refuse("%s.modifier_proof: index %d of size %d", field, p.Index, p.Size)
	}
	if len(p.Path) > MaxModifierProofHeight {
		return nil, refuse("%s.modifier_proof: path of %d exceeds %d", field, len(p.Path), MaxModifierProofHeight)
	}
	a.ModifierProof = ModifierProof{Index: uint8(p.Index), Size: uint8(p.Size), Path: make([][32]byte, len(p.Path))}
	for i, s := range p.Path {
		b, err := decodeHex(fmt.Sprintf("%s.modifier_proof.path[%d]", field, i), s, 32)
		if err != nil {
			return nil, err
		}
		a.ModifierProof.Path[i] = [32]byte(b)
	}
	return a, nil
}

// Encode writes d in the wire form Parse reads. It checks d by parsing the
// result, so what it returns is a document Parse accepts.
func Encode(d *Descriptor) ([]byte, error) {
	if d == nil {
		return nil, refuse("nil descriptor")
	}
	w := wireDescriptor{
		Version:       Version,
		Publisher:     hex.EncodeToString(d.Publisher[:]),
		Topic:         d.Topic,
		Trees:         make([]string, len(d.Trees)),
		Registrations: make([]wireRegistration, len(d.Registrations)),
		Addresses:     make([]wireAddress, len(d.Addresses)),
	}
	for i, t := range d.Trees {
		w.Trees[i] = t.String()
	}
	for i, r := range d.Registrations {
		if r.BUMP == nil {
			return nil, refuse("registrations[%d]: no BUMP", i)
		}
		w.Registrations[i] = wireRegistration{Tx: hex.EncodeToString(r.Tx), Header: hex.EncodeToString(r.Header), BUMP: hex.EncodeToString(r.BUMP.Bytes())}
	}
	for i, a := range d.Addresses {
		wa := wireAddress{
			Address:        a.Addr.String(),
			Prefix:         a.Prefix.String(),
			Registration:   a.Registration.String(),
			Modifier:       hex.EncodeToString(a.Modifier[:]),
			CollisionCount: int(a.CollisionCount),
			ModifierProof:  wireModifierProof{Index: int(a.ModifierProof.Index), Size: int(a.ModifierProof.Size), Path: make([]string, len(a.ModifierProof.Path))},
		}
		for j, p := range a.ModifierProof.Path {
			wa.ModifierProof.Path[j] = hex.EncodeToString(p[:])
		}
		w.Addresses[i] = wa
	}
	out, err := json.MarshalIndent(&w, "", "  ")
	if err != nil {
		return nil, refuse("%v", err)
	}
	if _, err := Parse(out); err != nil {
		return nil, err
	}
	return append(out, '\n'), nil
}

// readBounded reads path, refusing it when it holds more than limit bytes,
// without reading more than limit+1. It refuses anything but a regular file
// before opening it: opening a FIFO for reading blocks until a writer
// appears, which would hang the caller rather than refuse. The check after
// opening covers a path replaced between the two.
func readBounded(path string, limit int64) ([]byte, error) {
	if fi, err := os.Stat(path); err != nil {
		return nil, err
	} else if !fi.Mode().IsRegular() {
		return nil, refuse("%s is not a regular file", path)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if fi, err := f.Stat(); err != nil {
		return nil, err
	} else if !fi.Mode().IsRegular() {
		return nil, refuse("%s is not a regular file", path)
	} else if fi.Size() > limit {
		return nil, refuse("%s: %d bytes exceeds %d", path, fi.Size(), limit)
	}
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(io.LimitReader(f, limit+1)); err != nil {
		return nil, err
	}
	if int64(buf.Len()) > limit {
		return nil, refuse("%s exceeds %d bytes", path, limit)
	}
	return buf.Bytes(), nil
}

// LoadFile reads one descriptor file.
func LoadFile(path string) (*Descriptor, error) {
	b, err := readBounded(path, MaxFileSize)
	if err != nil {
		return nil, err
	}
	d, err := Parse(b)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return d, nil
}

// Store is a set of descriptors, at most one per publisher and topic. It is
// read only once built and safe for concurrent use.
type Store struct {
	all   []*Descriptor
	byPub map[[33]byte][]*Descriptor
}

// NewStore holds ds, refusing two descriptors for one publisher and topic.
func NewStore(ds ...*Descriptor) (*Store, error) {
	s := &Store{byPub: map[[33]byte][]*Descriptor{}}
	for _, d := range ds {
		if d == nil {
			return nil, refuse("nil descriptor")
		}
		for _, o := range s.byPub[d.Publisher] {
			if o.Topic == d.Topic {
				return nil, refuse("two descriptors for publisher %x topic %q", d.Publisher, d.Topic)
			}
		}
		s.all = append(s.all, d)
		s.byPub[d.Publisher] = append(s.byPub[d.Publisher], d)
	}
	return s, nil
}

// readDirNames returns the names of path's entries that may be descriptors
// (not starting with ".", ending in ".json", not a directory), sorted. It
// reads the directory in chunks and refuses one of more than MaxDirEntries
// entries, or of more than MaxFiles candidate names, before reading the rest.
func readDirNames(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var names []string
	seen := 0
	for {
		chunk, err := f.ReadDir(dirChunk)
		seen += len(chunk)
		if seen > MaxDirEntries {
			return nil, refuse("%s holds more than %d entries", path, MaxDirEntries)
		}
		for _, e := range chunk {
			name := e.Name()
			if strings.HasPrefix(name, ".") || !strings.HasSuffix(name, ".json") || e.IsDir() {
				continue
			}
			if len(names) >= MaxFiles {
				return nil, refuse("%s holds more than %d descriptors", path, MaxFiles)
			}
			names = append(names, name)
		}
		if err == io.EOF || (err == nil && len(chunk) == 0) {
			break
		}
		if err != nil {
			return nil, err
		}
	}
	sort.Strings(names)
	return names, nil
}

// dirChunk is how many directory entries readDirNames reads at a time.
const dirChunk = 256

// Load reads a descriptor file, or every *.json regular file directly in a
// directory (names starting with "." skipped, subdirectories not read, in
// name order), into a Store. A directory of more than MaxDirEntries entries,
// more than MaxFiles descriptors, or more than MaxStoreBytes of descriptors
// together, is refused before the excess is read. Anything but a regular
// file or a directory (a FIFO, a device) is refused without being opened.
func Load(path string) (*Store, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !fi.IsDir() {
		if !fi.Mode().IsRegular() {
			return nil, refuse("%s is not a regular file or a directory", path)
		}
		d, err := LoadFile(path)
		if err != nil {
			return nil, err
		}
		return NewStore(d)
	}
	names, err := readDirNames(path)
	if err != nil {
		return nil, err
	}
	var ds []*Descriptor
	var total int64
	for _, name := range names {
		p := filepath.Join(path, name)
		st, err := os.Stat(p)
		if err != nil {
			return nil, err
		}
		if !st.Mode().IsRegular() {
			continue
		}
		if total += st.Size(); total > MaxStoreBytes {
			return nil, refuse("%s: descriptors exceed %d bytes together", path, MaxStoreBytes)
		}
		d, err := LoadFile(p)
		if err != nil {
			return nil, err
		}
		ds = append(ds, d)
	}
	if len(ds) == 0 {
		return nil, refuse("%s holds no *.json descriptor", path)
	}
	return NewStore(ds...)
}

// Publisher returns the publisher's descriptors (nil when none).
func (s *Store) Publisher(pub [33]byte) []*Descriptor { return s.byPub[pub] }

// Descriptors returns every descriptor, in load order.
func (s *Store) Descriptors() []*Descriptor { return s.all }

// Len is the number of descriptors.
func (s *Store) Len() int { return len(s.all) }
