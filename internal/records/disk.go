package records

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/lightwebinc/bvpc/vrec"
)

// What is kept on disk: one file a record name, in the network's own
// directory. Its first line says the name, the highest sequence taken for
// it and the hash of that record (the floor); the bytes after it are the
// record's carrier while the record is in force, and none once the name
// was withdrawn or the record expired. A file is written whole beside its
// place, synced, and renamed into it.
//
// The floors are what stops a record that was withdrawn or replaced from
// being taken again, and a directory can be deleted. So the first time a
// floor is kept a marker is written outside the directory (Config.Marker),
// and a start that finds the marker and no floor fails (ErrFloorsGone)
// until the operator says, for one start, to begin without them. The
// marker tells of a directory that is gone or empty, not of one file that
// is missing from it.
const (
	fileSuffix = ".rec"
	fileV      = 1
	// maxHead bounds a file's first line.
	maxHead = 1024
)

// head is a file's first line.
type head struct {
	V         int    `json:"v"`
	Network   string `json:"network"`
	Kind      uint8  `json:"kind"`
	Subject   string `json:"subject,omitempty"`
	Authority uint8  `json:"authority,omitempty"`
	Peer      string `json:"peer,omitempty"`
	Sequence  uint64 `json:"sequence"`
	Hash      string `json:"hash"`
}

func headOf(n vrec.Name, h vrec.Held) head {
	out := head{V: fileV, Network: hex.EncodeToString(n.Network[:]), Kind: n.Kind, Authority: n.Authority,
		Sequence: h.Sequence, Hash: hex.EncodeToString(h.Hash[:])}
	if n.Subject != ([33]byte{}) {
		out.Subject = hex.EncodeToString(n.Subject[:])
	}
	if n.Peer != ([32]byte{}) {
		out.Peer = hex.EncodeToString(n.Peer[:])
	}
	return out
}

func fixed(dst []byte, s string) error {
	if s == "" {
		return nil
	}
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != len(dst) {
		return errors.New("a field is not hex of its length")
	}
	copy(dst, b)
	return nil
}

func (h *head) read() (n vrec.Name, held vrec.Held, err error) {
	if h.V != fileV {
		return n, held, fmt.Errorf("version %d", h.V)
	}
	if h.Network == "" || h.Hash == "" || h.Sequence == 0 {
		return n, held, errors.New("no network, hash or sequence")
	}
	n.Kind, n.Authority, held.Sequence = h.Kind, h.Authority, h.Sequence
	for _, f := range []struct {
		dst []byte
		s   string
	}{{n.Network[:], h.Network}, {n.Subject[:], h.Subject}, {n.Peer[:], h.Peer}, {held.Hash[:], h.Hash}} {
		if err := fixed(f.dst, f.s); err != nil {
			return n, held, err
		}
	}
	return n, held, nil
}

// fileOf is the file a name is kept in.
func (s *Source) fileOf(n vrec.Name) string {
	sum := sha256.New()
	sum.Write(n.Network[:])
	sum.Write([]byte{n.Kind, n.Authority})
	sum.Write(n.Subject[:])
	sum.Write(n.Peer[:])
	return filepath.Join(s.cfg.Dir, hex.EncodeToString(sum.Sum(nil)[:16])+fileSuffix)
}

// keep writes what is held for a name. The caller holds mu.
func (s *Source) keep(n vrec.Name) error {
	if s.cfg.Dir == "" || s.cfg.ReadOnly {
		return nil
	}
	k := s.names[n]
	if k == nil {
		return nil
	}
	line, err := json.Marshal(headOf(n, k.Held))
	if err != nil {
		return err
	}
	if err := os.MkdirAll(s.cfg.Dir, 0o700); err != nil {
		return err
	}
	if !s.marked && s.cfg.Marker != "" {
		// The marker goes first: a floor is never on disk without it.
		if err := Durable(s.cfg.Marker, []byte(markerText)); err != nil {
			return err
		}
		s.marked = true
	}
	return Durable(s.fileOf(n), append(append(line, '\n'), k.proof...))
}

// markerText is what the marker says to whoever opens it.
const markerText = "This gateway keeps a floor for every record name of this network in the directory \"records\" beside this file.\n" +
	"Do not delete this file. If that directory is lost, see \"records.reset_floors\" in the gateway's documentation.\n"

// Durable writes a file whole beside its place, syncs it, renames it into
// its place and syncs the directory.
func Durable(path string, b []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600) //nolint:gosec // the gateway's own file
	if err != nil {
		return err
	}
	if _, err = f.Write(b); err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return d.Sync()
}

// Start is what a start makes of floors kept on disk and their marker.
type Start uint8

// The verdicts of JudgeStart.
const (
	// StartOK: floors were read, or none were ever kept.
	StartOK Start = iota
	// StartGone: the marker says floors were kept and none was read.
	StartGone
	// StartReset: as StartGone, and the operator said to begin without.
	StartReset
	// StartResetLeftOn: the operator's word is set while floors are held.
	StartResetLeftOn
)

// JudgeStart judges a start: marked says the marker is on disk, held that
// floors were read, reset that the operator said, for one start, to begin
// without them. It is the one rule for everything this gateway keeps a
// floor of.
func JudgeStart(marked, held, reset bool) Start {
	switch {
	case held && reset:
		return StartResetLeftOn
	case held || !marked:
		return StartOK
	case reset:
		return StartReset
	}
	return StartGone
}

// Marked reports whether a marker is on disk.
func Marked(path string) (bool, error) {
	switch _, err := os.Stat(path); {
	case err == nil:
		return true, nil
	case errors.Is(err, os.ErrNotExist):
		return false, nil
	default:
		return false, err
	}
}

// ErrResetLeftOn is a start with "records.reset_floors" set while floors
// are on disk.
var ErrResetLeftOn = errors.New("records: reset_floors left on")

// gone judges a start that read no floor: with the marker on disk floors
// were kept and are gone, and the start fails unless the operator has said
// to begin without them. The caller holds mu.
func (s *Source) gone() error {
	switch JudgeStart(s.marked, len(s.names) > 0, s.cfg.ResetFloors) {
	case StartOK:
		return nil
	case StartResetLeftOn:
		// Left on, it would wave through the next loss unseen.
		return fmt.Errorf(`%w: "records.reset_floors" is set and %s holds floors: it is for one start after a loss. Remove it from the configuration`, ErrResetLeftOn, s.cfg.Dir)
	case StartGone:
		return fmt.Errorf(`%w: %s says floors were kept for this network's records, and %s holds none. Without them a record that was withdrawn or replaced can be taken again for as long as it has not expired. Put the directory back from a copy, or, to start without the floors, set "records.reset_floors": true for this network for one start and then remove it`,
			ErrFloorsGone, s.cfg.Marker, s.cfg.Dir)
	case StartReset:
	}
	s.cfg.Logf(`records: THE FLOORS ARE GONE AND "records.reset_floors" IS SET: starting with no floor. A record that was withdrawn or replaced before now can be taken again until it expires. Remove "records.reset_floors" from the configuration`)
	return nil
}

// load reads every floor into what is held and returns the carriers kept
// with them, unchecked: the caller checks each as if it had just come. A
// file that does not read fails the start: nothing is taken below a floor
// that cannot be read until an operator has looked. The caller holds mu.
func (s *Source) load() ([][]byte, error) {
	if s.cfg.Dir == "" {
		return nil, nil
	}
	if s.cfg.Marker != "" {
		var err error
		if s.marked, err = Marked(s.cfg.Marker); err != nil {
			return nil, err
		}
	}
	ents, err := os.ReadDir(s.cfg.Dir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	var proofs [][]byte
	for _, e := range ents {
		if e.IsDir() || !strings.HasSuffix(e.Name(), fileSuffix) {
			continue // a file half written, or not this package's
		}
		path := filepath.Join(s.cfg.Dir, e.Name())
		fail := func(err error) ([][]byte, error) { return nil, fmt.Errorf("%s: %w", path, err) }
		if len(s.names) >= MaxNames {
			return fail(fmt.Errorf("more than %d record names", MaxNames))
		}
		if fi, err := e.Info(); err != nil {
			return fail(err)
		} else if fi.Size() > maxHead+vrec.MaxProof {
			return fail(errors.New("larger than a floor and a record"))
		}
		b, err := os.ReadFile(path) //nolint:gosec // the gateway's own file
		if err != nil {
			return fail(err)
		}
		line, proof, ok := bytes.Cut(b, []byte{'\n'})
		if !ok || len(line) > maxHead {
			return fail(errors.New("no first line"))
		}
		var h head
		dec := json.NewDecoder(bytes.NewReader(line))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&h); err != nil {
			return fail(err)
		}
		n, held, err := h.read()
		if err != nil {
			return fail(err)
		}
		if n.Network != s.cfg.Network {
			return fail(errors.New("another network's record"))
		}
		if path != s.fileOf(n) || s.names[n] != nil {
			return fail(errors.New("not the file of the name it holds"))
		}
		s.names[n] = &kept{Held: held}
		if len(proof) > 0 {
			proofs = append(proofs, proof)
		}
	}
	return proofs, s.gone()
}
