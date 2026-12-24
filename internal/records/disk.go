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
	path := s.fileOf(n)
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600) //nolint:gosec // the gateway's own file
	if err != nil {
		return err
	}
	if _, err = f.Write(append(append(line, '\n'), k.proof...)); err == nil {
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
	d, err := os.Open(s.cfg.Dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return d.Sync()
}

// load reads every floor into what is held and returns the carriers kept
// with them, unchecked: the caller checks each as if it had just come. A
// file that does not read fails the start: nothing is taken below a floor
// that cannot be read until an operator has looked. The caller holds mu.
func (s *Source) load() ([][]byte, error) {
	if s.cfg.Dir == "" {
		return nil, nil
	}
	ents, err := os.ReadDir(s.cfg.Dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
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
	return proofs, nil
}
