package members

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"

	"github.com/lightwebinc/borg/borgrec"
	"github.com/lightwebinc/borg/reader"

	"github.com/lightwebinc/bgateway/internal/records"
)

// What is kept on disk: one file a network, holding what borg's reader
// has seen (reader.Memory): the walk last accepted for each organization,
// the highest gseq and epoch seen of each group, and the final answers of
// recovery anchors. It is what stops an older state of a group from being
// believed after a restart.
//
// The rules of what may replace what are borg's: this type keeps a
// reader.MemMemory, hands it everything first, and writes what that then
// holds. The file is written whole, synced and renamed into its place
// (records.Durable) before the call that changed it returns.
const (
	memoryV = 1
	// maxMemory bounds the file.
	maxMemory = 16 << 20
)

// ErrMemory is a memory file that does not read. Nothing is believed below
// a floor that cannot be read until an operator has looked.
var ErrMemory = errors.New("members: the file of what was seen of the group does not read")

type keptWalk struct {
	Spine []string `json:"spine"`
	Steps []string `json:"steps"`
	Tip   string   `json:"tip"`
}

type keptSeen struct {
	Gseq  uint64 `json:"gseq"`
	Epoch uint64 `json:"epoch"`
}

type keptFinal struct {
	By    string `json:"by"`
	Spent bool   `json:"spent"`
}

// kept is the file. Walks are under "hall/origin", groups under
// "hall/origin/group" and finals under the outpoint, each part in hex but
// the hall.
type kept struct {
	V      int                  `json:"v"`
	Walks  map[string]keptWalk  `json:"walks"`
	Groups map[string]keptSeen  `json:"groups"`
	Finals map[string]keptFinal `json:"finals"`
}

// memory is a reader.Memory kept on disk.
type memory struct {
	mu       sync.Mutex
	in       *reader.MemMemory
	path     string
	readOnly bool
	doc      kept
	dirty    bool // the last write failed: the file is behind doc
}

var _ reader.Memory = (*memory)(nil)

func ids(in [][32]byte) []string {
	out := make([]string, len(in))
	for i, id := range in {
		out[i] = hex.EncodeToString(id[:])
	}
	return out
}

func unhex(dst []byte, s string) error {
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != len(dst) {
		return errors.New("a field is not hex of its length")
	}
	copy(dst, b)
	return nil
}

func unids(in []string) ([][32]byte, error) {
	out := make([][32]byte, len(in))
	for i, s := range in {
		if err := unhex(out[i][:], s); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func orgName(hall string, origin [borgrec.OriginLen]byte) string {
	return hall + "/" + hex.EncodeToString(origin[:])
}

// orgOf reads the first two parts of a name.
func orgOf(parts []string) (hall string, origin [borgrec.OriginLen]byte, err error) {
	if borgrec.CheckHall(parts[0]) != nil {
		return "", origin, errors.New("not a hall")
	}
	return parts[0], origin, unhex(origin[:], parts[1])
}

// openMemory reads the file at path, or starts empty when there is none.
// An empty path keeps everything for the life of the process only.
func openMemory(path string, readOnly bool) (*memory, error) {
	m := &memory{in: reader.NewMemMemory(), path: path, readOnly: readOnly,
		doc: kept{V: memoryV, Walks: map[string]keptWalk{}, Groups: map[string]keptSeen{}, Finals: map[string]keptFinal{}}}
	if path == "" {
		return m, nil
	}
	f, err := os.Open(path) //nolint:gosec // the gateway's own file
	if errors.Is(err, os.ErrNotExist) {
		return m, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	b, err := io.ReadAll(io.LimitReader(f, maxMemory+1))
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*memory, error) { return nil, fmt.Errorf("%w: %s: %w", ErrMemory, path, err) }
	if len(b) > maxMemory {
		return fail(errors.New("too large"))
	}
	var doc kept
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil {
		return fail(err)
	}
	if doc.V != memoryV {
		return fail(fmt.Errorf("version %d", doc.V))
	}
	// Everything read goes through borg's memory, as if just seen.
	for name, w := range doc.Walks {
		parts := strings.Split(name, "/")
		if len(parts) != 2 {
			return fail(errors.New("a walk's name"))
		}
		hall, origin, err := orgOf(parts)
		if err != nil {
			return fail(err)
		}
		var h reader.Held
		if h.Spine, err = unids(w.Spine); err != nil {
			return fail(err)
		}
		if h.Steps, err = unids(w.Steps); err != nil {
			return fail(err)
		}
		if err := unhex(h.Tip[:], w.Tip); err != nil {
			return fail(err)
		}
		if err := m.in.Hold(hall, origin, h); err != nil {
			return fail(err)
		}
		m.doc.Walks[name] = w
	}
	for name, s := range doc.Groups {
		parts := strings.Split(name, "/")
		if len(parts) != 3 {
			return fail(errors.New("a group's name"))
		}
		hall, origin, err := orgOf(parts)
		if err != nil {
			return fail(err)
		}
		var id [borgrec.GroupIDLen]byte
		if err := unhex(id[:], parts[2]); err != nil {
			return fail(err)
		}
		if err := m.in.See(hall, origin, id, s.Gseq, s.Epoch); err != nil {
			return fail(err)
		}
		m.doc.Groups[name] = s
	}
	for name, fin := range doc.Finals {
		var o [borgrec.OriginLen]byte
		var by [32]byte
		if err := unhex(o[:], name); err != nil {
			return fail(err)
		}
		if err := unhex(by[:], fin.By); err != nil {
			return fail(err)
		}
		if err := m.in.SetFinal(o, by, fin.Spent); err != nil {
			return fail(err)
		}
		m.doc.Finals[name] = fin
	}
	return m, nil
}

// write puts doc on disk when it changed, or when an earlier write failed.
// The caller holds mu.
func (m *memory) write(changed bool) error {
	if m.path == "" || m.readOnly || (!changed && !m.dirty) {
		return nil
	}
	m.dirty = true
	b, err := json.Marshal(&m.doc)
	if err != nil {
		return err
	}
	if err := records.Durable(m.path, b); err != nil {
		return fmt.Errorf("members: %s: %w", m.path, err)
	}
	m.dirty = false
	return nil
}

// Held implements reader.Memory.
func (m *memory) Held(hall string, origin [borgrec.OriginLen]byte) (reader.Held, bool) {
	return m.in.Held(hall, origin)
}

// Hold implements reader.Memory.
func (m *memory) Hold(hall string, origin [borgrec.OriginLen]byte, h reader.Held) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.in.Hold(hall, origin, h); err != nil {
		return err
	}
	now, _ := m.in.Held(hall, origin)
	name := orgName(hall, origin)
	w := keptWalk{Spine: ids(now.Spine), Steps: ids(now.Steps), Tip: hex.EncodeToString(now.Tip[:])}
	was, ok := m.doc.Walks[name]
	changed := !ok || was.Tip != w.Tip || len(was.Spine) != len(w.Spine) || len(was.Steps) != len(w.Steps)
	m.doc.Walks[name] = w
	return m.write(changed)
}

// Seen implements reader.Memory.
func (m *memory) Seen(hall string, origin [borgrec.OriginLen]byte, group [borgrec.GroupIDLen]byte) (uint64, uint64, bool) {
	return m.in.Seen(hall, origin, group)
}

// See implements reader.Memory.
func (m *memory) See(hall string, origin [borgrec.OriginLen]byte, group [borgrec.GroupIDLen]byte, gseq, epoch uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.in.See(hall, origin, group, gseq, epoch); err != nil {
		return err
	}
	g, e, _ := m.in.Seen(hall, origin, group)
	name := orgName(hall, origin) + "/" + hex.EncodeToString(group[:])
	s := keptSeen{Gseq: g, Epoch: e}
	was, ok := m.doc.Groups[name]
	m.doc.Groups[name] = s
	return m.write(!ok || was != s)
}

// Final implements reader.Memory.
func (m *memory) Final(o [borgrec.OriginLen]byte) ([32]byte, bool, bool) { return m.in.Final(o) }

// SetFinal implements reader.Memory.
func (m *memory) SetFinal(o [borgrec.OriginLen]byte, by [32]byte, spent bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.in.SetFinal(o, by, spent); err != nil {
		return err
	}
	b, s, _ := m.in.Final(o)
	name := hex.EncodeToString(o[:])
	fin := keptFinal{By: hex.EncodeToString(b[:]), Spent: s}
	was, ok := m.doc.Finals[name]
	m.doc.Finals[name] = fin
	return m.write(!ok || was != fin)
}
