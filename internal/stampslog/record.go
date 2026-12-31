package stampslog

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"sync"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/lightwebinc/bcommon/postage"
)

// minedFile is the second file's name beside the record.
const minedFile = ".mined"

// markKeep is how many blocks below the record's floor a sheet's first
// height is still kept: about thirty days.
const markKeep = 30 * 144

// Record is a record of stamps used that a reorg cannot make forget one.
//
// postage.Log drops a stamp by the height its sheet had when the stamp was
// used. A reorg can put the sheet in a later block, and the sheet is then
// young again after the record of its stamps is dropped. So a second small
// file beside the record holds, once for each sheet, the height the sheet
// had when a stamp of it was first recorded. Every later stamp of the sheet
// is recorded at that height or above, and once the floor has passed it, the
// whole sheet is refused as too old, at whatever height it now lies. A sheet
// no stamp of which was used here is not touched by any of it.
//
// The sheets' heights are kept for thirty days of blocks after the floor has
// passed them.
type Record struct {
	*postage.Log
	path string
	// mu makes the look at a sheet's first height and the record of its
	// stamp one step beside a prune.
	mu     sync.Mutex
	mined  *postage.Log
	failed error // the first failure of either file
	say    func(string)
}

// Open opens the record at path, creating it when it is not there, and the
// file of the sheets' heights beside it (path with ".mined" appended). A
// sheet the record knows and that file does not, as after an upgrade, is
// taken from the record; the heights of sheets it has dropped are gone.
//
// say, when not nil, is told what the operator must know: at once, that the
// file of heights is missing beside a record that was pruned, and later,
// once, that a file failed. It must not call the Record.
func Open(path string, say func(string)) (*Record, error) {
	if say == nil {
		say = func(string) {}
	}
	l, err := postage.OpenLog(path)
	if err != nil {
		return nil, err
	}
	_, serr := os.Stat(path + minedFile)
	missing := errors.Is(serr, os.ErrNotExist)
	m, err := postage.OpenLog(path + minedFile)
	if err != nil {
		return nil, errors.Join(err, l.Close())
	}
	r := &Record{Log: l, path: path, mined: m, say: say}
	first, err := firstHeights(path)
	for id, h := range first {
		if err != nil {
			break
		}
		if _, ok := r.first(id); !ok {
			if err = r.mark(id, h); errors.Is(err, postage.ErrBelowFloor) {
				err = nil // the record's own floor is above it
			}
		}
	}
	if err == nil {
		err = m.Sync()
	}
	if err != nil {
		return nil, errors.Join(fmt.Errorf("%s: %w", path+minedFile, err), r.Close())
	}
	if missing && l.Floor() > 0 {
		say(fmt.Sprintf("%s was not there, and the record beside it has dropped stamps on sheets mined below height %d: a stamp dropped before now could be taken again if a reorg moved its sheet to a later block", path+minedFile, l.Floor()))
	}
	return r, nil
}

// firstHeights is the lowest height in the record at path of each sheet.
func firstHeights(path string) (map[chainhash.Hash]uint32, error) {
	f, err := os.Open(path) //nolint:gosec // the gateway's own file
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	b := bufio.NewReaderSize(f, 1<<20)
	if _, err := b.Discard(8); err != nil { // the magic OpenLog checked
		return nil, err
	}
	out := map[chainhash.Hash]uint32{}
	for {
		var rec [postage.LogRecordLen]byte
		if _, err := io.ReadFull(b, rec[:]); errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return out, nil
		} else if err != nil {
			return nil, err
		}
		if [36]byte(rec[:36]) == ([36]byte{}) { // the floor
			continue
		}
		id, h := chainhash.Hash(rec[:32]), binary.BigEndian.Uint32(rec[68:])
		if was, ok := out[id]; !ok || h < was {
			out[id] = h
		}
	}
}

// markOf is the outpoint a sheet's height is filed under: no sheet has that
// many outputs.
func markOf(id chainhash.Hash) postage.Outpoint { return postage.NewOutpoint(id, math.MaxUint32) }

func (r *Record) first(id chainhash.Hash) (uint32, bool) {
	h, ok := r.mined.Lookup(markOf(id))
	return binary.BigEndian.Uint32(h[:]), ok
}

func (r *Record) mark(id chainhash.Hash, height uint32) error {
	var h [32]byte
	binary.BigEndian.PutUint32(h[:], height)
	return r.mined.Add(markOf(id), h, height)
}

// ErrFailed is a Record that could not be written: it takes no more stamps.
// Opened again, it reads back what reached the disk.
var ErrFailed = errors.New("the record of stamps used failed, and no batch is taken until a restart")

// fail remembers the first failure of either file. The caller holds mu.
func (r *Record) fail(err error) error {
	if r.failed == nil {
		r.failed = fmt.Errorf("%w: %w", ErrFailed, err)
		r.say(r.failed.Error())
	}
	return r.failed
}

// Add records a carrier accepted on a stamp of a sheet mined at height, as
// postage.Log.Add does, and refuses with postage.ErrBelowFloor every stamp
// of a sheet whose records may have been dropped. After a failure of either
// file it refuses every stamp: what it took would not be kept.
func (r *Record) Add(o postage.Outpoint, carrier [32]byte, height uint32) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failed != nil {
		return r.failed
	}
	floor := r.Floor()
	if height < floor {
		return postage.ErrBelowFloor
	}
	id := chainhash.Hash(o[:32])
	first, ok := r.first(id)
	switch {
	case !ok:
		if err := r.mark(id, height); errors.Is(err, postage.ErrBelowFloor) {
			return err
		} else if err != nil {
			return r.fail(err)
		}
	case first < floor:
		return postage.ErrBelowFloor
	}
	if err := r.Log.Add(o, carrier, max(height, first)); err != nil {
		return r.fail(err)
	}
	return nil
}

// Prune drops the records of stamps on sheets mined below height, as
// postage.Log.Prune does, and long after them the sheets' heights. The
// heights that stand in for what is dropped are on disk before it goes. A
// file that could not be written anew stays as it was, whole and in use, so
// that alone stops nothing: the next Prune tries again. One that cannot be
// opened again is a failure.
func (r *Record) Prune(height uint32) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failed != nil {
		return 0, r.failed
	}
	if err := r.mined.Sync(); err != nil {
		return 0, r.fail(err)
	}
	n, err := r.Log.Prune(height)
	if err == nil && height > markKeep {
		_, err = r.mined.Prune(height - markKeep)
	}
	if errors.Is(err, postage.ErrLogFailed) || r.closed(err) {
		return n, r.fail(err)
	}
	return n, err
}

// closed reports whether a prune failed to open either file again, which
// leaves nothing to write the next stamp to.
func (r *Record) closed(err error) bool {
	var p *os.PathError
	return errors.As(err, &p) && p.Op == "open" && (p.Path == r.path || p.Path == r.path+minedFile)
}

// Sync makes every record added so far durable, the sheets' heights first.
// When those fail the record is written all the same: Open makes a height
// that is missing from it.
func (r *Record) Sync() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := errors.Join(r.mined.Sync(), r.Log.Sync()); err != nil {
		return r.fail(err)
	}
	return r.failed
}

// Close syncs and releases both files.
func (r *Record) Close() error { return errors.Join(r.mined.Close(), r.Log.Close()) }

var _ postage.Seen = (*Record)(nil)
