package fabric

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/lightwebinc/bcommon/guard"
	"github.com/lightwebinc/bcommon/postage"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/stamp"
)

// The sheets file lets a router that restarts keep the sheets it checked.
// It is a hint and never an authority: every sheet read from it is checked
// in full again, and so is the publisher it is said to be of. A file that is
// missing, cut short or changed costs sheets, which are shown again, and
// admits nothing.
//
// The file is sheetsMagic, then one entry a sheet, the newest first, so a
// file cut short loses the oldest:
//
//	publisher  33 bytes  the identity the sheet is held for
//	sheet key  16 bytes  what the stamp's key is derived from
//	output      4 bytes  big-endian: one stamp of that publisher's
//	value       8 bytes  big-endian: that stamp's value
//	length      4 bytes  big-endian: the proof's
//	proof                Atomic BEEF of the sheet with its Merkle path
const (
	sheetsMagic = "bgwsheet\x01"
	entryHead   = 33 + record.SheetKeySize + 4 + 8 + 4
	// MaxSheetsFile bounds the file. One publisher's sheets are held to
	// 1/PublisherShare of it, as in memory.
	MaxSheetsFile = 16 << 20
	// loaders is how many sheets are checked at once at a start.
	loaders = 4
)

// ErrSheetsFile is a sheets file that is damaged. What came before the
// damage was read.
var ErrSheetsFile = errors.New("fabric: the sheets file is damaged")

// SaveSheets writes the sheets held to path, replacing it whole, unless
// nothing changed since the last save. Sheets held in nobody's name are not
// written.
func (c *Checker) SaveSheets(path string) error {
	c.saveMu.Lock()
	defer c.saveMu.Unlock()
	list, changes := c.sheets.all()
	if changes == c.saved {
		return nil
	}
	b := []byte(sheetsMagic)
	used := map[[33]byte]int{}
	for _, e := range list {
		if e.by.Publisher == ([33]byte{}) {
			continue
		}
		// What has no room is not serialized. The size held under is that of
		// the proof as it came, so the bound is checked again on what is
		// written.
		room := min(MaxSheetsFile-len(b), MaxSheetsFile/PublisherShare-used[e.by.Publisher]) - entryHead
		if e.size > int64(room) {
			continue
		}
		proof, err := e.s.Proof()
		if err != nil {
			return err
		}
		n := entryHead + len(proof)
		if len(proof) > room {
			continue
		}
		used[e.by.Publisher] += n
		b = append(b, e.by.Publisher[:]...)
		b = append(b, e.by.key[:]...)
		b = binary.BigEndian.AppendUint32(b, e.by.vout)
		b = binary.BigEndian.AppendUint64(b, e.by.value)
		b = binary.BigEndian.AppendUint32(b, uint32(len(proof))) //nolint:gosec // bounded above
		b = append(b, proof...)
	}
	if err := replaceFile(path, b); err != nil {
		return err
	}
	c.saved = changes
	return nil
}

// LoadSheets reads a file SaveSheets wrote and holds every sheet of it that
// passes the full check again: the Merkle path against the headers of now,
// the age, and that the output named is a stamp of the publisher named. It
// returns how many are held and how many were refused. A missing file is no
// error. Sheets not checked when ctx ends are left out.
func (c *Checker) LoadSheets(ctx context.Context, path string) (held, refused int, err error) {
	b, err := readSheets(path)
	if err != nil || b == nil {
		return 0, 0, err
	}
	type entry struct {
		by    *Claim
		proof []byte
		s     *postage.Sheet
	}
	var list []*entry
	for len(b) > 0 {
		if len(b) < entryHead {
			err = ErrSheetsFile
			break
		}
		cl := &Claim{Publisher: [33]byte(b[:33]), key: [record.SheetKeySize]byte(b[33:49]),
			vout: binary.BigEndian.Uint32(b[49:]), value: binary.BigEndian.Uint64(b[53:])}
		n := binary.BigEndian.Uint32(b[61:])
		b = b[entryHead:]
		if uint64(n) > uint64(len(b)) {
			err = ErrSheetsFile
			break
		}
		list = append(list, &entry{by: cl, proof: b[:n:n]})
		b = b[n:]
	}
	var wg sync.WaitGroup
	next := make(chan *entry)
	for range loaders {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for e := range next {
				e.s = c.recheckSheet(ctx, e.by, e.proof)
			}
		}()
	}
	for _, e := range list {
		if ctx.Err() != nil {
			break
		}
		next <- e
	}
	close(next)
	wg.Wait()
	// Oldest first, so each keeps its turn.
	for i := len(list) - 1; i >= 0; i-- {
		if list[i].s == nil {
			refused++
			continue
		}
		held++
		c.hold(list[i].s, list[i].by, len(list[i].proof), anyRoom)
	}
	return held, refused, err
}

// recheckSheet is one entry of the file checked again: the lock of the
// publisher's stamp is derived from its identity, never read, and the sheet
// must have it. It fills in the claim.
func (c *Checker) recheckSheet(ctx context.Context, cl *Claim, proof []byte) (held *postage.Sheet) {
	defer func() {
		if recover() != nil { // the file is not trusted: an entry that faults a parser is refused
			held = nil
		}
	}()
	id, err := guard.ParsePubKey(cl.Publisher[:])
	if err != nil {
		return nil
	}
	key, err := stamp.Params(cl.key).FundingDerivation().ExpectedLockingKey(id)
	if err != nil {
		return nil
	}
	lock, err := carrier.FundingLock(key)
	if err != nil {
		return nil
	}
	s, _, _ := c.checkSheet(ctx, proof)
	if s == nil {
		return nil
	}
	cl.sheet, cl.lock = s.ID(), *lock
	if !cl.on(s) {
		return nil
	}
	return s
}

// readSheets is the entries of the file at path, or nil for no file.
func readSheets(path string) ([]byte, error) {
	// A pipe or a device under the name would block the start or never end.
	if fi, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return nil, err
	} else if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: not a regular file", ErrSheetsFile)
	}
	f, err := os.Open(path) //nolint:gosec // the router's own file
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	b, err := io.ReadAll(io.LimitReader(f, MaxSheetsFile+1))
	switch {
	case err != nil:
		return nil, err
	case len(b) > MaxSheetsFile:
		return nil, fmt.Errorf("%w: over %d bytes", ErrSheetsFile, MaxSheetsFile)
	case !bytes.HasPrefix(b, []byte(sheetsMagic)):
		return nil, fmt.Errorf("%w: not a sheets file", ErrSheetsFile)
	}
	return b[len(sheetsMagic):], nil
}

// replaceFile writes a file whole beside path, readable by its owner only,
// syncs it, renames it into place and syncs the directory.
func replaceFile(path string, b []byte) error {
	tmp := path + ".tmp"
	if err := os.Remove(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600) //nolint:gosec // the router's own file
	if err != nil {
		return err
	}
	if _, err = f.Write(b); err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		_ = os.Remove(tmp)
		return err
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	return err
}
