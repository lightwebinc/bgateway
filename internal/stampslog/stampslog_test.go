package stampslog

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/postage"
)

type tip struct{ h atomic.Uint32 }

func (t *tip) CurrentHeight(context.Context) (uint32, error) { return t.h.Load(), nil }

type noTip struct{}

func (noTip) CurrentHeight(context.Context) (uint32, error) { return 0, errors.New("down") }

func op(b byte) postage.Outpoint { return postage.NewOutpoint([32]byte{b}, 0) }

func open(t *testing.T) *Record {
	t.Helper()
	l, err := Open(filepath.Join(t.TempDir(), "stamps.log"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l
}

func TestForget(t *testing.T) {
	l := open(t)
	for i, h := range []uint32{100, 150, 200} {
		if err := l.Add(op(byte(i+1)), [32]byte{1}, h); err != nil {
			t.Fatal(err)
		}
	}
	tp := &tip{}
	tp.h.Store(300)
	if n, err := Forget(context.Background(), l, tp, 0); n != 0 || err != nil || l.Len() != 3 {
		t.Fatalf("age 0: %d %v len %d", n, err, l.Len())
	}
	if n, err := Forget(context.Background(), l, noTip{}, 10); n != 0 || err != nil || l.Len() != 3 {
		t.Fatalf("no tip: %d %v len %d", n, err, l.Len())
	}
	n, err := Forget(context.Background(), l, tp, 140) // floor 160
	if err != nil || n != 2 || l.Len() != 1 || l.Floor() != 160 {
		t.Fatalf("got %d %v len %d floor %d", n, err, l.Len(), l.Floor())
	}
	if err := l.Add(op(9), [32]byte{1}, 120); !errors.Is(err, postage.ErrBelowFloor) {
		t.Fatalf("a forgotten height is taken again: %v", err)
	}
	tp.h.Store(250) // a lower tip forgets nothing more and admits nothing
	if n, _ := Forget(context.Background(), l, tp, 140); n != 0 || l.Floor() != 160 {
		t.Fatalf("lower tip: %d floor %d", n, l.Floor())
	}
}

// TestStartBesideWriters prunes on a short period while writers add and
// sync, as the verifier and the door do; run with -race.
func TestStartBesideWriters(t *testing.T) {
	l := open(t)
	tp := &tip{}
	tp.h.Store(1000)
	// One stamp under the floor before the pruner starts: its first tick
	// may come before any writer's, and then every later stamp under the
	// floor is refused, leaving nothing to prune.
	if err := l.Add(postage.NewOutpoint([32]byte{0xff}, 0), [32]byte{1}, 900); err != nil {
		t.Fatal(err)
	}
	var dropped atomic.Int64
	stop := Start(context.Background(), l, tp, 10, time.Millisecond, func(n int, err error) {
		if err != nil {
			t.Error(err)
		}
		dropped.Add(int64(n))
	})
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 200 {
				o := postage.NewOutpoint([32]byte{byte(w) + 1, byte(i)}, uint32(i)) //nolint:gosec // small
				h := uint32(900 + i%200)                                            //nolint:gosec // small
				if err := l.Add(o, [32]byte{1}, h); err != nil && !errors.Is(err, postage.ErrBelowFloor) {
					t.Error(err)
				}
				if i%20 == 0 {
					if err := l.Sync(); err != nil {
						t.Error(err)
					}
				}
			}
		}()
	}
	wg.Wait()
	time.Sleep(20 * time.Millisecond)
	stop()
	stop() // twice is fine
	if l.Floor() != 990 {
		t.Fatalf("floor %d, want 990", l.Floor())
	}
	if dropped.Load() == 0 {
		t.Fatal("nothing was pruned")
	}
	if err := l.Close(); err != nil { // after stop, nothing prunes a closed log
		t.Fatal(err)
	}
}

func TestStartAgeZero(t *testing.T) {
	stop := Start(context.Background(), nil, noTip{}, 0, time.Millisecond, nil)
	stop()
}

// ranged reports tips from several sources: lo and hi.
type ranged struct{ lo, hi uint32 }

func (r ranged) CurrentHeight(context.Context) (uint32, error) { return r.hi, nil }
func (r ranged) TipRange(context.Context) (uint32, uint32, error) {
	return r.lo, r.hi, nil
}

// TestForgetLowestTip: the floor comes from the lowest tip. One source that
// reports a high tip does not raise it, so a stamp the verifier would still
// take (old only at the high tip) keeps its record and is not refused for
// good; and the floor never falls when the tips do.
func TestForgetLowestTip(t *testing.T) {
	l := open(t)
	for i, h := range []uint32{100, 150, 200} {
		if err := l.Add(op(byte(i+1)), [32]byte{1}, h); err != nil {
			t.Fatal(err)
		}
	}
	n, err := Forget(context.Background(), l, ranged{lo: 300, hi: 10_000}, 140) // floor 160, not 9860
	if err != nil || n != 2 || l.Len() != 1 || l.Floor() != 160 {
		t.Fatalf("got %d %v len %d floor %d", n, err, l.Len(), l.Floor())
	}
	if err := l.Add(op(9), [32]byte{1}, 170); err != nil {
		t.Fatalf("a stamp above the lowest tip's floor: %v", err)
	}
	if n, _ := Forget(context.Background(), l, ranged{lo: 250, hi: 20_000}, 140); n != 0 || l.Floor() != 160 {
		t.Fatalf("a lower low tip: %d floor %d", n, l.Floor())
	}
	if lo, err := Low(context.Background(), ranged{lo: 7, hi: 9}); lo != 7 || err != nil {
		t.Fatalf("low %d %v", lo, err)
	}
	tp := &tip{}
	tp.h.Store(42)
	if lo, err := Low(context.Background(), tp); lo != 42 || err != nil {
		t.Fatalf("one source: %d %v", lo, err)
	}
}

// TestUsedStampOutlivesAMove: once a stamp of a sheet was used, no carrier
// gets that stamp again however far a reorg moves the sheet and however long
// it was in no block, not even one first used after the move; its unused
// stamps are taken until the sheet's first height is under the floor. A sheet nothing of which was used is judged by
// its own height alone.
func TestUsedStampOutlivesAMove(t *testing.T) {
	const age = 144
	ctx := context.Background()
	used, second := postage.NewOutpoint([32]byte{7}, 0), postage.NewOutpoint([32]byte{7}, 1)
	for _, reopened := range []bool{false, true} {
		for _, later := range []uint32{890, 900, 903, 1000, 1044, 1200, 5000} {
			path := filepath.Join(t.TempDir(), "stamps.log")
			l, err := Open(path, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := l.Add(used, [32]byte{1}, 900); err != nil {
				t.Fatal(err)
			}
			if err := l.Add(second, [32]byte{2}, later); err != nil { // young, wherever it lies
				t.Fatal(err)
			}
			tp := &tip{}
			tips := []uint32{901, 903, 1043, 1044, 1045, 1046, 1047, later, later + 1, later + age - 1, later + age}
			slices.Sort(tips)
			for _, h := range tips { // each prunes, which writes the file
				if h > later+age {
					break
				}
				tp.h.Store(h)
				if _, err := Forget(ctx, l, tp, age); err != nil {
					t.Fatal(err)
				}
				if reopened {
					if err := l.Close(); err != nil {
						t.Fatal(err)
					}
					if l, err = Open(path, nil); err != nil {
						t.Fatal(err)
					}
				}
				if h < later {
					continue
				}
				for i, o := range []postage.Outpoint{used, second} {
					if c, ok := l.Lookup(o); ok && c == [32]byte{byte(i + 1)} { //nolint:gosec // small
						continue
					}
					if err := l.Add(o, [32]byte{3}, later); !errors.Is(err, postage.ErrBelowFloor) {
						t.Fatalf("mined again at %d, tip %d: used stamp %d is taken again (%v)", later, h, i, err)
					}
				}
			}
			if err := l.Add(op(9), [32]byte{4}, later); err != nil {
				t.Fatalf("a sheet of which nothing was used: %v", err)
			}
			_ = l.Close()
		}
	}
}

// TestHeightsFromARecordAlone: a record written before the heights were kept
// beside it, or whose file of them is lost, gives those of the sheets it
// still holds. What it had dropped by then is gone, and that is said.
func TestHeightsFromARecordAlone(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stamps.log")
	old, err := postage.OpenLog(path)
	if err != nil {
		t.Fatal(err)
	}
	for i, h := range []uint32{905, 900} {
		if err := old.Add(postage.NewOutpoint([32]byte{7}, uint32(i)), [32]byte{1}, h); err != nil { //nolint:gosec // small
			t.Fatal(err)
		}
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	var said []string
	say := func(m string) { said = append(said, m) }
	l, err := Open(path, say)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	if n, err := l.Prune(902); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	if err := l.Add(postage.NewOutpoint([32]byte{7}, 1), [32]byte{2}, 910); !errors.Is(err, postage.ErrBelowFloor) {
		t.Fatalf("a used stamp is taken again: %v", err)
	}
	for i, want := range []int{0, 1} { // the heights there, then lost
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		if i == 1 {
			if err := os.Remove(path + minedFile); err != nil {
				t.Fatal(err)
			}
		}
		if l, err = Open(path, say); err != nil {
			t.Fatal(err)
		}
		if len(said) != want {
			t.Fatalf("said %q, want %d", said, want)
		}
	}
}

// TestHeightsAreForgottenLater: the file of the sheets' heights does not
// grow for the life of a gateway either.
func TestHeightsAreForgottenLater(t *testing.T) {
	l := open(t)
	if err := l.Add(op(1), [32]byte{1}, 900); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		floor uint32
		kept  int
	}{{902, 1}, {900 + markKeep, 1}, {901 + markKeep, 0}} {
		if _, err := l.Prune(c.floor); err != nil || l.mined.Len() != c.kept {
			t.Fatalf("floor %d: %d kept, %v", c.floor, l.mined.Len(), err)
		}
	}
}

// broken is a record whose file of the sheets' heights can no longer be
// written, as on a failing disk.
func broken(t *testing.T, path string) *Record {
	t.Helper()
	l, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	if err := l.Add(op(1), [32]byte{1}, 900); err != nil {
		t.Fatal(err)
	}
	if err := l.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := l.mined.Close(); err != nil {
		t.Fatal(err)
	}
	if err := l.Add(op(2), [32]byte{2}, 910); err != nil { // buffered
		t.Fatal(err)
	}
	return l
}

// TestFailureStops: once either file failed, no stamp is taken, not on a
// sheet whose height is known either: it could be used again after a crash.
// What was taken before still reaches the disk.
func TestFailureStops(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stamps.log")
	l := broken(t, path)
	said := 0
	l.say = func(string) { said++ }
	for range 2 {
		if err := l.Sync(); err == nil {
			t.Fatal("a sync that failed says it did not")
		}
		if err := l.Add(postage.NewOutpoint([32]byte{1}, 7), [32]byte{3}, 900); err == nil || errors.Is(err, postage.ErrBelowFloor) {
			t.Fatalf("a stamp is taken on a record that is not kept: %v", err)
		}
	}
	if _, err := l.Prune(905); err == nil || said != 1 {
		t.Fatalf("pruned after a failure: %v; told %d times", err, said)
	}
	if err := l.Log.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := postage.OpenLog(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, ok := r.Lookup(op(2)); !ok || r.Len() != 2 {
		t.Fatalf("a stamp taken before the failure is lost: %d recorded", r.Len())
	}
}

// TestPruneNeedsTheHeights: nothing is dropped from the record before the
// heights that stand in for it are on disk.
func TestPruneNeedsTheHeights(t *testing.T) {
	l := broken(t, filepath.Join(t.TempDir(), "stamps.log"))
	if n, err := l.Prune(905); err == nil || n != 0 || l.Floor() != 0 || l.Len() != 2 {
		t.Fatalf("pruned %d, %v; floor %d, %d recorded", n, err, l.Floor(), l.Len())
	}
	if err := l.Add(op(1), [32]byte{3}, 950); err == nil {
		t.Fatal("a stamp is taken after it")
	}
}

// TestPruneThatCannotRewrite: a prune with no room for the new file drops
// nothing and stops nothing, and the next one does its work.
func TestPruneThatCannotRewrite(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "a")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "stamps.log")
	l, err := Open(path, func(s string) { t.Errorf("said %q", s) })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	if err := l.Add(op(1), [32]byte{1}, 900); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(dir, dir+"-away"); err != nil { // no new file can be made at path
		t.Fatal(err)
	}
	if n, err := l.Prune(905); err == nil || n != 0 && l.Len() != 1 || l.Floor() != 0 {
		t.Fatalf("pruned %d, %v; floor %d, %d recorded", n, err, l.Floor(), l.Len())
	}
	if err := l.Add(op(1), [32]byte{1}, 900); err != nil {
		t.Fatalf("a prune that failed stops the record: %v", err)
	}
	if err := l.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(dir+"-away", dir); err != nil {
		t.Fatal(err)
	}
	if n, err := l.Prune(905); err != nil || n != 1 || l.Floor() != 905 {
		t.Fatalf("pruned %d, %v; floor %d", n, err, l.Floor())
	}
}

// TestPruneThatCannotReopen: with no open file behind it the record takes
// no stamp.
func TestPruneThatCannotReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stamps.log")
	l, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	if err := l.Add(op(1), [32]byte{1}, 900); err != nil {
		t.Fatal(err)
	}
	// A directory at path: the new file cannot replace it, and it does not
	// open for writing.
	if err := errors.Join(os.Remove(path), os.Mkdir(path, 0o700)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Prune(905); !errors.Is(err, ErrFailed) {
		t.Fatalf("pruned: %v", err)
	}
	if err := l.Add(op(2), [32]byte{2}, 950); !errors.Is(err, ErrFailed) {
		t.Fatalf("a stamp is taken with no file open: %v", err)
	}
}

// TestStampUsedLowerDown: a stamp used while its sheet lay below its first
// height is kept as long as the sheet can be taken.
func TestStampUsedLowerDown(t *testing.T) {
	l := open(t)
	second := postage.NewOutpoint([32]byte{1}, 1)
	for _, a := range []struct {
		o postage.Outpoint
		h uint32
	}{{op(1), 900}, {second, 890}} {
		if err := l.Add(a.o, [32]byte{2}, a.h); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := l.Prune(895); err != nil {
		t.Fatal(err)
	}
	if err := l.Add(second, [32]byte{3}, 910); err != nil && !errors.Is(err, postage.ErrBelowFloor) {
		t.Fatal(err)
	}
	if c, ok := l.Lookup(second); ok && c != [32]byte{2} {
		t.Fatal("the used stamp was taken again")
	}
}

// TestSyncWritesTheHeights: a sync puts the sheets' heights on disk too.
func TestSyncWritesTheHeights(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stamps.log")
	l, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if err := l.Add(op(1), [32]byte{1}, 900); err != nil {
		t.Fatal(err)
	}
	if err := l.Sync(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path + minedFile)
	if m := markOf([32]byte{1}); err != nil || !bytes.Contains(b, m[:]) {
		t.Fatalf("the sheet's height is not on disk: %d bytes, %v", len(b), err)
	}
}

// TestOlderRecord: a record restored from before its file of heights was
// last pruned opens, and its old sheets are refused.
func TestOlderRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stamps.log")
	old, err := postage.OpenLog(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(old.Add(op(1), [32]byte{1}, 100), old.Close()); err != nil {
		t.Fatal(err)
	}
	m, err := postage.OpenLog(path + minedFile)
	if err != nil {
		t.Fatal(err)
	}
	_, err = m.Prune(5000)
	if err := errors.Join(err, m.Close()); err != nil {
		t.Fatal(err)
	}
	l, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if err := l.Add(postage.NewOutpoint([32]byte{1}, 1), [32]byte{2}, 100); !errors.Is(err, postage.ErrBelowFloor) {
		t.Fatalf("an old sheet: %v", err)
	}
	if err := l.Add(op(2), [32]byte{2}, 5000); err != nil {
		t.Fatalf("a new sheet after it: %v", err)
	}
}
