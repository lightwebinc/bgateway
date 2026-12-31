package stampslog

import (
	"context"
	"errors"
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
	l, err := Open(filepath.Join(t.TempDir(), "stamps.log"))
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
// it was in no block; its unused stamps are taken until the sheet's first
// height is under the floor. A sheet nothing of which was used is judged by
// its own height alone.
func TestUsedStampOutlivesAMove(t *testing.T) {
	const age = 144
	ctx := context.Background()
	used, unused := postage.NewOutpoint([32]byte{7}, 0), postage.NewOutpoint([32]byte{7}, 1)
	for _, reopened := range []bool{false, true} {
		for _, later := range []uint32{890, 900, 903, 1000, 1044, 1200, 5000} {
			path := filepath.Join(t.TempDir(), "stamps.log")
			l, err := Open(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := l.Add(used, [32]byte{1}, 900); err != nil {
				t.Fatal(err)
			}
			if err := l.Add(unused, [32]byte{2}, later); err != nil { // young, wherever it lies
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
					if l, err = Open(path); err != nil {
						t.Fatal(err)
					}
				}
				if h < later {
					continue
				}
				if c, ok := l.Lookup(used); ok && c == [32]byte{1} {
					continue
				}
				if err := l.Add(used, [32]byte{3}, later); !errors.Is(err, postage.ErrBelowFloor) {
					t.Fatalf("mined again at %d, tip %d: the used stamp is taken again (%v)", later, h, err)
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
// beside it, or whose file of them is lost, is as good.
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
	l, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if n, err := l.Prune(902); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	if err := l.Add(postage.NewOutpoint([32]byte{7}, 1), [32]byte{2}, 910); !errors.Is(err, postage.ErrBelowFloor) {
		t.Fatalf("a used stamp is taken again: %v", err)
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
