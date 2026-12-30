package stampslog

import (
	"context"
	"errors"
	"path/filepath"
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

func open(t *testing.T) *postage.Log {
	t.Helper()
	l, err := postage.OpenLog(filepath.Join(t.TempDir(), "stamps.log"))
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
