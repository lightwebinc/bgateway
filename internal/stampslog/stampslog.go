// Package stampslog is a gateway's record of stamps used (Record), kept from
// growing for the life of the gateway: it drops the records of stamps on
// sheets older than the age limit, at start and then on a period.
//
// A stamp on a sheet mined more than age blocks below the lowest tip (Low)
// is refused for its age, so its record is no longer needed; the record's
// floor (postage.Log.Prune) refuses it should a later tip be lower, and the
// floor never falls. A sheet that a reorg puts in a later block is young
// again, and Record refuses it all the same (Record.Add). Prune takes the
// record's own lock, so it is safe beside the verifier's Add and the door's
// Sync, and the file lock taken by postage.OpenLog keeps a second process
// off the file.
package stampslog

import (
	"context"
	"sync"
	"time"
)

// DefaultEvery is how often a running gateway prunes its record.
const DefaultEvery = 10 * time.Minute

// Log is the part of a record the pruner uses.
type Log interface {
	Prune(height uint32) (int, error)
}

// Headers reports the tip.
type Headers interface {
	CurrentHeight(ctx context.Context) (uint32, error)
}

// tipRange is a header source that reports more than one tip, as
// postage.TipRange.
type tipRange interface {
	TipRange(ctx context.Context) (lo, hi uint32, err error)
}

// Low is the lowest tip the header sources report: the TipRange low of a
// source that has one, else its CurrentHeight. The verifier refuses a stamp
// for its age only when the sheet is too old at this tip; at the highest
// tip it only declines to answer. So the floor is taken from the lowest
// tip: one source that reports a high tip cannot raise it, and the floor,
// which never falls, does not refuse for good a stamp the verifier would
// still take.
func Low(ctx context.Context, headers Headers) (uint32, error) {
	if r, ok := headers.(tipRange); ok {
		lo, _, err := r.TipRange(ctx)
		return lo, err
	}
	return headers.CurrentHeight(ctx)
}

// Forget drops from l every record of a stamp on a sheet mined more than
// age blocks below the lowest tip (Low), and returns how many it dropped.
// Age 0 (any age) keeps every record. No tip, or a tip not above age, keeps
// them too.
func Forget(ctx context.Context, l Log, headers Headers, age uint32) (int, error) {
	if age == 0 {
		return 0, nil
	}
	tip, err := Low(ctx, headers)
	if err != nil || tip <= age {
		return 0, nil //nolint:nilerr // no tip: the record stays as it is
	}
	return l.Prune(tip - age)
}

// Start prunes l every period (DefaultEvery when not positive) until the
// returned stop is called; stop waits for a prune under way, so the log may
// be closed after it. report, when not nil, is told of each prune that
// dropped records or failed. Age 0 starts nothing.
func Start(ctx context.Context, l Log, headers Headers, age uint32, every time.Duration, report func(dropped int, err error)) (stop func()) {
	if age == 0 {
		return func() {}
	}
	if every <= 0 {
		every = DefaultEvery
	}
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
			n, err := Forget(ctx, l, headers, age)
			if report != nil && (n > 0 || err != nil) {
				report(n, err)
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			cancel()
			wg.Wait()
		})
	}
}
