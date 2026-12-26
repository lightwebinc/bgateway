// Package stampslog keeps a record of stamps used (postage.Log) from
// growing for the life of a gateway: it drops the records of stamps on
// sheets older than the age limit, at start and then on a period.
//
// A stamp on a sheet mined more than age blocks below the tip is refused
// for its age, so its record is no longer needed; the record's floor
// (postage.Log.Prune) refuses it should a later tip be lower. Prune takes
// the log's own lock, so it is safe beside the verifier's Add and the
// door's Sync, and the file lock taken by postage.OpenLog keeps a second
// process off the file.
package stampslog

import (
	"context"
	"sync"
	"time"
)

// DefaultEvery is how often a running gateway prunes its record.
const DefaultEvery = 10 * time.Minute

// Log is the part of postage.Log the pruner uses.
type Log interface {
	Prune(height uint32) (int, error)
}

// Headers reports the tip.
type Headers interface {
	CurrentHeight(ctx context.Context) (uint32, error)
}

// Forget drops from l every record of a stamp on a sheet mined more than
// age blocks below the tip, and returns how many it dropped. Age 0 (any
// age) keeps every record. No tip, or a tip not above age, keeps them too.
func Forget(ctx context.Context, l Log, headers Headers, age uint32) (int, error) {
	if age == 0 {
		return 0, nil
	}
	tip, err := headers.CurrentHeight(ctx)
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
