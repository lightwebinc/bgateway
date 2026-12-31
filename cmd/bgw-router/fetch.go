package main

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bgateway/internal/fabric"
	"github.com/lightwebinc/bgateway/internal/treesource"
)

const (
	// fetchSlots is how many sheets are fetched at once.
	fetchSlots = 8
	// strangerSlots is how many of them publishers the policy does not list
	// may hold together: under a policy that admits any publisher a key
	// costs nothing.
	strangerSlots = 2
	// minSheetBackoff is the wait before a sheet fetch's first retry; it
	// doubles.
	minSheetBackoff = 10 * time.Millisecond
)

// jobState is where a fetchJob stands.
type jobState uint8

const (
	jobQueued  jobState = iota // waits for a slot
	jobRunning                 // holds one
	jobBackoff                 // waits to be tried again, and holds none
)

// fetchJob is one sheet that batches wait for and the source is asked for.
type fetchJob struct {
	sheet chainhash.Hash
	state jobState
	// listed is set once a publisher the policy lists waits for the sheet.
	listed bool
	// asked is set when a batch parked for the sheet after this turn last
	// read which wait for it.
	asked bool
	// tries counts the attempts that reached the source and failed, turns
	// all of them.
	tries, turns int
	backoff      time.Duration
	timer        *time.Timer
}

// class is the queue a job waits in.
func (j *fetchJob) class() int {
	if j.listed {
		return 0
	}
	return 1
}

// fetcher asks the source for the sheets that batches wait for: one job a
// sheet, fetchSlots at once, strangerSlots of them for sheets no listed
// publisher waits for. A job waits its turn when every slot it may take is
// held, and gives its slot back while it waits to be tried again.
type fetcher struct {
	mu     sync.Mutex
	jobs   map[chainhash.Hash]*fetchJob
	queue  [2][]*fetchJob // listed first; a job that moved leaves its old place behind
	open   [2]int         // jobs of each class
	taken  [2]int         // slots held by each class
	closed bool

	fetches, fetched, errors, busy, refused atomic.Uint64
}

// ask has sheet fetched for by, whose batch waits for it. A listed
// publisher's batch takes over a job a stranger began.
func (in *intake) ask(sheet chainhash.Hash, by *fabric.Claim) {
	if in.src == nil {
		return
	}
	listed := in.known(by.Publisher)
	f := &in.fetch
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return
	}
	j := f.jobs[sheet]
	switch {
	case j == nil:
		j = &fetchJob{sheet: sheet, listed: listed}
		in.trimLocked(j.class())
		if f.open[j.class()] >= in.park.Options().MaxEntries {
			f.busy.Add(1)
			return
		}
		f.jobs[sheet] = j
		f.open[j.class()]++
	case listed && !j.listed:
		j.asked = true
		f.open[j.class()]--
		j.listed, j.tries, j.backoff = true, 0, 0
		f.open[j.class()]++
		if j.state == jobRunning {
			return // its next turn is a listed one
		}
		if j.timer != nil {
			j.timer.Stop()
		}
	default:
		j.asked = true
		return
	}
	in.queueLocked(j)
}

func (in *intake) queueLocked(j *fetchJob) {
	j.state, j.timer = jobQueued, nil
	in.fetch.queue[j.class()] = append(in.fetch.queue[j.class()], j)
	in.dispatchLocked()
}

// trimLocked drops from the front of a queue what no batch waits for any
// more, and the places of jobs that moved.
func (in *intake) trimLocked(class int) {
	f := &in.fetch
	for q := f.queue[class]; len(q) > 0; q = f.queue[class] {
		if j := q[0]; j.class() == class && j.state == jobQueued && f.jobs[j.sheet] == j {
			if in.park.Waiting(j.sheet) {
				return
			}
			in.endLocked(j)
		}
		q[0] = nil
		f.queue[class] = q[1:]
	}
}

func (in *intake) endLocked(j *fetchJob) {
	delete(in.fetch.jobs, j.sheet)
	in.fetch.open[j.class()]--
}

// dispatchLocked gives the free slots to the jobs that wait, the listed
// publishers' first.
func (in *intake) dispatchLocked() {
	f := &in.fetch
	for class := range f.queue {
		for !f.closed && f.taken[0]+f.taken[1] < fetchSlots && (class == 0 || f.taken[1] < strangerSlots) {
			in.trimLocked(class)
			if len(f.queue[class]) == 0 {
				break
			}
			j := f.queue[class][0]
			f.queue[class][0] = nil
			f.queue[class] = f.queue[class][1:]
			j.state = jobRunning
			f.taken[class]++
			in.wg.Add(1)
			go in.runFetch(j, class, j.turns)
		}
	}
}

// fetchOutcome is what one turn of a job came to.
type fetchOutcome uint8

const (
	fetchDone    fetchOutcome = iota // held, or asking again will not help
	fetchFailed                      // the source was asked in vain
	fetchLimited                     // the rate is spent: the source was not asked
	fetchRefused                     // a sheet came, and was not held for any batch that waits
)

// runFetch is one turn of j, in a slot of class.
func (in *intake) runFetch(j *fetchJob, class, turn int) {
	defer in.wg.Done()
	out := fetchDone // a panic ends the job; its batches expire
	defer func() {
		_ = recover()
		f := &in.fetch
		f.mu.Lock()
		defer f.mu.Unlock()
		f.taken[class]--
		j.turns++
		base := max(minSheetBackoff, in.park.Options().MaxAge/8)
		wait := base
		if out == fetchFailed && (class == 0 || !j.listed) { // a stranger's failure is not held against a listed publisher
			j.tries++
			j.backoff = max(base, 2*j.backoff)
			wait = j.backoff
		}
		// A sheet no waiting batch had a claim on is worth another turn only
		// for a batch that parked too late to be looked at. Each turn needs a
		// new one, and waits as a retry does.
		over := out == fetchDone || out == fetchRefused && !j.asked
		if over || f.closed || j.tries >= in.attempts {
			in.endLocked(j)
		} else {
			j.state = jobBackoff
			var t *time.Timer
			t = time.AfterFunc(wait, func() {
				f.mu.Lock()
				defer f.mu.Unlock()
				if !f.closed && j.timer == t {
					in.queueLocked(j)
				}
			})
			j.timer = t
		}
		in.dispatchLocked()
	}()
	out = in.fetchSheet(j, turn)
}

// fetchSheet asks the source once for j's sheet, and holds what comes in the
// name of a publisher whose waiting batch is on it. A listed publisher
// among those that wait pays for the request, each in its turn.
func (in *intake) fetchSheet(j *fetchJob, turn int) fetchOutcome {
	sheet := j.sheet
	claims := in.claims(sheet)
	if len(claims) == 0 {
		return fetchDone
	}
	payer := claims[0]
	var listed []*fabric.Claim
	seen := map[[33]byte]bool{}
	for _, cl := range claims {
		if !seen[cl.Publisher] && in.known(cl.Publisher) {
			listed = append(listed, cl)
		}
		seen[cl.Publisher] = true
	}
	if len(listed) > 0 {
		payer = listed[turn%len(listed)]
	}
	f := &in.fetch
	f.fetches.Add(1)
	ctx, cancel := context.WithTimeout(in.ctx, in.fetchTimeout)
	tx, err := in.src.FetchTree(ctx, sheet, payer.Publisher)
	cancel()
	if err != nil {
		f.errors.Add(1)
		switch {
		case errors.Is(err, treesource.ErrTreeNotFound):
			return fetchDone // the source does not have it: asking again will not help
		case errors.Is(err, treesource.ErrRateLimited), errors.Is(err, treesource.ErrGlobalLimit):
			return fetchLimited
		}
		return fetchFailed
	}
	proof, err := tx.AtomicBEEF(false)
	if err != nil {
		f.errors.Add(1)
		return fetchDone
	}
	f.mu.Lock()
	j.asked = false // whoever parked before this is among the claims read next
	f.mu.Unlock()
	if id, rf := in.chk.AddSheet(in.ctx, proof, append(claims, in.claims(sheet)...)...); rf != nil || id != sheet {
		// The batches waiting are refused as they expire.
		f.refused.Add(1)
		return fetchRefused
	}
	f.fetched.Add(1)
	in.release(sheet)
	return fetchDone
}

// claims are those of the batches that wait for sheet, oldest first.
func (in *intake) claims(sheet chainhash.Hash) []*fabric.Claim {
	var out []*fabric.Claim
	for _, h := range in.park.Values(sheet) {
		out = append(out, h.claim)
	}
	return out
}

// stopFetch starts no more fetches. It reports whether it had done so
// before.
func (in *intake) stopFetch() (was bool) {
	f := &in.fetch
	f.mu.Lock()
	defer f.mu.Unlock()
	was, f.closed = f.closed, true
	for _, j := range f.jobs {
		if j.timer != nil {
			j.timer.Stop()
		}
	}
	return was
}
