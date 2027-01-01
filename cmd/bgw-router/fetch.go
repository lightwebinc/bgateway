package main

import (
	"context"
	"errors"
	"slices"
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
	// listedSlots is how many of them one publisher the policy lists may
	// hold, so that one whose source does not answer leaves room for the
	// others.
	listedSlots = 4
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
	// by are the listed publishers that waited for it, each once.
	by [][33]byte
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

// wants notes a listed publisher that waits for the job's sheet.
func (j *fetchJob) wants(pub [33]byte) {
	if !slices.Contains(j.by, pub) {
		j.by = append(j.by, pub)
	}
}

// fetcher asks the source for the sheets that batches wait for: one job a
// sheet, fetchSlots at once, strangerSlots of them for sheets no listed
// publisher waits for and listedSlots for any one that is listed. A job
// waits its turn when every slot it may take is held, and gives its slot
// back while it waits to be tried again.
type fetcher struct {
	mu     sync.Mutex
	jobs   map[chainhash.Hash]*fetchJob
	queue  [2][]*fetchJob   // listed first; a job that moved leaves its old place behind
	open   [2]int           // jobs of each class
	taken  [2]int           // slots held by each class
	slots  map[[33]byte]int // slots each listed publisher holds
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
		if listed {
			j.wants(by.Publisher)
		}
		in.trimLocked(j.class())
		if f.open[j.class()] >= in.park.Options().MaxEntries {
			in.sweepLocked(j.class())
		}
		if f.open[j.class()] >= in.park.Options().MaxEntries {
			f.busy.Add(1)
			return
		}
		f.jobs[sheet] = j
		f.open[j.class()]++
	case listed && !j.listed:
		j.asked = true
		j.wants(by.Publisher)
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
		if listed {
			j.wants(by.Publisher)
			if j.state == jobQueued {
				in.dispatchLocked() // a slot may be free for this publisher
			}
		}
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
	for q := f.queue[class]; len(q) > 0 && !in.waitsLocked(q[0], class); q = f.queue[class] {
		q[0] = nil
		f.queue[class] = q[1:]
	}
}

// sweepLocked is trimLocked of a whole queue: behind a job that waits for
// its publisher's turn there may be many no batch waits for.
func (in *intake) sweepLocked(class int) {
	f := &in.fetch
	f.queue[class] = slices.DeleteFunc(f.queue[class], func(j *fetchJob) bool { return !in.waitsLocked(j, class) })
}

// waitsLocked reports whether a place in a queue is a job's that waits
// there, and ends a job no batch waits for.
func (in *intake) waitsLocked(j *fetchJob, class int) bool {
	if j.class() != class || j.state != jobQueued || in.fetch.jobs[j.sheet] != j {
		return false
	}
	if !in.park.Waiting(j.sheet) {
		in.endLocked(j)
		return false
	}
	return true
}

// nextLocked takes the next job out of a queue, and the publisher whose slot
// it is to use: the first in the queue, but among listed publishers' jobs
// that of the publisher with the fewest slots, and none of one that holds
// listedSlots. A sheet several of them wait for uses the slot of the one
// with the fewest. nil is no job that may run now.
func (in *intake) nextLocked(class int) (*fetchJob, [33]byte) {
	f := &in.fetch
	for {
		in.trimLocked(class)
		q := f.queue[class]
		at, least := -1, listedSlots
		var payer [33]byte
		if class == 1 && len(q) > 0 {
			at = 0
		}
		for i := 0; class == 0 && i < len(q) && least > 0; i++ {
			for _, pub := range q[i].by {
				if n := f.slots[pub]; n < least {
					at, least, payer = i, n, pub
				}
			}
		}
		if at < 0 {
			return nil, payer
		}
		j := q[at]
		if at == 0 {
			q[0] = nil
			f.queue[class] = q[1:]
		} else {
			f.queue[class] = slices.Delete(q, at, at+1)
		}
		if in.waitsLocked(j, class) {
			return j, payer
		}
	}
}

func (in *intake) endLocked(j *fetchJob) {
	delete(in.fetch.jobs, j.sheet)
	in.fetch.open[j.class()]--
}

// dispatchLocked gives the free slots to the jobs that wait, the listed
// publishers' first and among these in turn (nextLocked).
func (in *intake) dispatchLocked() {
	f := &in.fetch
	for class := range f.queue {
		for !f.closed && f.taken[0]+f.taken[1] < fetchSlots && (class == 0 || f.taken[1] < strangerSlots) {
			j, payer := in.nextLocked(class)
			if j == nil {
				break
			}
			j.state = jobRunning
			f.taken[class]++
			if class == 0 {
				f.slots[payer]++
			}
			in.wg.Add(1)
			go in.runFetch(j, class, j.turns, payer)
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

// runFetch is one turn of j, in a slot of class, payer's when it is listed.
func (in *intake) runFetch(j *fetchJob, class, turn int, payer [33]byte) {
	defer in.wg.Done()
	out := fetchDone // a panic ends the job; its batches expire
	defer func() {
		_ = recover()
		f := &in.fetch
		f.mu.Lock()
		defer f.mu.Unlock()
		f.taken[class]--
		if class == 0 {
			if f.slots[payer]--; f.slots[payer] == 0 {
				delete(f.slots, payer)
			}
		}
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
