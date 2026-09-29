package verify

import (
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
)

// Tree fetch scheduling. At most MaxFetches fetches run at once. A tree
// whose fetch finds every slot busy waits in a bounded FIFO (FetchQueue
// entries, one per txid) and starts when a slot frees; one that finds the
// queue full as well is dropped (counted), and a batch that parks for it
// later may ask again. A fetch that fails for a reason other than a definite
// miss (an error, a spent rate, a timeout) is retried after a backoff that
// doubles each time, up to FetchAttempts attempts per tree. The attempts
// are kept by the park with the tree's parked batches (Park.FetchAttempt),
// so they end when every batch parked on the tree has been released or has
// expired, and a queued or retrying fetch whose batches are all gone is
// dropped (abandoned) rather than started: no fetch outlives the park's
// deadline for its tree. A txid is running, queued or waiting to retry at
// most once, and every source's own caps (the HTTP source's one request
// per txid, negative cache and rates) apply to every attempt, so the queue
// never makes the router a fetch amplifier: at most MaxFetches requests in
// flight, FetchQueue waiting, and FetchAttempts per tree per wait.

// Fetch scheduling defaults.
const (
	// DefaultFetchQueue bounds the trees waiting for a fetch slot.
	DefaultFetchQueue = 64
	// DefaultFetchAttempts bounds the fetches of one tree while its batches
	// wait: the first and up to two retries.
	DefaultFetchAttempts = 3
)

// fetchWait is a tree waiting for a fetch slot.
type fetchWait struct {
	txid chainhash.Hash
	// retry: a retry after a failed attempt (counted as one when it
	// starts).
	retry bool
}

// requestFetch asks for txid's tree for a batch that just parked for it: a
// fetch starts, or queues for a slot. Nothing happens when a fetch of txid
// is running, queued or waiting to retry, when its attempts are spent, or
// when its latest attempt started within the backoff.
func (v *Verifier) requestFetch(txid chainhash.Hash) {
	if v.source == nil || v.closed.Load() {
		return
	}
	v.fetchMu.Lock()
	defer v.fetchMu.Unlock()
	if v.fetchBusyLocked(txid) {
		return
	}
	if len(v.fetching) < v.maxFetches {
		v.startLocked(txid)
		return
	}
	if waiting, made := v.park.FetchAttempts(txid); !waiting || made >= v.maxAttempts {
		return
	}
	v.enqueueLocked(fetchWait{txid: txid})
}

func (v *Verifier) fetchBusyLocked(txid chainhash.Hash) bool {
	if _, ok := v.fetching[txid]; ok {
		return true
	}
	if _, ok := v.fetchQueued[txid]; ok {
		return true
	}
	_, ok := v.fetchRetry[txid]
	return ok
}

// startLocked starts a fetch of txid when the park grants an attempt, for
// the oldest known claim waiting (or the oldest claim). The caller holds
// fetchMu and has checked that a slot is free.
func (v *Verifier) startLocked(txid chainhash.Hash) FetchVerdict {
	pubs, known := v.park.Claims(txid)
	if len(pubs) == 0 {
		return FetchIdle
	}
	claim := pubs[0]
	for i, k := range known {
		if k {
			claim = pubs[i]
			break
		}
	}
	vd := v.park.FetchAttempt(txid, time.Now(), v.fetchBackoff, v.maxAttempts)
	if vd != FetchStart {
		return vd
	}
	if len(v.fetching) == 0 {
		v.fetchIdle = make(chan struct{})
	}
	v.fetching[txid] = struct{}{}
	v.counters.TreeFetches.Add(1)
	go v.fetch(txid, claim)
	return FetchStart
}

// enqueueLocked queues w for a slot. A full queue first drops what no
// batch waits for any more; if it is still full, w is dropped.
func (v *Verifier) enqueueLocked(w fetchWait) {
	if len(v.fetchQueue) >= v.maxFetchQueue {
		kept := v.fetchQueue[:0]
		for _, q := range v.fetchQueue {
			if v.park.Waiting(q.txid) {
				kept = append(kept, q)
				continue
			}
			delete(v.fetchQueued, q.txid)
			v.counters.TreeFetchAbandonedIdle.Add(1)
		}
		clear(v.fetchQueue[len(kept):])
		v.fetchQueue = kept
	}
	if len(v.fetchQueue) >= v.maxFetchQueue {
		v.counters.TreeFetchDroppedFull.Add(1)
		return
	}
	v.fetchQueue = append(v.fetchQueue, w)
	v.fetchQueued[w.txid] = struct{}{}
	v.counters.TreeFetchEnqueued.Add(1)
}

// fillLocked starts queued fetches, oldest first, while slots are free.
// The queue holds entries only while every slot is busy, so it is empty
// whenever no fetch runs.
func (v *Verifier) fillLocked() {
	for len(v.fetching) < v.maxFetches && len(v.fetchQueue) > 0 {
		w := v.fetchQueue[0]
		v.fetchQueue[0] = fetchWait{}
		v.fetchQueue = v.fetchQueue[1:]
		delete(v.fetchQueued, w.txid)
		if v.closed.Load() {
			v.counters.TreeFetchAbandonedIdle.Add(1)
			continue
		}
		v.countStart(v.startLocked(w.txid), w.retry)
	}
	if len(v.fetchQueue) == 0 {
		v.fetchQueue = nil
	}
}

// countStart counts what became of a queued or retrying fetch. A fetch not
// yet due is dropped uncounted: a queued first attempt behind a definite
// miss, which a later batch may ask for again.
func (v *Verifier) countStart(vd FetchVerdict, retry bool) {
	switch vd {
	case FetchStart:
		if retry {
			v.counters.TreeFetchRetries.Add(1)
		}
	case FetchIdle:
		v.counters.TreeFetchAbandonedIdle.Add(1)
	case FetchSpent:
		v.counters.TreeFetchAbandonedAttempts.Add(1)
	}
}

// fetchDone ends a fetch of txid: a slot frees for the queue, and a failed
// attempt that may be retried waits out its backoff.
func (v *Verifier) fetchDone(txid chainhash.Hash, retry bool) {
	v.fetchMu.Lock()
	defer v.fetchMu.Unlock()
	delete(v.fetching, txid)
	if len(v.fetching) == 0 {
		close(v.fetchIdle)
	}
	if retry && !v.closed.Load() {
		switch waiting, made := v.park.FetchAttempts(txid); {
		case !waiting:
			v.counters.TreeFetchAbandonedIdle.Add(1)
		case made >= v.maxAttempts:
			v.counters.TreeFetchAbandonedAttempts.Add(1)
		default:
			d := v.fetchBackoff << min(made-1, 16)
			v.fetchRetry[txid] = time.AfterFunc(d, func() { v.retryFetch(txid) })
		}
	}
	v.fillLocked()
}

// retryFetch runs when a retry's backoff has passed: the fetch starts, or
// queues for a slot, or is abandoned if no batch waits for it any more.
func (v *Verifier) retryFetch(txid chainhash.Hash) {
	v.fetchMu.Lock()
	defer v.fetchMu.Unlock()
	if _, ok := v.fetchRetry[txid]; !ok {
		return // dropped by Close
	}
	delete(v.fetchRetry, txid)
	if v.closed.Load() {
		v.counters.TreeFetchAbandonedIdle.Add(1)
		return
	}
	if len(v.fetching) < v.maxFetches {
		v.countStart(v.startLocked(txid), true)
		return
	}
	if !v.park.Waiting(txid) {
		v.counters.TreeFetchAbandonedIdle.Add(1)
		return
	}
	v.enqueueLocked(fetchWait{txid: txid, retry: true})
}

// dropFetchWaits abandons every queued and retrying fetch (Close).
func (v *Verifier) dropFetchWaits() {
	v.fetchMu.Lock()
	defer v.fetchMu.Unlock()
	for id, t := range v.fetchRetry {
		t.Stop()
		delete(v.fetchRetry, id)
		v.counters.TreeFetchAbandonedIdle.Add(1)
	}
	for _, w := range v.fetchQueue {
		delete(v.fetchQueued, w.txid)
		v.counters.TreeFetchAbandonedIdle.Add(1)
	}
	v.fetchQueue = nil
}

// FetchQueueLen is how many trees wait for a fetch slot now.
func (v *Verifier) FetchQueueLen() int {
	v.fetchMu.Lock()
	defer v.fetchMu.Unlock()
	return len(v.fetchQueue)
}

// FetchRetrying is how many trees wait out a retry's backoff now.
func (v *Verifier) FetchRetrying() int {
	v.fetchMu.Lock()
	defer v.fetchMu.Unlock()
	return len(v.fetchRetry)
}

// FetchLimits returns the fetch slots, the queue bound and the attempts per
// tree as the verifier applies them.
func (v *Verifier) FetchLimits() (slots, queue, attempts int) {
	return v.maxFetches, v.maxFetchQueue, v.maxAttempts
}
