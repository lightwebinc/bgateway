package verify

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
)

// The asynchronous API (design section 3.2, and the R1.1 tree_miss finding
// in docs/measurements.md section 11): only the first batch of a funding
// tree carries the tree (Atomic BEEF); the rest name it by txid (BEEF V2).
// When repair delays or loses that first batch, the txid-only batches
// behind it arrive first. The synchronous API refuses them at once
// (ReasonTreeMiss); the asynchronous API parks them in a bounded Park
// until the tree arrives, in a tree-carrying batch, by AddTree, or by a
// TreeSource fetch started on the miss, and then verifies each through the
// whole pipeline (tree membership, spent set, the one ECDSA verification,
// the record). A batch whose tree does not arrive within the park's age is
// refused ReasonTreeMiss, exactly as without the park; one evicted by a
// park bound, or with no room to park, is refused ReasonParkFull.
//
// Order. The batch that makes a tree known (it carries the tree) verifies
// at once and then releases the batches parked for it; that is the
// publisher's own order when its first batch was the one delayed. Every
// other batch of one tree is verified in the order it arrived: while
// batches wait for a tree or a release of it runs, a new arrival for that
// tree parks behind them even though the tree is known, and one goroutine
// at a time drains the tree's queue until it is empty (Park.Release). So
// the spent set is won by the earlier arrival, and a router tracking
// sequence numbers sees no regression the park made.
//
// Verify before parking (prepark.go). Before a batch parks, its record is
// decoded strictly (the claimed publisher), the claim is checked against the
// admission hook and the refuted-claim cache, and then the carrier and its
// ONE input signature are checked under the claimed publisher's flow key and
// the spent output that key implies. A batch that fails is refused (a bad
// signature as ReasonSignature) and never parked, so a forger cannot take a
// real publisher's park quota. On release the check stands when the tree's
// output is exactly the one it assumed, so a genuine parked batch still
// costs one signature check in all. The park holds batches, never trees: a
// fetched tree waits in the pending cache like any tree verified on a miss,
// so nothing a parked batch or a fetch does can evict a held tree.
//
// Unverified claims. A claim is known when the verifier holds a verified
// tree for it or Options.Known vouches for it (the router's allow list and
// flow descriptors); every other claim is unknown. Unknown claims share a
// bounded part of the park and evict only each other (see Park), and a
// tree source may rate them together (the HTTP source does), so a flood of
// forged records under random claims and random trees neither evicts a
// real publisher's parked batches nor spends its fetches.

// VerifyDeliveryAsync is VerifyDelivery for a caller that can wait. done is
// called exactly once with the result: before VerifyDeliveryAsync returns,
// or later, from another goroutine, for a batch that parked. rec is retained
// while the batch is parked (a verified Batch's Object aliases it), so the
// caller must not reuse it. done must not block for long: releases run in
// the goroutine that made the tree known.
func (v *Verifier) VerifyDeliveryAsync(ctx context.Context, rec []byte, done func(*Batch, error)) {
	var obj []byte
	var topic string
	var topicID *[32]byte
	var r *Refusal
	func() {
		defer func() {
			if p := recover(); p != nil {
				r = refuse(ReasonPanic, fmt.Errorf("%v", p))
			}
		}()
		obj, topic, topicID, r = v.splitDelivery(rec)
	}()
	if r != nil {
		v.deliver(done, nil, v.refused(r))
		return
	}
	v.runAsync(ctx, obj, topic, topicID, rec, done)
}

// VerifyTopicAsync is VerifyTopic for a caller that can wait; see
// VerifyDeliveryAsync.
func (v *Verifier) VerifyTopicAsync(ctx context.Context, object []byte, topic string, done func(*Batch, error)) {
	v.runAsync(ctx, object, topic, nil, object, done)
}

func (v *Verifier) runAsync(ctx context.Context, object []byte, topic string, topicID *[32]byte, held []byte, done func(*Batch, error)) {
	c := checked{async: !v.closed.Load()}
	b, r := v.attempt(ctx, object, topic, topicID, nil, &c)
	if r != nil && c.wait != nil {
		queued := c.queued
		if r = v.parkBatch(ctx, object, topic, topicID, held, done, &c); r == nil {
			return
		}
		if queued && !c.final {
			// The tree is known and the batch could not join the queue
			// behind its tree's parked batches: verify it now, out of
			// order, rather than refuse a batch that can verify. A check
			// it passed before it tried to park stands.
			c = checked{pre: c.pre}
			b, r = v.attempt(ctx, object, topic, topicID, nil, &c)
		}
	}
	res, err := v.settle(b, r)
	v.deliver(done, res, err)
	v.wake(&c)
}

// parkOverhead is a generous estimate of one parked entry's fixed cost
// beside the bytes it retains.
const parkOverhead = 512

// parkBatch parks a txid-only batch whose tree is unknown, or a batch whose
// tree is known but has batches queued (c.queued), or returns the refusal
// it gets instead. The batch is checked before it parks (prePark); a batch
// that fails that check is refused with c.final set.
func (v *Verifier) parkBatch(ctx context.Context, object []byte, topic string, topicID *[32]byte, held []byte, done func(*Batch, error), c *checked) *Refusal {
	tx := c.wait
	rec, r := decodeRecord(tx)
	c.wait = nil
	if r != nil {
		return r
	}
	claim := rec.Publisher
	if v.admit != nil && !v.admit(claim) {
		return refuse(ReasonBlocked, nil)
	}
	if r := v.refuted.refute(c.treeID, claim); r != nil {
		v.counters.RefutedHits.Add(1)
		return r
	}
	if v.closed.Load() {
		return refuse(ReasonTreeMiss, errors.New("verifier closed"))
	}
	known := v.KnownClaim(claim)
	pre, r := v.prePark(tx, claim, known, c)
	if r != nil {
		c.final = true
		return r
	}
	c.pre = pre
	pb := &parkedBatch{ctx: ctx, object: object, topic: topic, done: done, pre: pre}
	if topicID != nil {
		id := *topicID
		pb.topicID = &id
	}
	if !v.park.Put(c.treeID, claim, known, int64(len(held))+parkOverhead, pb) {
		return refuse(ReasonParkFull, fmt.Errorf("no room to park a batch of %d bytes", len(held)))
	}
	if v.closed.Load() {
		// Closed while parking: Close's expiry may have run before the Put.
		v.park.ExpireAll()
		return nil
	}
	// The tree may have become known between the lookup and the Put (or
	// was known: a queued batch): a release then took nothing, so release
	// now. A release already running takes the batch instead.
	switch t, st := v.cache.Get(c.treeID); st {
	case Present:
		v.release(c.treeID, t)
	case Retired:
		v.release(c.treeID, nil)
	default:
		if pt := v.pending.Get(c.treeID); pt != nil {
			v.release(c.treeID, pt)
		} else if v.park.FetchDue(c.treeID, time.Now(), v.fetchBackoff) {
			v.startFetch(c.treeID, claim)
		}
	}
	return nil
}

// wake releases the batches parked for a tree this pass made known (or
// found retired, which refuses them now rather than at their expiry).
func (v *Verifier) wake(c *checked) {
	switch {
	case c.tree != nil:
		if v.park.Waiting(c.tree.Txid) {
			v.release(c.tree.Txid, c.tree)
		}
	case c.retired:
		if v.park.Waiting(c.treeID) {
			v.release(c.treeID, nil)
		}
	}
}

// release verifies every batch parked for txid, oldest first, through the
// whole pipeline, including batches that park for it while it runs. hint, a
// tree that passed the tree check, stands in when neither cache holds it
// any more.
func (v *Verifier) release(txid chainhash.Hash, hint *Tree) {
	v.park.Release(txid, func(pb *parkedBatch) {
		c := checked{pre: pb.pre}
		b, r := v.attempt(pb.ctx, pb.object, pb.topic, pb.topicID, hint, &c)
		res, err := v.settle(b, r)
		v.park.Released(err == nil)
		v.deliver(pb.done, res, err)
	})
}

// refuseParked refuses every batch parked for txid with why, now.
func (v *Verifier) refuseParked(txid chainhash.Hash, why Reason, msg string) {
	v.park.Release(txid, func(pb *parkedBatch) {
		v.park.Released(false)
		v.deliver(pb.done, nil, v.refused(refuse(why, errors.New(msg))))
	})
}

// dropParked is the park's expiry and eviction: the batch is refused with
// the park's reason.
func (v *Verifier) dropParked(pb *parkedBatch, why Reason) {
	msg := "tree not known within the park's age"
	if why == ReasonParkFull {
		msg = "evicted by a park bound"
	}
	v.deliver(pb.done, nil, v.refused(refuse(why, errors.New(msg))))
}

// deliver calls done, recovering a panic in it: releases and expiries run
// on goroutines (a timer, a fetch) whose panic would end the process.
func (v *Verifier) deliver(done func(*Batch, error), b *Batch, err error) {
	defer func() {
		if p := recover(); p != nil {
			v.counters.CallbackPanics.Add(1)
		}
	}()
	if err != nil {
		done(nil, err)
		return
	}
	done(b, nil)
}

// KnownClaim reports whether a claimed publisher is known: the verifier
// holds a verified tree of it, or Options.Known vouches for it. Parking and
// the HTTP tree source treat unknown claims as one crowd (see Park).
func (v *Verifier) KnownClaim(pub [33]byte) bool {
	if v.known != nil && v.known(pub) {
		return true
	}
	return v.cache.HoldsPublisher(pub)
}

// startFetch asks the source for txid off the packet path, at most one
// fetch per tree and MaxFetches in all. The caller has checked the claim
// against the admission hook and the refuted cache, and FetchDue.
func (v *Verifier) startFetch(txid chainhash.Hash, claim [33]byte) {
	if v.source == nil || v.closed.Load() {
		return
	}
	v.fetchMu.Lock()
	if _, busy := v.fetching[txid]; busy {
		v.fetchMu.Unlock()
		return
	}
	if len(v.fetching) >= v.maxFetches {
		v.fetchMu.Unlock()
		v.counters.TreeFetchSkipped.Add(1)
		return
	}
	if len(v.fetching) == 0 {
		v.fetchIdle = make(chan struct{})
	}
	v.fetching[txid] = struct{}{}
	v.fetchMu.Unlock()
	v.counters.TreeFetches.Add(1)
	go v.fetch(txid, claim)
}

// retryFetch starts another fetch of txid if batches still wait for it and
// none was due within the backoff, for the oldest known claim waiting (or
// the oldest claim).
func (v *Verifier) retryFetch(txid chainhash.Hash) {
	if v.closed.Load() {
		return
	}
	pubs, known := v.park.Claims(txid)
	if len(pubs) == 0 {
		return
	}
	claim := pubs[0]
	for i, k := range known {
		if k {
			claim = pubs[i]
			break
		}
	}
	if v.park.FetchDue(txid, time.Now(), v.fetchBackoff) {
		v.counters.TreeFetchRetries.Add(1)
		v.startFetch(txid, claim)
	}
}

// fetch runs one fetch: the source's tree gets the full tree check for the
// parked batches' claims (a wrong claim costs a hash compare once the first
// check has refuted it), is held pending, and releases its batches. A fetch
// that fails for a reason other than a definite miss (an error, a spent
// rate, a timeout) is retried after the backoff while batches still wait.
func (v *Verifier) fetch(txid chainhash.Hash, claim [33]byte) {
	ok, counted, retry := false, false, false
	defer func() {
		if p := recover(); p != nil {
			ok, counted, retry = false, false, false
		}
		if !ok && !counted {
			v.counters.TreeFetchFailures.Add(1)
		}
		v.fetchMu.Lock()
		delete(v.fetching, txid)
		if len(v.fetching) == 0 {
			close(v.fetchIdle)
		}
		v.fetchMu.Unlock()
		if retry && !v.closed.Load() {
			time.AfterFunc(v.fetchBackoff, func() { v.retryFetch(txid) })
		}
	}()
	ctx, cancel := context.WithTimeout(v.base, v.park.Options().MaxAge)
	defer cancel()
	tree, err := v.source.FetchTree(ctx, txid, claim)
	if err != nil || tree == nil || tree.MerklePath == nil {
		retry = err != nil && !errors.Is(err, ErrTreeNotFound)
		return
	}
	id := tree.TxID()
	if *id != txid {
		return
	}
	// The tree may have arrived another way while the fetch ran.
	if t, st := v.cache.Get(txid); st != Absent {
		ok = true
		v.release(txid, t)
		return
	}
	if t := v.pending.Get(txid); t != nil {
		ok = true
		v.release(txid, t)
		return
	}
	// A tree below the retired watermark is refused for its batches now,
	// as tree_retired, not left to expire as tree_miss.
	if v.cache.Stale(tree.MerklePath.BlockHeight) {
		v.refuseParked(txid, ReasonTreeRetired, "fetched tree is below the retired watermark")
		return
	}
	pubs, _ := v.park.Claims(txid)
	if len(pubs) == 0 {
		// Nothing waits any more (released another way, expired or
		// evicted): not a failure of the fetch.
		counted = true
		return
	}
	for _, pub := range pubs {
		if v.admit != nil && !v.admit(pub) {
			continue
		}
		if r := v.refuted.refute(txid, pub); r != nil {
			v.counters.RefutedHits.Add(1)
			continue
		}
		t, r := v.checkTree(ctx, tree, id, pub)
		if r != nil {
			continue
		}
		v.pending.Put(t)
		v.counters.TreesFetched.Add(1)
		ok = true
		v.release(txid, t)
		return
	}
}

// Close stops the asynchronous API for a shutdown: fetches in flight are
// cancelled, what is parked is refused now as ReasonTreeMiss, a later
// arrival is not parked, and Close waits until every release, expiry and
// fetch has finished (Drain), or ctx ends. It is safe to call more than
// once.
func (v *Verifier) Close(ctx context.Context) error {
	v.closed.Store(true)
	v.cancel()
	v.park.ExpireAll()
	return v.Drain(ctx)
}

// Drain waits until nothing is parked, every release and expiry has been
// delivered, and no fetch is in flight, or ctx ends.
func (v *Verifier) Drain(ctx context.Context) error {
	if err := v.park.Wait(ctx); err != nil {
		return err
	}
	v.fetchMu.Lock()
	idle := v.fetchIdle
	v.fetchMu.Unlock()
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ExpireParked refuses every parked batch now as ReasonTreeMiss (a
// shutdown).
func (v *Verifier) ExpireParked() { v.park.ExpireAll() }

// ParkStats returns the park's counters and gauges.
func (v *Verifier) ParkStats() ParkStats { return v.park.Stats() }

// ParkOptions returns the park's bounds as it applies them.
func (v *Verifier) ParkOptions() ParkOptions { return v.park.Options() }
