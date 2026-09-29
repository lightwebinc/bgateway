package verify

import (
	"context"
	"errors"
	"fmt"

	"github.com/bsv-blockchain/go-sdk/chainhash"
)

// The asynchronous API (design section 3.2, and the R1.1 tree_miss finding
// in docs/measurements.md section 11): only the first batch of a funding
// tree carries the tree (Atomic BEEF); the rest name it by txid (BEEF V2).
// When repair delays or loses that first batch, the txid-only batches
// behind it arrive first. The synchronous API refuses them at once
// (ReasonTreeUnknown); the asynchronous API parks them in a bounded Park
// until the tree arrives, in a tree-carrying batch, by AddTree, or by a
// TreeSource fetch started on the miss, and then verifies each through the
// whole pipeline (tree membership, spent set, the one ECDSA verification,
// the record) in arrival order. A batch whose tree does not arrive within
// the park's age is refused ReasonTreeUnknown, exactly as without the park;
// one evicted by a park bound is refused ReasonParkFull.
//
// Parking adds no verification work: a parked batch costs, when its tree
// arrives, what it would have cost had it arrived after the tree (a forged
// one pays its one signature check and is refused). Before parking, a batch
// pays only what the miss already paid plus its record's strict decode, so
// the claimed publisher can be checked against the admission hook and the
// refuted-claim cache and counted against its park quota. The park holds
// batches, never trees: a fetched tree waits in the pending cache like any
// tree verified on a miss, so nothing a parked batch or a fetch does can
// evict a held tree.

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
	var c checked
	b, r := v.attempt(ctx, object, topic, topicID, nil, &c)
	if r != nil && c.wait != nil {
		if r = v.parkBatch(ctx, object, topic, topicID, held, done, &c); r == nil {
			return
		}
	}
	res, err := v.settle(b, r)
	v.deliver(done, res, err)
	v.wake(&c)
}

// parkOverhead is a generous estimate of one parked entry's fixed cost
// beside the bytes it retains.
const parkOverhead = 512

// parkBatch parks a txid-only batch whose tree is unknown, or returns the
// refusal it gets instead.
func (v *Verifier) parkBatch(ctx context.Context, object []byte, topic string, topicID *[32]byte, held []byte, done func(*Batch, error), c *checked) *Refusal {
	rec, r := decodeRecord(c.wait)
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
	pb := &parkedBatch{ctx: ctx, object: object, topic: topic, done: done}
	if topicID != nil {
		id := *topicID
		pb.topicID = &id
	}
	ok, first := v.park.Put(c.treeID, claim, int64(len(held))+parkOverhead, pb)
	if !ok {
		return refuse(ReasonParkFull, fmt.Errorf("a batch of %d bytes exceeds the park's byte bound", len(held)))
	}
	// The tree may have become known between the lookup and the Put: a
	// release then took nothing, so release now.
	switch t, st := v.cache.Get(c.treeID); st {
	case Present:
		v.release(c.treeID, t)
	case Retired:
		v.release(c.treeID, nil)
	default:
		if pt := v.pending.Get(c.treeID); pt != nil {
			v.release(c.treeID, pt)
		} else if first {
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
// whole pipeline. hint, a tree that passed the tree check, stands in when
// neither cache holds it any more.
func (v *Verifier) release(txid chainhash.Hash, hint *Tree) {
	v.park.Release(txid, func(pb *parkedBatch) {
		var c checked
		b, r := v.attempt(pb.ctx, pb.object, pb.topic, pb.topicID, hint, &c)
		res, err := v.settle(b, r)
		v.park.Released(err == nil)
		v.deliver(pb.done, res, err)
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

// startFetch asks the source for txid off the packet path, at most one
// fetch per tree and MaxFetches in all.
func (v *Verifier) startFetch(txid chainhash.Hash, claim [33]byte) {
	if v.source == nil {
		return
	}
	v.fetchMu.Lock()
	if _, busy := v.fetching[txid]; busy || len(v.fetching) >= v.maxFetches {
		v.fetchMu.Unlock()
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

// fetch runs one fetch: the source's tree gets the full tree check for the
// parked batches' claims (a wrong claim costs a hash compare once the first
// check has refuted it), is held pending, and releases its batches.
func (v *Verifier) fetch(txid chainhash.Hash, claim [33]byte) {
	ok := false
	defer func() {
		if p := recover(); p != nil {
			ok = false
		}
		if !ok {
			v.counters.TreeFetchFailures.Add(1)
		}
		v.fetchMu.Lock()
		delete(v.fetching, txid)
		if len(v.fetching) == 0 {
			close(v.fetchIdle)
		}
		v.fetchMu.Unlock()
	}()
	ctx, cancel := context.WithTimeout(context.Background(), v.park.Options().MaxAge)
	defer cancel()
	tree, err := v.source.FetchTree(ctx, txid, claim)
	if err != nil || tree == nil || tree.MerklePath == nil {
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
	if v.cache.Stale(tree.MerklePath.BlockHeight) {
		return
	}
	for _, pub := range v.park.Claims(txid) {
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

// ExpireParked refuses every parked batch now as ReasonTreeUnknown (a
// shutdown).
func (v *Verifier) ExpireParked() { v.park.ExpireAll() }

// ParkStats returns the park's counters and gauges.
func (v *Verifier) ParkStats() ParkStats { return v.park.Stats() }

// ParkOptions returns the park's bounds as it applies them.
func (v *Verifier) ParkOptions() ParkOptions { return v.park.Options() }
