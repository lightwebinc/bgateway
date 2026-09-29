// Package verify is the router's batch verification pipeline (design
// sections 3.2 and 6.3), cheapest check first: the object bound, the BEEF
// decode, tree membership (the tree's BUMP and its derivation from the
// claimed publisher verified once and cached), the per-tree spent set, the
// carrier's non-finality, the ONE input signature under the tree output's
// key, and agreement of the record's publisher and topic with the tree and
// the delivery.
//
// A tree verified on a miss is held only once a carrier spending it has
// verified; until then it waits in a bounded pending cache (PendingCache), so
// copies of a carrier with a bad signature cost the tree check once and can
// never evict a held tree. A tree check that refuses the claimed publisher
// leaves the registration's identity hash in a small bounded cache, so copies
// claiming anyone else are refused by a hash compare, also for one tree
// check in all. On a held tree the carrier's keys are compared as
// bytes with the cached flow key, not parsed, and the carrier's txid is the
// one the BEEF parse computed.
//
// The frame ContentID check of design section 3.2 step 3 is the plane edge's:
// a delivery record (BRC-149) carries the TopicID and the payload but no
// ContentID, so a router reading delivery records trusts the edge's check.
//
// A txid-only carrier whose tree is unknown is refused at once by the
// synchronous API (Verify, VerifyTopic, VerifyDelivery). The asynchronous
// API (VerifyDeliveryAsync, VerifyTopicAsync) checks it under its claimed
// publisher's flow key, its one signature included (prepark.go), parks it
// in a bounded Park until the tree arrives (a tree-carrying batch, AddTree,
// or a TreeSource fetch started on the miss), and then runs it through the
// whole pipeline, where the signature it passed stands for the tree's
// output it assumed; see async.go.
//
// Every refusal is a *Refusal carrying a Reason, and every Reason has a
// counter. A panic anywhere in the pipeline is recovered into ReasonPanic as a
// second layer; the parse guards come first.
package verify
