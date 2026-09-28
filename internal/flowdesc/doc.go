// Package flowdesc is the Flow Descriptor (design section 2): what a
// publisher publishes about one flow so a router can find its funding trees
// and check the inner source addresses its batches carry.
//
// A descriptor names the publisher's identity key, the topic, the funding
// tree txids, and the Bitcoin-Certified Address (BCA, design section 4)
// parameters of every inner source address the publisher uses:
//
//   - per registering tree (one of the listed funding trees, the transaction
//     whose registration output commits to the publisher's modifier root and
//     subnet prefix): the raw transaction, the 80-byte header of the block
//     that mined it, and the transaction's BUMP (BRC-74) in that block;
//   - per address: the address, its subnet prefix (a /64), the registering
//     tree it is certified under, the modifier, the collision count, and the
//     modifier's inclusion proof in the committed modifier tree.
//
// FOR NOW a descriptor is a local JSON file (one descriptor per file; a
// directory of them makes a Store). In the design it is a committed record
// of the publisher (a finger `flows` store record), versioned and
// attributable, fetched by the router through lookup; that is not built, and
// the JSON schema here is the prototype's, not a frozen format. The design's
// descriptor also carries the flow's rate, batch policy and the publisher's
// channel endpoint; those are not carried yet, and a document naming them is
// refused like any unknown field.
//
// Parsing is strict and bounded: the file size is checked before it is read,
// unknown and duplicate keys, and any key not spelled in ASCII lowercase
// letters and underscores, are refused (encoding/json alone matches keys by
// Unicode case folding, so "Topic" or a key with U+017F for 's' reaches a
// field, and it keeps the last duplicate), every list
// is bounded before its items are decoded, every hex string's length is
// checked before it is decoded, and the BUMP's declared height is checked
// before go-sdk parses it and must re-encode to exactly the bytes given.
//
// This package checks structure and internal consistency only (every
// registering tree is a listed tree, every address sits under its prefix and
// names a registration the descriptor carries, the BUMP names the
// transaction). Whether an address is certified, that is the proofs, the
// header's place in the router's chain and the proof-of-work rule, is
// internal/bca's CertChecker's question, asked per inner packet.
package flowdesc
