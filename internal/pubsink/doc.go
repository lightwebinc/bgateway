// Package pubsink is the R1.0/R1.1 measurement harness: the publisher's side
// of the plane and a test sink on a consumer's BEEF lane.
//
// The publisher side batches raw IP packets under the design's section 3.1
// window (Batcher: maxPackets, maxBytes, maxWait), mints one carrier per
// batch from a lab funding tree (Publisher: Atomic BEEF for the first batch
// of a tree, BEEF V2 txid-only after it), wraps each object in a BRC-149
// submission record under exactly one topic, and writes it to the plane's
// TCP ingress (the open port 8725 or the BEEF lane 8728). Every batch leaves
// one send log line.
//
// The sink side (Sink) accepts the edge listener's dial on the consumer's
// BEEF lane, reads BRC-149 delivery records (TopicID[32], u32 BE length, the
// submission record verbatim) with every length bounded before allocation,
// decodes the carrier's batch record to recover seq and created, stamps the
// arrival, optionally runs and times a pluggable Verifier, and writes one
// receive log line per object.
//
// Report joins the two logs: loss, duplicates, reordering, and latency
// percentiles per batch size. Latency across hosts is only as good as the
// clock sync between them (chrony); a same-host run measures the local path
// only.
//
// Packet sources: SyntheticSource (fixed-size IPv6/UDP with valid checksums)
// and PcapReader (classic pcap, bounded, no cgo).
//
// Nothing here disables or bypasses the plane's NACK repair: the harness
// measures latency with repair as the plane provides it.
package pubsink
