// Package pubsink is the publisher's side of the plane for measurement and
// the lab.
//
// It batches raw IP packets under the batch window (Batcher: maxPackets,
// maxBytes, maxWait), makes one object per batch on a stamp of a sheet
// (Publisher: Atomic BEEF with the sheet for the first batch on it, BEEF V2
// txid-only after it), wraps each object in a BRC-149 submission record
// under exactly one topic, and writes it to the plane's TCP ingress (the
// open port 8725 or the BEEF lane 8728). Every batch leaves one send log
// line.
//
// TreeStore serves the sheets a publisher spends from by txid, for a router
// that missed one.
//
// Packet sources: SyntheticSource (fixed-size IPv6/UDP with valid checksums)
// and PcapReader (classic pcap, bounded, no cgo).
//
// Nothing here disables or bypasses the plane's NACK repair.
package pubsink
