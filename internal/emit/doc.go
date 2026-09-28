// Package emit writes inner packets downstream after a batch passes
// verification and policy B (design section 5). Strip-and-emit writes each
// inner packet out: onto a Linux TUN device, or, for tests and the lab, as
// the payload of one UDP datagram to a fixed address. BEEF-through (handing
// the verified object to a next hop) is an interface only; its one
// implementation reports that it is not built.
//
// Before a packet leaves, the Rewriter applies the policy's rewrite rules:
// RFC 6296 NPTv6 checksum-neutral prefix translation of the inner source or
// destination, an optional DSCP, and the hop-limit (TTL) decrement that makes
// the router a hop, dropping a packet whose hop limit would reach zero.
package emit
