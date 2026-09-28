// Package policy is the shared policy record schema (design section 3.3),
// read here as policy B on the router side: which publishers and topics are
// served, which inner sources (optionally BCA-certified) and destinations
// (unicast prefixes, multicast groups) pass, 5-tuple filters, the inner MTU,
// per-publisher token-bucket rates, the rewrite rules the emitter applies,
// the router's modes, and the router's own age policy for late batches.
//
// A policy is a JSON document (see Config). Unknown fields are refused so a
// typo cannot silently widen what a router forwards. Empty allow lists fail
// closed: a policy with no topics serves none, and one with no inner_src or
// inner_dst prefixes forwards nothing.
package policy
