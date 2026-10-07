// Package bca is Bitcoin-Certified Addresses for inner source addresses:
// the committed modifier tree, the interface identifier derivation, its
// verification against a mined registering transaction, and the router's
// cached CertChecker.
//
// The construction is the one described in "IPv6 Bitcoin-Certified
// Addresses" (IEEE FNWF 2023, arXiv 2311.15842), implemented from the
// paper's description. It may be subject to third-party patent rights; this
// software grants none. Check before any production use. README.md in this
// directory states the construction, the lab relaxation of the
// proof-of-work rule and the choices made where the paper is unspecified.
package bca
