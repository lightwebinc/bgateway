// Package bca is Bitcoin-Certified Addresses for inner source addresses
// (design section 4): the committed modifier tree, the interface identifier
// derivation, its verification against a mined registering transaction, and
// the router's cached CertChecker.
//
// The construction is Ducroux, "IPv6 Bitcoin-Certified Addresses" (IEEE FNWF
// 2023, arXiv 2311.15842), patented by nChain as WO2024115335A1; the owner
// has ruled to adopt it in the prototype. README.md in this directory states
// the construction, the lab relaxation of the proof-of-work rule and the
// choices made where the paper is unspecified.
package bca
