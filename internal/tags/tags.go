// Package tags holds bgateway's wire identifiers: the PushDrop tags that mark
// funding-tree outputs and the BCA registration output, and the BRC-42/43
// protocol triple that tree outputs and carrier inputs are derived under.
//
// The values are the ones bcommon's tag and protocol registry
// (github.com/lightwebinc/bcommon, docs/registry.md)
// assigns to bgateway: the protocol [1, "bgateway"], the key id "flow", and
// the prefix "gw" with the types 0x01 (funding) and 0x04 (registration). The
// prefix "bg" is not used; it collides with another application's.
// Record version 2 (internal/stamp) adds two key ids under the same protocol,
// to be entered in the registry when the pipeline moves to it: "batch" for
// the record's key, and 32 hex characters, one per sheet, for a stamp's key.
// The registry marks them provisional until bgateway first commits them on
// chain, so nothing here is frozen yet.
package tags

import (
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/pushdrop"
)

// Funding is the single field of every funding-tree output: "gw" then 0x01.
// It is a string constant so no caller can alter it; use []byte(Funding).
const Funding = "gw\x01"

// Registration is the first field of the tree's BCA registration output:
// "gw" then 0x04.
const Registration = "gw\x04"

// SecurityLevel is the BRC-43 security level of the flow derivation.
var SecurityLevel = wallet.SecurityLevelEveryApp

// ProtocolName is the BRC-43 protocol name. go-sdk refuses names under five
// characters; "bgateway" is eight.
const ProtocolName = "bgateway"

// KeyIDFlow is the BRC-43 key id for tree outputs and carrier inputs.
const KeyIDFlow = "flow"

// Protocol is the derivation protocol [1, "bgateway"].
var Protocol = wallet.Protocol{SecurityLevel: SecurityLevel, Protocol: ProtocolName}

// Flow is the flow derivation as bcommon's pushdrop.Derivation: the
// protocol and the key id every tree output and carrier input is locked
// under. A reader recomputes the lock key from the identity key alone with
// Flow.ExpectedLockingKey.
var Flow = pushdrop.Derivation{Protocol: Protocol, KeyID: KeyIDFlow}

// Counterparty is "anyone" (bcommon's pushdrop.Anyone): a reader derives the
// lock key from the publisher's identity key alone. The publisher derives
// with forSelf true.
var Counterparty = pushdrop.Anyone()

// ForSelf is the publisher-side forSelf flag of the flow derivation.
const ForSelf = true
