// Package tags holds bgateway's wire identifiers: the PushDrop tags that mark
// funding-tree outputs and the BCA registration output, and the BRC-42/43
// protocol triple that tree outputs and carrier inputs are derived under.
//
// PROVISIONAL. The tag values below are placeholders. The real values are
// assigned by the bcommon tag and protocol registry (boundary decision D10):
// the design's "bg" prefix collides with borg, so bgateway uses "gw" until the
// registry rules. Every tag and protocol name is checked against that registry
// at each contract freeze; nothing here is frozen yet.
package tags

import "github.com/bsv-blockchain/go-sdk/wallet"

// Funding is the single field of every funding-tree output: "gw" then 0x01.
// It is a string constant so no caller can alter it; use []byte(Funding).
// PROVISIONAL (D10).
const Funding = "gw\x01"

// Registration is the first field of the tree's BCA registration output:
// "gw" then 0x04. PROVISIONAL (D10).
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

// Counterparty is "anyone": a reader derives the lock key from the publisher's
// identity key alone. The publisher derives with forSelf true.
var Counterparty = wallet.Counterparty{Type: wallet.CounterpartyTypeAnyone}

// ForSelf is the publisher-side forSelf flag of the flow derivation.
const ForSelf = true
