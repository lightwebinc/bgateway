// Package tags holds bgateway's wire identifiers: the PushDrop tag that marks
// a sheet's stamps, and the BRC-42/43 protocol that stamps and carriers are
// derived under.
//
// The values are the ones bcommon's tag and protocol registry
// (github.com/lightwebinc/bcommon, docs/registry.md) assigns to bgateway:
// the protocol [1, "ip gateway"] and the prefix "gw" with the type 0x01
// (funding). The prefix "bg" is not used; it collides with another
// application's. The key ids under the protocol are internal/stamp's:
// "batch" for the record's key, and 32 hex characters, one per sheet, for a
// stamp's key.
package tags

import (
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/pushdrop"
)

// Funding is the single field of every stamp: "gw" then 0x01.
// It is a string constant so no caller can alter it; use []byte(Funding).
const Funding = "gw\x01"

// SecurityLevel is the BRC-43 security level of the derivation.
var SecurityLevel = wallet.SecurityLevelEveryApp

// ProtocolName is the BRC-43 protocol name. go-sdk refuses names under five
// characters; "ip gateway" is ten.
const ProtocolName = "ip gateway"

// Protocol is the derivation protocol [1, "ip gateway"].
var Protocol = wallet.Protocol{SecurityLevel: SecurityLevel, Protocol: ProtocolName}

// Counterparty is "anyone" (bcommon's pushdrop.Anyone): a reader derives the
// lock key from the publisher's identity key alone. The publisher derives
// with forSelf true.
var Counterparty = pushdrop.Anyone()

// ForSelf is the publisher-side forSelf flag of the derivation.
const ForSelf = true
