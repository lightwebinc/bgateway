package tags

import (
	"testing"

	"github.com/bsv-blockchain/go-sdk/wallet"
)

// TestRegistryValues pins the identifiers bcommon's registry assigns to
// bgateway.
func TestRegistryValues(t *testing.T) {
	if Protocol != (wallet.Protocol{SecurityLevel: wallet.SecurityLevelEveryApp, Protocol: "ip gateway"}) {
		t.Fatalf("protocol %+v", Protocol)
	}
	if Funding != "gw\x01" {
		t.Fatalf("tag %q", Funding)
	}
	if Counterparty.Type != wallet.CounterpartyTypeAnyone || !ForSelf {
		t.Fatalf("counterparty %+v, forSelf %v", Counterparty, ForSelf)
	}
}
