package tags

import (
	"testing"

	"github.com/bsv-blockchain/go-sdk/wallet"
)

// TestRegistryValues pins the identifiers bcommon's registry assigns to
// bgateway, and holds the flow derivation to the BRC-43 rules go-sdk
// applies (bcommon's pushdrop.Derivation.Validate).
func TestRegistryValues(t *testing.T) {
	if Protocol != (wallet.Protocol{SecurityLevel: wallet.SecurityLevelEveryApp, Protocol: "bgateway"}) || KeyIDFlow != "flow" {
		t.Fatalf("protocol %+v, key id %q", Protocol, KeyIDFlow)
	}
	if Funding != "gw\x01" || Registration != "gw\x04" {
		t.Fatalf("tags %q %q", Funding, Registration)
	}
	if Flow.Protocol != Protocol || Flow.KeyID != KeyIDFlow {
		t.Fatalf("Flow %+v", Flow)
	}
	if err := Flow.Validate(); err != nil {
		t.Fatal(err)
	}
	if Counterparty.Type != wallet.CounterpartyTypeAnyone || !ForSelf {
		t.Fatalf("counterparty %+v, forSelf %v", Counterparty, ForSelf)
	}
}
