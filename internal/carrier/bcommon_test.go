package carrier

import (
	"bytes"
	"context"
	"testing"

	"github.com/bsv-blockchain/go-sdk/wallet"
	bcarrier "github.com/lightwebinc/bcommon/carrier"

	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/tags"
)

// TestFundingLockMatchesBcommon: the funding lock built here from the
// public flow key is byte for byte the one bcommon builds through a wallet
// under the same derivation and tag, and bcommon's reader takes it with the
// same key. The reader-side derivation is bcommon's.
func TestFundingLockMatchesBcommon(t *testing.T) {
	ctx := context.Background()
	id := lab.Key("bcommon parity")
	cw, err := wallet.NewCompletedProtoWallet(id)
	if err != nil {
		t.Fatal(err)
	}
	p := bcarrier.Params{Derivation: tags.Flow, FundingTag: []byte(tags.Funding)}
	want, err := bcarrier.FundingLock(ctx, cw, Originator, p)
	if err != nil {
		t.Fatal(err)
	}
	flow, err := ExpectedFlowKey(id.PubKey())
	if err != nil {
		t.Fatal(err)
	}
	got, err := FundingLock(flow)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(*got, *want) {
		t.Fatalf("funding lock differs from bcommon's:\n got %x\nwant %x", *got, *want)
	}
	key, ok := bcarrier.DecodeFunding(got, []byte(tags.Funding))
	if !ok || !key.IsEqual(flow) {
		t.Fatal("bcommon's reader does not take the funding lock")
	}
	mine, ok := DecodeFunding(want)
	if !ok || !mine.IsEqual(flow) {
		t.Fatal("the strict reader does not take bcommon's funding lock")
	}
	if LockTime != bcarrier.LockTime || Sequence != bcarrier.Sequence {
		t.Fatal("carrier finality constants differ from bcommon's")
	}
}
