package carrier

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bgateway/internal/lab"
)

// The owner's rulings that keep the current behaviour are pinned here, so a
// change to any of them is a deliberate one.

// TestRulingG5RegistrationUnderFlowKey: the certified-address registration
// output is locked under the same flow key as the tree's funding outputs,
// byte for byte, and a tree whose registration is under any other key is
// not a funding tree.
func TestRulingG5RegistrationUnderFlowKey(t *testing.T) {
	f := newFixture(t, flowSigner, 8)
	sh, err := ReadTree(f.tree)
	if err != nil {
		t.Fatal(err)
	}
	fundKey, ok := DecodeFunding(f.tree.Outputs[0].LockingScript)
	if !ok {
		t.Fatal("output 0 is not a funding output")
	}
	_, regKey, ok := DecodeRegistration(f.tree.Outputs[sh.M].LockingScript)
	if !ok {
		t.Fatal("output M is not a registration output")
	}
	if !bytes.Equal(regKey.Compressed(), fundKey.Compressed()) || !bytes.Equal(regKey.Compressed(), sh.FlowKeyBytes[:]) {
		t.Fatal("the registration output is not under the funding outputs' flow key")
	}
	want, err := ExpectedFlowKey(f.identity.PubKey())
	if err != nil || !want.IsEqual(regKey) {
		t.Fatalf("the registration key is not the reader-derived flow key: %v", err)
	}

	other, err := ExpectedFlowKey(lab.Key("G5 stranger").PubKey())
	if err != nil {
		t.Fatal(err)
	}
	moved := cloneTree(f.tree)
	moved.Outputs[sh.M].LockingScript, err = RegistrationLock(other, sh.Registration)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ReadTree(moved); !errors.Is(err, ErrShape) {
		t.Fatalf("a registration under another key: %v", err)
	}
}

// TestRulingG7LockTimeExact: the carrier lock time is exactly 4102444800
// (2100-01-01T00:00:00Z). BuildCarrier writes it; a reader refuses one below
// as mineable and one above as the wrong shape.
func TestRulingG7LockTimeExact(t *testing.T) {
	if LockTime != 4102444800 {
		t.Fatalf("LockTime %d", LockTime)
	}
	f := newFixture(t, flowSigner, 2)
	k, err := BuildCarrier(context.Background(), f.signer, f.tree, 0, f.record(t, 1, 1))
	if err != nil {
		t.Fatal(err)
	}
	if k.LockTime != 4102444800 || k.Inputs[0].SequenceNumber != 0 {
		t.Fatalf("built lock time %d, sequence %d", k.LockTime, k.Inputs[0].SequenceNumber)
	}
	key, _ := DecodeFunding(f.tree.Outputs[0].LockingScript)
	for _, c := range []struct {
		lockTime uint32
		want     error
	}{
		{4102444800, nil},
		{4102444799, ErrMineable},
		{4102444801, ErrShape},
	} {
		v := k.ShallowClone()
		v.LockTime = c.lockTime
		if _, err := ParseCarrier(v); !errors.Is(err, c.want) && (c.want != nil || err != nil) {
			t.Fatalf("ParseCarrier at %d: %v, want %v", c.lockTime, err, c.want)
		}
		u := v.ShallowClone()
		u.Inputs[0].SourceTransaction = nil
		u.Inputs[0].SetSourceTxOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: f.tree.Outputs[0].LockingScript})
		if _, err := ParseCarrierUnder(u, key, key.Compressed(), 1); !errors.Is(err, c.want) && (c.want != nil || err != nil) {
			t.Fatalf("ParseCarrierUnder at %d: %v, want %v", c.lockTime, err, c.want)
		}
	}
}
