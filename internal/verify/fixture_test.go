package verify

import (
	"context"
	"testing"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/record"
)

const testTopic = "tm_bgw_lab"

type fx struct {
	chain  *lab.Chain
	id     *ec.PrivateKey
	signer *carrier.FlowSigner
	flow   *ec.PublicKey
	tree   *transaction.Transaction
	m      int
}

// newFx mines a tree of m one-satoshi outputs for the identity labelled who.
func newFx(t testing.TB, seed uint64, who string, m int) *fx {
	t.Helper()
	c := lab.NewChain(seed, 12)
	c.GrindBits = 1
	return newFxOn(t, c, who, m)
}

// newFxOn mines the tree on an existing chain, so several publishers share
// one header store.
func newFxOn(t testing.TB, c *lab.Chain, who string, m int) *fx {
	t.Helper()
	ctx := context.Background()
	id := lab.Key(who)
	s, err := carrier.NewFlowSigner(id)
	if err != nil {
		t.Fatal(err)
	}
	src, unlock, err := c.Fund(lab.Key(who+" funder"), 1_000_000)
	if err != nil {
		t.Fatal(err)
	}
	tree, err := carrier.BuildTree(ctx, s, carrier.TreeParams{
		Outputs:      m,
		Satoshis:     1,
		Registration: carrier.Registration{ModifierRoot: [32]byte{7}, SubnetPrefix: [8]byte{0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1}},
		Change:       src.Outputs[0].LockingScript,
	}, carrier.Funding{Source: src, Vout: 0, Unlocker: unlock})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Mine(tree); err != nil {
		t.Fatal(err)
	}
	flow, _ := carrier.FlowKey(ctx, s)
	return &fx{chain: c, id: id, signer: s, flow: flow, tree: tree, m: m}
}

func (f *fx) record(t testing.TB, seq uint64, mut func(*record.Record)) []byte {
	t.Helper()
	r := &record.Record{Topic: testTopic, Seq: seq, Mode: record.ModeStripEmit, Created: 1, Salt: [8]byte{byte(seq), byte(seq >> 8)}}
	copy(r.Publisher[:], f.id.PubKey().Compressed())
	r.Packets = [][]byte{{0x60, 0, 0, 0, byte(seq)}, {0x45, 1, 2, 3}}
	if mut != nil {
		mut(r)
	}
	b, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func (f *fx) carrier(t testing.TB, vout uint32, rec []byte) *transaction.Transaction {
	t.Helper()
	k, err := carrier.BuildCarrier(context.Background(), f.signer, f.tree, vout, rec)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// manual builds and signs a carrier with any sequence, locktime and output,
// through the flow key.
func (f *fx) manual(t testing.TB, vout uint32, seq, lockTime uint32, outs ...*transaction.TransactionOutput) *transaction.Transaction {
	t.Helper()
	tx := transaction.NewTransaction()
	tx.LockTime = lockTime
	tx.AddInput(&transaction.TransactionInput{
		SourceTXID:              f.tree.TxID(),
		SourceTxOutIndex:        vout,
		SourceTransaction:       f.tree,
		SequenceNumber:          seq,
		UnlockingScriptTemplate: carrier.FlowUnlocker(context.Background(), f.signer),
	})
	for _, o := range outs {
		tx.AddOutput(o)
	}
	if err := tx.Sign(); err != nil {
		t.Fatal(err)
	}
	return tx
}

func (f *fx) recordOut(t testing.TB, key *ec.PublicKey, sats uint64, rec []byte) *transaction.TransactionOutput {
	t.Helper()
	s, err := carrier.RecordLock(key, rec)
	if err != nil {
		t.Fatal(err)
	}
	return &transaction.TransactionOutput{Satoshis: sats, LockingScript: s}
}

func atomicBEEF(t testing.TB, k *transaction.Transaction) []byte {
	t.Helper()
	b, err := carrier.AtomicBEEF(k)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func v2BEEF(t testing.TB, k *transaction.Transaction) []byte {
	t.Helper()
	b, err := carrier.BEEFTxidOnly(k)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// withUnlock re-encodes k (V2, txid-only tree) with its unlocking script
// replaced.
func withUnlock(t testing.TB, k *transaction.Transaction, s *script.Script) []byte {
	t.Helper()
	c := k.ShallowClone()
	c.Inputs[0].UnlockingScript = s
	return v2BEEF(t, c)
}
