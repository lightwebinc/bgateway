package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"net/netip"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	bcarrier "github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/fabric"
	"github.com/lightwebinc/bgateway/internal/policy/packet"
	"github.com/lightwebinc/bgateway/internal/stamp"
)

// TestBatchOf: the batch record and its packets are read out of an object
// as the publisher mints it, and a record is matched by its inner protocol.
func TestBatchOf(t *testing.T) {
	ctx := context.Background()
	k, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{0x44}, 32))
	w, err := wallet.NewCompletedProtoWallet(k)
	if err != nil {
		t.Fatal(err)
	}
	var id [33]byte
	copy(id[:], k.PubKey().Compressed())
	key := [16]byte{0xd1}
	lock, err := bcarrier.FundingLock(ctx, w, "bgateway", stamp.Params(key))
	if err != nil {
		t.Fatal(err)
	}
	nowhere := chainhash.Hash(sha256.Sum256(key[:]))
	sheet := transaction.NewTransaction()
	sheet.AddInput(&transaction.TransactionInput{SourceTXID: &nowhere, UnlockingScript: &script.Script{}, SequenceNumber: transaction.MaxTxInSequenceNum})
	for range 4 {
		sheet.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: lock})
	}
	goldentest.Proven(sheet, 900)
	const topic = "tm_bgw_lab"
	pkt := packet.BuildUDP(mustAP("[2001:db8:1::10]:4000"), mustAP("[2001:db8:2::20]:5000"), 64, []byte("dissect"))
	obj, _, err := fabric.Mint(ctx, w, "bgateway", id, fabric.Stamp{Sheet: sheet, Key: key, Vout: 2}, objfmt.TopicID(topic), 7, 1_700_000_000_000_000, [][]byte{pkt}, true)
	if err != nil {
		t.Fatal(err)
	}
	tx, _, _, err := carrier.DecodeBEEFWithID(obj, carrier.MaxObjectOpen)
	if err != nil {
		t.Fatal(err)
	}
	pk, b, pkts, err := batchOf(tx)
	if err != nil {
		t.Fatal(err)
	}
	if pk.Sheet != *sheet.TxID() || pk.Vout != 2 || b.Publisher != id || b.Seq != 7 || len(pkts) != 1 || !bytes.Equal(pkts[0], pkt) {
		t.Fatalf("stamp %s:%d, seq %d, %d packets", pk.Sheet, pk.Vout, b.Seq, len(pkts))
	}
	sub, err := carrier.Submission(topic, obj, carrier.MaxObjectOpen)
	if err != nil {
		t.Fatal(err)
	}
	raw := objfmt.EncodeBEEFDelivery(objfmt.TopicID(topic), sub)
	f := &flow{stream: append([]byte("noise before the record"), raw...)}
	recs := f.records(objfmt.TopicID(topic))
	if len(recs) != 1 || !recs[0].carries(17) || recs[0].carries(6) {
		t.Fatalf("%d records found", len(recs))
	}
}

func mustAP(s string) netip.AddrPort { return netip.MustParseAddrPort(s) }
