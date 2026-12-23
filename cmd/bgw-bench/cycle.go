package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	bcarrier "github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/fabric"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/policy"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/stamp"
)

const originator = "bgateway"

// build2 builds one shape's cycle: a sheet of m stamps mined on the lab
// chain and one batch on each stamp.
func build2(ctx context.Context, sh shape, m int, seed uint64) (*workload, error) {
	chain := lab.NewChain(seed, lab.DefaultDepth)
	k, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{byte(seed), 0x5a}, 16))
	w, err := wallet.NewCompletedProtoWallet(k)
	if err != nil {
		return nil, err
	}
	var id [33]byte
	copy(id[:], k.PubKey().Compressed())
	key := [record.SheetKeySize]byte{0xbe, byte(seed)}
	lock, err := bcarrier.FundingLock(ctx, w, originator, stamp.Params(key))
	if err != nil {
		return nil, err
	}
	// The checker reads the sheet's outputs and its Merkle path, not what
	// it spends: the input names no real coin.
	nowhere := chainhash.Hash(sha256.Sum256(key[:]))
	sheet := transaction.NewTransaction()
	sheet.AddInput(&transaction.TransactionInput{SourceTXID: &nowhere, UnlockingScript: &script.Script{},
		SequenceNumber: transaction.MaxTxInSequenceNum})
	for range m {
		sheet.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: lock})
	}
	if _, _, err := chain.Mine(sheet); err != nil {
		return nil, err
	}
	out := &workload{shape: sh, store: chain.Store, records: m}
	tid := objfmt.TopicID(topic)
	for vout := range m {
		var pkts [][]byte
		for i := range sh.count {
			pkts = append(pkts, buildPacket(vout*sh.count+i, sh.size))
		}
		st := fabric.Stamp{Sheet: sheet, Key: key, Vout: uint32(vout)}                                                               //nolint:gosec // below 65536
		obj, _, err := fabric.Mint(ctx, w, originator, id, st, tid, uint64(vout+1), uint64(time.Now().UnixMicro()), pkts, vout == 0) //nolint:gosec // small
		if err != nil {
			return nil, err
		}
		if vout == 0 {
			out.objCold = len(obj)
		} else {
			out.objV2 = len(obj)
		}
		sub, err := carrier.Submission(topic, obj, carrier.MaxObjectOpen)
		if err != nil {
			return nil, err
		}
		out.cycle = append(out.cycle, objfmt.EncodeBEEFDelivery(tid, sub)...)
	}
	return out, nil
}

// memSeen is a record of stamps used that lives for one cycle.
type memSeen struct {
	mu sync.Mutex
	m  map[postage.Outpoint][32]byte
}

func (s *memSeen) Lookup(o postage.Outpoint) ([32]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.m[o]
	return c, ok
}

func (s *memSeen) Add(o postage.Outpoint, c [32]byte, _ uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[o] = c
	return nil
}

func (*memSeen) Sync() error   { return nil }
func (*memSeen) Floor() uint32 { return 0 }

// cycle2 is one stream's checker for one cycle, and what to close after it.
type cycle2 struct {
	chk *fabric.Checker
	log *postage.Log
	dir string
}

// newCycle2 makes a checker with an empty record of stamps used: in memory,
// or (-stamps-dir) the router's durable log in a fresh file under that
// directory, which should be memory backed so the disk is not what is
// measured.
func (s *stage) newCycle2() (*cycle2, error) {
	c := &cycle2{}
	var seen postage.Seen = &memSeen{m: make(map[postage.Outpoint][32]byte, s.w.records)}
	if s.stampsDir != "" {
		dir, err := os.MkdirTemp(s.stampsDir, "bgw-bench-stamps-")
		if err != nil {
			return nil, err
		}
		lg, err := postage.OpenLog(filepath.Join(dir, "stamps.log"))
		if err != nil {
			_ = os.RemoveAll(dir)
			return nil, err
		}
		c.log, c.dir, seen = lg, dir, lg
	}
	chk, err := fabric.New(fabric.Config{
		Verifier: &postage.Verifier{Headers: s.w.store, MaxBytes: stamp.MaxProof,
			Policy: postage.Policy{MinValue: 1, MinConf: 1, Seen: seen}},
		MaxObject: min(carrier.MaxObjectOpen, stamp.MaxProof),
		Admit:     func(pub [33]byte, _ [32]byte) bool { return s.pol.AdmitPublisher(pub) },
	})
	if err != nil {
		c.close()
		return nil, err
	}
	c.chk = chk
	return c, nil
}

func (c *cycle2) close() {
	if c == nil {
		return
	}
	if c.log != nil {
		_ = c.log.Close()
	}
	if c.dir != "" {
		_ = os.RemoveAll(c.dir)
	}
}

// check2 is the router's intake for one delivery record, without
// the park: frame, split, check, and the batch policy reads.
func (s *stage) check2(ctx context.Context, c *cycle2, rec []byte) (*policy.Batch, error) {
	id, payload, n, err := objfmt.DecodeBEEFDelivery(rec)
	if err != nil || n != len(rec) {
		return nil, fmt.Errorf("framing: %v", err)
	}
	obj, topics, err := objfmt.SplitBEEFPayload(payload)
	if err != nil {
		return nil, err
	}
	name := ""
	for _, t := range topics {
		if objfmt.TopicID(t) == id {
			name = t
		}
	}
	if name == "" {
		return nil, errors.New("delivery TopicID names none of the record's topics")
	}
	b, rf := c.chk.Check(ctx, obj, id)
	if rf != nil {
		return nil, rf
	}
	return &policy.Batch{Publisher: b.Publisher, Topic: name, Seq: b.Seq,
		Packets: b.Packets, Created: b.Created, Sheet: b.Sheet, Output: b.Vout, Carrier: b.Carrier, Object: obj}, nil
}
