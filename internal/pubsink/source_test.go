package pubsink

import (
	"bytes"
	"context"
	"errors"
	"net/netip"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/record"
)

// fakeSource hands out prepared trees and records every Use.
type fakeSource struct {
	trees []*SourceTree
	used  []string
	fail  error
}

func (f *fakeSource) NextTree(context.Context) (*SourceTree, error) {
	if len(f.trees) == 0 {
		return nil, errors.New("no tree left")
	}
	t := f.trees[0]
	f.trees = f.trees[1:]
	return t, nil
}

func (f *fakeSource) Use(txid chainhash.Hash, vout int) error {
	if f.fail != nil {
		return f.fail
	}
	f.used = append(f.used, txid.String()[:8]+":"+string(rune('0'+vout)))
	return nil
}

// sourceTree mints an m-output tree for signer on a lab chain (standing in
// for one minted on a real chain) with a registration output.
func sourceTree(t *testing.T, c *lab.Chain, s carrier.Signer, m int, label string) *transaction.Transaction {
	t.Helper()
	src, unlock, err := c.Fund(lab.Key(label), 1000)
	if err != nil {
		t.Fatal(err)
	}
	tree, err := carrier.BuildTree(context.Background(), s, carrier.TreeParams{Outputs: m, Satoshis: 1, Change: src.Outputs[0].LockingScript, Fee: 10},
		carrier.Funding{Source: src, Vout: 0, Unlocker: unlock})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Mine(tree); err != nil {
		t.Fatal(err)
	}
	return tree
}

// TestPublisherTreeSource: a publisher over a tree source and a wallet
// signer spends the source's trees from their first free output, asks Use
// before each carrier, carries each tree (Atomic BEEF) in its first batch,
// and sources every packet from the certified address of the tree its
// batch spends.
func TestPublisherTreeSource(t *testing.T) {
	ctx := context.Background()
	id := lab.Key("tree source publisher")
	w, err := carrier.NewSigner(id)
	if err != nil {
		t.Fatal(err)
	}
	c := lab.NewChain(41, 8)
	t1, t2 := sourceTree(t, c, w, 3, "funder one"), sourceTree(t, c, w, 3, "funder two")
	a1, a2 := netip.MustParseAddr("2001:db8:0:7::a1"), netip.MustParseAddr("2001:db8:0:7::a2")
	src := &fakeSource{trees: []*SourceTree{
		{Tx: t1, M: 3, Next: 0, Height: 1, Certified: a1},
		{Tx: t2, M: 3, Next: 1, Height: 2, Certified: a2},
	}}
	var log bytes.Buffer
	p, err := NewPublisher(ctx, PublisherConfig{Signer: w, Source: src, CertifiedSource: true, Topic: testTopic, Host: "h", Log: &log})
	if err != nil {
		t.Fatal(err)
	}
	pkts, _ := NewSyntheticSource(64)
	type want struct {
		tree   *transaction.Transaction
		vout   uint32
		addr   netip.Addr
		atomic bool
	}
	for i, w := range []want{{t1, 0, a1, true}, {t1, 1, a1, false}, {t1, 2, a1, false}, {t2, 1, a2, true}, {t2, 2, a2, false}} {
		s, err := p.Build(ctx, &Batch{Packets: [][]byte{pkts.Next(), pkts.Next()}, MaxPackets: 2})
		if err != nil {
			t.Fatalf("batch %d: %v", i, err)
		}
		if err := p.Prepare(ctx); err != nil {
			t.Fatal(err)
		}
		k, _, err := carrier.DecodeBEEF(s.Object, carrier.MaxObjectOpen)
		if err != nil {
			t.Fatal(err)
		}
		in := k.Inputs[0]
		if *in.SourceTXID != *w.tree.TxID() || in.SourceTxOutIndex != w.vout || (s.Entry.Encoding == EncodingAtomic) != w.atomic {
			t.Fatalf("batch %d spends %s:%d (%s)", i, in.SourceTXID, in.SourceTxOutIndex, s.Entry.Encoding)
		}
		parsed, err := carrier.ParseCarrier(k)
		if err != nil {
			t.Fatal(err)
		}
		rec, err := record.Decode(parsed.Record)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(rec.Publisher[:], id.PubKey().Compressed()) {
			t.Fatal("record names another publisher")
		}
		for _, pk := range rec.Packets {
			if netip.AddrFrom16([16]byte(pk[8:24])) != w.addr {
				t.Fatalf("batch %d packet source %x", i, pk[8:24])
			}
			if err := CheckUDP6(pk); err != nil {
				t.Fatalf("batch %d: %v", i, err)
			}
		}
	}
	if got := strings.Join(src.used, " "); got != t1.TxID().String()[:8]+":0 "+t1.TxID().String()[:8]+":1 "+t1.TxID().String()[:8]+":2 "+
		t2.TxID().String()[:8]+":1 "+t2.TxID().String()[:8]+":2" {
		t.Fatalf("uses %s", got)
	}
	if p.Trees() != 2 {
		t.Fatalf("trees %d", p.Trees())
	}
	// The source is spent: the next batch fails and uses nothing.
	if _, err := p.Build(ctx, &Batch{Packets: [][]byte{pkts.Next()}, MaxPackets: 1}); err == nil || len(src.used) != 5 {
		t.Fatalf("batch past the source: %v", err)
	}
	if !strings.Contains(log.String(), "chain=real") || !strings.Contains(log.String(), "address="+a2.String()) {
		t.Fatalf("send log:\n%s", log.String())
	}
}

// A Use that fails stops the batch before a carrier is built.
func TestPublisherTreeSourceUseFails(t *testing.T) {
	ctx := context.Background()
	w, _ := carrier.NewSigner(lab.Key("use fails"))
	tree := sourceTree(t, lab.NewChain(42, 8), w, 2, "use fails funder")
	src := &fakeSource{trees: []*SourceTree{{Tx: tree, M: 2, Certified: netip.MustParseAddr("2001:db8::7")}}, fail: errors.New("disk full")}
	p, err := NewPublisher(ctx, PublisherConfig{Signer: w, Source: src, Topic: testTopic, Host: "h"})
	if err != nil {
		t.Fatal(err)
	}
	pkts, _ := NewSyntheticSource(64)
	if _, err := p.Build(ctx, &Batch{Packets: [][]byte{pkts.Next()}, MaxPackets: 1}); err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Fatalf("%v", err)
	}
	if p.NextSeq() != 1 {
		t.Fatal("a failed batch took a seq")
	}
}

// NewPublisher refuses a configuration that names both or neither of a
// kind, and a source tree it cannot spend.
func TestPublisherSourceConfig(t *testing.T) {
	ctx := context.Background()
	id := lab.Key("config publisher")
	w, _ := carrier.NewSigner(id)
	tree := sourceTree(t, lab.NewChain(43, 8), w, 2, "config funder")
	good := func() *fakeSource {
		return &fakeSource{trees: []*SourceTree{{Tx: tree, M: 2, Certified: netip.MustParseAddr("2001:db8::7")}}}
	}
	chain := lab.NewChain(44, 8)
	for name, cfg := range map[string]PublisherConfig{
		"identity and signer":    {Identity: id, Signer: w, Chain: chain},
		"neither key":            {Chain: chain},
		"chain and source":       {Identity: id, Chain: chain, Source: good()},
		"neither tree":           {Identity: id},
		"certified without src":  {Identity: id, Chain: chain, CertifiedSource: true},
		"tree without proof":     {Signer: w, Source: &fakeSource{trees: []*SourceTree{{Tx: tree.ShallowClone(), M: 2}}}},
		"tree past its outputs":  {Signer: w, Source: &fakeSource{trees: []*SourceTree{{Tx: tree, M: 3}}}},
		"next past m":            {Signer: w, Source: &fakeSource{trees: []*SourceTree{{Tx: tree, M: 2, Next: 2}}}},
		"certified, no address":  {Signer: w, CertifiedSource: true, Source: &fakeSource{trees: []*SourceTree{{Tx: tree, M: 2}}}},
		"another signer's trees": {Identity: lab.Key("someone else"), Source: good()},
	} {
		cfg.Topic, cfg.Host = testTopic, "h"
		p, err := NewPublisher(ctx, cfg)
		if err == nil && name == "another signer's trees" {
			pkts, _ := NewSyntheticSource(64)
			_, err = p.Build(ctx, &Batch{Packets: [][]byte{pkts.Next()}, MaxPackets: 1})
		}
		if err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
	if _, err := NewPublisher(ctx, PublisherConfig{Signer: w, Source: good(), CertifiedSource: true, Topic: testTopic, Host: "h"}); err != nil {
		t.Fatal(err)
	}
}

// SetSource rewrites the source and keeps the UDP checksum right; it
// refuses what it cannot rewrite, unchanged.
func TestSetSource(t *testing.T) {
	src, _ := NewSyntheticSource(128)
	p := src.Next()
	a := netip.MustParseAddr("2001:db8:0:7:1234:5678:9abc:def0")
	if err := SetSource(p, a); err != nil {
		t.Fatal(err)
	}
	if netip.AddrFrom16([16]byte(p[8:24])) != a {
		t.Fatal("source not rewritten")
	}
	if err := CheckUDP6(p); err != nil {
		t.Fatal(err)
	}
	orig := append([]byte(nil), p...)
	if err := SetSource(p, netip.MustParseAddr("192.0.2.1")); !errors.Is(err, ErrPacket) || !bytes.Equal(p, orig) {
		t.Fatalf("IPv4 source: %v", err)
	}
	tcp := append([]byte(nil), orig...)
	tcp[6] = 6
	if err := SetSource(tcp, a); !errors.Is(err, ErrPacket) {
		t.Fatalf("TCP packet: %v", err)
	}
	if err := SetSource(orig[:40], a); !errors.Is(err, ErrPacket) {
		t.Fatalf("short packet: %v", err)
	}
	short := append([]byte(nil), orig...)
	short = short[:len(short)-1]
	if err := SetSource(short, a); !errors.Is(err, ErrPacket) {
		t.Fatalf("length mismatch: %v", err)
	}
}
