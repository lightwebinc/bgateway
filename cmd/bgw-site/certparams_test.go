package main

import (
	"context"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-sdk/block"

	"github.com/lightwebinc/bgateway/internal/certspend/spendtest"
	"github.com/lightwebinc/bgateway/internal/chain"
	"github.com/lightwebinc/bgateway/internal/lab"
)

// TestCertParams: a certified network checks certificates with a view of
// spends always, and under the lab rule only on a chain whose tip header
// shows regtest's bits, whatever "header_network" says.
func TestCertParams(t *testing.T) {
	ctx := context.Background()
	store := func(bits uint32) chain.Headers {
		s := lab.NewHeaderStore()
		s.RegisterHeader(0, &block.Header{Version: 1, Timestamp: 1_700_000_000, Bits: lab.RegtestBits})
		s.RegisterHeader(1, &block.Header{Version: 1, Timestamp: 1_700_000_600, Bits: bits})
		return chain.File(s)
	}
	a, b := spendtest.New(t), spendtest.New(t)
	n := &network{Name: "n", Certified: true}
	n.Members.Chain = []string{a.Spec(), b.Spec()}

	p, err := certParamsFor(ctx, n, store(0x1d00ffff))
	if err != nil || p.Spends == nil {
		t.Fatalf("the real rule: spends %v, %v", p.Spends, err)
	}
	n.LabBits = 1
	if p, err = certParamsFor(ctx, n, store(lab.RegtestBits)); err != nil || p.Spends == nil {
		t.Fatalf("lab bits on a regtest tip: spends %v, %v", p.Spends, err)
	}
	if _, err = certParamsFor(ctx, n, store(0x1d00ffff)); err == nil || !strings.Contains(err.Error(), "lab chain only") {
		t.Fatalf("lab bits on a tip with real bits: %v", err)
	}
	// A source that has no tip header to show: refused, not taken on its
	// label.
	if _, err = certParamsFor(ctx, n, chain.File(lab.NewHeaderStore())); err == nil || !strings.Contains(err.Error(), `"lab_bits": the header source's tip`) {
		t.Fatalf("lab bits with no tip header: %v", err)
	}
	n.LabBits = 0
	n.Members.Chain = nil
	if _, err = certParamsFor(ctx, n, store(0x1d00ffff)); err == nil {
		t.Fatal("certified with no view of spends was made")
	}
}
