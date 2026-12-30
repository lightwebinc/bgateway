package certspend

import (
	"bytes"
	"context"
	"net/netip"
	"testing"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/bca"
	"github.com/lightwebinc/bcommon/headerwork"

	"github.com/lightwebinc/bgateway/internal/bcatest"
)

// slow answers "unspent" after a while, or not at all before ctx ends.
type slow struct{ d time.Duration }

func (s slow) Spender(ctx context.Context, _ string, _ uint32) (string, error) {
	select {
	case <-time.After(s.d):
		return "", nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// held makes n certificates checked under p (Spends set by the caller).
func held(t *testing.T, n int) (*Held[netip.Addr], bca.Params) {
	t.Helper()
	k, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{7}, 32))
	w, err := wallet.NewCompletedProtoWallet(k)
	if err != nil {
		t.Fatal(err)
	}
	store := headerwork.NewStore()
	var raw [][]byte
	var addrs []netip.Addr
	for i := 0; len(raw) < n; i++ { // 16 a registration: the test modifiers repeat past that
		pfx := netip.PrefixFrom(netip.AddrFrom16([16]byte{0x20, 0x01, 0x0d, 0xb8, 0, 0xa, 0, byte(i)}), 64)
		r, a := bcatest.Certs(t, w, "bgateway", store, 700+uint32(i), pfx, min(16, n-len(raw))) //nolint:gosec // small
		raw, addrs = append(raw, r...), append(addrs, a...)
	}
	h := NewHeld[netip.Addr]()
	for i, b := range raw {
		c, err := bca.ParseCert(b, 16<<10)
		if err != nil {
			t.Fatal(err)
		}
		key, err := ec.ParsePubKey(c.PublicKey[:])
		if err != nil {
			t.Fatal(err)
		}
		h.Add(addrs[i], Entry{Addr: addrs[i], Key: key, Cert: c})
	}
	return h, bca.Lab(bca.FromStore(store), 1)
}

// TestRecheckParallel: a pass checks RecheckWorkers at once, so 64
// certificates whose checks take 100 ms each pass in about 4 checks' time,
// not 64, and all are kept.
func TestRecheckParallel(t *testing.T) {
	h, p := held(t, 64)
	p.Spends = slow{100 * time.Millisecond}
	start := time.Now()
	if d := h.Recheck(context.Background(), p); d != 0 || h.Len() != 64 {
		t.Fatalf("%d dropped, %d held", d, h.Len())
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("a pass of 64 took %s", took)
	}
}

// TestRecheckPassBound: with a spend view that never answers, a pass ends
// within its limit whatever the count, dropping what it could not check;
// a holder that stops drops nothing.
func TestRecheckPassBound(t *testing.T) {
	h, p := held(t, 200)
	p.Spends = slow{time.Hour}
	h.pass = 300 * time.Millisecond
	start := time.Now()
	if d := h.Recheck(context.Background(), p); d != 200 || h.Len() != 0 {
		t.Fatalf("%d dropped, %d held", d, h.Len())
	}
	if took := time.Since(start); took > h.pass+time.Second {
		t.Fatalf("a pass with a silent view took %s, bound %s", took, h.pass)
	}

	h, p = held(t, 20)
	p.Spends = slow{time.Hour}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if d := h.Recheck(ctx, p); d != 0 || h.Len() != 20 {
		t.Fatalf("stopping: %d dropped, %d held", d, h.Len())
	}
}

// TestRecheckKept: in a kept set a certificate whose check runs out of
// time stops counting but stays, and counts again after a pass verifies it.
func TestRecheckKept(t *testing.T) {
	h0, p := held(t, 20)
	h := NewKept[netip.Addr]()
	h0.mu.Lock()
	for k, e := range h0.m {
		h.Add(k, e)
	}
	h0.mu.Unlock()
	h.pass = 200 * time.Millisecond
	p.Spends = slow{time.Hour}
	if d := h.Recheck(context.Background(), p); d != 20 || h.Len() != 0 || h.Out() != 20 {
		t.Fatalf("unanswered: %d dropped, %d held, %d out", d, h.Len(), h.Out())
	}
	if d := h.Recheck(context.Background(), p); d != 0 || h.Out() != 20 {
		t.Fatalf("again: %d counted twice, %d out", d, h.Out())
	}
	// The answered pass has the full PassLimit: verifying 20 certificates
	// under the race detector on a busy runner can take longer than 200 ms.
	h.pass = 0
	p.Spends = slow{0}
	if d := h.Recheck(context.Background(), p); d != 0 || h.Len() != 20 || h.Out() != 0 {
		t.Fatalf("answered: %d dropped, %d held, %d out", d, h.Len(), h.Out())
	}
}
