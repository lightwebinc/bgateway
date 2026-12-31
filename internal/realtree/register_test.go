package realtree

import (
	"context"
	"errors"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/block"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/bcommon/bca"
	"github.com/lightwebinc/bcommon/headerwork"
	"github.com/lightwebinc/bcommon/publish"
)

// TestRegister: the station registers once, in a transaction of its own
// under the bcommon bca profile; the home keeps it across a reopen; every
// modifier gives an address that verifies against the block's header; a
// second registration is refused; and sheets minted after carry none.
func TestRegister(t *testing.T) {
	ctx := context.Background()
	h, f, n := fundedHome(t)
	f.AutoMine = true
	pfx := netip.MustParsePrefix("2001:db8:0:7::/64")
	var notes []string
	p := RegisterParams{Prefix: pfx, Modifiers: 4, LabBits: 1, Note: func(format string, args ...any) { notes = append(notes, format) }}
	if _, _, err := h.Certificate(0, 0); err == nil {
		t.Fatal("a certificate before any registration")
	}
	poolBefore := h.wallet.Pool.Outputs()
	r, err := h.Register(ctx, n, p)
	if err != nil {
		t.Fatal(err)
	}
	if !r.Proven() || r.Prefix != pfx.String() || len(r.Modifiers) != 4 || r.Fee == 0 {
		t.Fatalf("the record: %+v", r)
	}
	if len(h.wallet.Pool.Outputs()) != len(poolBefore) {
		t.Fatalf("the pool went from %d coins to %d: the change did not come back", len(poolBefore), len(h.wallet.Pool.Outputs()))
	}
	tx, err := transaction.NewTransactionFromHex(r.Tx)
	if err != nil {
		t.Fatal(err)
	}
	if reg, vout, err := bca.FindRegistration(tx); err != nil || vout != 0 || reg.Prefix != [8]byte(pfx.Addr().AsSlice()[:8]) {
		t.Fatalf("the transaction's registration: %+v at %d, %v", reg, vout, err)
	}

	// The home keeps it.
	dir := h.Dir()
	h.Close()
	h, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	if got, ok := h.Registration(); !ok || got.Txid != r.Txid {
		t.Fatalf("after a reopen: %+v, %v", got, ok)
	}

	hdr, err := block.NewHeaderFromHex(r.Header)
	if err != nil {
		t.Fatal(err)
	}
	store := headerwork.NewStore()
	store.RegisterHeader(r.Height, hdr)
	seen := map[netip.Addr]bool{}
	for mod := range 4 {
		c, addr, err := h.Certificate(mod, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := bca.Verify(ctx, addr, h.Signer().Identity, c, bca.Lab(bca.FromStore(store), 1)); err != nil {
			t.Fatalf("modifier %d: %v", mod, err)
		}
		if !pfx.Contains(addr) || seen[addr] {
			t.Fatalf("modifier %d: address %v", mod, addr)
		}
		seen[addr] = true
		// The certificate's bytes read back to the same certificate.
		b, err := c.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := bca.ParseCert(b, 0); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := h.Certificate(4, 0); err == nil {
		t.Fatal("a fifth modifier of four")
	}

	if _, err := h.Register(ctx, n, p); err == nil || !strings.Contains(err.Error(), "registered already") {
		t.Fatalf("a second registration: %v", err)
	}
	bad := p
	bad.Prefix = netip.MustParsePrefix("2001:db8::/48")
	if _, err := bad.mintParams(); err == nil {
		t.Fatal("a /48 registered")
	}

	// A sheet minted now has no registration output.
	sp := mintParams(8)
	sp.SheetKey = &[16]byte{9}
	rec, err := h.Mint(ctx, n, sp)
	if err != nil {
		t.Fatal(err)
	}
	stx, _ := rec.Transaction()
	if _, _, err := bca.FindRegistration(stx); !errors.Is(err, bca.ErrRegistration) {
		t.Fatalf("a sheet with a registration: %v", err)
	}
}

// refusingSettler refuses every submission: nothing reaches the network.
type refusingSettler struct{ publish.Settler }

func (refusingSettler) Submit(context.Context, *transaction.Transaction) error {
	return errors.New("refused: no")
}

// unresolvedSettler submits, then answers that no verdict came: the
// transaction may yet mine.
type unresolvedSettler struct{ publish.Settler }

func (u unresolvedSettler) Submit(ctx context.Context, tx *transaction.Transaction) error {
	if err := u.Settler.Submit(ctx, tx); err != nil {
		return err
	}
	return &publish.UnresolvedError{TxID: tx.TxID().String()}
}

// TestRegisterSettlement: a registration that never reached the network is
// forgotten and its coin returned; one whose settlement is unresolved is
// kept pending, cannot be forgotten while the node holds it or once it is
// mined, and is finished by Prove.
func TestRegisterSettlement(t *testing.T) {
	ctx := context.Background()
	h, f, n := fundedHome(t)
	p := RegisterParams{Prefix: netip.MustParsePrefix("2001:db8:0:7::/64"), Modifiers: 2, LabBits: 1, Timeout: 300 * time.Millisecond, Poll: 10 * time.Millisecond}
	coins := len(h.wallet.Pool.Outputs())

	refused := n
	refused.Settler = refusingSettler{n.Settler}
	if _, err := h.Register(ctx, refused, p); err == nil {
		t.Fatal("a refused registration")
	}
	if _, ok := h.Registration(); ok || len(h.wallet.Pool.Outputs()) != coins {
		t.Fatalf("after a refusal: registration kept %v, %d coins (want %d)", ok, len(h.wallet.Pool.Outputs()), coins)
	}
	if _, err := h.ForgetRegistration(ctx, n); err == nil {
		t.Fatal("forgot a registration that is not there")
	}

	unresolved := n
	unresolved.Settler = unresolvedSettler{n.Settler}
	if _, err := h.Register(ctx, unresolved, p); err == nil {
		t.Fatal("an unresolved registration that never mined finished")
	}
	r, ok := h.Registration()
	if !ok || !r.Pending {
		t.Fatalf("an unresolved registration was not kept pending: %+v %v", r, ok)
	}
	if _, err := h.ForgetRegistration(ctx, Node{Asset: n.Asset}); err == nil || !strings.Contains(err.Error(), "unmined") {
		t.Fatalf("forgot a registration the node holds: %v", err)
	}
	f.Mine(1)
	if _, err := h.ForgetRegistration(ctx, n); !errors.Is(err, ErrMined) {
		t.Fatalf("forgot a mined registration: %v", err)
	}
	if _, err := h.Prove(ctx, n, MintParams{Timeout: time.Second, Poll: 10 * time.Millisecond, LabBits: 1}); err != nil {
		t.Fatal(err)
	}
	if r, _ := h.Registration(); !r.Proven() {
		t.Fatalf("prove did not finish the registration: %+v", r)
	}
}
