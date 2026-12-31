package realtree

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/bcommon/publish"
)

// queue is a broadcaster that takes a transaction and sends it nowhere: no
// verdict comes, and its status is what the test sets.
type queue struct {
	status string
	err    error
	ping   error
}

func (q *queue) Ping(context.Context) error { return q.ping }

func (*queue) Name() string { return "queue" }

func (*queue) Submit(_ context.Context, tx *transaction.Transaction) error {
	return &publish.UnresolvedError{TxID: tx.TxID().String()}
}

func (q *queue) Status(_ context.Context, txid string) (*publish.ArcadeStatus, error) {
	if q.err != nil {
		return nil, q.err
	}
	return &publish.ArcadeStatus{TxID: txid, TxStatus: q.status}, nil
}

// TestForget: a settled sheet, or registration, that never reached the
// network is kept while the broadcaster holds it or cannot say, and
// forgotten, its coin returned, once it does not.
func TestForget(t *testing.T) {
	ctx := context.Background()
	for _, what := range []string{"sheet", "registration"} {
		for _, gone := range []*queue{{status: "REJECTED"}, {err: fmt.Errorf("%w: it", publish.ErrArcadeUnknown)}} {
			h, f, n := fundedHome(t)
			before := h.Pool(f.Tip())
			q := &queue{status: "RECEIVED"}
			stuck := n
			stuck.Settler = q
			var err error
			forget := func() (bool, error) { return h.ForgetRegistration(ctx, stuck) }
			if what == "sheet" {
				p := mintParams(4)
				p.Timeout = 50 * time.Millisecond
				_, err = h.Mint(ctx, stuck, p)
				forget = func() (bool, error) { return h.ForgetTree(ctx, stuck, strings.ToUpper(h.Trees()[0].Txid)) }
			} else {
				_, err = h.Register(ctx, stuck, RegisterParams{Prefix: netip.MustParsePrefix("2001:db8:0:7::/64"), Modifiers: 2, LabBits: 1, Timeout: 50 * time.Millisecond, Poll: 10 * time.Millisecond})
			}
			if err == nil || !strings.Contains(err.Error(), "kept pending") {
				t.Fatalf("%s: %v", what, err)
			}
			for _, held := range []queue{{status: "RECEIVED"}, {status: "SENT_TO_NETWORK"}, {status: "SEEN_ON_NETWORK"}, {status: ""}, {err: errors.New("no route")},
				{err: fmt.Errorf("%w: it", publish.ErrArcadeUnknown), ping: errors.New("policy answered 404")}} {
				*q = held
				if back, err := forget(); err == nil || back || !strings.Contains(err.Error(), "the broadcaster") {
					t.Fatalf("%s forgotten with the broadcaster at %+v: %v", what, held, err)
				}
			}
			if h.Pool(f.Tip()).Outputs != 0 {
				t.Fatal("a refused forget gave the coin back")
			}
			*q = *gone
			if back, err := forget(); err != nil || !back {
				t.Fatalf("%s: %v, coin back %v", what, err, back)
			}
			if after := h.Pool(f.Tip()); after != before {
				t.Fatalf("pool %+v, want %+v", after, before)
			}
			if _, ok := h.Registration(); ok || len(h.Trees()) != 0 {
				t.Fatal("still pending")
			}
			f.AutoMine = true
			if _, err := h.Mint(ctx, n, mintParams(4)); err != nil {
				t.Fatalf("a mint after it: %v", err)
			}
		}
	}
}

// TestForgetTreeRefused: a sheet the node holds, shows mined, or that is not
// pending is kept, whatever is said of the broadcaster.
func TestForgetTreeRefused(t *testing.T) {
	ctx := context.Background()
	h, f, n := fundedHome(t)
	p := mintParams(4)
	p.Timeout = 50 * time.Millisecond
	if _, err := h.Mint(ctx, n, p); err == nil {
		t.Fatal("mined with no miner")
	}
	id := h.Trees()[0].Txid
	noBroadcaster := Node{Asset: n.Asset}
	if _, err := h.ForgetTree(ctx, noBroadcaster, id); err == nil || !strings.Contains(err.Error(), "the node holds") {
		t.Fatalf("held by the node: %v", err)
	}
	wrongURL := Node{Asset: n.Asset, Settler: &publish.Arcade{Base: f.ArcadeURL() + "/nowhere"}} // answers 404 to everything
	if _, err := h.ForgetTree(ctx, wrongURL, id); err == nil || !strings.Contains(err.Error(), "no broadcaster answers") {
		t.Fatalf("a wrong URL: %v", err)
	}
	if _, err := h.ForgetTree(ctx, noBroadcaster, strings.Repeat("ab", 32)); err == nil || !strings.Contains(err.Error(), "no pending sheet") {
		t.Fatalf("not a sheet: %v", err)
	}
	f.Mine(1)
	if _, err := h.ForgetTree(ctx, noBroadcaster, id); !errors.Is(err, ErrMined) {
		t.Fatalf("mined: %v", err)
	}
	if _, err := h.Prove(ctx, n, MintParams{Timeout: time.Second, Poll: 10 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.ForgetTree(ctx, noBroadcaster, id); err == nil || !strings.Contains(err.Error(), "no pending sheet") {
		t.Fatalf("proven: %v", err)
	}
	if len(h.Trees()) != 1 || !h.Trees()[0].Proven() {
		t.Fatal("the sheet is gone")
	}
}
