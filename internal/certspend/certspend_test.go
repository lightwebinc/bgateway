package certspend

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/bgateway/internal/certspend/spendtest"
)

func TestView(t *testing.T) {
	ctx := context.Background()
	txid := strings.Repeat("ab", 32)
	a, b := spendtest.New(t), spendtest.New(t)
	v, err := Parse([]string{a.Spec(), b.Spec()}, false)
	if err != nil {
		t.Fatal(err)
	}
	if by, err := v.Spender(ctx, txid, 0); err != nil || by != "" {
		t.Fatalf("both unspent: %q %v", by, err)
	}
	b.Spend(txid) // one node's spend is taken
	if by, err := v.Spender(ctx, txid, 0); err != nil || by == "" {
		t.Fatalf("one spent: %q %v", by, err)
	}
	// One node that does not answer leaves an "unspent" one short.
	down, err := Parse([]string{a.Spec(), "asset:http://127.0.0.1:1"}, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := down.Spender(ctx, strings.Repeat("cd", 32), 0); !errors.Is(err, ErrFew) {
		t.Fatalf("one of two answered: %v", err)
	}
	one, err := Parse([]string{a.Spec()}, true)
	if err != nil {
		t.Fatal(err)
	}
	if by, err := one.Spender(ctx, strings.Repeat("cd", 32), 0); err != nil || by != "" {
		t.Fatalf("one allowed: %q %v", by, err)
	}
	for name, specs := range map[string][]string{
		"none":      nil,
		"one":       {a.Spec()},
		"twice":     {a.Spec(), a.Spec() + "/"},
		"not asset": {"woc:main", a.Spec()},
		"not a URL": {"asset:node:8090", a.Spec()},
	} {
		if _, err := Parse(specs, false); err == nil {
			t.Errorf("%s: parsed", name)
		}
	}
}

// TestViewSlowNodes: nodes are asked at once under one Limit, so silent
// nodes cost one Limit, not one each; a "spent" is taken without waiting
// for them.
func TestViewSlowNodes(t *testing.T) {
	ctx := context.Background()
	txid := strings.Repeat("ab", 32)
	a := spendtest.New(t)
	specs := []string{a.Spec()}
	for range 3 {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = l.Close() })
		go func() { // accept and never answer
			for {
				c, err := l.Accept()
				if err != nil {
					return
				}
				t.Cleanup(func() { _ = c.Close() })
			}
		}()
		specs = append(specs, "asset:http://"+l.Addr().String())
	}
	v, err := Parse(specs, false)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if _, err := v.Spender(ctx, txid, 0); !errors.Is(err, ErrFew) {
		t.Fatalf("one of four answered: %v", err)
	}
	if took := time.Since(start); took < Limit-time.Second || took > Limit+2*time.Second {
		t.Fatalf("three silent nodes took %s, want about one Limit (%s)", took, Limit)
	}
	a.Spend(txid)
	start = time.Now()
	if by, err := v.Spender(ctx, txid, 0); err != nil || by == "" {
		t.Fatalf("one spent: %q %v", by, err)
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("a spent took %s with silent nodes beside it", took)
	}
}

func TestParseSameNode(t *testing.T) {
	for _, pair := range [][2]string{
		{"asset:http://localhost:8090", "asset:http://127.0.0.1:8090"},
		{"asset:http://127.0.0.1:8090", "asset:http://[::1]:8090"},
		{"asset:http://127.0.0.2:8090", "asset:http://LOCALHOST:8090/"},
		{"asset:HTTP://Node.Example:80", "asset:http://node.example"},
		{"asset:https://node.example", "asset:https://node.example:443/"},
		{"asset:http://[::ffff:192.0.2.1]:1", "asset:http://192.0.2.1:1"},
	} {
		if _, err := Parse(pair[:], false); err == nil {
			t.Errorf("%q and %q parsed as two nodes", pair[0], pair[1])
		}
	}
	for _, pair := range [][2]string{
		{"asset:http://a.example:8090", "asset:http://b.example:8090"},
		{"asset:http://127.0.0.1:8090", "asset:http://127.0.0.1:8091"},
		{"asset:http://node.example", "asset:https://node.example"},
	} {
		if _, err := Parse(pair[:], false); err != nil {
			t.Errorf("%q and %q: %v", pair[0], pair[1], err)
		}
	}
}
