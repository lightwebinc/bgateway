package certspend

import (
	"context"
	"errors"
	"strings"
	"testing"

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
