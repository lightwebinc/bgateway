// Package certspend is the spend view a certificate check (bca.Verify
// step 11) asks: several nodes' asset APIs, held to the rule the group read
// holds them to. A certificate means something only while its registration
// is unspent, so a gateway that checks certificates runs with this view or
// does not run.
package certspend

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/lightwebinc/bcommon/nodeapi"
)

const (
	// MinNodes is the fewest nodes that must say "unspent" for it to be
	// taken, unless the operator allows one.
	MinNodes = 2
	// MaxNodes bounds the nodes named.
	MaxNodes = 16
	// Limit is the time one node has for one question.
	Limit = 5 * time.Second
)

// ErrFew is an "unspent" too few nodes stood behind.
var ErrFew = errors.New("certspend: too few nodes answered \"unspent\"")

// spender is one node's view.
type spender interface {
	Spender(ctx context.Context, txid string, vout uint32) (string, error)
}

// View asks every node. A "spent" from any one is taken: the worst a node
// that lies that way can do is refuse a certificate. An "unspent" is the
// node's word with no proof, so it is taken only when need nodes say it.
// A node that fails or is slow is no answer.
type View struct {
	nodes []spender
	need  int
}

// Parse makes a view of specs, each one node's asset API
// ("asset:http://node:8090"), each named once. need is MinNodes, or 1 with
// allowOne.
func Parse(specs []string, allowOne bool) (*View, error) {
	need := MinNodes
	if allowOne {
		need = 1
	}
	switch {
	case len(specs) == 0:
		return nil, errors.New("certspend: no node named: a certificate is checked against a view of spends, and there is none")
	case len(specs) > MaxNodes:
		return nil, fmt.Errorf("certspend: %d nodes, at most %d", len(specs), MaxNodes)
	case len(specs) < need:
		return nil, fmt.Errorf("certspend: %d node named: name at least %d, or allow one", len(specs), need)
	}
	v := &View{need: need}
	once := map[string]bool{}
	for _, s := range specs {
		rest, ok := strings.CutPrefix(s, "asset:")
		key := strings.ToLower(strings.TrimRight(s, "/"))
		if !ok || (!strings.HasPrefix(rest, "http://") && !strings.HasPrefix(rest, "https://")) || once[key] {
			return nil, fmt.Errorf("certspend: %q is not one node's asset API (\"asset:http://node:8090\"), or is named twice", s)
		}
		once[key] = true
		v.nodes = append(v.nodes, &nodeapi.Asset{Base: rest})
	}
	return v, nil
}

// Spender implements bca.SpendView.
func (v *View) Spender(ctx context.Context, txid string, vout uint32) (string, error) {
	unspent := 0
	var errs []error
	for _, n := range v.nodes {
		lctx, cancel := context.WithTimeout(ctx, Limit)
		by, err := n.Spender(lctx, txid, vout)
		cancel()
		switch {
		case err != nil:
			errs = append(errs, err)
		case by != "":
			return by, nil
		default:
			unspent++
		}
	}
	if unspent < v.need {
		return "", fmt.Errorf("%w: %d of %d: %w", ErrFew, unspent, v.need, errors.Join(errs...))
	}
	return "", nil
}
