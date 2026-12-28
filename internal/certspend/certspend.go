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
	"net"
	"net/netip"
	"net/url"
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
	// Limit is the time one question has, all nodes asked at once.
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
		key, kerr := nodeKey(rest)
		if !ok || kerr != nil || once[key] {
			return nil, fmt.Errorf("certspend: %q is not one node's asset API (\"asset:http://node:8090\"), or is named twice", s)
		}
		once[key] = true
		v.nodes = append(v.nodes, &nodeapi.Asset{Base: rest})
	}
	return v, nil
}

// nodeKey is the one node a URL names, however spelled: scheme, host
// lowercased, any loopback form (localhost, 127.0.0.0/8, ::1) one host,
// the default port written out, and the path without a trailing "/".
func nodeKey(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", err
	}
	scheme := strings.ToLower(u.Scheme)
	if (scheme != "http" && scheme != "https") || u.Host == "" {
		return "", errors.New("not an http(s) URL")
	}
	host, port := strings.ToLower(u.Hostname()), u.Port()
	if port == "" {
		port = map[string]string{"http": "80", "https": "443"}[scheme]
	}
	host = strings.TrimSuffix(host, ".")
	if a, err := netip.ParseAddr(host); err == nil {
		a = a.Unmap()
		if a.IsLoopback() {
			host = "loopback"
		} else {
			host = a.String()
		}
	} else if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		host = "loopback"
	}
	return scheme + "://" + net.JoinHostPort(host, port) + strings.TrimRight(u.EscapedPath(), "/"), nil
}

// Spender implements bca.SpendView. Every node is asked at once and the
// question has Limit in all, so a slow or silent node costs one Limit,
// never one per node.
func (v *View) Spender(ctx context.Context, txid string, vout uint32) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, Limit)
	defer cancel()
	type answer struct {
		by  string
		err error
	}
	ch := make(chan answer, len(v.nodes))
	for _, n := range v.nodes {
		go func() {
			by, err := n.Spender(ctx, txid, vout)
			ch <- answer{by, err}
		}()
	}
	unspent := 0
	var errs []error
	for range v.nodes {
		a := <-ch
		switch {
		case a.err != nil:
			errs = append(errs, a.err)
		case a.by != "":
			return a.by, nil
		default:
			unspent++
		}
	}
	if unspent < v.need {
		return "", fmt.Errorf("%w: %d of %d: %w", ErrFew, unspent, v.need, errors.Join(errs...))
	}
	return "", nil
}
