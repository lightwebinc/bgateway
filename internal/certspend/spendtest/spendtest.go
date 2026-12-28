// Package spendtest is a node's asset API for tests: every output of every
// transaction is unspent until Spend names it.
package spendtest

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// Node answers GET /api/v1/utxos/<txid>/json as bcommon nodeapi reads it.
type Node struct {
	mu    sync.Mutex
	spent map[string]bool // txid
	down  bool
	srv   *httptest.Server
}

// New starts a node, closed when the test ends.
func New(t testing.TB) *Node {
	t.Helper()
	n := &Node{spent: map[string]bool{}}
	n.srv = httptest.NewServer(http.HandlerFunc(n.serve))
	t.Cleanup(n.srv.Close)
	return n
}

// Spec is the node as a spend source spec ("asset:URL").
func (n *Node) Spec() string { return "asset:" + n.srv.URL }

// Spend marks every output of txid spent.
func (n *Node) Spend(txid string) {
	n.mu.Lock()
	n.spent[txid] = true
	n.mu.Unlock()
}

// Down makes the node fail every question (true) or answer again (false).
func (n *Node) Down(down bool) {
	n.mu.Lock()
	n.down = down
	n.mu.Unlock()
}

// SpendAll marks every output of every transaction spent.
func (n *Node) SpendAll() { n.Spend("*") }

func (n *Node) serve(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/utxos/")
	txid, ok := strings.CutSuffix(path, "/json")
	if !ok || path == r.URL.Path {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	n.mu.Lock()
	spent, down := n.spent[txid] || n.spent["*"], n.down
	n.mu.Unlock()
	if down {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	var outs []map[string]any
	for vout := range 4 {
		o := map[string]any{"txid": txid, "vout": vout, "status": "OK"}
		if spent {
			o["status"], o["spendingData"] = "SPENT", map[string]any{"txId": strings.Repeat("ee", 32)}
		}
		outs = append(outs, o)
	}
	_ = json.NewEncoder(w).Encode(outs)
}
