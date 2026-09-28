package verify

import (
	"sync"

	"github.com/bsv-blockchain/go-sdk/chainhash"
)

// flightKey is one tree verification: the tree and the publisher claimed for
// it. The result depends on nothing else (the txid fixes the tree's outputs,
// and a verified BUMP fixes its height).
type flightKey struct {
	txid      chainhash.Hash
	publisher [33]byte
}

type flight struct {
	done chan struct{}
	tree *Tree
}

// flights coalesces concurrent verifications of one tree. Only a success is
// shared: a caller whose leader failed (a bad proof, a cancelled context)
// verifies its own copy, so one bad object cannot refuse another's good one.
type flights struct {
	mu sync.Mutex
	m  map[flightKey]*flight
}

// do runs fn once for concurrent callers with key k and returns its tree, or
// runs fn for this caller when the shared attempt failed.
func (g *flights) do(k flightKey, fn func() (*Tree, *Refusal)) (*Tree, *Refusal) {
	g.mu.Lock()
	if g.m == nil {
		g.m = make(map[flightKey]*flight)
	}
	if f, ok := g.m[k]; ok {
		g.mu.Unlock()
		<-f.done
		if f.tree != nil {
			return f.tree, nil
		}
		return fn()
	}
	f := &flight{done: make(chan struct{})}
	g.m[k] = f
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		delete(g.m, k)
		g.mu.Unlock()
		close(f.done)
	}()
	t, r := fn()
	f.tree = t
	return t, r
}
