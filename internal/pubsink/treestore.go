package pubsink

import (
	"container/list"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
)

// DefaultServedTrees bounds a TreeStore: the trees a publisher serves are
// its recent ones (the current, the spare, and those whose batches may
// still be in flight or under repair).
const DefaultServedTrees = 64

// TreePath is where a TreeStore serves a tree: GET /tree/<txid>, the txid in
// the usual reversed hex, answered with the tree as Atomic BEEF (BRC-95).
const TreePath = "/tree/"

// TreeStore holds the Atomic BEEF of the funding trees a publisher built, so
// a router that missed a tree-carrying batch can fetch the tree by txid. It
// serves only trees added to it (a Publisher adds each tree it mints), keeps
// the most recent maxTrees, and is safe for concurrent use.
type TreeStore struct {
	mu    sync.Mutex
	max   int
	trees map[chainhash.Hash]*list.Element
	order *list.List
}

type storedTree struct {
	txid chainhash.Hash
	beef []byte
}

// NewTreeStore returns a store of at most maxTrees trees (non-positive means
// DefaultServedTrees).
func NewTreeStore(maxTrees int) *TreeStore {
	if maxTrees <= 0 {
		maxTrees = DefaultServedTrees
	}
	return &TreeStore{max: maxTrees, trees: make(map[chainhash.Hash]*list.Element), order: list.New()}
}

// Add stores tree, which must carry its BUMP, as Atomic BEEF, dropping the
// oldest tree past the bound.
func (s *TreeStore) Add(tree *transaction.Transaction) error {
	beef, err := tree.AtomicBEEF(false)
	if err != nil {
		return err
	}
	id := *tree.TxID()
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.trees[id]; ok {
		return nil
	}
	for s.order.Len() >= s.max {
		front := s.order.Front()
		delete(s.trees, front.Value.(*storedTree).txid)
		s.order.Remove(front)
	}
	s.trees[id] = s.order.PushBack(&storedTree{txid: id, beef: beef})
	return nil
}

// Get returns the Atomic BEEF of the tree with txid.
func (s *TreeStore) Get(txid chainhash.Hash) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	el, ok := s.trees[txid]
	if !ok {
		return nil, false
	}
	return el.Value.(*storedTree).beef, true
}

// Len is the number of trees held.
func (s *TreeStore) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.order.Len()
}

// ServeHTTP answers GET (and HEAD) /tree/<txid>: 200 with the tree's
// Atomic BEEF, 404 for a tree this store does not hold, 400 for a path
// that is not one txid, 405 for any other method.
func (s *TreeStore) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	hexID, ok := strings.CutPrefix(r.URL.Path, TreePath)
	if !ok || len(hexID) != 2*chainhash.HashSize {
		http.Error(w, "want /tree/<txid>", http.StatusBadRequest)
		return
	}
	id, err := chainhash.NewHashFromHex(hexID)
	if err != nil {
		http.Error(w, "want /tree/<txid>", http.StatusBadRequest)
		return
	}
	beef, ok := s.Get(*id)
	if !ok {
		http.Error(w, "unknown tree", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(beef)))
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(beef)
}
