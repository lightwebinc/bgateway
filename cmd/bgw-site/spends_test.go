package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/block"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/borg/borgrec"
	"github.com/lightwebinc/borg/borgtest"
	"github.com/lightwebinc/borg/reader"

	"github.com/lightwebinc/bgateway/internal/members"
)

// borgChain is a borg test world as a chain with real headers: each block
// holds the one transaction the world mined at its height, so its Merkle
// root is that transaction's id. It is the gateway's headers and what a
// node's asset API answers from. mu orders the test's changes of the world
// against the servers that read it.
type borgChain struct {
	mu sync.Mutex
	w  *borgtest.World
}

func (c *borgChain) at(height uint32) (*block.Header, *transaction.Transaction) {
	h := &block.Header{Version: 0x20000000, Timestamp: 1_790_000_000 + height, Bits: 0x207fffff}
	mined, _ := c.w.Held()
	for _, tx := range mined {
		if id := borgrec.Txid(tx); c.w.Height(id) == height {
			h.MerkleRoot = chainhash.Hash(id)
			return h, tx
		}
	}
	return h, nil
}

func (c *borgChain) IsValidRootForHeight(_ context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	h, tx := c.at(height)
	return tx != nil && height <= c.w.Tip && h.MerkleRoot == *root, nil
}

func (c *borgChain) CurrentHeight(context.Context) (uint32, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.w.Tip, nil
}

func (c *borgChain) HashAt(_ context.Context, height uint32) (chainhash.Hash, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if height > c.w.Tip {
		return chainhash.Hash{}, fmt.Errorf("no block at %d", height)
	}
	h, _ := c.at(height)
	return h.Hash(), nil
}

// node is a node's asset API over the chain, in the shapes bcommon nodeapi
// reads: the best header, a transaction's outputs with who spent each, a
// transaction's placement, its Merkle proof and its bytes.
type node struct {
	c *borgChain
	// unspent, when set, makes the node answer "unspent" for an output
	// that is spent: a node that lies, or one on an older chain.
	unspent func(o [borgrec.OriginLen]byte) bool
	// stall makes every answer wait for the request to be given up.
	stall bool
	asked int
	srv   *httptest.Server
}

func newNode(t *testing.T, c *borgChain) *node {
	t.Helper()
	n := &node{c: c}
	n.srv = httptest.NewServer(http.HandlerFunc(n.serve))
	t.Cleanup(n.srv.Close)
	return n
}

func (n *node) find(txid string) (*transaction.Transaction, [32]byte, bool) {
	h, err := chainhash.NewHashFromHex(txid)
	if err != nil {
		return nil, [32]byte{}, false
	}
	mined, _ := n.c.w.Held()
	for _, tx := range mined {
		if borgrec.Txid(tx) == [32]byte(*h) {
			return tx, [32]byte(*h), true
		}
	}
	return nil, [32]byte(*h), true
}

func (n *node) serve(w http.ResponseWriter, r *http.Request) {
	n.c.mu.Lock()
	stall := n.stall
	n.asked++
	n.c.mu.Unlock()
	if stall {
		<-r.Context().Done()
		return
	}
	n.c.mu.Lock()
	defer n.c.mu.Unlock()
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/")
	arg := func(prefix, suffix string) (string, bool) {
		if !strings.HasPrefix(path, prefix) || !strings.HasSuffix(path, suffix) {
			return "", false
		}
		return strings.TrimSuffix(strings.TrimPrefix(path, prefix), suffix), true
	}
	if path == "bestblockheader/json" {
		h, _ := n.c.at(n.c.w.Tip)
		_ = json.NewEncoder(w).Encode(map[string]any{"hash": h.Hash().String(), "previousblockhash": h.PrevHash.String(),
			"merkleroot": h.MerkleRoot.String(), "height": n.c.w.Tip, "version": h.Version, "time": h.Timestamp,
			"bits": fmt.Sprintf("%08x", h.Bits), "nonce": h.Nonce})
		return
	}
	if txid, ok := arg("utxos/", "/json"); ok {
		_, id, ok := n.find(txid)
		if !ok {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var outs []map[string]any
		for vout := uint32(0); vout < 4; vout++ {
			o := borgrec.Outpoint(id, vout)
			out := map[string]any{"txid": txid, "vout": vout, "status": "OK"}
			if s, err := n.c.w.Spends().Spend(context.Background(), o); err == nil && s.Spent && (n.unspent == nil || !n.unspent(o)) {
				out["status"], out["spendingData"] = "SPENT", map[string]any{"txId": chainhash.Hash(s.Txid).String()}
			}
			outs = append(outs, out)
		}
		_ = json.NewEncoder(w).Encode(outs)
		return
	}
	for _, q := range []string{"txmeta/", "merkle_proof/", "tx/"} {
		txid, ok := arg(q, "")
		if !ok {
			continue
		}
		txid = strings.TrimSuffix(txid, "/json")
		tx, id, _ := n.find(txid)
		if tx == nil || n.c.w.Height(id) > n.c.w.Tip {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		switch q {
		case "txmeta/":
			h, _ := n.c.at(n.c.w.Height(id))
			_ = json.NewEncoder(w).Encode(map[string]any{"blockHashes": []string{h.Hash().String()}, "blockHeights": []uint32{n.c.w.Height(id)}, "mainChainIndex": 0})
		case "merkle_proof/":
			_, _ = w.Write(tx.MerklePath.Bytes())
		default:
			_, _ = w.Write(tx.Bytes())
		}
		return
	}
	w.WriteHeader(http.StatusNotFound)
}

// The group read through the gateway's own wiring (openGroup): borg hosts
// over HTTP, nodes' asset APIs as the spend sources, the gateway's headers.
func TestGroupFromNodes(t *testing.T) {
	w := borgtest.NewWorld()
	c := &borgChain{w: w}
	org := borgtest.NewOrg(w, borgtest.Hall, borgtest.Root, "nodes")
	id, dev := borgtest.GroupID("gateways"), borgtest.Devices[0]
	both := [][]byte{borgtest.Alice.Pub(), borgtest.Bob.Pub()}
	e0, c0 := org.Group(borgtest.Root, org.GroupRecord(id, 0, 0, 0, [32]byte{}, nil, both, nil))
	org.Mint(borgtest.Signers(borgtest.AllPerms, dev), e0)
	host := borgtest.NewHTTPHost(w)
	t.Cleanup(host.Close)
	name := members.Name{Hall: org.Hall, Origin: org.Origin, ID: id}
	key := func(p borgtest.Party) (k [33]byte) { copy(k[:], p.Pub()); return k }

	state := ""
	open := func(nodes ...*node) *members.Group {
		t.Helper()
		dir := state
		if dir == "" {
			dir = t.TempDir()
		}
		n := &network{Name: "blue", State: dir}
		n.Members.Hosts, n.Members.AllowOneHost = []string{host.URL}, true
		n.Members.AllowOneChain = len(nodes) == 1
		for _, nd := range nodes {
			n.Members.Chain = append(n.Members.Chain, "asset:"+nd.srv.URL)
		}
		g, err := openGroup(n, c, false, t.Logf)
		if err != nil {
			t.Fatal(err)
		}
		g.Set(name, time.Hour)
		return g
	}
	now := time.Now()
	honest := newNode(t, c)

	// Spent by a known transaction (the origin, by the first token) and
	// unspent (the newest token), from one node.
	g := open(honest)
	if err := g.Poll(context.Background()); err != nil {
		t.Fatalf("one honest node: %v", err)
	}
	if !g.Holds(key(borgtest.Alice), now) || !g.Holds(key(borgtest.Bob), now) {
		t.Fatal("the group read from a node is not alice and bob")
	}

	// Bob is removed under a new epoch.
	c.mu.Lock()
	tip := borgrec.Outpoint(org.Tip(), borgrec.VoutToken)
	g1 := org.GroupRecord(id, 1, 1, 1, c0, both, nil, [][]byte{borgtest.Bob.Pub()})
	e1, _ := org.Group(dev, g1)
	org.Step(dev, []borgrec.Entry{e1}, nil)
	host.Sync()
	c.mu.Unlock()

	// A node that says the token before the removal is unspent, alone:
	// the older state is what it shows. A gateway that never saw the new
	// one cannot tell.
	liar := newNode(t, c)
	liar.unspent = func(o [borgrec.OriginLen]byte) bool { return o == tip }
	alone := open(liar)
	if err := alone.Poll(context.Background()); err != nil {
		t.Fatalf("a lying node alone: %v", err)
	}
	if !alone.Holds(key(borgtest.Bob), now) {
		t.Fatal("a lying node alone did not show the older state")
	}
	// With an honest node beside it, in either order, the spend the honest
	// node proves wins: bob is out.
	for _, nodes := range [][]*node{{liar, honest}, {honest, liar}} {
		g := open(nodes...)
		if err := g.Poll(context.Background()); err != nil {
			t.Fatalf("a lying node and an honest one: %v", err)
		}
		if g.Holds(key(borgtest.Bob), now) || !g.Holds(key(borgtest.Alice), now) {
			t.Fatal("a lying node's \"unspent\" outweighed a spend an honest node proved")
		}
	}
	// A gateway that read the new state does not believe the liar after,
	// alone and across a restart: what it saw is its floor.
	state = t.TempDir()
	if err := open(honest).Poll(context.Background()); err != nil {
		t.Fatalf("the honest node after the removal: %v", err)
	}
	after := open(liar)
	if err := after.Poll(context.Background()); !errors.Is(err, reader.ErrRollback) {
		t.Fatalf("a lying node after the new state was seen: %v", err)
	}
	if after.Holds(key(borgtest.Bob), now) {
		t.Fatal("the older state was believed after the newer one was seen")
	}
	state = ""
	c.mu.Lock()
	if honest.asked == 0 || liar.asked == 0 {
		t.Fatal("a node was never asked")
	}
	c.mu.Unlock()

	// A node that stalls is given its own time for one question and then
	// passed over: the nodes after it answer.
	stalled := newNode(t, c)
	stalled.stall = true
	beside := func(one bool, nodes ...*node) *members.Group {
		t.Helper()
		n := &network{Name: "blue", State: t.TempDir()}
		n.Members.Hosts, n.Members.AllowOneHost, n.Members.AllowOneChain = []string{host.URL}, true, one
		for _, nd := range nodes {
			n.Members.Chain = append(n.Members.Chain, "asset:"+nd.srv.URL)
		}
		g, err := openGroupWith(n, c, false, t.Logf, 100*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		g.Set(name, time.Hour)
		return g
	}
	// One node's "unspent" is not taken while the other does not answer:
	// the read fails, whether the one that answers lies or not.
	for _, answers := range []*node{honest, liar} {
		g := beside(false, stalled, answers)
		if err := g.Poll(context.Background()); !errors.Is(err, members.ErrFewSources) {
			t.Fatalf("one node's \"unspent\" beside a stalled node: %v", err)
		}
		if g.Holds(key(borgtest.Alice), now) {
			t.Fatal("a group was proven on one node's word")
		}
	}
	// Under the operator's word that one node is enough it is taken.
	if err := beside(true, stalled, honest).Poll(context.Background()); err != nil {
		t.Fatalf("a stalled node and an honest one, one allowed: %v", err)
	}
	second := newNode(t, c)
	c.mu.Lock()
	stalled.asked = 0
	c.mu.Unlock()
	gs := beside(false, stalled, honest, second)
	start := time.Now()
	if err := gs.Poll(context.Background()); err != nil {
		t.Fatalf("a stalled node and two honest ones: %v", err)
	}
	c.mu.Lock()
	asked := stalled.asked
	c.mu.Unlock()
	if d := time.Since(start); d > 5*time.Second || asked != 1 {
		t.Fatalf("a stalled node cost %s and was asked %d times", d, asked)
	}
	if gs.Holds(key(borgtest.Bob), now) || !gs.Holds(key(borgtest.Alice), now) {
		t.Fatal("beside a stalled node the group is not the new epoch")
	}
}
