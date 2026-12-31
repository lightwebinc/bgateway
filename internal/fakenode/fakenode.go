// Package fakenode is an in-process stand-in for a Teranode node and an
// arcade, for tests only: a chain that mines real headers (regtest bits,
// each header ground to meet them) over real Merkle trees, served through
// the node's JSON-RPC (getinfo, generatetoaddress, sendrawtransaction), its
// asset API (tip, block list, blocks, transaction placement, BUMPs, whole
// headers one at a time or back from a block) and arcade's POST /tx and
// GET /tx/{id}. Its generatetoaddress mines coinbase to the caller:
// coinbase: only on a regtest chain you run (development and tests); this
// one runs in process.
//
// A submission is checked as a node would check it before it enters the
// mempool: every input's script runs through go-sdk's interpreter against
// the output it spends, which must exist, be unspent, and (for a coinbase)
// be buried 100 blocks deep. Nothing here touches a network beyond
// loopback. The response shapes are the ones bcommon's nodeapi and publish
// read, not captured from a live node.
package fakenode

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/bsv-blockchain/go-sdk/block"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/script/interpreter"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/template/p2pkh"

	"github.com/lightwebinc/bgateway/internal/lab"
)

// Bits is the regtest compact target every block carries.
const Bits = 0x207fffff

// Block is one mined block.
type Block struct {
	Height uint32
	Header *block.Header
	Hash   chainhash.Hash
	// Txs are the block's transactions, the coinbase first.
	Txs []*transaction.Transaction
}

// Node is the fake. Its exported fields may be set between requests.
type Node struct {
	srv *httptest.Server

	mu      sync.Mutex
	blocks  []*Block
	base    uint32
	mempool []*transaction.Transaction
	// spent is every spent outpoint, "txid.vout".
	spent map[string]bool
	// placed is where each mined transaction is, by txid.
	placed map[string]*Block
	// known is every transaction accepted, mined or not.
	known map[string]*transaction.Transaction
	// refusedTx records arcade's refusals, by txid.
	refusedTx map[string]string

	// CoinbaseSats is what each coinbase pays.
	CoinbaseSats uint64
	// AutoMine mines a block (paying nobody useful) right after each
	// accepted submission, as a private test network's own miner soon would.
	AutoMine bool
	// Refuse makes arcade refuse every submission with this reason.
	Refuse string
	// Auth, when set, is the "user:password" every RPC call must carry.
	Auth string
	// LieHeaders serves a different header than the one asked for.
	LieHeaders bool
	// RPCCalls counts calls by method; Mined counts blocks mined through
	// generatetoaddress.
	RPCCalls map[string]int
	Mined    int
}

// New starts a fake chain of pre blocks from height base+1 up (at least
// one), served until the test ends.
func New(t interface {
	Helper()
	Cleanup(func())
}, base uint32, pre int) *Node {
	t.Helper()
	n := &Node{
		base: base, spent: map[string]bool{}, placed: map[string]*Block{}, known: map[string]*transaction.Transaction{},
		refusedTx: map[string]string{}, CoinbaseSats: 500_000, RPCCalls: map[string]int{},
	}
	nobody := &script.Script{script.OpTRUE}
	n.mu.Lock()
	for i := 0; i < max(pre, 1); i++ {
		n.mineLocked(nobody)
	}
	n.mu.Unlock()
	n.srv = httptest.NewServer(http.HandlerFunc(n.serve))
	t.Cleanup(n.srv.Close)
	return n
}

// RPCURL, AssetURL and ArcadeURL are the three services' base URLs.
func (n *Node) RPCURL() string    { return n.srv.URL + "/rpc" }
func (n *Node) AssetURL() string  { return n.srv.URL + "/node" }
func (n *Node) ArcadeURL() string { return n.srv.URL + "/arc" }

// Tip is the tip height.
func (n *Node) Tip() uint32 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.tipLocked().Height
}

func (n *Node) tipLocked() *Block { return n.blocks[len(n.blocks)-1] }

// At returns the block at height.
func (n *Node) At(height uint32) (*Block, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.atLocked(height)
}

func (n *Node) atLocked(height uint32) (*Block, bool) {
	if height <= n.base || int(height-n.base) > len(n.blocks) {
		return nil, false
	}
	return n.blocks[height-n.base-1], true
}

// Mine mines k blocks paying nobody, taking the mempool into the first.
func (n *Node) Mine(k int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for i := 0; i < k; i++ {
		n.mineLocked(&script.Script{script.OpTRUE})
	}
}

// Mempool is how many transactions wait for a block.
func (n *Node) Mempool() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.mempool)
}

// Placed returns the block that mined txid.
func (n *Node) Placed(txid string) (*Block, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	b, ok := n.placed[txid]
	return b, ok
}

// coinbase is a coinbase at height paying sats to lock, with the height in
// its script as BIP-34 places it.
func coinbase(lock *script.Script, sats uint64, height uint32) *transaction.Transaction {
	return lab.Coinbase(lock, sats, height)
}

func (n *Node) mineLocked(payTo *script.Script) *Block {
	height := n.base + uint32(len(n.blocks)) + 1
	txs := append([]*transaction.Transaction{coinbase(payTo, n.CoinbaseSats, height)}, n.mempool...)
	n.mempool = nil
	ids := make([]chainhash.Hash, len(txs))
	for i, tx := range txs {
		ids[i] = *tx.TxID()
	}
	var prev chainhash.Hash
	if len(n.blocks) > 0 {
		prev = n.tipLocked().Hash
	}
	h := &block.Header{Version: 0x20000000, PrevHash: prev, MerkleRoot: MerkleRoot(ids), Timestamp: 1_790_000_000 + height*30, Bits: Bits}
	target, _ := lab.TargetFromBits(Bits)
	for !lab.MeetsTarget(h.Hash(), target) {
		h.Nonce++
	}
	b := &Block{Height: height, Header: h, Hash: h.Hash(), Txs: txs}
	n.blocks = append(n.blocks, b)
	for _, tx := range txs {
		id := tx.TxID().String()
		n.placed[id] = b
		n.known[id] = tx
	}
	return b
}

// MerkleRoot is the Bitcoin Merkle root of txids (an odd level's last node
// paired with itself).
func MerkleRoot(ids []chainhash.Hash) chainhash.Hash {
	level := append([]chainhash.Hash(nil), ids...)
	for len(level) > 1 {
		level = nextLevel(level)
	}
	return level[0]
}

func nextLevel(level []chainhash.Hash) []chainhash.Hash {
	next := make([]chainhash.Hash, (len(level)+1)/2)
	for j := range next {
		l := level[2*j]
		r := l
		if 2*j+1 < len(level) {
			r = level[2*j+1]
		}
		next[j] = *transaction.MerkleTreeParent(&l, &r)
	}
	return next
}

// BUMP is the BRC-74 path of txids[idx] in its block at height.
func BUMP(ids []chainhash.Hash, idx int, height uint32) *transaction.MerklePath {
	if len(ids) == 1 {
		mp, _ := transaction.NewMerklePathFromCoinbaseTxid(&ids[0], height)
		return mp
	}
	isTxid, dup := true, true
	var path [][]*transaction.PathElement
	level, i := ids, idx
	for h := 0; len(level) > 1; h++ {
		var elems []*transaction.PathElement
		if h == 0 {
			leaf := level[i]
			elems = append(elems, &transaction.PathElement{Offset: uint64(i), Hash: &leaf, Txid: &isTxid})
		}
		sib := i ^ 1
		if sib < len(level) {
			s := level[sib]
			elems = append(elems, &transaction.PathElement{Offset: uint64(sib), Hash: &s})
		} else {
			elems = append(elems, &transaction.PathElement{Offset: uint64(sib), Duplicate: &dup})
		}
		sort.Slice(elems, func(a, b int) bool { return elems[a].Offset < elems[b].Offset })
		path = append(path, elems)
		level, i = nextLevel(level), i>>1
	}
	return transaction.NewMerklePath(height, path)
}

// proofLocked is the BUMP of txid, if it is mined.
func (n *Node) proofLocked(txid string) (*transaction.MerklePath, *Block, bool) {
	b, ok := n.placed[txid]
	if !ok {
		return nil, nil, false
	}
	ids := make([]chainhash.Hash, len(b.Txs))
	idx := -1
	for i, tx := range b.Txs {
		ids[i] = *tx.TxID()
		if ids[i].String() == txid {
			idx = i
		}
	}
	return BUMP(ids, idx, b.Height), b, true
}

// submitLocked checks tx as a node would and puts it in the mempool.
func (n *Node) submitLocked(tx *transaction.Transaction) error {
	id := tx.TxID().String()
	if _, ok := n.known[id]; ok {
		return nil
	}
	tip := n.tipLocked().Height
	var in, out uint64
	for i, input := range tx.Inputs {
		src := input.SourceTXID.String()
		parent, ok := n.known[src]
		if !ok || int(input.SourceTxOutIndex) >= len(parent.Outputs) {
			return fmt.Errorf("input %d spends unknown output %s.%d", i, src, input.SourceTxOutIndex)
		}
		op := fmt.Sprintf("%s.%d", src, input.SourceTxOutIndex)
		if n.spent[op] {
			return fmt.Errorf("input %d double spends %s", i, op)
		}
		prev := parent.Outputs[input.SourceTxOutIndex]
		if parent.IsCoinbase() {
			b, mined := n.placed[src]
			if !mined || b.Height+100 > tip {
				return fmt.Errorf("input %d spends immature coinbase %s", i, op)
			}
		}
		if err := interpreter.NewEngine().Execute(
			interpreter.WithTx(tx, i, prev),
			interpreter.WithForkID(),
			interpreter.WithAfterGenesis(),
			interpreter.WithAfterChronicle(),
		); err != nil {
			return fmt.Errorf("input %d script: %v", i, err)
		}
		in += prev.Satoshis
	}
	out = tx.TotalOutputSatoshis()
	if out > in {
		return fmt.Errorf("outputs %d exceed inputs %d", out, in)
	}
	for _, input := range tx.Inputs {
		n.spent[fmt.Sprintf("%s.%d", input.SourceTXID, input.SourceTxOutIndex)] = true
	}
	n.known[id] = tx
	n.mempool = append(n.mempool, tx)
	if n.AutoMine {
		n.mineLocked(&script.Script{script.OpTRUE})
	}
	return nil
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func (n *Node) serve(w http.ResponseWriter, r *http.Request) {
	n.mu.Lock()
	defer n.mu.Unlock()
	path := r.URL.Path
	switch {
	case path == "/rpc" && r.Method == http.MethodPost:
		n.serveRPC(w, r)
	case path == "/arc/policy" && r.Method == http.MethodGet:
		writeJSON(w, map[string]any{"policy": map[string]any{}})
	case path == "/arc/tx" && r.Method == http.MethodPost:
		body, _ := io.ReadAll(io.LimitReader(r.Body, 16<<20))
		tx, err := transaction.NewTransactionFromBytes(body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			writeJSON(w, map[string]string{"reason": "not a transaction"})
			return
		}
		id := tx.TxID().String()
		if n.Refuse != "" {
			n.refusedTx[id] = n.Refuse
			writeJSON(w, map[string]any{"txid": id, "txStatus": "REJECTED", "extraInfo": n.Refuse})
			return
		}
		if err := n.submitLocked(tx); err != nil {
			n.refusedTx[id] = err.Error()
			writeJSON(w, map[string]any{"txid": id, "txStatus": "REJECTED", "extraInfo": err.Error()})
			return
		}
		writeJSON(w, map[string]any{"txid": id, "txStatus": "SEEN_ON_NETWORK"})
	case strings.HasPrefix(path, "/arc/tx/") && r.Method == http.MethodGet:
		id := strings.TrimPrefix(path, "/arc/tx/")
		if why, ok := n.refusedTx[id]; ok {
			writeJSON(w, map[string]any{"txid": id, "txStatus": "REJECTED", "extraInfo": why})
			return
		}
		if mp, b, ok := n.proofLocked(id); ok {
			writeJSON(w, map[string]any{"txid": id, "txStatus": "MINED", "merklePath": mp.Hex(), "blockHeight": b.Height, "blockHash": b.Hash.String()})
			return
		}
		if _, ok := n.known[id]; ok {
			writeJSON(w, map[string]any{"txid": id, "txStatus": "SEEN_ON_NETWORK"})
			return
		}
		http.NotFound(w, r)
	case strings.HasPrefix(path, "/node/api/v1/"):
		n.serveAsset(w, r, strings.TrimPrefix(path, "/node/api/v1/"))
	default:
		http.NotFound(w, r)
	}
}

func (n *Node) serveRPC(w http.ResponseWriter, r *http.Request) {
	if n.Auth != "" {
		want := "Basic " + base64.StdEncoding.EncodeToString([]byte(n.Auth))
		if r.Header.Get("Authorization") != want {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
	}
	var req struct {
		Method string            `json:"method"`
		Params []json.RawMessage `json:"params"`
		ID     string            `json:"id"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 16<<20)).Decode(&req); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	n.RPCCalls[req.Method]++
	fail := func(msg string) {
		writeJSON(w, map[string]any{"result": nil, "error": map[string]any{"code": -1, "message": msg}, "id": req.ID})
	}
	switch req.Method {
	case "getinfo":
		writeJSON(w, map[string]any{"result": map[string]any{"blocks": n.tipLocked().Height}, "id": req.ID})
	case "generatetoaddress":
		var k int
		var addr string
		if len(req.Params) != 2 || json.Unmarshal(req.Params[0], &k) != nil || json.Unmarshal(req.Params[1], &addr) != nil || k < 1 {
			fail("want [n, address]")
			return
		}
		a, err := script.NewAddressFromString(addr)
		if err != nil {
			fail("bad address")
			return
		}
		lock, err := p2pkh.Lock(a)
		if err != nil {
			fail("bad address")
			return
		}
		hashes := make([]string, k)
		for i := range hashes {
			hashes[i] = n.mineLocked(lock).Hash.String()
			n.Mined++
		}
		writeJSON(w, map[string]any{"result": hashes, "id": req.ID})
	case "sendrawtransaction":
		var raw string
		if len(req.Params) != 1 || json.Unmarshal(req.Params[0], &raw) != nil {
			fail("want [hex]")
			return
		}
		tx, err := transaction.NewTransactionFromHex(raw)
		if err != nil {
			fail("not a transaction")
			return
		}
		if err := n.submitLocked(tx); err != nil {
			fail(err.Error())
			return
		}
		writeJSON(w, map[string]any{"result": tx.TxID().String(), "id": req.ID})
	default:
		fail("Command unimplemented")
	}
}

func headerJSON(b *Block) map[string]any {
	return map[string]any{"hash": b.Hash.String(), "previousblockhash": b.Header.PrevHash.String(),
		"merkleroot": b.Header.MerkleRoot.String(), "height": b.Height, "bits": fmt.Sprintf("%08x", b.Header.Bits),
		// The rest of the 80 bytes, as the node answers them.
		"version": b.Header.Version, "time": b.Header.Timestamp, "nonce": b.Header.Nonce}
}

func (n *Node) byHashLocked(s string) (*Block, bool) {
	for _, b := range n.blocks {
		if b.Hash.String() == s {
			return b, true
		}
	}
	return nil, false
}

func (n *Node) serveAsset(w http.ResponseWriter, r *http.Request, p string) {
	switch {
	case p == "bestblockheader/json":
		writeJSON(w, headerJSON(n.tipLocked()))
	case p == "blocks":
		off, err := strconv.Atoi(r.URL.Query().Get("offset"))
		tip := n.tipLocked().Height
		if err != nil || off < 0 || uint32(off) >= tip-n.base {
			writeJSON(w, map[string]any{"data": []any{}})
			return
		}
		b, _ := n.atLocked(tip - uint32(off))
		writeJSON(w, map[string]any{"data": []any{map[string]any{"height": b.Height, "hash": b.Hash.String()}}})
	case strings.HasPrefix(p, "block/") && strings.HasSuffix(p, "/json"):
		b, ok := n.byHashLocked(strings.TrimSuffix(strings.TrimPrefix(p, "block/"), "/json"))
		if !ok {
			http.NotFound(w, r)
			return
		}
		cb := b.Txs[0]
		outs := make([]map[string]any, len(cb.Outputs))
		for i, o := range cb.Outputs {
			outs[i] = map[string]any{"satoshis": o.Satoshis, "lockingScript": hex.EncodeToString(*o.LockingScript)}
		}
		writeJSON(w, map[string]any{"hash": b.Hash.String(), "height": b.Height,
			"coinbase_tx": map[string]any{"txid": cb.TxID().String(), "outputs": outs}})
	case strings.HasPrefix(p, "txmeta/") && strings.HasSuffix(p, "/json"):
		id := strings.TrimSuffix(strings.TrimPrefix(p, "txmeta/"), "/json")
		if b, ok := n.placed[id]; ok {
			writeJSON(w, map[string]any{"blockHashes": []string{b.Hash.String()}, "blockHeights": []uint32{b.Height},
				"subtreeIdxs": []int{0}, "mainChainIndex": 0, "isCoinbase": b.Txs[0].TxID().String() == id})
			return
		}
		if _, ok := n.known[id]; ok {
			writeJSON(w, map[string]any{"blockHashes": []string{}, "blockHeights": []uint32{}, "subtreeIdxs": []int{}, "mainChainIndex": 0})
			return
		}
		http.NotFound(w, r)
	case strings.HasPrefix(p, "utxos/") && strings.HasSuffix(p, "/json"):
		// The node's view of a transaction's outputs: each unspent ("OK")
		// or spent ("SPENT") by a transaction the node knows.
		id := strings.TrimSuffix(strings.TrimPrefix(p, "utxos/"), "/json")
		tx, ok := n.known[id]
		if !ok {
			http.NotFound(w, r)
			return
		}
		outs := make([]map[string]any, len(tx.Outputs))
		for i := range tx.Outputs {
			outs[i] = map[string]any{"txid": id, "vout": i, "status": "OK"}
		}
		for by, other := range n.known {
			for _, in := range other.Inputs {
				if in.SourceTXID != nil && in.SourceTXID.String() == id && int(in.SourceTxOutIndex) < len(outs) {
					outs[in.SourceTxOutIndex]["status"] = "SPENT"
					outs[in.SourceTxOutIndex]["spendingData"] = map[string]any{"txId": by}
				}
			}
		}
		writeJSON(w, outs)
	case strings.HasPrefix(p, "merkle_proof/"):
		mp, _, ok := n.proofLocked(strings.TrimPrefix(p, "merkle_proof/"))
		if !ok {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(mp.Bytes())
	case strings.HasPrefix(p, "tx/"):
		tx, ok := n.known[strings.TrimPrefix(p, "tx/")]
		if !ok {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(tx.Bytes())
	case strings.HasPrefix(p, "header/") && strings.HasSuffix(p, "/json"):
		b, ok := n.byHashLocked(strings.TrimSuffix(strings.TrimPrefix(p, "header/"), "/json"))
		if !ok {
			http.NotFound(w, r)
			return
		}
		writeJSON(w, headerJSON(b))
	case strings.HasPrefix(p, "header/"):
		b, ok := n.byHashLocked(strings.TrimPrefix(p, "header/"))
		if !ok {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(n.headerBytes(b))
	case strings.HasPrefix(p, "headers/"):
		b, ok := n.byHashLocked(strings.TrimPrefix(p, "headers/"))
		k, err := strconv.Atoi(r.URL.Query().Get("n"))
		if !ok || err != nil || k < 1 {
			http.NotFound(w, r)
			return
		}
		var out []byte
		for h := b.Height; h > n.base && k > 0; h, k = h-1, k-1 {
			bb, _ := n.atLocked(h)
			out = append(out, n.headerBytes(bb)...)
		}
		_, _ = w.Write(out)
	default:
		http.NotFound(w, r)
	}
}

// headerBytes is b's header, or with LieHeaders one with another nonce.
func (n *Node) headerBytes(b *Block) []byte {
	raw := b.Header.Bytes()
	if n.LieHeaders {
		binary.LittleEndian.PutUint32(raw[76:], b.Header.Nonce+1)
	}
	return raw
}
