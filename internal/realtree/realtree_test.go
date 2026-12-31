package realtree

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/block"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/publish"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/fakenode"
	"github.com/lightwebinc/bgateway/internal/lab"
)

// homeDir is a fresh directory for a home, outside any repository (the
// test's temporary directory).
func homeDir(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "home")
}

func testNode(f *fakenode.Node, auth string) Node {
	user, pass, _ := strings.Cut(auth, ":")
	rpc := &nodeapi.RPC{URL: f.RPCURL(), User: user, Pass: pass, ID: "bgateway"}
	return Node{
		RPC:     rpc,
		Asset:   &nodeapi.Asset{Base: f.AssetURL()},
		Settler: &publish.Arcade{Base: f.ArcadeURL(), Poll: 10 * time.Millisecond, Verdict: 200 * time.Millisecond},
	}
}

func mintParams(outputs int) MintParams {
	return MintParams{
		Outputs: outputs, Satoshis: 1, Topic: "tm_bgw_lab", SheetKey: &[16]byte{0x5e, byte(outputs)},
		Timeout: 2 * time.Second, Poll: 10 * time.Millisecond,
	}
}

// fundedHome is a home on a fake node whose pool holds one mature coinbase.
func fundedHome(t *testing.T) (*Home, *fakenode.Node, Node) {
	t.Helper()
	f := fakenode.New(t, 1000, 3)
	f.Auth = "lab:secret"
	h, err := Init(homeDir(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	n := testNode(f, f.Auth)
	res, err := h.Fund(context.Background(), n, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if res.Added != 1 || len(res.Blocks) != 1 || res.TipAfter != res.TipBefore+1 {
		t.Fatalf("fund: %+v", res)
	}
	f.Mine(100)
	return h, f, n
}

// TestInitOpen: a home is created private and outside any repository,
// opened by one process at a time, and refused when it is not private.
func TestInitOpen(t *testing.T) {
	dir := homeDir(t)
	h, err := Init(dir)
	if err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(dir)
	if err != nil || fi.Mode().Perm() != 0o700 {
		t.Fatalf("home mode %v, %v", fi.Mode().Perm(), err)
	}
	for _, name := range []string{"identity.json", "wallet.json", stateFile} {
		if fi, err := os.Stat(filepath.Join(dir, name)); err != nil || fi.Mode().Perm() != 0o600 {
			t.Fatalf("%s: %v %v", name, fi.Mode().Perm(), err)
		}
	}
	if _, err := Open(dir); !errors.Is(err, ErrHome) || !strings.Contains(err.Error(), "in use") {
		t.Fatalf("second open while held: %v", err)
	}
	id := h.Wallet().IdentityKey().Compressed()
	h.Close()
	h2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(h2.Wallet().IdentityKey().Compressed(), id) {
		t.Fatal("identity changed across open")
	}
	h2.Close()
	if _, err := Init(dir); !errors.Is(err, ErrHome) {
		t.Fatalf("init over an existing home: %v", err)
	}
	open := filepath.Join(t.TempDir(), "open")
	if err := os.Mkdir(open, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := Init(open); !errors.Is(err, ErrHome) {
		t.Fatalf("init of an empty 0755 directory: %v", err)
	}
	if fi, _ := os.Stat(open); fi.Mode().Perm() != 0o755 {
		t.Fatal("init changed the mode of a directory it did not create")
	}
	empty := filepath.Join(t.TempDir(), "empty")
	if err := os.Mkdir(empty, 0o700); err != nil {
		t.Fatal(err)
	}
	if h, err := Init(empty); err != nil {
		t.Fatalf("init of an empty private directory: %v", err)
	} else {
		h.Close()
	}
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir); !errors.Is(err, ErrHome) || !strings.Contains(err.Error(), "0700") {
		t.Fatalf("open of a 0755 home: %v", err)
	}

	repo := t.TempDir()
	if err := os.Mkdir(filepath.Join(repo, ".git"), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := Init(filepath.Join(repo, "sub", "home")); !errors.Is(err, ErrHome) || !strings.Contains(err.Error(), "repository") {
		t.Fatalf("init inside a repository: %v", err)
	}
	if _, err := os.Stat(filepath.Join(repo, "sub")); !os.IsNotExist(err) {
		t.Fatal("a refused init created a directory")
	}
	if _, err := Open(""); !errors.Is(err, ErrHome) {
		t.Fatalf("empty dir: %v", err)
	}
}

// The fund address is the testnet and regtest form, and nothing else is
// ever mined to.
func TestFundAddressIsLab(t *testing.T) {
	h, err := Init(homeDir(t))
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	addr, err := h.FundAddress()
	if err != nil || (addr[0] != 'm' && addr[0] != 'n') {
		t.Fatalf("fund address %q: %v", addr, err)
	}
	main, err := h.Signer().FundAddress(true)
	if err != nil || main[0] != '1' {
		t.Fatalf("mainnet form %q: %v", main, err)
	}
	for _, bad := range []string{main, "", "n", "mkZASZHdSgYRA7oWhdDvX57GWy13fAJq3x"} {
		if err := checkLabAddress(bad); err == nil {
			t.Fatalf("%q accepted", bad)
		}
	}
	if err := checkLabAddress(addr); err != nil {
		t.Fatal(err)
	}
}

// TestReadRPCAuth: one private line "user:password"; no refusal quotes the
// file.
func TestReadRPCAuth(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string, mode os.FileMode) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), mode); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(p, mode); err != nil {
			t.Fatal(err)
		}
		return p
	}
	u, p, err := ReadRPCAuth(write("ok", "someone:pa:ss\n", 0o600))
	if err != nil || u != "someone" || p != "pa:ss" {
		t.Fatalf("%q %q %v", u, p, err)
	}
	for name, c := range map[string]struct {
		body string
		mode os.FileMode
	}{
		"open":      {"someone:hunter2\n", 0o644},
		"no colon":  {"hunter2\n", 0o600},
		"no user":   {":hunter2\n", 0o600},
		"two lines": {"someone:hunter2\nother:hunter2\n", 0o600},
	} {
		_, _, err := ReadRPCAuth(write(name, c.body, c.mode))
		if !errors.Is(err, ErrAuth) || strings.Contains(err.Error(), "hunter2") {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if _, _, err := ReadRPCAuth(filepath.Join(dir, "missing")); !errors.Is(err, ErrAuth) {
		t.Fatal(err)
	}
}

// TestFundMintExport is the whole real-chain path against the fake node:
// fund by mining a coinbase to the home's key, mint a sheet paying the fee
// from the pool, settle it through arcade, take its proof and header, and
// export the headers, which hold the sheet's block.
func TestFundMintExport(t *testing.T) {
	ctx := context.Background()
	f := fakenode.New(t, 1000, 3)
	f.Auth = "lab:secret"
	h, err := Init(homeDir(t))
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	n := testNode(f, f.Auth)

	// The RPC refuses wrong credentials.
	if _, err := h.Fund(ctx, testNode(f, "lab:wrong"), 1, 0); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("fund with wrong credentials: %v", err)
	}
	res, err := h.Fund(ctx, n, 1, 0)
	if err != nil || res.Added != 1 || f.Mined != 1 {
		t.Fatalf("fund: %+v %v", res, err)
	}
	// Immature: the mint refuses and says when the coin matures, and
	// spends nothing.
	if _, err := h.Mint(ctx, n, mintParams(8)); err == nil || !strings.Contains(err.Error(), "matures at height") {
		t.Fatalf("mint on an immature coinbase: %v", err)
	}
	if ps := h.Pool(f.Tip()); ps.Outputs != 1 || ps.Spendable != 0 {
		t.Fatalf("pool %+v", ps)
	}
	f.Mine(99)
	if ps := h.Pool(f.Tip()); ps.Spendable != 0 {
		t.Fatal("matured a block early")
	}
	f.Mine(1)
	if ps := h.Pool(f.Tip()); ps.Spendable != 500_000 {
		t.Fatalf("pool after maturity %+v", ps)
	}

	f.AutoMine = true
	rec, err := h.Mint(ctx, n, mintParams(8))
	if err != nil {
		t.Fatal(err)
	}
	b, ok := f.Placed(rec.Txid)
	if !ok || rec.Height != b.Height || rec.Block != b.Hash.String() || rec.Header != hex.EncodeToString(b.Header.Bytes()) {
		t.Fatalf("record %+v, placed %v", rec, ok)
	}
	if !rec.Proven() || rec.Pending || rec.FeeInput != nil || rec.Reserved != 0 || rec.ZeroBits < 1 {
		t.Fatalf("record %+v", rec)
	}
	// The fee follows the policy (1 sat/byte, floor 250) and the change came
	// back to the pool, proven and spendable at once.
	tx, err := rec.Transaction()
	if err != nil {
		t.Fatal(err)
	}
	if rec.Fee < uint64(tx.Size()) || rec.Fee > uint64(tx.Size())+4 {
		t.Fatalf("fee %d for %d bytes", rec.Fee, tx.Size())
	}
	m, _, err := carrier.SheetOutputs(tx)
	if err != nil || m != 8 || len(tx.Outputs) != 9 {
		t.Fatalf("sheet of %d stamps and %d outputs: %v", m, len(tx.Outputs), err)
	}
	change := tx.Outputs[len(tx.Outputs)-1].Satoshis
	if change != 500_000-8-rec.Fee {
		t.Fatalf("change %d", change)
	}
	if ps := h.Pool(f.Tip()); ps.Outputs != 1 || ps.Spendable != change {
		t.Fatalf("pool after mint %+v", ps)
	}

	// Export the headers around the sheet: the exported chain holds the
	// header of its block, whose root the sheet's proof reaches.
	var buf bytes.Buffer
	sum, err := ExportHeaders(ctx, n, rec.Height-2, f.Tip(), &buf)
	if err != nil {
		t.Fatal(err)
	}
	if sum.Count != int(f.Tip()-rec.Height+3) || sum.MinZeroBits < 1 || len(sum.DistinctBits) != 1 || sum.DistinctBits[0] != fakenode.Bits {
		t.Fatalf("summary %+v", sum)
	}
	store := parseHeaders(t, buf.String())
	hdr, ok := store.Header(rec.Height)
	if !ok || hdr.Hash().String() != rec.Block {
		t.Fatal("the exported headers do not hold the sheet's block")
	}
	root, err := tx.MerklePath.ComputeRoot(tx.TxID())
	if err != nil || *root != hdr.MerkleRoot {
		t.Fatalf("the sheet's proof does not reach the exported header: %v", err)
	}

	// A second sheet.
	if _, err := h.Mint(ctx, n, mintParams(4)); err != nil {
		t.Fatal(err)
	}
	if got := len(h.Trees()); got != 2 {
		t.Fatalf("%d trees", got)
	}
	// The refused call never reached the method; one block was mined.
	if f.RPCCalls["generatetoaddress"] != 1 || f.Mined != 1 {
		t.Fatalf("rpc calls %v, mined %d", f.RPCCalls, f.Mined)
	}
}

// parseHeaders reads an exported headers file into a header store, as the
// router's -headers reads it.
func parseHeaders(t *testing.T, s string) *lab.HeaderStore {
	t.Helper()
	st := lab.NewHeaderStore()
	sc := bufio.NewScanner(strings.NewReader(s))
	last := uint64(0)
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "#") {
			continue
		}
		f := strings.Fields(line)
		if len(f) != 2 || len(f[1]) != 160 {
			t.Fatalf("line %q", line)
		}
		h, err := strconv.ParseUint(f[0], 10, 32)
		if err != nil || (last != 0 && h != last+1) {
			t.Fatalf("height %q after %d", f[0], last)
		}
		last = h
		raw, _ := hex.DecodeString(f[1])
		hdr, err := block.NewHeaderFromBytes(raw)
		if err != nil {
			t.Fatal(err)
		}
		st.RegisterHeader(uint32(h), hdr)
	}
	return st
}

// A refused settlement spends nothing: the coin is back in the pool and no
// tree is kept.
func TestMintRefusedGivesBack(t *testing.T) {
	h, f, n := fundedHome(t)
	f.Refuse = "no thanks"
	before := h.Pool(f.Tip())
	if _, err := h.Mint(context.Background(), n, mintParams(4)); err == nil || !strings.Contains(err.Error(), "no thanks") {
		t.Fatalf("refused mint: %v", err)
	}
	if after := h.Pool(f.Tip()); after != before {
		t.Fatalf("pool %+v, before %+v", after, before)
	}
	if len(h.Trees()) != 0 {
		t.Fatal("a refused tree was kept")
	}
	h.Close()
	h2, err := Open(h.Dir())
	if err != nil {
		t.Fatal(err)
	}
	defer h2.Close()
	if len(h2.Trees()) != 0 || h2.Pool(f.Tip()) != before {
		t.Fatal("the refusal did not persist cleanly")
	}
}

// A tree settled but not mined within the wait stays pending, blocks the
// next mint, and Prove finishes it once it mines.
func TestMintPendingThenProve(t *testing.T) {
	ctx := context.Background()
	h, f, n := fundedHome(t)
	p := mintParams(4)
	p.Timeout = 100 * time.Millisecond
	if _, err := h.Mint(ctx, n, p); err == nil || !strings.Contains(err.Error(), "kept pending") {
		t.Fatalf("unmined mint: %v", err)
	}
	trees := h.Trees()
	if len(trees) != 1 || !trees[0].Pending || trees[0].FeeInput == nil || trees[0].Proven() {
		t.Fatalf("trees %+v", trees)
	}
	if ps := h.Pool(f.Tip()); ps.Outputs != 0 {
		t.Fatalf("the pending tree's coin is back in the pool: %+v", ps)
	}
	if _, err := h.Mint(ctx, n, p); err == nil || !strings.Contains(err.Error(), "pending") {
		t.Fatalf("mint while pending: %v", err)
	}
	if _, err := stampsOf(t, h).Next(ctx); !errors.Is(err, ErrNoTree) {
		t.Fatalf("a pending sheet was handed out: %v", err)
	}
	f.Mine(1)
	done, err := h.Prove(ctx, n, MintParams{Timeout: time.Second, Poll: 10 * time.Millisecond})
	if err != nil || len(done) != 1 || !done[0].Proven() {
		t.Fatalf("prove: %+v %v", done, err)
	}
	if ps := h.Pool(f.Tip()); ps.Outputs != 1 {
		t.Fatalf("change not taken back: %+v", ps)
	}
	if st, err := stampsOf(t, h).Next(ctx); err != nil || st.Sheet.TxID().String() != done[0].Txid {
		t.Fatalf("the proven sheet's stamp: %v", err)
	}
}

// TestExportHeadersChecks: nothing is written unless every header checks.
func TestExportHeadersChecks(t *testing.T) {
	ctx := context.Background()
	f := fakenode.New(t, 500, 30)
	n := Node{Asset: &nodeapi.Asset{Base: f.AssetURL()}}
	var buf bytes.Buffer
	sum, err := ExportHeaders(ctx, n, 501, 530, &buf)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if sum.Count != 30 || len(lines) != 31 || !strings.HasPrefix(lines[1], "501 ") || !strings.HasPrefix(lines[30], "530 ") {
		t.Fatalf("export %+v:\n%s", sum, buf.String())
	}
	b, _ := f.At(517)
	if lines[17] != "517 "+hex.EncodeToString(b.Header.Bytes()) {
		t.Fatalf("line 17 %q", lines[17])
	}
	var zb int
	for _, c := range sum.ZeroBits {
		zb += c
	}
	if zb != 30 {
		t.Fatalf("histogram %v", sum.ZeroBits)
	}
	// A single header (the tip) exports.
	if _, err := ExportHeaders(ctx, n, 530, 530, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct{ from, to uint32 }{
		"reversed":   {520, 510},
		"above tip":  {520, 531},
		"below base": {400, 510},
		"too many":   {1, MaxExport + 1},
	} {
		var out bytes.Buffer
		if _, err := ExportHeaders(ctx, n, c.from, c.to, &out); err == nil || out.Len() != 0 {
			t.Fatalf("%s: %v, wrote %d bytes", name, err, out.Len())
		}
	}
	f.LieHeaders = true
	var out bytes.Buffer
	if _, err := ExportHeaders(ctx, n, 510, 520, &out); !errors.Is(err, ErrHeader) || out.Len() != 0 {
		t.Fatalf("lying node: %v, wrote %d bytes", err, out.Len())
	}
	if _, err := n.HeaderByHash(ctx, b.Hash.String()); !errors.Is(err, ErrHeader) {
		t.Fatalf("lying header: %v", err)
	}
	f.LieHeaders = false
	if h, err := n.HeaderByHash(ctx, b.Hash.String()); err != nil || h.Hash() != b.Hash {
		t.Fatalf("header by hash: %v", err)
	}
}

// The work check holds a header to its own nBits.
func TestCheckWork(t *testing.T) {
	h := &block.Header{Version: 0x20000000, Bits: 0x207fffff}
	target, _ := lab.TargetFromBits(h.Bits)
	for lab.MeetsTarget(h.Hash(), target) {
		h.Nonce++
	}
	if err := checkWork(h); !errors.Is(err, ErrHeader) {
		t.Fatalf("a header above its target: %v", err)
	}
	for !lab.MeetsTarget(h.Hash(), target) {
		h.Nonce++
	}
	if err := checkWork(h); err != nil {
		t.Fatal(err)
	}
}

// Mint refuses bad parameters before it touches the pool.
func TestMintParams(t *testing.T) {
	h, f, n := fundedHome(t)
	for name, mod := range map[string]func(*MintParams){
		"no outputs":   func(p *MintParams) { p.Outputs = 0 },
		"too many":     func(p *MintParams) { p.Outputs = MaxSheetOutputs + 1 },
		"zero sats":    func(p *MintParams) { p.Satoshis = 0 },
		"no topic":     func(p *MintParams) { p.Topic = "" },
		"no sheet key": func(p *MintParams) { p.SheetKey = nil },
	} {
		p := mintParams(4)
		mod(&p)
		if _, err := h.Mint(context.Background(), n, p); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
	if ps := h.Pool(f.Tip()); ps.Outputs != 1 || len(h.Trees()) != 0 {
		t.Fatal("a refused parameter touched the pool")
	}
	if _, err := h.Mint(context.Background(), Node{Asset: n.Asset}, mintParams(4)); err == nil {
		t.Fatal("mint without a settler")
	}
}
