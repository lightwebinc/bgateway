package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/block"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"
	cbca "github.com/lightwebinc/bcommon/bca"
	bcarrier "github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/bcommon/headerwork"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/fabric"
	"github.com/lightwebinc/bgateway/internal/stamp"
)

// pub2 is a version 2 publisher with hand-built sheets, each "mined" alone
// in its block, so the block's Merkle root is the sheet's txid.
type pub2 struct {
	w     wallet.Interface
	id    [33]byte
	roots map[uint32]string
	seq   uint64
}

func newPub2(t *testing.T, seed byte) *pub2 {
	t.Helper()
	k, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{seed}, 32))
	w, err := wallet.NewCompletedProtoWallet(k)
	if err != nil {
		t.Fatal(err)
	}
	p := &pub2{w: w, roots: map[uint32]string{}}
	copy(p.id[:], k.PubKey().Compressed())
	return p
}

func (p *pub2) sheet(t *testing.T, n int) fabric.Stamp {
	t.Helper()
	key := [16]byte{0xb2, byte(len(p.roots) + 1)}
	lock, err := bcarrier.FundingLock(context.Background(), p.w, "bgateway", stamp.Params(key))
	if err != nil {
		t.Fatal(err)
	}
	nowhere := chainhash.Hash(sha256.Sum256(key[:]))
	tx := transaction.NewTransaction()
	tx.AddInput(&transaction.TransactionInput{SourceTXID: &nowhere, UnlockingScript: &script.Script{},
		SequenceNumber: transaction.MaxTxInSequenceNum})
	for range n {
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: lock})
	}
	height := uint32(900 + len(p.roots))
	goldentest.Proven(tx, height)
	p.roots[height] = tx.TxID().String()
	return fabric.Stamp{Sheet: tx, Key: key}
}

// object mints one version 2 object for name's network on stamp vout.
func (p *pub2) object(t *testing.T, st fabric.Stamp, vout uint32, name string, withSheet bool, pkts ...[]byte) []byte {
	t.Helper()
	st.Vout = vout
	p.seq++
	obj, _, err := fabric.Mint(context.Background(), p.w, "bgateway", p.id, st, objfmt.TopicID(name), p.seq,
		uint64(time.Now().UnixMicro()), pkts, withSheet)
	if err != nil {
		t.Fatal(err)
	}
	return obj
}

// delivery is an object as the plane delivers it: inside a submission
// record that names the topic.
func (p *pub2) delivery(t *testing.T, st fabric.Stamp, vout uint32, withSheet bool, pkts ...[]byte) []byte {
	t.Helper()
	obj := p.object(t, st, vout, topic, withSheet, pkts...)
	sub, err := carrier.Submission(topic, obj, carrier.MaxObjectOpen)
	if err != nil {
		t.Fatal(err)
	}
	return objfmt.EncodeBEEFDelivery(objfmt.TopicID(topic), sub)
}

func (p *pub2) policyFile(t *testing.T, innerSrc string) string {
	t.Helper()
	doc := fmt.Sprintf(`{
  "publisher": {"allow": [%q]},
  "topic": [%q],
  "inner_src": [%s],
  "inner_dst": {"prefixes": ["2001:db8:2::/48"], "groups": ["ff3e::/16"]},
  "proto_port": {"default": "allow", "rules": [{"proto": 17, "dst_ports": "22", "action": "deny"}]},
  "rewrite": {"nptv6": [{"inside": "2001:db8:1::/48", "outside": "2001:db8:99::/48", "field": "src"}]},
  "mtu": 1500
}`, hex.EncodeToString(p.id[:]), topic, innerSrc)
	path := filepath.Join(t.TempDir(), "router.json")
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

const plainSrc = `{"prefix": "2001:db8:1::/48"}`

func (p *pub2) headersFile(t *testing.T) string {
	t.Helper()
	var hs []uint32
	for h := range p.roots {
		hs = append(hs, h)
	}
	sort.Slice(hs, func(i, j int) bool { return hs[i] < hs[j] })
	var b strings.Builder
	for _, h := range hs {
		fmt.Fprintf(&b, "%d %s\n", h, p.roots[h])
	}
	path := filepath.Join(t.TempDir(), "headers.txt")
	if err := os.WriteFile(path, []byte(b.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// router2 builds a version 2 router for p that emits to a UDP sink.
func router2(t *testing.T, p *pub2, set func(*config)) (*Router, func(n int) [][]byte) {
	t.Helper()
	sink := listenUDP(t)
	c := with(func(c *config) {
		c.policy, c.headers, c.emit, c.v2 = p.policyFile(t, plainSrc), p.headersFile(t), "udp:"+sink.LocalAddr().String(), true
		if set != nil {
			set(c)
		}
	})
	r, err := build(c, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeVerifier(r, c)
		r.out.Close()
	})
	return r, func(n int) [][]byte { return receive(t, sink, n) }
}

func metrics2(r *Router) string {
	var b bytes.Buffer
	r.WriteMetrics(&b)
	r.v2.writeMetrics(&b)
	return b.String()
}

func wait2(t *testing.T, r *Router, lines ...string) string {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		text := metrics2(r)
		ok := true
		for _, l := range lines {
			ok = ok && metric(t, text, l)
		}
		if ok {
			return text
		}
		if time.Now().After(deadline) {
			t.Fatalf("metrics never showed %q:\n%s", lines, text)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func same(t *testing.T, got, want [][]byte) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%d packets, want %d", len(got), len(want))
	}
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("packet %d:\n got %x\nwant %x", i, got[i], want[i])
		}
	}
}

// TestV2EndToEnd is the version 1 scenario on version 2 records: a first
// batch with its sheet, a txid-only batch with one packet the policy drops,
// its replay, another carrier on a used stamp, a bare object, and an object
// for another network.
func TestV2EndToEnd(t *testing.T) {
	p := newPub2(t, 0x21)
	st := p.sheet(t, 8)
	r, recv := router2(t, p, nil)
	ctx := context.Background()

	a1 := udp6("[2001:db8:1::10]:4000", "[2001:db8:2::20]:5000", 64, "first")
	a2 := udp6("[2001:db8:1::11]:4001", "[ff3e::1234]:5001", 8, "group")
	b1 := udp6("[2001:db8:1::12]:4002", "[2001:db8:2::21]:5002", 64, "second")
	denied := udp6("[2001:db8:1::13]:4003", "[2001:db8:2::22]:22", 64, "ssh")
	c1 := udp6("[2001:db8:1::14]:4004", "[2001:db8:2::23]:5004", 64, "bare")
	first := p.delivery(t, st, 0, true, a1, a2)
	second := p.delivery(t, st, 1, false, b1, denied)
	other := p.delivery(t, st, 1, false, a1) // stamp 1 again, another carrier
	bare := objfmt.EncodeBEEFDelivery(objfmt.TopicID(topic), p.object(t, st, 2, topic, false, c1))
	elsewhere := objfmt.EncodeBEEFDelivery(objfmt.TopicID(topic), p.object(t, st, 3, "tm_another", false, a1))
	for _, rec := range [][]byte{first, second, second, other, bare, elsewhere, elsewhere, []byte("not a delivery")} {
		r.Handle(ctx, append([]byte{}, rec...))
	}
	same(t, recv(3+1), [][]byte{expect(t, a1), expect(t, a2), expect(t, b1), expect(t, c1)})
	text := metrics2(r)
	for _, l := range []string{
		"bgw_router_records_total 8",
		"bgw_router_v2_accepted_total 3",
		"bgw_router_v2_sheets_total 1",
		`bgw_router_v2_refused_total{reason="duplicate"} 1`,
		`bgw_router_v2_refused_total{reason="double_use"} 1`,
		// The record is judged before its stamp is recorded: the object
		// for another network is refused twice the same way, stamp unused.
		`bgw_router_v2_refused_total{reason="wrong_network"} 2`,
		`bgw_router_v2_refused_total{reason="delivery"} 1`,
		`bgw_router_v2_refused_total{reason="sheet_miss"} 0`,
		"bgw_router_v2_parked_total 0",
		"bgw_router_accepted_total 0", // the version 1 verifier saw nothing
	} {
		if !metric(t, text, l) {
			t.Errorf("metrics lack %q", l)
		}
	}
	if t.Failed() {
		t.Log(text)
	}
	// Stamp 3 is still good for its own network's batch.
	r.Handle(ctx, p.delivery(t, st, 3, false, b1))
	same(t, recv(1), [][]byte{expect(t, b1)})
}

// TestV2Park: batches that arrive before their sheet wait for it and are
// emitted when a later batch brings it.
func TestV2Park(t *testing.T) {
	p := newPub2(t, 0x22)
	st := p.sheet(t, 8)
	r, recv := router2(t, p, nil)
	ctx := context.Background()
	a := udp6("[2001:db8:1::10]:4000", "[2001:db8:2::20]:5000", 64, "early one")
	b := udp6("[2001:db8:1::10]:4000", "[2001:db8:2::20]:5000", 64, "early two")
	c := udp6("[2001:db8:1::10]:4000", "[2001:db8:2::20]:5000", 64, "with sheet")
	r.Handle(ctx, p.delivery(t, st, 0, false, a))
	r.Handle(ctx, p.delivery(t, st, 1, false, b))
	wait2(t, r, "bgw_router_v2_parked_total 2", "bgw_router_v2_park_batches 2")
	r.Handle(ctx, p.delivery(t, st, 2, true, c))
	// The batch that brought the sheet goes first, then the two it freed,
	// oldest first.
	same(t, recv(3), [][]byte{expect(t, c), expect(t, a), expect(t, b)})
	wait2(t, r, "bgw_router_v2_park_released_total 2", "bgw_router_v2_park_batches 0",
		`bgw_router_v2_refused_total{reason="sheet_miss"} 0`, "bgw_router_v2_accepted_total 3")
}

// TestV2ParkExpires: with no sheet in time the batch is refused as a miss,
// and its stamp is not used up.
func TestV2ParkExpires(t *testing.T) {
	p := newPub2(t, 0x23)
	st := p.sheet(t, 8)
	r, recv := router2(t, p, func(c *config) { c.parkMaxAge = 50 * time.Millisecond })
	ctx := context.Background()
	a := udp6("[2001:db8:1::10]:4000", "[2001:db8:2::20]:5000", 64, "late")
	early := p.delivery(t, st, 0, false, a)
	r.Handle(ctx, append([]byte{}, early...))
	wait2(t, r, `bgw_router_v2_refused_total{reason="sheet_miss"} 1`, "bgw_router_v2_park_expired_total 1", "bgw_router_v2_park_batches 0")
	r.Handle(ctx, p.delivery(t, st, 1, true, a))
	r.Handle(ctx, early)
	same(t, recv(2), [][]byte{expect(t, a), expect(t, a)})
}

// TestV2Fetch: a sheet not held is fetched from -tree-fetch-url while its
// batch waits; a sheet the source does not have is asked for again and the
// batch then refused.
func TestV2Fetch(t *testing.T) {
	p := newPub2(t, 0x24)
	st := p.sheet(t, 8)
	lost := p.sheet(t, 8)
	proof, err := st.Sheet.AtomicBEEF(false)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		if q.URL.Path != "/tree/"+st.Sheet.TxID().String() {
			http.NotFound(w, q)
			return
		}
		_, _ = w.Write(proof)
	}))
	defer srv.Close()
	r, recv := router2(t, p, func(c *config) { c.treeFetchURL, c.parkMaxAge = srv.URL, 300*time.Millisecond })
	ctx := context.Background()
	a := udp6("[2001:db8:1::10]:4000", "[2001:db8:2::20]:5000", 64, "fetched")
	r.Handle(ctx, p.delivery(t, st, 0, false, a))
	same(t, recv(1), [][]byte{expect(t, a)})
	wait2(t, r, "bgw_router_v2_sheet_fetched_total 1", "bgw_router_v2_park_released_total 1")
	r.Handle(ctx, p.delivery(t, lost, 0, false, a))
	wait2(t, r, `bgw_router_v2_refused_total{reason="sheet_miss"} 1`, "bgw_router_v2_sheet_fetched_total 1")
	if text := metrics2(r); metric(t, text, "bgw_router_v2_sheet_fetch_errors_total 0") {
		t.Fatalf("no fetch error counted for the missing sheet:\n%s", text)
	}
}

// TestV2StampsLog: the record of stamps used outlives the router.
func TestV2StampsLog(t *testing.T) {
	p := newPub2(t, 0x25)
	st := p.sheet(t, 8)
	path := filepath.Join(t.TempDir(), "stamps.log")
	a := udp6("[2001:db8:1::10]:4000", "[2001:db8:2::20]:5000", 64, "once")
	rec := p.delivery(t, st, 0, true, a)
	ctx := context.Background()
	sink := listenUDP(t)
	c := with(func(c *config) {
		c.policy, c.headers, c.emit, c.v2 = p.policyFile(t, plainSrc), p.headersFile(t), "udp:"+sink.LocalAddr().String(), true
		c.stampsLog = path
	})
	for run, want := range []string{"bgw_router_v2_accepted_total 1", `bgw_router_v2_refused_total{reason="duplicate"} 1`} {
		r, err := build(c, io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		r.Handle(ctx, append([]byte{}, rec...))
		text := metrics2(r)
		if !metric(t, text, want) || !metric(t, text, "bgw_router_v2_stamps_recorded 1") {
			t.Fatalf("run %d: metrics lack %q:\n%s", run, want, text)
		}
		closeVerifier(r, c)
		r.out.Close()
	}
	same(t, receive(t, sink, 1), [][]byte{expect(t, a)})
}

func TestV2Flags(t *testing.T) {
	p := newPub2(t, 0x26)
	p.sheet(t, 1)
	base := func(set func(*config)) config {
		return with(func(c *config) {
			c.policy, c.headers, c.v2 = p.policyFile(t, plainSrc), p.headersFile(t), true
			set(c)
		})
	}
	for name, c := range map[string]config{
		"certified rule":           base(func(c *config) { c.policy = p.policyFile(t, `{"prefix": "2001:db8:1::/48", "certified": true}`) }),
		"listen without a log":     base(func(c *config) { c.listen = "127.0.0.1:0" }),
		"no sync period":           base(func(c *config) { c.stampsSync = 0 }),
		"stamps log on version 1":  base(func(c *config) { c.v2, c.stampsLog = false, filepath.Join(t.TempDir(), "s.log") }),
		"unwritable log directory": base(func(c *config) { c.stampsLog = filepath.Join(t.TempDir(), "none", "s.log") }),
	} {
		if r, err := build(c, io.Discard); err == nil {
			closeVerifier(r, c)
			r.out.Close()
			t.Errorf("%s: built", name)
		}
	}
}

// TestV2NotAdmitted: a publisher the policy does not admit is refused
// before anything is parked or fetched.
func TestV2NotAdmitted(t *testing.T) {
	p := newPub2(t, 0x27)
	stranger := newPub2(t, 0x28)
	stranger.roots = p.roots
	st := stranger.sheet(t, 4)
	fetches := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) { fetches++; http.NotFound(w, q) }))
	defer srv.Close()
	r, _ := router2(t, p, func(c *config) { c.treeFetchURL = srv.URL })
	a := udp6("[2001:db8:1::10]:4000", "[2001:db8:2::20]:5000", 64, "stranger")
	r.Handle(context.Background(), stranger.delivery(t, st, 0, false, a))
	r.Handle(context.Background(), stranger.delivery(t, st, 1, true, a))
	text := metrics2(r)
	for _, l := range []string{`bgw_router_v2_refused_total{reason="not_allowed"} 2`, "bgw_router_v2_parked_total 0",
		"bgw_router_v2_sheet_fetches_total 0", "bgw_router_v2_sheets_total 0"} {
		if !metric(t, text, l) {
			t.Errorf("metrics lack %q", l)
		}
	}
	if fetches != 0 {
		t.Errorf("%d fetches for a publisher not admitted", fetches)
	}
}

// TestV2RefusedBatchBringsSheet: after a restart a batch waits for a sheet
// that then arrives inside a batch refused as a duplicate. The sheet is
// held all the same, and the waiting batch goes out.
func TestV2RefusedBatchBringsSheet(t *testing.T) {
	p := newPub2(t, 0x29)
	st := p.sheet(t, 8)
	path := filepath.Join(t.TempDir(), "stamps.log")
	a := udp6("[2001:db8:1::10]:4000", "[2001:db8:2::20]:5000", 64, "before")
	b := udp6("[2001:db8:1::10]:4000", "[2001:db8:2::20]:5000", 64, "after")
	first := p.delivery(t, st, 0, true, a)
	ctx := context.Background()
	r, recv := router2(t, p, func(c *config) { c.stampsLog = path })
	r.Handle(ctx, append([]byte{}, first...))
	same(t, recv(1), [][]byte{expect(t, a)})
	closeVerifier(r, config{})
	r, recv = router2(t, p, func(c *config) { c.stampsLog = path })
	r.Handle(ctx, p.delivery(t, st, 1, false, b))
	wait2(t, r, "bgw_router_v2_park_batches 1")
	r.Handle(ctx, first)
	same(t, recv(1), [][]byte{expect(t, b)})
	wait2(t, r, `bgw_router_v2_refused_total{reason="duplicate"} 1`, "bgw_router_v2_park_released_total 1",
		`bgw_router_v2_refused_total{reason="sheet_miss"} 0`)
}

// TestV2Known: a publisher is known to the park once a batch of its passed.
func TestV2Known(t *testing.T) {
	p := newPub2(t, 0x2a)
	st := p.sheet(t, 4)
	r, recv := router2(t, p, nil)
	other := [33]byte{2, 9}
	if !r.v2.isKnown(p.id) || r.v2.isKnown(other) {
		t.Fatal("the policy's list is not what is known at the start")
	}
	r.v2.known = func([33]byte) bool { return false }
	if r.v2.isKnown(p.id) {
		t.Fatal("known with no list and no batch")
	}
	a := udp6("[2001:db8:1::10]:4000", "[2001:db8:2::20]:5000", 64, "proof")
	r.Handle(context.Background(), p.delivery(t, st, 0, true, a))
	recv(1)
	if !r.v2.isKnown(p.id) || r.v2.isKnown(other) {
		t.Fatal("a batch that passed did not make its publisher known")
	}
}

// cert2 registers one modifier for p under pfx in a block of its own at
// height, with whole headers written to a headers file, and returns the
// certificate file and the certified address.
func (p *pub2) cert2(t *testing.T, store *headerwork.Store, height uint32, pfx netip.Prefix) (string, netip.Addr) {
	t.Helper()
	ctx := context.Background()
	id, err := p.w.GetPublicKey(ctx, wallet.GetPublicKeyArgs{IdentityKey: true}, "bgateway")
	if err != nil {
		t.Fatal(err)
	}
	tree, err := cbca.GenerateModifiers(bytes.NewReader(bytes.Repeat([]byte{byte(height), 7, 9}, 64)), 1)
	if err != nil {
		t.Fatal(err)
	}
	a := pfx.Addr().As16()
	prefix := [cbca.PrefixSize]byte(a[:cbca.PrefixSize])
	lock, err := cbca.NewRegistration(id.PublicKey, tree.Root(), prefix).Lock(ctx, p.w, "bgateway")
	if err != nil {
		t.Fatal(err)
	}
	tx := transaction.NewTransaction()
	src := chainhash.Hash(bytes.Repeat([]byte{0x11}, 32))
	tx.AddInput(&transaction.TransactionInput{SourceTXID: &src, UnlockingScript: &script.Script{}, SequenceNumber: 0xffffffff})
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: lock})
	raw := tx.Bytes()
	txid := chainhash.DoubleHashH(raw)
	sibling := chainhash.Hash(bytes.Repeat([]byte{0x33}, 32))
	isTxid := true
	mp := transaction.NewMerklePath(height, [][]*transaction.PathElement{{
		{Offset: 0, Hash: &txid, Txid: &isTxid},
		{Offset: 1, Hash: &sibling},
	}})
	root, err := mp.ComputeRoot(&txid)
	if err != nil {
		t.Fatal(err)
	}
	h := &block.Header{Version: 1, MerkleRoot: *root, Timestamp: 1_700_000_000, Bits: 0x207fffff}
	if _, err := headerwork.Grind(h, 1); err != nil {
		t.Fatal(err)
	}
	store.RegisterHeader(height, h)
	acc, err := cbca.SignOutpoint(ctx, p.w, "bgateway", txid, 0)
	if err != nil {
		t.Fatal(err)
	}
	proof, err := tree.Proof(0)
	if err != nil {
		t.Fatal(err)
	}
	c := &cbca.Cert{Modifier: tree.Modifier(0), Prefix: prefix, Header: [cbca.HeaderSize]byte(h.Bytes()),
		Tx: raw, TxProof: mp, ModifierProof: proof, Acceptance: acc}
	copy(c.PublicKey[:], id.PublicKey.Compressed())
	b, err := c.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	addr, err := cbca.Generate(c)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "cert.bin")
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return path, addr
}

// headersWith is p's sheets' roots and the certificate blocks' whole
// headers in one file.
func (p *pub2) headersWith(t *testing.T, store *headerwork.Store, heights ...uint32) string {
	t.Helper()
	body, err := os.ReadFile(p.headersFile(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range heights {
		hdr, ok := store.Header(h)
		if !ok {
			t.Fatal("no header")
		}
		body = append(body, fmt.Sprintf("%d %x\n", h, hdr.Bytes())...)
	}
	path := filepath.Join(t.TempDir(), "headers.txt")
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

const certifiedSrc = `{"prefix": "2001:db8:1::/48", "certified": true}`

// TestV2Certified: under a certified rule a packet goes out only from an
// address its batch's publisher certified. Another publisher's certified
// address, and an address nobody certified, are refused.
func TestV2Certified(t *testing.T) {
	p := newPub2(t, 0x2b)
	q := newPub2(t, 0x2c)
	q.roots = p.roots
	st := p.sheet(t, 8)
	qs := q.sheet(t, 8)
	store := headerwork.NewStore()
	pfx := netip.MustParsePrefix("2001:db8:1:5::/64")
	pc, pa := p.cert2(t, store, 2001, pfx)
	qc, qa := q.cert2(t, store, 2002, pfx)
	headers := p.headersWith(t, store, 2001, 2002)
	doc := fmt.Sprintf(`{"publisher": {"allow": [%q, %q]}, "topic": [%q], "inner_src": [%s],
  "inner_dst": {"prefixes": ["2001:db8:2::/48"]}, "proto_port": {"default": "allow"}, "mtu": 1500}`,
		hex.EncodeToString(p.id[:]), hex.EncodeToString(q.id[:]), topic, certifiedSrc)
	pol := filepath.Join(t.TempDir(), "router.json")
	if err := os.WriteFile(pol, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}
	set := func(c *config) { c.policy, c.headers, c.bcaLabBits, c.certs = pol, headers, 1, certFiles{pc, qc} }
	r, recv := router2(t, p, set)
	ctx := context.Background()
	from := func(a netip.Addr, payload string) []byte {
		return udp6(netip.AddrPortFrom(a, 4000).String(), "[2001:db8:2::20]:5000", 64, payload)
	}
	own, theirs, nobody := from(pa, "mine"), from(qa, "theirs"), from(netip.MustParseAddr("2001:db8:1:5::99"), "nobody")
	r.Handle(ctx, p.delivery(t, st, 0, true, own, theirs, nobody))
	r.Handle(ctx, q.delivery(t, qs, 0, true, from(qa, "q's own")))
	got := recv(2)
	want := [][]byte{own, from(qa, "q's own")}
	for i := range want {
		w := append([]byte{}, want[i]...)
		w[7]-- // the hop limit
		if !bytes.Equal(got[i], w) {
			t.Fatalf("packet %d:\n got %x\nwant %x", i, got[i], w)
		}
	}
	var b bytes.Buffer
	r.certs.writeMetrics(&b)
	for _, l := range []string{"bgw_router_v2_certificates 2", "bgw_router_v2_certified_total 2", "bgw_router_v2_not_certified_total 2"} {
		if !metric(t, b.String(), l) {
			t.Errorf("metrics lack %q:\n%s", l, b.String())
		}
	}

	// The address is matched whole: the same address with another sec
	// value, or the u or g bit set, is not the one certified.
	for _, flip := range []byte{0x20, 0x02, 0x01} {
		v := pa.As16()
		v[8] ^= flip
		if r.certs.Certified(p.id, chainhash.Hash{}, carrier.Registration{}, netip.AddrFrom16(v)) {
			t.Errorf("a variant of the certified address (bit %#x) passed", flip)
		}
	}
	if !r.certs.Certified(p.id, chainhash.Hash{}, carrier.Registration{}, pa) || r.certs.Certified(q.id, chainhash.Hash{}, carrier.Registration{}, pa) {
		t.Error("the certified address is not bound to its publisher")
	}
	big := filepath.Join(t.TempDir(), "big.bin")
	if err := os.WriteFile(big, make([]byte, maxCertFile+1), 0o600); err != nil {
		t.Fatal(err)
	}

	// What must not start: the rule with no certificate, a certificate
	// under the real work rule on a lab block, one whose header the router
	// does not hold, one that is not a certificate, and -cert on version 1.
	// Each must be refused for its own reason, named in the error.
	for name, tc := range map[string]struct {
		tune func(c *config)
		want string
	}{
		"no certificate":    {func(c *config) { c.certs, c.bcaLabBits = nil, 0 }, "under -v2 needs -cert"},
		"real work rule":    {func(c *config) { c.bcaLabBits = 0 }, pc},
		"header not held":   {func(c *config) { c.headers = p.headersWith(t, store, 2001) }, qc},
		"not a certificate": {func(c *config) { c.certs = certFiles{pol} }, "-cert " + pol},
		"version 1":         {func(c *config) { c.v2 = false }, "-cert needs -v2"},
		"roots only":        {func(c *config) { c.headers = p.headersFile(t) }, pc},
		"any root":          {func(c *config) { c.headers, c.trustAny = "", true }, "not -trust-any-root"},
		"negative bits":     {func(c *config) { c.bcaLabBits = -1 }, "must not be negative"},
		"oversize file":     {func(c *config) { c.certs = certFiles{big} }, "more than"},
	} {
		c := with(func(c *config) { c.v2 = true; set(c); tc.tune(c) })
		r, err := build(c, io.Discard)
		switch {
		case err == nil:
			closeVerifier(r, c)
			r.out.Close()
			t.Errorf("%s: built", name)
		case !strings.Contains(err.Error(), tc.want):
			t.Errorf("%s: refused for another reason: %v", name, err)
		}
	}
}
