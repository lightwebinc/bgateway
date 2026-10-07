package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/bca"
	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/flowdesc"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/policy/packet"
	"github.com/lightwebinc/bgateway/internal/record"
)

// The certified-source lab: two publishers on one lab chain, each with a
// funding tree carrying a BCA registration for the same downstream /64.
const (
	certTopic = "tm_bgw_certlab"
	// certBits is the lab header grind and the -bca-lab-bits minimum.
	certBits = 6
)

var certNet = [8]byte{0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0x42} // 2001:db8:0:42::/64

type certPub struct {
	id   *ec.PrivateKey
	s    *carrier.FlowSigner
	tree *transaction.Transaction
	cert *bca.Cert
	addr netip.Addr
}

func newCertPub(t *testing.T, c *lab.Chain, label string) *certPub {
	t.Helper()
	id := lab.Key(label)
	s, err := carrier.NewFlowSigner(id)
	if err != nil {
		t.Fatal(err)
	}
	var seed []byte
	for i := byte(0); i < 4; i++ {
		h := sha256.Sum256(append([]byte(label), i))
		seed = append(seed, h[:]...)
	}
	mods, err := bca.GenerateModifiers(bytes.NewReader(seed), 8)
	if err != nil {
		t.Fatal(err)
	}
	src, unlock, err := c.Fund(lab.Key(label+" funder"), 100_000)
	if err != nil {
		t.Fatal(err)
	}
	tree, err := carrier.BuildTree(context.Background(), s, carrier.TreeParams{
		Outputs: 8, Satoshis: 1, Registration: mods.Registration(id.PubKey(), certNet), Change: src.Outputs[0].LockingScript,
	}, carrier.Funding{Source: src, Vout: 0, Unlocker: unlock})
	if err != nil {
		t.Fatal(err)
	}
	h, _, err := c.Mine(tree)
	if err != nil {
		t.Fatal(err)
	}
	bp, err := bca.NewPublisher(id.PubKey(), mods, tree, h, certNet)
	if err != nil {
		t.Fatal(err)
	}
	cert, addr, err := bp.Current()
	if err != nil {
		t.Fatal(err)
	}
	return &certPub{id: id, s: s, tree: tree, cert: cert, addr: addr}
}

func (p *certPub) key() [33]byte { return [33]byte(p.id.PubKey().Compressed()) }

// descriptor is the publisher's flow descriptor: its tree and its address.
func (p *certPub) descriptor(t *testing.T) *flowdesc.Descriptor {
	t.Helper()
	reg, ad, err := bca.Describe(p.cert, p.addr)
	if err != nil {
		t.Fatal(err)
	}
	return &flowdesc.Descriptor{
		Publisher: p.key(), Topic: certTopic, Trees: []chainhash.Hash{*p.tree.TxID()},
		Registrations: []flowdesc.Registration{reg}, Addresses: []flowdesc.Address{ad},
	}
}

// delivery mints a carrier on output vout for packets and wraps it as the
// plane delivers it.
func (p *certPub) delivery(t *testing.T, vout uint32, seq uint64, atomic bool, pkts ...[]byte) []byte {
	t.Helper()
	r := &record.Record{Topic: certTopic, Seq: seq, Mode: record.ModeStripEmit, Created: uint64(time.Now().UnixMicro()), Salt: [8]byte{byte(seq), byte(vout)}}
	copy(r.Publisher[:], p.id.PubKey().Compressed())
	for _, k := range pkts {
		r.Packets = append(r.Packets, append([]byte{}, k...))
	}
	rec, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	k, err := carrier.BuildCarrier(context.Background(), p.s, p.tree, vout, rec)
	if err != nil {
		t.Fatal(err)
	}
	var obj []byte
	if atomic {
		obj, err = carrier.AtomicBEEF(k)
	} else {
		obj, err = carrier.BEEFTxidOnly(k)
	}
	if err != nil {
		t.Fatal(err)
	}
	sub, err := carrier.Submission(certTopic, obj, carrier.MaxObjectOpen)
	if err != nil {
		t.Fatal(err)
	}
	return objfmt.EncodeBEEFDelivery(objfmt.TopicID(certTopic), sub)
}

type certLab struct {
	a, b                   *certPub
	flows, policy, headers string
	// rootsOnly is a -headers file with the Merkle roots alone.
	rootsOnly string
	dir       string
}

func writeFile(t *testing.T, path string, b []byte) string {
	t.Helper()
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func newCertLab(t *testing.T) *certLab {
	t.Helper()
	c := lab.NewChain(71, 16)
	c.GrindBits = certBits
	l := &certLab{
		a:   newCertPub(t, c, "certified e2e publisher A"),
		b:   newCertPub(t, c, "certified e2e publisher B"),
		dir: t.TempDir(),
	}
	if l.a.addr == l.b.addr || netip.PrefixFrom(l.a.addr, 64).Masked() != netip.PrefixFrom(l.b.addr, 64).Masked() {
		t.Fatal("the lab publishers should hold distinct addresses in one /64")
	}

	// B's descriptor also claims A's address, carrying A's tree and BCA
	// material: a descriptor is the publisher's own say-so.
	da, db := l.a.descriptor(t), l.b.descriptor(t)
	claim := l.a.descriptor(t)
	db.Trees = append(db.Trees, claim.Trees...)
	db.Registrations = append(db.Registrations, claim.Registrations...)
	db.Addresses = append(db.Addresses, claim.Addresses...)
	l.flows = filepath.Join(l.dir, "flows")
	if err := os.Mkdir(l.flows, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, d := range map[string]*flowdesc.Descriptor{"a.json": da, "b.json": db} {
		b, err := flowdesc.Encode(d)
		if err != nil {
			t.Fatal(err)
		}
		writeFile(t, filepath.Join(l.flows, name), b)
	}

	var whole, roots strings.Builder
	whole.WriteString("# lab chain, whole headers\n")
	for _, p := range []*certPub{l.a, l.b} {
		h := p.tree.MerklePath.BlockHeight
		hdr, ok := c.Store.Header(h)
		if !ok {
			t.Fatal("no header")
		}
		fmt.Fprintf(&whole, "%d %s\n", h, hex.EncodeToString(hdr.Bytes()))
		fmt.Fprintf(&roots, "%d %s\n", h, hdr.MerkleRoot.String())
	}
	l.headers = writeFile(t, filepath.Join(l.dir, "headers.txt"), []byte(whole.String()))
	l.rootsOnly = writeFile(t, filepath.Join(l.dir, "roots.txt"), []byte(roots.String()))

	doc := fmt.Sprintf(`{
  "publisher": {"allow": [%q, %q]},
  "topic": [%q],
  "inner_src": [{"prefix": "2001:db8:0:42::/64", "certified": true}],
  "inner_dst": {"prefixes": ["2001:db8:2::/48"]},
  "mtu": 1500
}`, hex.EncodeToString(l.a.id.PubKey().Compressed()), hex.EncodeToString(l.b.id.PubKey().Compressed()), certTopic)
	l.policy = writeFile(t, filepath.Join(l.dir, "router.json"), []byte(doc))
	return l
}

func certUDP(src netip.Addr, sport uint16, dst string, payload string) []byte {
	return packet.BuildUDP(netip.AddrPortFrom(src, sport), netip.MustParseAddrPort(dst), 64, []byte(payload))
}

// hopDecremented is what the router emits for pkt: the policy names no
// rewrite but the router is a hop.
func hopDecremented(pkt []byte) []byte {
	out := append([]byte{}, pkt...)
	out[7]--
	return out
}

func certListen(t *testing.T) *net.UDPConn {
	t.Helper()
	c, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

// certReceive reads exactly n datagrams and then requires silence.
func certReceive(t *testing.T, c *net.UDPConn, n int) [][]byte {
	t.Helper()
	var got [][]byte
	buf := make([]byte, 65536)
	for len(got) < n {
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		k, err := c.Read(buf)
		if err != nil {
			t.Fatalf("received %d of %d: %v", len(got), n, err)
		}
		got = append(got, append([]byte{}, buf[:k]...))
	}
	_ = c.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	if k, err := c.Read(buf); err == nil {
		t.Fatalf("unexpected extra packet %x", buf[:k])
	}
	return got
}

func requireMetrics(t *testing.T, text string, lines ...string) {
	t.Helper()
	for _, line := range lines {
		if !strings.Contains(text, line+"\n") {
			t.Fatalf("metrics lack %q:\n%s", line, text)
		}
	}
}

// spoofIn returns another interface identifier in a's /64.
func spoofIn(a netip.Addr) netip.Addr {
	b := a.As16()
	b[15] ^= 0x5a
	return netip.AddrFrom16(b)
}

// TestCertifiedSourcesTCP is the certified-source check through the router over loopback TCP: under
// a policy requiring certified inner sources, a batch whose inner source is
// the publisher's BCA address is emitted (bytes compared on a UDP socket),
// one whose source is another address in the same /64 is refused, and a
// second publisher's batch claiming the first publisher's address (its
// descriptor even names it) is refused; the refusals are counted per reason
// and nothing else is emitted.
func TestCertifiedSourcesTCP(t *testing.T) {
	l := newCertLab(t)
	sink := certListen(t)
	r, ad, err := assemble(with(func(c *config) {
		c.policy, c.headers, c.flows, c.bcaLabBits = l.policy, l.headers, l.flows, certBits
		c.emit, c.maxTrees = "udp:"+sink.LocalAddr().String(), 16
	}), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer r.out.Close()
	if ad == nil || ad.Len() != 3 {
		t.Fatal("adapter should index A's address, B's, and B's claim on A's")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- r.Serve(ctx, ln) }()
	mln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := metricsServer(r, func(w io.Writer) { writeBCAMetrics(w, ad) })
	go func() { _ = srv.Serve(mln) }()
	defer srv.Close()

	certified := certUDP(l.a.addr, 4000, "[2001:db8:2::20]:5000", "certified")
	spoofed := certUDP(spoofIn(l.a.addr), 4001, "[2001:db8:2::21]:5001", "same /64, not certified")
	claimed := certUDP(l.a.addr, 4002, "[2001:db8:2::22]:5002", "B claims A's address")
	ownB := certUDP(l.b.addr, 4003, "[2001:db8:2::23]:5003", "B's own address")
	var stream []byte
	for _, rec := range [][]byte{
		l.a.delivery(t, 0, 1, true, certified),
		l.a.delivery(t, 1, 2, false, spoofed),
		l.b.delivery(t, 0, 1, true, claimed),
		l.b.delivery(t, 1, 2, false, ownB),
	} {
		stream = append(stream, rec...)
	}
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(stream); err != nil {
		t.Fatal(err)
	}
	conn.Close()

	got := certReceive(t, sink, 2)
	for i, want := range [][]byte{hopDecremented(certified), hopDecremented(ownB)} {
		if !bytes.Equal(got[i], want) {
			t.Fatalf("packet %d:\n got %x\nwant %x", i, got[i], want)
		}
	}

	resp, err := http.Get("http://" + mln.Addr().String() + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	requireMetrics(t, string(body),
		"bgw_router_records_total 4",
		"bgw_router_accepted_total 4", // every batch verified; policy refused two
		`bgw_router_policy_dropped_packets_total{reason="not_certified"} 2`,
		`bgw_router_policy_dropped_packets_total{reason="src"} 0`,
		"bgw_router_policy_allowed_packets_total 2",
		"bgw_router_emitted_packets_total 2",
		"bgw_router_bca_certified_total 2",
		"bgw_router_bca_full_verifies_total 2",
		`bgw_router_bca_refused_total{reason="unregistered"} 2`,
		`bgw_router_bca_refused_total{reason="chain"} 0`,
		"bgw_router_bca_addresses 3",
	)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// TestCertifiedRunFlags drives the same check through the command's flags,
// with -flows naming one descriptor file.
func TestCertifiedRunFlags(t *testing.T) {
	l := newCertLab(t)
	sink := certListen(t)
	certified := certUDP(l.a.addr, 4000, "[2001:db8:2::20]:5000", "certified")
	spoofed := certUDP(spoofIn(l.a.addr), 4001, "[2001:db8:2::21]:5001", "spoofed")
	in := writeFile(t, filepath.Join(l.dir, "records.bin"),
		append(l.a.delivery(t, 0, 1, true, certified), l.a.delivery(t, 1, 2, false, spoofed)...))
	var stderr bytes.Buffer
	code := run(context.Background(), []string{
		"-policy", l.policy, "-headers", l.headers, "-flows", filepath.Join(l.flows, "a.json"),
		"-bca-lab-bits", fmt.Sprint(certBits), "-in", in, "-emit", "udp:" + sink.LocalAddr().String(),
	}, nil, &stderr)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, stderr.String())
	}
	got := certReceive(t, sink, 1)
	if !bytes.Equal(got[0], hopDecremented(certified)) {
		t.Fatalf("got %x", got[0])
	}
	requireMetrics(t, stderr.String(),
		`bgw_router_policy_dropped_packets_total{reason="not_certified"} 1`,
		"bgw_router_emitted_packets_total 1",
		"bgw_router_bca_certified_total 1",
		`bgw_router_bca_refused_total{reason="unregistered"} 1`,
		"bgw_router_bca_addresses 1",
	)
	if !strings.Contains(stderr.String(), "WARNING: -bca-lab-bits") {
		t.Fatal("the lab rule should be announced")
	}
}

// TestCertifiedNeedsWholeHeaders: with -headers holding only Merkle roots the
// certified header cannot be bound to the chain, so the router warns at start
// and refuses the address (fail closed) rather than trusting the
// descriptor's header.
func TestCertifiedNeedsWholeHeaders(t *testing.T) {
	l := newCertLab(t)
	sink := certListen(t)
	certified := certUDP(l.a.addr, 4000, "[2001:db8:2::20]:5000", "certified")
	in := writeFile(t, filepath.Join(l.dir, "records.bin"), l.a.delivery(t, 0, 1, true, certified))
	var stderr bytes.Buffer
	code := run(context.Background(), []string{
		"-policy", l.policy, "-headers", l.rootsOnly, "-flows", l.flows,
		"-bca-lab-bits", fmt.Sprint(certBits), "-in", in, "-emit", "udp:" + sink.LocalAddr().String(),
	}, nil, &stderr)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "holds no whole header") {
		t.Fatalf("no warning:\n%s", stderr.String())
	}
	certReceive(t, sink, 0)
	requireMetrics(t, stderr.String(),
		"bgw_router_accepted_total 1",
		`bgw_router_policy_dropped_packets_total{reason="not_certified"} 1`,
		`bgw_router_bca_refused_total{reason="chain"} 1`,
		"bgw_router_emitted_packets_total 0",
	)
}

// TestCertifiedPolicyNeedsFlows: without -flows a certified rule refuses to
// load, and says what is missing; the flag combinations that cannot certify
// are refused too.
func TestCertifiedPolicyNeedsFlows(t *testing.T) {
	l := newCertLab(t)
	_, err := build(with(func(c *config) { c.policy, c.headers = l.policy, l.headers }), io.Discard)
	if err == nil || !strings.Contains(err.Error(), "certified inner_src rule") || !strings.Contains(err.Error(), "-flows") {
		t.Fatalf("certified policy without -flows: %v", err)
	}
	bad := writeFile(t, filepath.Join(l.dir, "bad.json"), []byte(`{"flows": []}`))
	for name, args := range map[string][]string{
		"no flows":          {"-policy", l.policy, "-headers", l.headers},
		"flows, any root":   {"-policy", l.policy, "-trust-any-root", "-flows", l.flows},
		"lab bits alone":    {"-policy", l.policy, "-headers", l.headers, "-bca-lab-bits", "6"},
		"lab bits range":    {"-policy", l.policy, "-headers", l.headers, "-flows", l.flows, "-bca-lab-bits", "300"},
		"missing flows":     {"-policy", l.policy, "-headers", l.headers, "-flows", filepath.Join(l.dir, "nowhere")},
		"invalid flows":     {"-policy", l.policy, "-headers", l.headers, "-flows", bad},
		"flows, bad policy": {"-policy", bad, "-headers", l.headers, "-flows", l.flows},
	} {
		var stderr bytes.Buffer
		if code := run(context.Background(), append(args, "-in", "-"), strings.NewReader(""), &stderr); code == 0 {
			t.Fatalf("%s: exit 0", name)
		}
		if name == "no flows" && !strings.Contains(stderr.String(), "-flows") {
			t.Fatalf("no flows: %s", stderr.String())
		}
	}
	// A policy with no certified rule still loads without -flows.
	plain := writeFile(t, filepath.Join(l.dir, "plain.json"), []byte(strings.Replace(mustRead(t, l.policy), `"certified": true`, `"certified": false`, 1)))
	if _, err := build(with(func(c *config) { c.policy, c.headers = plain, l.headers }), io.Discard); err != nil {
		t.Fatal(err)
	}
}

func mustRead(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// TestHeadersFileWholeHeaders: a whole-header line registers the header and
// its root; a malformed one is refused.
func TestHeadersFileWholeHeaders(t *testing.T) {
	l := newCertLab(t)
	st, err := loadHeaders(l.headers)
	if err != nil {
		t.Fatal(err)
	}
	h := l.a.tree.MerklePath.BlockHeight
	hdr, ok := st.Header(h)
	if !ok {
		t.Fatal("whole header not registered")
	}
	if ok, _ := st.IsValidRootForHeight(context.Background(), &hdr.MerkleRoot, h); !ok {
		t.Fatal("root of a whole header not registered")
	}
	root := strings.Repeat("ab", 32)
	whole := hex.EncodeToString(hdr.Bytes())
	for name, line := range map[string]string{
		"bad header hex": "1001 " + strings.Repeat("zz", 80),
		"odd length":     "1001 " + strings.Repeat("0", 159),
		// A second line for one height: a root after a whole header would
		// leave the header and the root naming two blocks.
		"header then root": "1001 " + whole + "\n1001 " + root,
		"root then header": "1001 " + root + "\n1001 " + whole,
		"root twice":       "1001 " + root + "\n# note\n\n1001 " + root,
	} {
		p := writeFile(t, filepath.Join(l.dir, "h.txt"), []byte(line+"\n"))
		if _, err := loadHeaders(p); err == nil {
			t.Fatalf("%s accepted", name)
		} else if strings.Contains(name, "then") || strings.Contains(name, "twice") {
			if !strings.Contains(err.Error(), "already given on line 1") {
				t.Fatalf("%s: %v", name, err)
			}
		}
	}
	// Distinct heights are fine.
	p := writeFile(t, filepath.Join(l.dir, "h.txt"), []byte("1001 "+whole+"\n1002 "+root+"\n"))
	if _, err := loadHeaders(p); err != nil {
		t.Fatalf("distinct heights: %v", err)
	}
}
