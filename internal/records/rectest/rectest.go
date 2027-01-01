// Package rectest holds the fixtures the tests of records share: signers
// with sheets of record stamps proven in blocks a test chooses, a network
// with its ownership proof, carriers of records, and an overlay host that
// runs bvpc's own module (vmod) behind its lookup route. It is a test
// helper that lives outside a _test file so that several packages can
// share it. No binary imports it, and none of its keys is used for
// anything real.
package rectest

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/goldentest"
	bmodule "github.com/lightwebinc/bcommon/module"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bvpc/vmod"
	"github.com/lightwebinc/bvpc/vrec"
	"github.com/lightwebinc/shard-common/objfmt"
)

// Orig is the originator the fixtures' own wallets are asked under.
const Orig = "bgateway.rectest"

// Stamps is how many stamps a fixture sheet holds.
const Stamps = 64

// Party is a signer with a sheet of record stamps: an owner or a gateway.
type Party struct {
	W    wallet.Interface
	Orig string
	ID   [33]byte
	// Sheet is the party's sheet of record stamps, proven at Height in a
	// block of its own: the block's root is the sheet's id.
	Sheet  *transaction.Transaction
	Height uint32
	next   uint32
}

func proven(lock *script.Script, n int, height uint32) *transaction.Transaction {
	nowhere := chainhash.Hash(bytes.Repeat([]byte{byte(height), byte(height >> 8)}, 16))
	tx := transaction.NewTransaction()
	tx.AddInput(&transaction.TransactionInput{SourceTXID: &nowhere, UnlockingScript: &script.Script{},
		SequenceNumber: transaction.MaxTxInSequenceNum})
	for range n {
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: lock})
	}
	return goldentest.Proven(tx, height)
}

// PartyOf gives a wallet a sheet of record stamps proven at height. Each
// height is used once in a test.
func PartyOf(t testing.TB, w wallet.Interface, orig string, id [33]byte, height uint32) *Party {
	t.Helper()
	lock, err := carrier.FundingLock(context.Background(), w, orig, vrec.Params())
	if err != nil {
		t.Fatal(err)
	}
	return &Party{W: w, Orig: orig, ID: id, Sheet: proven(lock, Stamps, height), Height: height}
}

// NewParty makes the signer of a seed with a sheet proven at height.
func NewParty(t testing.TB, seed byte, height uint32) *Party {
	t.Helper()
	k, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{seed}, 32))
	w, err := wallet.NewCompletedProtoWallet(k)
	if err != nil {
		t.Fatal(err)
	}
	var id [33]byte
	copy(id[:], k.PubKey().Compressed())
	return PartyOf(t, w, Orig, id, height)
}

// Carry signs a record as the party and returns its stamp proof on the
// party's next stamp.
func (p *Party) Carry(t testing.TB, r vrec.Record) []byte {
	t.Helper()
	env, err := vrec.Sign(context.Background(), p.W, p.Orig, r)
	if err != nil {
		t.Fatal(err)
	}
	return p.CarryEnvelope(t, env)
}

// CarryEnvelope returns the stamp proof of an envelope as it is given, on
// the party's next stamp: a test bends the envelope first.
func (p *Party) CarryEnvelope(t testing.TB, env []byte) []byte {
	t.Helper()
	ctx := context.Background()
	if p.next >= Stamps {
		t.Fatal("rectest: the sheet is used up")
	}
	tx, err := carrier.Mint(ctx, p.W, p.Orig, vrec.Params(), env, p.Sheet, p.next)
	if err != nil {
		t.Fatal(err)
	}
	p.next++
	b, err := tx.AtomicBEEF(false)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Net is a network: a provable data topic and its ownership proof.
type Net struct {
	Topic string
	ID    [32]byte
	Proof []byte
	// Sheet is the topic's sheet, proven at Height.
	Sheet  *transaction.Transaction
	Height uint32
}

// NewNet makes topic n of a sheet of topic interest stamps the owner mints
// at height, and the proof that the owner owns it.
func NewNet(t testing.TB, owner *Party, n, height uint32) *Net {
	t.Helper()
	ctx := context.Background()
	door, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{0xd0}, 32))
	var kid [16]byte
	kid[0], kid[1] = byte(height), byte(height>>8)
	lock, err := carrier.FundingLock(ctx, owner.W, owner.Orig, postage.OwnerParams(kid, door.PubKey()))
	if err != nil {
		t.Fatal(err)
	}
	sheet := proven(lock, 2, height)
	proof, err := postage.MintOwner(ctx, owner.W, owner.Orig, kid, door.PubKey(), sheet, 0, n)
	if err != nil {
		t.Fatal(err)
	}
	id := *sheet.TxID()
	return &Net{Topic: postage.TopicName(id, n), ID: postage.TopicID(id, n), Proof: proof, Sheet: sheet, Height: height}
}

// Roots are the block roots of the fixtures given (*Party and *Net), by
// height, for a header source.
func Roots(fixtures ...any) map[uint32]chainhash.Hash {
	out := map[uint32]chainhash.Hash{}
	for _, f := range fixtures {
		switch v := f.(type) {
		case *Party:
			out[v.Height] = *v.Sheet.TxID()
		case *Net:
			out[v.Height] = *v.Sheet.TxID()
		}
	}
	return out
}

// Tracker is a chain tracker that holds the fixtures' blocks, with its tip
// at 1000.
func Tracker(fixtures ...any) *goldentest.Tracker {
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}
	for h, r := range Roots(fixtures...) {
		tr.Roots[h] = r.String()
	}
	return tr
}

// Network is the owner's network record: the size limit, the period in
// seconds, and whether the topic may carry packets unsealed.
func Network(network [32]byte, size uint16, period uint32, clearTopic bool, seq uint64, expiry time.Time) *vrec.Network {
	return &vrec.Network{Network: network, ControlTopic: postage.TopicName(chainhash.Hash{1}, 7), Group: vrec.Group{Hall: "bvpc_abcdefghij"},
		SizeLimit: size, Period: period, ClearTopic: clearTopic, Expiry: uint64(expiry.Unix()), Sequence: seq} //nolint:gosec // a test's time
}

// Grant is the owner's grant of one prefix to a gateway, in a site; ""
// names none.
func Grant(network [32]byte, member [33]byte, site, prefix string, maxLen int, seq uint64, expiry time.Time) *vrec.Grant {
	var s []byte
	if site != "" {
		s = []byte(site)
	}
	return &vrec.Grant{Network: network, Member: member, Site: s, Prefixes: []vrec.Prefix{{Prefix: netip.MustParsePrefix(prefix), MaxLen: maxLen}},
		Role: vrec.RoleGateway, Evidence: vrec.EvidenceGrant, Expiry: uint64(expiry.Unix()), Sequence: seq} //nolint:gosec // a test's time
}

// Route is a gateway's route record for one prefix of its site, by its
// grant, at one locator.
func Route(network [32]byte, gateway [33]byte, site, prefix, locator string, seq uint64, expiry time.Time) *vrec.Route {
	return &vrec.Route{Network: network, Gateway: gateway, Site: []byte(site), Prefixes: []vrec.Prefix{{Prefix: netip.MustParsePrefix(prefix)}},
		Locators:   []vrec.Locator{{Addr: netip.MustParseAddrPort(locator), Priority: 1, Weight: 1, Transport: vrec.TransportLink}},
		Preference: vrec.DefaultPreference, Authority: []vrec.Authority{{Kind: vrec.EvidenceGrant}},
		Expiry: uint64(expiry.Unix()), Sequence: seq} //nolint:gosec // a test's time
}

// Delivery is the delivery record the plane brings a gateway for one
// carrier of a network's control topic.
func Delivery(t testing.TB, network [32]byte, proof []byte) []byte {
	t.Helper()
	carry := vrec.CarryName(network)
	sub, err := objfmt.EncodeBEEFRecord([]string{carry}, proof)
	if err != nil {
		t.Fatal(err)
	}
	return objfmt.EncodeBEEFDelivery(objfmt.TopicID(carry), sub)
}

// quiet is a module host that keeps nothing.
type quiet struct{}

func (quiet) Log(string, map[string]any)             {}
func (quiet) Metrics() bmodule.Metrics               { return quiet{} }
func (quiet) Inc(string, map[string]string, float64) {}
func (quiet) Preset(string, map[string]string)       {}
func (quiet) Gauge(string, func() float64)           {}

// store is an engine's storage in memory.
type store struct {
	mu   sync.Mutex
	outs map[transaction.Outpoint]*bmodule.Output
}

func (s *store) FindOutput(_ context.Context, o *transaction.Outpoint, _ string) (*bmodule.Output, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.outs[*o], nil
}

func (s *store) DeleteOutput(_ context.Context, o *transaction.Outpoint, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.outs, *o)
	return nil
}

// Host is an overlay host that carries one network's control topic: bvpc's
// module with the admission path of an engine around it, and its lookup
// route over HTTP.
type Host struct {
	t     testing.TB
	m     *vmod.Mounted
	st    *store
	carry string
	mu    sync.Mutex
	// URL is the host's base URL.
	URL string
	srv *httptest.Server
}

// NewHost mounts the module for one network on a header source and serves
// its lookup on ln, or on a loopback port when ln is nil.
func NewHost(t testing.TB, topic string, proof []byte, hdrs chaintracker.ChainTracker, ln net.Listener) *Host {
	t.Helper()
	return NewHostEvidence(t, topic, proof, hdrs, ln, nil)
}

// NewHostEvidence is NewHost with the host's evidence checker: nil is the
// module's own from its settings, which names no validator and refuses
// every route under a grant by evidence kind 2 or 3.
func NewHostEvidence(t testing.TB, topic string, proof []byte, hdrs chaintracker.ChainTracker, ln net.Listener, ev vrec.GrantVerifier) *Host {
	t.Helper()
	n, err := vmod.NewNetwork(topic, proof)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &vmod.Config{Networks: []vmod.Network{n}, StateDir: t.TempDir(), MinStamp: 1, Listen: "127.0.0.1:0", Verifier: ev}
	m, err := vmod.Mount(quiet{}, cfg, []string{n.Carry}, &vmod.MemoryJournal{}, nil, hdrs, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	h := &Host{t: t, m: m, st: &store{outs: map[transaction.Outpoint]*bmodule.Output{}}, carry: n.Carry}
	if _, err := m.LS.Restore(context.Background(), nil, h.st); err != nil {
		t.Fatal(err)
	}
	h.srv = httptest.NewUnstartedServer(m.Front)
	if ln != nil {
		_ = h.srv.Listener.Close()
		h.srv.Listener = ln
	}
	h.srv.Start()
	h.URL = h.srv.URL
	t.Cleanup(func() { h.srv.Close(); _ = m.Close() })
	return h
}

// Stop ends the host's lookup route: it no longer answers.
func (h *Host) Stop() { h.srv.Close() }

// Handler is the host's lookup route.
func (h *Host) Handler() http.Handler { return h.m.Front }

// Submit is one submission of a carrier, as an engine admits it; the error
// is the topic manager's.
func (h *Host) Submit(proof []byte) error {
	h.t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	ctx := context.Background()
	tm := h.m.Module.Topics[h.carry]
	ai, err := tm.IdentifyAdmissibleOutputs(bmodule.WithSubmission(ctx, proof), nil, nil, nil)
	if err != nil {
		return err
	}
	tx, err := transaction.NewTransactionFromBEEF(proof)
	if err != nil {
		h.t.Fatal(err)
	}
	for _, vout := range ai.OutputsToAdmit {
		op := transaction.Outpoint{Txid: *tx.TxID(), Index: vout}
		h.st.mu.Lock()
		h.st.outs[op] = &bmodule.Output{Outpoint: op, Topic: h.carry, Beef: proof}
		h.st.mu.Unlock()
		if err := h.m.LS.OutputAdmittedByTopic(ctx, &bmodule.OutputAdmittedByTopic{Mode: bmodule.AdmitWholeTx, Outpoint: op, Topic: h.carry, AtomicBEEF: proof}); err != nil {
			h.t.Fatal(err)
		}
	}
	return nil
}

// Must submits a carrier the host must take.
func (h *Host) Must(proofs ...[]byte) {
	h.t.Helper()
	for _, p := range proofs {
		if err := h.Submit(p); err != nil {
			h.t.Fatalf("the host refused a record: %v", err)
		}
	}
}

// Peering is the owner's peering record about another network: the
// prefixes of the peer it accepts, its own prefixes it opens to the peer
// (none is closed) and the border gateways it names.
func Peering(network, peer [32]byte, imports, exports []string, borders [][33]byte, seq uint64, expiry time.Time) *vrec.Peering {
	p := &vrec.Peering{Network: network, Peer: peer, Borders: slices.Clone(borders), Expiry: uint64(expiry.Unix()), Sequence: seq} //nolint:gosec // a test's time
	for _, s := range imports {
		p.Import = append(p.Import, vrec.Prefix{Prefix: netip.MustParsePrefix(s), MaxLen: 64})
	}
	for _, s := range exports {
		p.Export = append(p.Export, vrec.Prefix{Prefix: netip.MustParsePrefix(s), MaxLen: 64})
	}
	// Lists travel in ascending order.
	slices.SortFunc(p.Borders, func(a, b [33]byte) int { return bytes.Compare(a[:], b[:]) })
	return p
}

// RouteBy is a border gateway's route record for one prefix of a peer
// network, by peering, at one locator, in the site of its grant.
func RouteBy(network, peer [32]byte, gateway [33]byte, site, prefix, locator string, seq uint64, expiry time.Time) *vrec.Route {
	r := Route(network, gateway, site, prefix, locator, seq, expiry)
	r.Authority = []vrec.Authority{{Kind: vrec.EvidencePeering, Evidence: peer[:]}}
	return r
}
