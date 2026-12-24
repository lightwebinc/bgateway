package grants

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"net/netip"
	"os"
	"sort"
	"testing"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/cbor"
	"github.com/lightwebinc/bcommon/record"
)

var update = flag.Bool("update", false, "rewrite the golden vectors from the test's own encoder")

const orig = "bgateway.test"

func keyOf(seed byte) (*ec.PrivateKey, [33]byte) {
	k, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{seed}, 32))
	var id [33]byte
	copy(id[:], k.PubKey().Compressed())
	return k, id
}

func walletOf(t testing.TB, seed byte) (wallet.Interface, [33]byte) {
	t.Helper()
	k, id := keyOf(seed)
	w, err := wallet.NewCompletedProtoWallet(k)
	if err != nil {
		t.Fatal(err)
	}
	return w, id
}

// The second encoder: CBOR written by hand, sharing nothing with the
// package or with bcommon's codec.

func head(major byte, n uint64) []byte {
	switch {
	case n < 24:
		return []byte{major<<5 | byte(n)}
	case n < 1<<8:
		return []byte{major<<5 | 24, byte(n)}
	case n < 1<<16:
		return binary.BigEndian.AppendUint16([]byte{major<<5 | 25}, uint16(n))
	case n < 1<<32:
		return binary.BigEndian.AppendUint32([]byte{major<<5 | 26}, uint32(n))
	}
	return binary.BigEndian.AppendUint64([]byte{major<<5 | 27}, n)
}

func u(n uint64) []byte      { return head(0, n) }
func bs(b []byte) []byte     { return append(head(2, uint64(len(b))), b...) }
func ts(s string) []byte     { return append(head(3, uint64(len(s))), s...) }
func arr(e ...[]byte) []byte { return append(head(4, uint64(len(e))), bytes.Join(e, nil)...) }

// set is a list in the order the format asks: ascending encodings.
func set(e ...[]byte) []byte {
	sort.Slice(e, func(i, j int) bool { return bytes.Compare(e[i], e[j]) < 0 })
	return arr(e...)
}

// mp is a map from small keys, written in key order.
func mp(m map[uint64][]byte) []byte {
	keys := make([]uint64, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	out := head(5, uint64(len(m)))
	for _, k := range keys {
		out = append(out, u(k)...)
		out = append(out, m[k]...)
	}
	return out
}

func pfx(s string, maxLen int) []byte {
	p := netip.MustParsePrefix(s)
	fam := uint64(2)
	if p.Addr().Is4() {
		fam = 1
	}
	m := map[uint64][]byte{1: u(fam), 2: bs(p.Addr().AsSlice()[:(p.Bits()+7)/8]), 3: u(uint64(p.Bits()))}
	if maxLen >= 0 {
		m[4] = u(uint64(maxLen))
	}
	return mp(m)
}

func loc(s string, pri, weight uint64) []byte {
	ap := netip.MustParseAddrPort(s)
	fam := uint64(2)
	if ap.Addr().Is4() {
		fam = 1
	}
	return mp(map[uint64][]byte{1: u(fam), 2: bs(ap.Addr().AsSlice()), 3: u(uint64(ap.Port())), 4: u(pri), 5: u(weight), 6: u(1)})
}

// The vector: one network, two sites. Site "b" has two gateways.
var (
	vecNetwork = sha256.Sum256([]byte("tm_pt_vector"))
	vecIssued  = uint64(1_800_000_000)
	vecExpiry  = uint64(1_900_000_000)
)

// vectorBody is the vector's table, by the second encoder.
func vectorBody() []byte {
	_, a := keyOf(0x21)
	_, b1 := keyOf(0x22)
	_, b2 := keyOf(0x23)
	grant := func(member [33]byte, site string, seq uint64, as int64, prefixes ...[]byte) []byte {
		m := map[uint64][]byte{0: bs([]byte("gwg\x01")), 1: bs(vecNetwork[:]), 2: bs(member[:]), 3: set(prefixes...),
			4: u(1), 5: u(1), 6: bs(nil), 8: u(vecExpiry), 9: u(seq), 10: bs([]byte(site))}
		if as >= 0 {
			m[7] = u(uint64(as))
		}
		return mp(m)
	}
	route := func(gw [33]byte, site string, pref uint64, prefixes [][]byte, locs [][]byte, extra map[uint64][]byte) []byte {
		m := map[uint64][]byte{0: bs([]byte("gwo\x01")), 1: bs(vecNetwork[:]), 2: bs(gw[:]), 3: set(prefixes...), 4: set(locs...),
			6: bs([]byte(site)), 7: u(pref), 8: arr(), 9: arr(mp(map[uint64][]byte{1: u(1), 2: bs(nil)})), 11: u(vecExpiry), 12: u(1)}
		for k, v := range extra {
			m[k] = v
		}
		return mp(m)
	}
	grants := set(
		grant(a, "a", 1, 64512, pfx("2001:db8:a::/48", 64), pfx("192.0.2.0/25", 28)),
		grant(b1, "b", 1, -1, pfx("2001:db8:b::/64", 64)),
		grant(b2, "b", 2, -1, pfx("2001:db8:b::/64", 64)),
	)
	routes := set(
		route(a, "a", 100, [][]byte{pfx("2001:db8:a:1::/64", -1), pfx("192.0.2.0/26", -1)},
			[][]byte{loc("[2001:db8:ffff::a]:8750", 1, 10), loc("192.0.2.129:8750", 2, 1)},
			map[uint64][]byte{5: u(64512), 8: set(bs([]byte("blue")), bs([]byte{1, 2, 3})),
				10: mp(map[uint64][]byte{1: bs([]byte("terms")), 2: ts("https://gateway.example/channel")})}),
		route(b1, "b", 100, [][]byte{pfx("2001:db8:b::/64", -1)}, [][]byte{loc("[2001:db8:ffff::b1]:8750", 1, 1)}, nil),
		route(b2, "b", 100, [][]byte{pfx("2001:db8:b::/64", -1)}, [][]byte{loc("[2001:db8:ffff::b2]:8750", 1, 1)}, nil),
	)
	return mp(map[uint64][]byte{0: bs([]byte("gwt\x01")), 1: bs(vecNetwork[:]), 2: u(7), 3: u(vecIssued), 4: u(vecExpiry), 5: grants, 6: routes})
}

func gp(s string, maxLen int) Prefix { return Prefix{Prefix: netip.MustParsePrefix(s), MaxLen: maxLen} }
func rp(s string) Prefix             { return Prefix{Prefix: netip.MustParsePrefix(s)} }
func lo(s string, pri, w uint8) Locator {
	return Locator{Addr: netip.MustParseAddrPort(s), Priority: pri, Weight: w, Transport: TransportLink}
}

// vectorTable is the same table, as the package's caller writes it.
func vectorTable() *Table {
	_, a := keyOf(0x21)
	_, b1 := keyOf(0x22)
	_, b2 := keyOf(0x23)
	own := []Authority{{Kind: EvidenceGrant}}
	g := func(m [33]byte, site string, seq uint64, ps ...Prefix) Grant {
		return Grant{Network: vecNetwork, Member: m, Prefixes: ps, Role: RoleGateway, Evidence: EvidenceGrant, Site: []byte(site), Expiry: vecExpiry, Sequence: seq}
	}
	ga := g(a, "a", 1, gp("192.0.2.0/25", 28), gp("2001:db8:a::/48", 64))
	ga.AS, ga.HasAS = 64512, true
	return &Table{Network: vecNetwork, Sequence: 7, Issued: vecIssued, Expiry: vecExpiry,
		Grants: []Grant{g(b2, "b", 2, gp("2001:db8:b::/64", 64)), ga, g(b1, "b", 1, gp("2001:db8:b::/64", 64))},
		Routes: []Route{
			{Network: vecNetwork, Gateway: b2, Prefixes: []Prefix{rp("2001:db8:b::/64")}, Locators: []Locator{lo("[2001:db8:ffff::b2]:8750", 1, 1)},
				Site: []byte("b"), Preference: 100, Authority: own, Expiry: vecExpiry, Sequence: 1},
			{Network: vecNetwork, Gateway: a, Prefixes: []Prefix{rp("192.0.2.0/26"), rp("2001:db8:a:1::/64")},
				Locators: []Locator{lo("192.0.2.129:8750", 2, 1), lo("[2001:db8:ffff::a]:8750", 1, 10)},
				OriginAS: 64512, HasOriginAS: true, Site: []byte("a"), Preference: 100, Tags: [][]byte{[]byte("blue"), {1, 2, 3}},
				Authority: own, Terms: &Terms{Door: []byte("terms"), Endpoint: "https://gateway.example/channel"}, Expiry: vecExpiry, Sequence: 1},
			{Network: vecNetwork, Gateway: b1, Prefixes: []Prefix{rp("2001:db8:b::/64")}, Locators: []Locator{lo("[2001:db8:ffff::b1]:8750", 1, 1)},
				Site: []byte("b"), Preference: 100, Authority: own, Expiry: vecExpiry, Sequence: 1},
		}}
}

// envelope wraps a body by the second encoder, signed by the wallet.
func envelope(t testing.TB, w wallet.Interface, id [33]byte, kind uint64, body []byte) []byte {
	t.Helper()
	msg := append(binary.BigEndian.AppendUint16([]byte("gwf\x01"), uint16(kind)), body...)
	d := Derivation()
	res, err := w.CreateSignature(context.Background(), wallet.CreateSignatureArgs{
		EncryptionArgs: wallet.EncryptionArgs{ProtocolID: d.Protocol, KeyID: d.KeyID, Counterparty: d.Party()}, Data: msg}, orig)
	if err != nil {
		t.Fatal(err)
	}
	return mp(map[uint64][]byte{0: bs([]byte("gwf\x01")), 1: u(kind), 2: bs(body), 3: bs(id[:]), 4: bs(res.Signature.Serialize())})
}

const (
	goldenFile = "testdata/static-v1.hex"
	goldenBody = "testdata/static-v1.body.hex"
)

func readHex(t testing.TB, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	out, err := hex.DecodeString(string(bytes.TrimSpace(b)))
	if err != nil {
		t.Fatal(err)
	}
	return out
}

var at = time.Unix(int64(vecIssued)+10, 0)

// TestVector holds the package to the vector in testdata, which the second
// encoder wrote: the package encodes the same table to the same bytes,
// signs it to the same file, and reads it back.
func TestVector(t *testing.T) {
	w, owner := walletOf(t, 0x11)
	body := vectorBody()
	file := envelope(t, w, owner, 1, body)
	if *update {
		if err := os.WriteFile(goldenBody, []byte(hex.EncodeToString(body)+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(goldenFile, []byte(hex.EncodeToString(file)+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(body, readHex(t, goldenBody)) || !bytes.Equal(file, readHex(t, goldenFile)) {
		t.Fatal("the second encoder no longer writes the vector")
	}
	got, err := vectorTable().Encode()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, body) {
		t.Fatalf("Encode differs from the vector:\n%x\n%x", got, body)
	}
	signed, err := Sign(context.Background(), w, orig, vectorTable())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(signed, file) {
		t.Fatalf("Sign differs from the vector:\n%x\n%x", signed, file)
	}
	tab, err := Verify(file, owner, vecNetwork, at, 7)
	if err != nil {
		t.Fatal(err)
	}
	if len(tab.Grants) != 3 || len(tab.Routes) != 3 || tab.Sequence != 7 {
		t.Fatalf("table: %+v", tab)
	}
	again, err := tab.Encode()
	if err != nil || !bytes.Equal(again, body) {
		t.Fatalf("a decoded table encodes to other bytes: %v", err)
	}
	_, a := keyOf(0x21)
	for _, r := range tab.Routes {
		if r.Gateway != a {
			continue
		}
		if !r.HasOriginAS || r.OriginAS != 64512 || string(r.Site) != "a" || len(r.Tags) != 2 || r.Terms == nil ||
			r.Terms.Endpoint != "https://gateway.example/channel" || len(r.Locators) != 2 || r.Locators[0].Priority != 2 {
			t.Fatalf("route: %+v", r)
		}
	}
}

func TestVerifyRefuses(t *testing.T) {
	w, owner := walletOf(t, 0x11)
	other, otherID := walletOf(t, 0x12)
	_, a := keyOf(0x21)
	_, b1 := keyOf(0x22)
	sign := func(edit func(*Table)) []byte {
		tab := vectorTable()
		edit(tab)
		body, err := tab.Encode()
		if err != nil {
			t.Fatal(err)
		}
		return envelope(t, w, owner, 1, body)
	}
	good := sign(func(*Table) {})
	wrongNet := sha256.Sum256([]byte("another"))
	flip := bytes.Clone(good)
	flip[len(flip)/2] ^= 1
	raw := func(m map[uint64][]byte) []byte { return envelope(t, w, owner, 1, mp(m)) }
	base := func() map[uint64][]byte {
		return map[uint64][]byte{0: bs([]byte("gwt\x01")), 1: bs(vecNetwork[:]), 2: u(7), 3: u(vecIssued), 4: u(vecExpiry), 5: arr(), 6: arr()}
	}
	with := func(k uint64, v []byte) map[uint64][]byte { m := base(); m[k] = v; return m }
	g1 := mp(map[uint64][]byte{0: bs([]byte("gwg\x01")), 1: bs(vecNetwork[:]), 2: bs(a[:]), 3: arr(pfx("2001:db8:a::/48", 64)),
		4: u(1), 5: u(1), 6: bs(nil), 8: u(vecExpiry), 9: u(1)})
	g2 := mp(map[uint64][]byte{0: bs([]byte("gwg\x01")), 1: bs(vecNetwork[:]), 2: bs(b1[:]), 3: arr(pfx("2001:db8:b::/64", 64)),
		4: u(1), 5: u(1), 6: bs(nil), 8: u(vecExpiry), 9: u(1)})
	if bytes.Compare(g1, g2) > 0 {
		g1, g2 = g2, g1
	}
	hostBits := mp(map[uint64][]byte{1: u(2), 2: bs([]byte{0x20, 0x01, 0x0d, 0xb9}), 3: u(31), 4: u(64)})
	badGrant := func(p []byte) []byte {
		return mp(map[uint64][]byte{0: bs([]byte("gwg\x01")), 1: bs(vecNetwork[:]), 2: bs(a[:]), 3: arr(p),
			4: u(1), 5: u(1), 6: bs(nil), 8: u(vecExpiry), 9: u(1)})
	}
	alias := bytes.Clone(a[:])
	alias[0] = 0x04
	mapped := mp(map[uint64][]byte{1: u(2), 2: bs(append(append(make([]byte, 10), 0xff, 0xff), 192, 0, 2)), 3: u(120), 4: u(128)})
	// An envelope with one more key than the signature covers.
	extraKey := func() []byte {
		body := vectorBody()
		msg := append(binary.BigEndian.AppendUint16([]byte("gwf\x01"), 1), body...)
		d := Derivation()
		res, err := w.CreateSignature(context.Background(), wallet.CreateSignatureArgs{
			EncryptionArgs: wallet.EncryptionArgs{ProtocolID: d.Protocol, KeyID: d.KeyID, Counterparty: d.Party()}, Data: msg}, orig)
		if err != nil {
			t.Fatal(err)
		}
		return mp(map[uint64][]byte{0: bs([]byte("gwf\x01")), 1: u(1), 2: bs(body), 3: bs(owner[:]), 4: bs(res.Signature.Serialize()), 5: u(1)})
	}()
	otherNetRoute := mp(map[uint64][]byte{0: bs([]byte("gwo\x01")), 1: bs(wrongNet[:]), 2: bs(a[:]), 3: arr(pfx("2001:db8:a:1::/64", -1)),
		4: arr(loc("[2001:db8:ffff::a]:8750", 1, 1)), 7: u(100), 8: arr(), 9: arr(mp(map[uint64][]byte{1: u(1), 2: bs(nil)})), 11: u(vecExpiry), 12: u(1)})
	sameNetRoute := mp(map[uint64][]byte{0: bs([]byte("gwo\x01")), 1: bs(vecNetwork[:]), 2: bs(a[:]), 3: arr(pfx("2001:db8:a:1::/64", -1)),
		4: arr(loc("[2001:db8:ffff::a]:8750", 1, 1)), 7: u(100), 8: arr(), 9: arr(mp(map[uint64][]byte{1: u(1), 2: bs(nil)})), 11: u(vecExpiry), 12: u(1)})
	withRoute := func(r []byte) map[uint64][]byte {
		m := base()
		m[5], m[6] = arr(badGrant(pfx("2001:db8:a::/48", 64))), arr(r)
		return m
	}
	if _, err := Verify(raw(withRoute(sameNetRoute)), owner, vecNetwork, at, 0); err != nil {
		t.Fatalf("the hand-encoded route, for this network: %v", err)
	}
	for _, tc := range []struct {
		name string
		file []byte
		own  [33]byte
		net  [32]byte
		now  time.Time
		seq  uint64
		want error
	}{
		{"another signer", envelope(t, other, otherID, 1, vectorBody()), owner, vecNetwork, at, 0, ErrSigner},
		{"a signer that is not the owner asked for", good, otherID, vecNetwork, at, 0, ErrSigner},
		{"another network asked for", good, owner, wrongNet, at, 0, ErrNetwork},
		{"expired", good, owner, vecNetwork, time.Unix(int64(vecExpiry), 0), 0, ErrExpired},
		{"issued ahead of the clock", good, owner, vecNetwork, time.Unix(int64(vecIssued)-301, 0), 0, ErrExpired},
		{"a lower sequence", good, owner, vecNetwork, at, 8, ErrSequence},
		{"a changed byte", flip, owner, vecNetwork, at, 0, nil},
		{"not a table", envelope(t, w, owner, 2, vectorBody()), owner, vecNetwork, at, 0, ErrKind},
		{"a route past its grant", sign(func(t *Table) { t.Routes[0].Prefixes[0] = rp("2001:db8:c::/64") }), owner, vecNetwork, at, 0, ErrAuthority},
		{"a route longer than the maximum length", sign(func(t *Table) { t.Routes[0].Prefixes[0] = rp("2001:db8:b::/65") }), owner, vecNetwork, at, 0, ErrAuthority},
		{"a route shorter than its grant", sign(func(t *Table) { t.Routes[0].Prefixes[0] = rp("2001:db8::/32") }), owner, vecNetwork, at, 0, ErrAuthority},
		{"a route shorter than its grant, at the grant's own address", sign(func(t *Table) { t.Routes[0].Prefixes[0] = rp("2001:db8:b::/63") }), owner, vecNetwork, at, 0, ErrAuthority},
		{"a route for another network", raw(withRoute(otherNetRoute)), owner, vecNetwork, at, 0, ErrNetwork},
		{"an IPv4-mapped prefix under family 2", raw(with(5, arr(badGrant(mapped)))), owner, vecNetwork, at, 0, ErrField},
		{"a kind 1 grant with evidence bytes", sign(func(t *Table) { t.Grants[0].EvidenceData = []byte{1} }), owner, vecNetwork, at, 0, ErrField},
		{"an envelope key outside the signature", extraKey, owner, vecNetwork, at, 0, ErrCritical},
		{"a route under another member's grant", sign(func(t *Table) { t.Routes[0].Prefixes[0] = rp("2001:db8:a:1::/64") }), owner, vecNetwork, at, 0, ErrAuthority},
		{"a route with no owner's evidence", sign(func(t *Table) { t.Routes[0].Authority = []Authority{{Kind: EvidenceOrigin}} }), owner, vecNetwork, at, 0, ErrAuthority},
		{"a grant of a role not known", sign(func(t *Table) { t.Grants[0].Role = 9 }), owner, vecNetwork, at, 0, ErrAuthority},
		{"a grant by evidence not read", sign(func(t *Table) { t.Grants[0].Evidence = EvidenceAttestation }), owner, vecNetwork, at, 0, ErrAuthority},
		{"evidence bytes with kind 1", sign(func(t *Table) { t.Routes[0].Authority = []Authority{{Kind: 1, Evidence: []byte{1}}} }), owner, vecNetwork, at, 0, ErrField},
		{"a route in a site its grant does not name", sign(func(t *Table) { t.Routes[0].Site = []byte("a") }), owner, vecNetwork, at, 0, ErrSite},
		{"a route in a site under a grant that names none", sign(func(t *Table) { t.Grants[0].Site = nil }), owner, vecNetwork, at, 0, ErrSite},
		{"a route that names no site under a grant that names one", sign(func(t *Table) { t.Routes[0].Site = nil }), owner, vecNetwork, at, 0, ErrSite},
		{"a grant's site past 32 bytes", raw(with(5, arr(mp(map[uint64][]byte{0: bs([]byte("gwg\x01")), 1: bs(vecNetwork[:]), 2: bs(a[:]),
			3: arr(pfx("2001:db8:a::/48", 64)), 4: u(1), 5: u(1), 6: bs(nil), 8: u(vecExpiry), 9: u(1), 10: bs(make([]byte, 33))})))), owner, vecNetwork, at, 0, nil},
		{"a key that must be understood", raw(with(64, u(1))), owner, vecNetwork, at, 0, ErrCritical},
		{"grants out of order", raw(with(5, arr(g2, g1))), owner, vecNetwork, at, 0, record.ErrList},
		{"a grant twice", raw(with(5, arr(g1, g1))), owner, vecNetwork, at, 0, record.ErrList},
		{"a prefix with host bits", raw(with(5, arr(badGrant(hostBits)))), owner, vecNetwork, at, 0, ErrField},
		{"a maximum length below the length", raw(with(5, arr(badGrant(pfx("2001:db8:a::/48", 47))))), owner, vecNetwork, at, 0, record.ErrRange},
		{"an address family not read", raw(with(5, arr(badGrant(mp(map[uint64][]byte{1: u(3), 2: bs(nil), 3: u(0), 4: u(0)}))))), owner, vecNetwork, at, 0, record.ErrRange},
		{"a member key in another encoding", raw(with(5, arr(mp(map[uint64][]byte{0: bs([]byte("gwg\x01")), 1: bs(vecNetwork[:]), 2: bs(alias),
			3: arr(pfx("2001:db8:a::/48", 64)), 4: u(1), 5: u(1), 6: bs(nil), 8: u(vecExpiry), 9: u(1)})))), owner, vecNetwork, at, 0, ErrField},
		{"a role above one byte", raw(with(5, arr(mp(map[uint64][]byte{0: bs([]byte("gwg\x01")), 1: bs(vecNetwork[:]), 2: bs(a[:]),
			3: arr(pfx("2001:db8:a::/48", 64)), 4: u(256), 5: u(1), 6: bs(nil), 8: u(vecExpiry), 9: u(1)})))), owner, vecNetwork, at, 0, record.ErrRange},
		{"no expiry", raw(with(4, u(0))), owner, vecNetwork, at, 0, record.ErrRange},
		{"an expiry before the issue", raw(with(4, u(vecIssued))), owner, vecNetwork, at, 0, ErrField},
		{"a grant for another network", raw(with(5, arr(mp(map[uint64][]byte{0: bs([]byte("gwg\x01")), 1: bs(wrongNet[:]), 2: bs(a[:]),
			3: arr(pfx("2001:db8:a::/48", 64)), 4: u(1), 5: u(1), 6: bs(nil), 8: u(vecExpiry), 9: u(1)})))), owner, vecNetwork, at, 0, ErrNetwork},
		{"too large", make([]byte, MaxFile+1), owner, vecNetwork, at, 0, record.ErrTooLarge},
		{"empty", nil, owner, vecNetwork, at, 0, record.ErrCBOR},
	} {
		_, err := Verify(tc.file, tc.own, tc.net, tc.now, tc.seq)
		if err == nil || (tc.want != nil && !errors.Is(err, tc.want)) {
			t.Errorf("%s: %v, want %v", tc.name, err, tc.want)
		}
	}
	if _, err := Verify(good, owner, vecNetwork, at, 7); err != nil {
		t.Fatal(err)
	}
}

// A key below 64 that this reader does not know is kept and written back.
func TestUnknownKeysKept(t *testing.T) {
	w, owner := walletOf(t, 0x11)
	body := mp(map[uint64][]byte{0: bs([]byte("gwt\x01")), 1: bs(vecNetwork[:]), 2: u(7), 3: u(vecIssued), 4: u(vecExpiry), 5: arr(), 6: arr(), 40: ts("later")})
	tab, err := Verify(envelope(t, w, owner, 1, body), owner, vecNetwork, at, 0)
	if err != nil {
		t.Fatal(err)
	}
	again, err := tab.Encode()
	if err != nil || !bytes.Equal(again, body) {
		t.Fatalf("kept key lost: %v", err)
	}
}

func TestEncodeRefuses(t *testing.T) {
	for name, edit := range map[string]func(*Table){
		"no sequence":            func(t *Table) { t.Sequence = 0 },
		"expiry before issue":    func(t *Table) { t.Expiry = t.Issued },
		"another network":        func(t *Table) { t.Grants[0].Network[0] ^= 1 },
		"an unmasked prefix":     func(t *Table) { t.Grants[0].Prefixes[0] = gp("2001:db8:b::1/64", 64) },
		"a short maximum length": func(t *Table) { t.Grants[0].Prefixes[0].MaxLen = 10 },
		"a grant twice":          func(t *Table) { t.Grants = append(t.Grants, t.Grants[0]) },
		"no locator":             func(t *Table) { t.Routes[0].Locators = nil },
		"a locator with no port": func(t *Table) {
			t.Routes[0].Locators[0].Addr = netip.AddrPortFrom(netip.MustParseAddr("2001:db8::1"), 0)
		},
		"a reserved role":      func(t *Table) { t.Grants[0].Role = 0 },
		"an empty tag":         func(t *Table) { t.Routes[0].Tags = [][]byte{{}} },
		"a bad member key":     func(t *Table) { t.Grants[0].Member = [33]byte{} },
		"a critical extra key": func(t *Table) { t.Extra = cbor.Map{{Key: uint64(64), Val: uint64(1)}} },
		"too many prefixes":    func(t *Table) { t.Grants[0].Prefixes = make([]Prefix, MaxPrefixes+1) },
	} {
		tab := vectorTable()
		edit(tab)
		if _, err := tab.Encode(); err == nil {
			t.Errorf("%s: encoded", name)
		}
	}
}

func TestCoversAndHolds(t *testing.T) {
	g := Grant{Role: RoleGateway, Evidence: EvidenceGrant, Prefixes: []Prefix{gp("2001:db8:a::/48", 64), gp("192.0.2.0/25", 28)}}
	for p, want := range map[string]bool{
		"2001:db8:a::/48": true, "2001:db8:a:9::/64": true, "2001:db8:a:9::/65": false, "2001:db8::/47": false,
		"2001:db8:b::/64": false, "192.0.2.0/26": true, "192.0.2.128/26": false, "192.0.2.0/29": false,
	} {
		if got := g.Covers(netip.MustParsePrefix(p)); got != want {
			t.Errorf("Covers(%s) = %v", p, got)
		}
	}
	if !g.Holds(netip.MustParseAddr("2001:db8:a:ffff::1")) || g.Holds(netip.MustParseAddr("2001:db8:b::1")) || !g.Holds(netip.MustParseAddr("192.0.2.5")) {
		t.Fatal("Holds")
	}
	g.Role = 7
	if g.Covers(netip.MustParsePrefix("2001:db8:a::/48")) || g.Holds(netip.MustParseAddr("2001:db8:a::1")) {
		t.Fatal("a role that is not known grants")
	}
}

// FuzzVerify: no input panics, and a table that decodes is the one
// encoding of what it decodes to.
func FuzzVerify(f *testing.F) {
	w, owner := walletOf(f, 0x11)
	body := vectorBody()
	f.Add(envelope(f, w, owner, 1, body))
	f.Add(body)
	f.Add([]byte{0xa0})
	_, ga := keyOf(0x21)
	// An IPv4-mapped prefix written as family 2: the decoder refuses what
	// the encoder would not write.
	f.Add(mp(map[uint64][]byte{0: bs([]byte("gwt\x01")), 1: bs(vecNetwork[:]), 2: u(7), 3: u(vecIssued), 4: u(vecExpiry), 6: arr(),
		5: arr(mp(map[uint64][]byte{0: bs([]byte("gwg\x01")), 1: bs(vecNetwork[:]), 2: bs(ga[:]),
			3: arr(mp(map[uint64][]byte{1: u(2), 2: bs(append(append(make([]byte, 10), 0xff, 0xff), 192, 0, 2)), 3: u(120), 4: u(128)})),
			4: u(1), 5: u(1), 6: bs(nil), 8: u(vecExpiry), 9: u(1)}))}))
	f.Fuzz(func(t *testing.T, b []byte) {
		_, _ = Verify(b, owner, vecNetwork, at, 0)
		tab, err := DecodeTable(b)
		if err != nil {
			return
		}
		again, err := tab.Encode()
		if err != nil {
			t.Fatalf("a decoded table does not encode: %v", err)
		}
		if !bytes.Equal(again, b) {
			t.Fatalf("two encodings of one table:\n%x\n%x", b, again)
		}
	})
}

// The JSON form reads back to the same table.
func TestJSON(t *testing.T) {
	tab := vectorTable()
	b, err := json.Marshal(tab.JSON())
	if err != nil {
		t.Fatal(err)
	}
	back, err := ParseJSON(b, vecNetwork)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := tab.Encode()
	got, err := back.Encode()
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("the JSON form changed the table: %v", err)
	}
	if _, err := ParseJSON(b, sha256.Sum256([]byte("another"))); !errors.Is(err, ErrNetwork) {
		t.Fatalf("another network: %v", err)
	}
	// The short form: no preference, no authority.
	_, a := keyOf(0x21)
	short := `{"sequence":1,"issued":"2027-01-01T00:00:00Z","expiry":"2027-02-01T00:00:00Z",
	 "grants":[{"member":"` + hex.EncodeToString(a[:]) + `","prefixes":[{"prefix":"2001:db8:a::/48","max_length":64}],"role":1,"evidence":1,"expiry":"2027-02-01T00:00:00Z","sequence":1}],
	 "routes":[{"gateway":"` + hex.EncodeToString(a[:]) + `","prefixes":["2001:db8:a::/64"],"locators":[{"address":"[2001:db8:ffff::a]:8750","priority":1,"weight":1,"transport":1}],"expiry":"2027-02-01T00:00:00Z","sequence":1}]}`
	st, err := ParseJSON([]byte(short), vecNetwork)
	if err != nil {
		t.Fatal(err)
	}
	if st.Routes[0].Preference != DefaultPreference || st.Routes[0].Authority[0].Kind != EvidenceGrant {
		t.Fatalf("defaults: %+v", st.Routes[0])
	}
	if _, err := st.Encode(); err != nil {
		t.Fatal(err)
	}
	for name, bad := range map[string]string{
		"an unknown field": `{"sequence":1,"issued":"2027-01-01T00:00:00Z","expiry":"2027-02-01T00:00:00Z","grants":[],"routes":[],"extra":1}`,
		"no expiry":        `{"sequence":1,"issued":"2027-01-01T00:00:00Z","grants":[],"routes":[]}`,
		"a short key":      `{"sequence":1,"issued":"2027-01-01T00:00:00Z","expiry":"2027-02-01T00:00:00Z","grants":[{"member":"02ab"}],"routes":[]}`,
		"two values":       `{"sequence":1,"issued":"2027-01-01T00:00:00Z","expiry":"2027-02-01T00:00:00Z","grants":[],"routes":[]} {}`,
		"no max_length": `{"sequence":1,"issued":"2027-01-01T00:00:00Z","expiry":"2027-02-01T00:00:00Z","routes":[],
		   "grants":[{"member":"` + hex.EncodeToString(a[:]) + `","prefixes":[{"prefix":"2001:db8:a::/48"}],"role":1,"evidence":1,"expiry":"2027-02-01T00:00:00Z","sequence":1}]}`,
	} {
		if _, err := ParseJSON([]byte(bad), vecNetwork); err == nil {
			t.Errorf("%s: read", name)
		}
	}
}

// viaBody is a table with one route whose locators are a direct one and a
// via locator (key 7), by the second encoder; via is the key 7 value.
func viaBody(via []byte) []byte {
	_, a := keyOf(0x21)
	viaLoc := loc("[2001:db8:ffff::7]:8750", 1, 1)
	viaLoc = append([]byte{0xa7}, viaLoc[1:]...) // seven pairs: the map head grows by one
	viaLoc = append(viaLoc, append(u(7), bs(via)...)...)
	route := mp(map[uint64][]byte{0: bs([]byte("gwo\x01")), 1: bs(vecNetwork[:]), 2: bs(a[:]), 3: set(pfx("2001:db8:a::/64", -1)),
		4: set(loc("[2001:db8:ffff::a]:8750", 2, 1), viaLoc), 6: bs([]byte("a")), 7: u(100), 8: arr(),
		9: arr(mp(map[uint64][]byte{1: u(1), 2: bs(nil)})), 11: u(vecExpiry), 12: u(1)})
	grant := mp(map[uint64][]byte{0: bs([]byte("gwg\x01")), 1: bs(vecNetwork[:]), 2: bs(a[:]), 3: set(pfx("2001:db8:a::/48", 64)),
		4: u(1), 5: u(1), 6: bs(nil), 8: u(vecExpiry), 9: u(1), 10: bs([]byte("a"))})
	return mp(map[uint64][]byte{0: bs([]byte("gwt\x01")), 1: bs(vecNetwork[:]), 2: u(7), 3: u(vecIssued), 4: u(vecExpiry), 5: set(grant), 6: set(route)})
}

// TestVia reads a via locator (key 7) as one, writes it back to the same
// bytes, and refuses one that is not a valid key or names the route's own
// gateway: no via locator is ever read as a direct one.
func TestVia(t *testing.T) {
	w, owner := walletOf(t, 0x11)
	_, station := keyOf(0x31)
	body := viaBody(station[:])
	tab, err := Verify(envelope(t, w, owner, 1, body), owner, vecNetwork, at, 0)
	if err != nil {
		t.Fatal(err)
	}
	var via, direct int
	for _, l := range tab.Routes[0].Locators {
		switch {
		case l.HasVia() && l.Via == station && l.Addr.String() == "[2001:db8:ffff::7]:8750" && len(l.Extra) == 0:
			via++
		case !l.HasVia() && l.Addr.String() == "[2001:db8:ffff::a]:8750":
			direct++
		}
	}
	if via != 1 || direct != 1 {
		t.Fatalf("locators: %+v", tab.Routes[0].Locators)
	}
	again, err := tab.Encode()
	if err != nil || !bytes.Equal(again, body) {
		t.Fatalf("a table with a via locator encodes to other bytes: %v", err)
	}
	j, err := json.Marshal(tab.JSON())
	if err != nil {
		t.Fatal(err)
	}
	back, err := ParseJSON(j, vecNetwork)
	if err != nil {
		t.Fatal(err)
	}
	if b, err := back.Encode(); err != nil || !bytes.Equal(b, body) {
		t.Fatalf("the JSON form loses the via key: %v", err)
	}
	_, a := keyOf(0x21)
	for name, v := range map[string][]byte{"not a key": make([]byte, 33), "the gateway itself": a[:], "short": station[:32]} {
		if _, err := Verify(envelope(t, w, owner, 1, viaBody(v)), owner, vecNetwork, at, 0); err == nil {
			t.Errorf("a via key that is %s was taken", name)
		}
	}
	tab.Routes[0].Locators[1].Via = a
	tab.Routes[0].Locators[0].Via = a
	if _, err := tab.Encode(); err == nil {
		t.Error("a via key that is the route's own gateway was written")
	}
}
