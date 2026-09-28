package flowdesc_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"

	"github.com/lightwebinc/bgateway/internal/bca"
	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/flowdesc"
	"github.com/lightwebinc/bgateway/internal/lab"
)

var testPrefix = [8]byte{0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1}

// seeded is a deterministic modifier source for label.
func seeded(label string) io.Reader {
	var b []byte
	for i := byte(0); i < 8; i++ {
		h := sha256.Sum256(append([]byte(label), i))
		b = append(b, h[:]...)
	}
	return bytes.NewReader(b)
}

// descriptor builds a real descriptor: a lab tree with a registration, two
// certified addresses (modifiers 0 and 1).
func descriptor(t testing.TB, label string) (*flowdesc.Descriptor, *ec.PrivateKey) {
	t.Helper()
	c := lab.NewChain(11, 12)
	c.GrindBits = 4
	id := lab.Key(label)
	signer, err := carrier.NewFlowSigner(id)
	if err != nil {
		t.Fatal(err)
	}
	mods, err := bca.GenerateModifiers(seeded(label), 4)
	if err != nil {
		t.Fatal(err)
	}
	src, unlock, err := c.Fund(lab.Key(label+" funder"), 100_000)
	if err != nil {
		t.Fatal(err)
	}
	tree, err := carrier.BuildTree(context.Background(), signer, carrier.TreeParams{
		Outputs: 4, Satoshis: 1, Registration: mods.Registration(id.PubKey(), testPrefix),
	}, carrier.Funding{Source: src, Vout: 0, Unlocker: unlock})
	if err != nil {
		t.Fatal(err)
	}
	h, _, err := c.Mine(tree)
	if err != nil {
		t.Fatal(err)
	}
	p, err := bca.NewPublisher(id.PubKey(), mods, tree, h, testPrefix)
	if err != nil {
		t.Fatal(err)
	}
	d := &flowdesc.Descriptor{Publisher: [33]byte(id.PubKey().Compressed()), Topic: "tm_bgw_lab", Trees: []chainhash.Hash{*tree.TxID(), {1}}}
	for i := 0; i < 2; i++ {
		cert, addr, err := p.Current()
		if err != nil {
			t.Fatal(err)
		}
		reg, ad, err := bca.Describe(cert, addr)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			d.Registrations = append(d.Registrations, reg)
		}
		d.Addresses = append(d.Addresses, ad)
		if _, _, err := p.NextAddress(); err != nil {
			t.Fatal(err)
		}
	}
	return d, id
}

func encode(t testing.TB, d *flowdesc.Descriptor) []byte {
	t.Helper()
	b, err := flowdesc.Encode(d)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestRoundTrip(t *testing.T) {
	d, _ := descriptor(t, "flowdesc round trip")
	b := encode(t, d)
	got, err := flowdesc.Parse(b)
	if err != nil {
		t.Fatal(err)
	}
	if got.Publisher != d.Publisher || got.Topic != d.Topic || len(got.Trees) != 2 || got.Trees[0] != d.Trees[0] {
		t.Fatal("header fields differ")
	}
	r, ok := got.Registration(d.Trees[0])
	if !ok || !bytes.Equal(r.Tx, d.Registrations[0].Tx) || !bytes.Equal(r.Header, d.Registrations[0].Header) ||
		!bytes.Equal(r.BUMP.Bytes(), d.Registrations[0].BUMP.Bytes()) || r.Txid != d.Registrations[0].Txid {
		t.Fatal("registration differs")
	}
	if len(got.Addresses) != 2 {
		t.Fatal("addresses")
	}
	for i, a := range got.Addresses {
		w := d.Addresses[i]
		if a.Addr != w.Addr || a.Prefix != w.Prefix || a.Registration != w.Registration || a.Modifier != w.Modifier ||
			a.CollisionCount != w.CollisionCount || a.ModifierProof.Index != w.ModifierProof.Index ||
			a.ModifierProof.Size != w.ModifierProof.Size || len(a.ModifierProof.Path) != len(w.ModifierProof.Path) {
			t.Fatalf("address %d differs", i)
		}
		if a.PrefixBytes() != testPrefix {
			t.Fatalf("prefix bytes %x", a.PrefixBytes())
		}
	}
	// Encode is deterministic.
	if !bytes.Equal(encode(t, got), b) {
		t.Fatal("re-encoding differs")
	}
}

// mutate decodes doc into generic JSON, applies f and re-encodes it.
func mutate(t testing.TB, doc []byte, f func(m map[string]any)) []byte {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(doc, &m); err != nil {
		t.Fatal(err)
	}
	f(m)
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func addr0(m map[string]any) map[string]any { return m["addresses"].([]any)[0].(map[string]any) }
func reg0(m map[string]any) map[string]any  { return m["registrations"].([]any)[0].(map[string]any) }

func TestRefusals(t *testing.T) {
	d, _ := descriptor(t, "flowdesc refusals")
	doc := encode(t, d)
	s := string(doc)
	other, _ := descriptor(t, "flowdesc someone else")
	otherReg := other.Registrations[0]
	otherPub := hex.EncodeToString(other.Publisher[:])

	bumpHex := hex.EncodeToString(d.Registrations[0].BUMP.Bytes())
	deep := `{"version":1,"x":` + strings.Repeat(`[`, 10) + strings.Repeat(`]`, 10) + `}`

	cases := map[string][]byte{
		"unknown field":  mutate(t, doc, func(m map[string]any) { m["rate"] = 5 }),
		"unknown nested": mutate(t, doc, func(m map[string]any) { addr0(m)["sec"] = 1 }),
		"uppercase key":  []byte(strings.Replace(s, `"topic"`, `"Topic"`, 1)),
		"duplicate key":  []byte(strings.Replace(s, `"topic": "tm_bgw_lab"`, `"topic": "tm_bgw_lab", "topic": "tm_bgw_other"`, 1)),
		"null value":     []byte(strings.Replace(s, `"topic": "tm_bgw_lab"`, `"topic": null`, 1)),
		// encoding/json folds U+017F onto 's' and U+212A onto 'k', so each
		// of these would reach a field a second time (last value wins).
		"long s publisher":   []byte(strings.Replace(s, `"topic": "tm_bgw_lab"`, `"topic": "tm_bgw_lab", "publi\u017fher": "`+otherPub+`"`, 1)),
		"long s raw":         []byte(strings.Replace(s, `"topic": "tm_bgw_lab"`, "\"topic\": \"tm_bgw_lab\", \"publi\u017fher\": \""+otherPub+"\"", 1)),
		"long s version":     []byte(strings.Replace(s, `"topic": "tm_bgw_lab"`, "\"topic\": \"tm_bgw_lab\", \"ver\u017fion\": 1", 1)),
		"kelvin key":         []byte(strings.Replace(s, `"topic": "tm_bgw_lab"`, `"topic": "tm_bgw_lab", "\u212a": 1`, 1)),
		"escaped uppercase":  []byte(strings.Replace(s, `"topic"`, `"\u0054opic"`, 1)),
		"digit key":          []byte(strings.Replace(s, `"topic": "tm_bgw_lab"`, `"topic": "tm_bgw_lab", "t0": 1`, 1)),
		"empty key":          []byte(strings.Replace(s, `"topic": "tm_bgw_lab"`, `"topic": "tm_bgw_lab", "": 1`, 1)),
		"trailing data":      append(append([]byte{}, doc...), []byte(`{}`)...),
		"not an object":      []byte(`[1]`),
		"empty":              []byte(``),
		"too deep":           []byte(deep),
		"version":            mutate(t, doc, func(m map[string]any) { m["version"] = 2 }),
		"publisher short":    mutate(t, doc, func(m map[string]any) { m["publisher"] = "02abcd" }),
		"publisher prefix":   mutate(t, doc, func(m map[string]any) { m["publisher"] = "04" + m["publisher"].(string)[2:] }),
		"publisher off":      mutate(t, doc, func(m map[string]any) { m["publisher"] = "02" + strings.Repeat("ff", 32) }),
		"topic empty":        mutate(t, doc, func(m map[string]any) { m["topic"] = "" }),
		"topic long":         mutate(t, doc, func(m map[string]any) { m["topic"] = strings.Repeat("t", 65) }),
		"no trees":           mutate(t, doc, func(m map[string]any) { m["trees"] = []any{} }),
		"tree twice":         mutate(t, doc, func(m map[string]any) { m["trees"] = []any{m["trees"].([]any)[0], m["trees"].([]any)[0]} }),
		"tree short":         mutate(t, doc, func(m map[string]any) { m["trees"] = []any{"abcd"} }),
		"registration tree":  mutate(t, doc, func(m map[string]any) { m["trees"] = []any{m["trees"].([]any)[1]} }),
		"registration twice": mutate(t, doc, func(m map[string]any) { m["registrations"] = []any{reg0(m), reg0(m)} }),
		"odd hex":            mutate(t, doc, func(m map[string]any) { reg0(m)["tx"] = reg0(m)["tx"].(string) + "0" }),
		"bad hex":            mutate(t, doc, func(m map[string]any) { reg0(m)["header"] = strings.Repeat("zz", 80) }),
		"header short":       mutate(t, doc, func(m map[string]any) { reg0(m)["header"] = strings.Repeat("00", 79) }),
		"empty tx":           mutate(t, doc, func(m map[string]any) { reg0(m)["tx"] = "" }),
		"bump height":        mutate(t, doc, func(m map[string]any) { reg0(m)["bump"] = bumpHex[:6] + "1d" + bumpHex[8:] }),
		"bump zero height":   mutate(t, doc, func(m map[string]any) { reg0(m)["bump"] = bumpHex[:6] + "00" + bumpHex[8:] }),
		"bump trailing":      mutate(t, doc, func(m map[string]any) { reg0(m)["bump"] = bumpHex + "00" }),
		"bump truncated":     mutate(t, doc, func(m map[string]any) { reg0(m)["bump"] = bumpHex[:len(bumpHex)-2] }),
		"bump other tx":      mutate(t, doc, func(m map[string]any) { reg0(m)["bump"] = hex.EncodeToString(otherReg.BUMP.Bytes()) }),
		"bump too big":       mutate(t, doc, func(m map[string]any) { reg0(m)["bump"] = strings.Repeat("00", flowdesc.MaxBUMPBytes+1) }),
		"address v4":         mutate(t, doc, func(m map[string]any) { addr0(m)["address"] = "192.0.2.1" }),
		"address zone":       mutate(t, doc, func(m map[string]any) { addr0(m)["address"] = addr0(m)["address"].(string) + "%eth0" }),
		"address outside":    mutate(t, doc, func(m map[string]any) { addr0(m)["address"] = "2001:db8:0:2::1" }),
		"prefix /48":         mutate(t, doc, func(m map[string]any) { addr0(m)["prefix"] = "2001:db8::/48" }),
		"prefix host bits":   mutate(t, doc, func(m map[string]any) { addr0(m)["prefix"] = "2001:db8:0:1::5/64" }),
		"registration gone":  mutate(t, doc, func(m map[string]any) { addr0(m)["registration"] = m["trees"].([]any)[1] }),
		"modifier short":     mutate(t, doc, func(m map[string]any) { addr0(m)["modifier"] = "00" }),
		"collision 3":        mutate(t, doc, func(m map[string]any) { addr0(m)["collision_count"] = 3 }),
		"collision -1":       mutate(t, doc, func(m map[string]any) { addr0(m)["collision_count"] = -1 }),
		"collision float":    mutate(t, doc, func(m map[string]any) { addr0(m)["collision_count"] = 1.5 }),
		"proof size 33": mutate(t, doc, func(m map[string]any) {
			addr0(m)["modifier_proof"].(map[string]any)["size"] = 33
		}),
		"proof index": mutate(t, doc, func(m map[string]any) {
			p := addr0(m)["modifier_proof"].(map[string]any)
			p["index"] = p["size"]
		}),
		"proof long": mutate(t, doc, func(m map[string]any) {
			p := addr0(m)["modifier_proof"].(map[string]any)
			p["path"] = []any{"00", "00", "00", "00", "00", "00"}
		}),
		"proof element": mutate(t, doc, func(m map[string]any) {
			p := addr0(m)["modifier_proof"].(map[string]any)
			p["path"] = []any{strings.Repeat("00", 31)}
		}),
		"address twice": mutate(t, doc, func(m map[string]any) {
			a := m["addresses"].([]any)
			b := map[string]any{}
			for k, v := range a[1].(map[string]any) {
				b[k] = v
			}
			b["address"] = a[0].(map[string]any)["address"]
			m["addresses"] = []any{a[0], b}
		}),
		"modifier reused": mutate(t, doc, func(m map[string]any) {
			a := m["addresses"].([]any)
			b := map[string]any{}
			for k, v := range a[0].(map[string]any) {
				b[k] = v
			}
			b["address"] = a[1].(map[string]any)["address"]
			m["addresses"] = []any{a[0], b}
		}),
		"too many addresses": mutate(t, doc, func(m map[string]any) {
			a := m["addresses"].([]any)
			many := make([]any, flowdesc.MaxAddresses+1)
			for i := range many {
				many[i] = a[0]
			}
			m["addresses"] = many
		}),
		"too many registrations": mutate(t, doc, func(m map[string]any) {
			many := make([]any, flowdesc.MaxRegistrations+1)
			for i := range many {
				many[i] = reg0(m)
			}
			m["registrations"] = many
		}),
	}
	for name, b := range cases {
		if _, err := flowdesc.Parse(b); !errors.Is(err, flowdesc.ErrDescriptor) {
			t.Errorf("%s: %v", name, err)
		}
	}
	// The long-s case is a real differential, not a spelling nit: a generic
	// decoder sees the genuine publisher and a second, unknown key, where
	// encoding/json into the struct would keep the injected publisher.
	var generic map[string]any
	if err := json.Unmarshal(cases["long s raw"], &generic); err != nil {
		t.Fatal(err)
	}
	if generic["publisher"] != hex.EncodeToString(d.Publisher[:]) || generic["publi\u017fher"] != otherPub {
		t.Fatal("long-s fixture does not carry two publishers")
	}
	// An ASCII key spelled with escapes is the same key to every decoder.
	if _, err := flowdesc.Parse([]byte(strings.Replace(s, `"topic"`, `"\u0074opic"`, 1))); err != nil {
		t.Fatalf("escaped ASCII key: %v", err)
	}
	// A transaction beyond the bound is refused on its declared length.
	big := mutate(t, doc, func(m map[string]any) { reg0(m)["tx"] = strings.Repeat("00", flowdesc.MaxTxBytes+1) })
	if _, err := flowdesc.Parse(big); !errors.Is(err, flowdesc.ErrDescriptor) || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("oversized tx: %v", err)
	}
	// A document with no registrations or addresses is valid.
	bare := mutate(t, doc, func(m map[string]any) { delete(m, "registrations"); delete(m, "addresses") })
	if got, err := flowdesc.Parse(bare); err != nil || len(got.Addresses) != 0 {
		t.Fatalf("bare descriptor: %v", err)
	}
}

func TestLoad(t *testing.T) {
	d1, _ := descriptor(t, "flowdesc load one")
	d2, _ := descriptor(t, "flowdesc load two")
	dir := t.TempDir()
	write := func(name string, b []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	p1 := write("one.json", encode(t, d1))
	write("two.json", encode(t, d2))
	write(".hidden.json", []byte("not json"))
	write("notes.txt", []byte("not json"))
	if err := os.Mkdir(filepath.Join(dir, "sub.json"), 0o700); err != nil {
		t.Fatal(err)
	}

	s, err := flowdesc.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if s.Len() != 2 || len(s.Publisher(d1.Publisher)) != 1 || len(s.Publisher(d2.Publisher)) != 1 || s.Publisher([33]byte{2}) != nil {
		t.Fatal("store contents")
	}
	one, err := flowdesc.Load(p1)
	if err != nil || one.Len() != 1 {
		t.Fatalf("single file: %v", err)
	}

	// A second descriptor for one publisher and topic is refused; another
	// topic is fine.
	write("dup.json", encode(t, d1))
	if _, err := flowdesc.Load(dir); !errors.Is(err, flowdesc.ErrDescriptor) {
		t.Fatalf("duplicate publisher and topic: %v", err)
	}
	d3 := *d1
	d3.Topic = "tm_bgw_other"
	write("dup.json", encode(t, &d3))
	if s, err := flowdesc.Load(dir); err != nil || len(s.Publisher(d1.Publisher)) != 2 {
		t.Fatalf("second topic: %v", err)
	}

	// A bad file names itself.
	write("bad.json", []byte(`{"version": 1, "Publisher": "x"}`))
	if _, err := flowdesc.Load(dir); err == nil || !strings.Contains(err.Error(), "bad.json") {
		t.Fatalf("bad file: %v", err)
	}

	// An oversized file is refused before it is read.
	huge := filepath.Join(t.TempDir(), "huge.json")
	f, err := os.Create(huge)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(flowdesc.MaxFileSize + 1); err != nil {
		t.Fatal(err)
	}
	f.Close()
	if _, err := flowdesc.LoadFile(huge); !errors.Is(err, flowdesc.ErrDescriptor) {
		t.Fatalf("oversized file: %v", err)
	}

	// An empty directory holds nothing to serve.
	if _, err := flowdesc.Load(t.TempDir()); !errors.Is(err, flowdesc.ErrDescriptor) {
		t.Fatalf("empty dir: %v", err)
	}
	if _, err := flowdesc.Load(filepath.Join(dir, "missing.json")); err == nil {
		t.Fatal("missing path")
	}
}

func TestEncodeRefusesInvalid(t *testing.T) {
	d, _ := descriptor(t, "flowdesc encode")
	bad := *d
	bad.Topic = ""
	if _, err := flowdesc.Encode(&bad); !errors.Is(err, flowdesc.ErrDescriptor) {
		t.Fatal(err)
	}
	if _, err := flowdesc.Encode(nil); err == nil {
		t.Fatal("nil")
	}
	if _, err := flowdesc.NewStore(nil); err == nil {
		t.Fatal("nil in store")
	}
}

// FuzzParse: nothing panics and anything accepted re-encodes to a document
// that parses to the same thing.
func FuzzParse(f *testing.F) {
	d, _ := descriptor(f, "flowdesc fuzz")
	f.Add(encode(f, d))
	f.Add([]byte(`{"version":1}`))
	f.Add([]byte(`{"version":1,"ver\u017fion":1}`))
	f.Fuzz(func(t *testing.T, b []byte) {
		got, err := flowdesc.Parse(b)
		if err != nil {
			return
		}
		var generic any
		if err := json.Unmarshal(b, &generic); err != nil {
			t.Fatalf("accepted document is not JSON: %v", err)
		}
		if k, ok := badKey(generic); ok {
			t.Fatalf("accepted document carries key %q outside the schema alphabet", k)
		}
		again, err := flowdesc.Encode(got)
		if err != nil {
			t.Fatalf("accepted document does not re-encode: %v", err)
		}
		if _, err := flowdesc.Parse(again); err != nil {
			t.Fatal(err)
		}
	})
}

// badKey returns a key anywhere in v (a generic JSON value) that is not
// ASCII lowercase letters and underscores.
func badKey(v any) (string, bool) {
	switch v := v.(type) {
	case map[string]any:
		for k, x := range v {
			if k == "" || strings.Trim(k, "abcdefghijklmnopqrstuvwxyz_") != "" {
				return k, true
			}
			if k, bad := badKey(x); bad {
				return k, true
			}
		}
	case []any:
		for _, x := range v {
			if k, bad := badKey(x); bad {
				return k, true
			}
		}
	}
	return "", false
}
