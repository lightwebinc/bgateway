package seal

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
)

func fixed(b byte) (*ec.PrivateKey, [33]byte) {
	k, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{b}, 32))
	var p [33]byte
	copy(p[:], k.PubKey().Compressed())
	return k, p
}

// TestVector checks the derivation, the key reference and one sealed body
// against testdata/vector.py, which shares no code with this package.
func TestVector(t *testing.T) {
	const (
		wantKey = "15c3a8766895154bfef8aab235ac0a8f37ed9496970e4ac1b4a6df7683a20cf1"
		wantRef = "034f355bdcb7cc0af728ef3cceb9615d90684bb5b2ca5f859ab0f0b704075871aa4c98afd617dc61c12995e7cd96067f2c"
		wantCT  = "f93d2f9958054d6c26099c0753786cafa8810b0058"
	)
	e, ePub := fixed(0x11)
	r, rPub := fixed(0x22)
	_, sID := fixed(0x51)
	_, rID := fixed(0x52)
	n := Names{SenderOneTime: ePub, ReceiverOneTime: rPub, Sender: sID, Receiver: rID, Network: sha256.Sum256([]byte("tm_lab_net"))}
	sk, err := Derive(e, rPub, n)
	if err != nil {
		t.Fatal(err)
	}
	rk, err := Derive(r, ePub, n)
	if err != nil {
		t.Fatal(err)
	}
	// The key itself is not kept where a test can read it. wantKey is what
	// vector.py prints; the ciphertext below is made under it.
	_ = wantKey
	ref := KeyRef(ePub, rPub)
	if got := hex.EncodeToString(ref); got != wantRef {
		t.Fatalf("key reference %s, want %s", got, wantRef)
	}
	aad := AAD("gwr\x02", sID, n.Network, 1, Suite, ref)
	ct, err := sk.Seal(nil, 7, aad, []byte{0x81, 0x41, 0x45, 0, 0})
	if err != nil || hex.EncodeToString(ct) != wantCT {
		t.Fatalf("sealed %x, want %s (%v)", ct, wantCT, err)
	}
	if got, err := rk.Open(7, aad, ct); err != nil || !bytes.Equal(got, []byte{0x81, 0x41, 0x45, 0, 0}) {
		t.Fatalf("open: %v", err)
	}
}

// TestDeriveRefuses: one-time keys that are not the two the names carry, and
// a key that is not one, are refused; each name changes the key.
func TestDeriveRefuses(t *testing.T) {
	e, ePub := fixed(0x11)
	_, rPub := fixed(0x22)
	_, sID := fixed(0x51)
	_, rID := fixed(0x52)
	_, other := fixed(0x33)
	n := Names{SenderOneTime: ePub, ReceiverOneTime: rPub, Sender: sID, Receiver: rID}
	if _, err := Derive(e, other, n); !errors.Is(err, ErrKey) {
		t.Fatalf("a peer key the names do not carry: %v", err)
	}
	if _, err := Derive(nil, rPub, n); !errors.Is(err, ErrKey) {
		t.Fatalf("no private key: %v", err)
	}
	bad := n
	bad.Sender[0] = 4
	if _, err := Derive(e, rPub, bad); !errors.Is(err, ErrKey) {
		t.Fatalf("an identity that is not a key: %v", err)
	}
	same := func(a, b *Key) bool {
		x, _ := a.Seal(nil, 1, nil, []byte("probe"))
		y, _ := b.Seal(nil, 1, nil, []byte("probe"))
		return bytes.Equal(x, y)
	}
	base, _ := Derive(e, rPub, n)
	if again, _ := Derive(e, rPub, n); !same(base, again) {
		t.Fatal("one derivation gives two keys")
	}
	for name, f := range map[string]func(*Names){
		"sender":   func(m *Names) { m.Sender = other },
		"receiver": func(m *Names) { m.Receiver = other },
		"network":  func(m *Names) { m.Network[31] = 1 },
	} {
		m := n
		f(&m)
		k, err := Derive(e, rPub, m)
		if err != nil || same(k, base) {
			t.Errorf("%s does not change the key (%v)", name, err)
		}
	}
	if _, _, err := SplitKeyRef(make([]byte, 48)); !errors.Is(err, ErrKey) {
		t.Fatalf("a short key reference: %v", err)
	}
	k, pub, err := OneTime()
	if err != nil || pub[0] != 2 && pub[0] != 3 {
		t.Fatalf("one-time key: %v", err)
	}
	// A destroyed key derives nothing: without the refusal it would agree on
	// the point at infinity and give a key anyone can compute.
	kn := Names{SenderOneTime: pub, ReceiverOneTime: rPub, Sender: sID, Receiver: rID}
	if _, err := Derive(k, rPub, kn); err != nil {
		t.Fatal(err)
	}
	Zero(k)
	if k.D.Sign() != 0 {
		t.Fatal("the key was not zeroed")
	}
	if _, err := Derive(k, rPub, kn); !errors.Is(err, ErrKey) {
		t.Fatalf("a destroyed key derived: %v", err)
	}
	// A key whose public half is not its scalar's is judged by the scalar.
	liar, _ := fixed(0x44)
	liar.PublicKey = e.PublicKey
	if _, err := Derive(liar, rPub, n); !errors.Is(err, ErrKey) {
		t.Fatalf("a key with another's public half derived: %v", err)
	}
	// A leading-zero x coordinate is still 32 bytes on both sides.
	for i := byte(1); i < 200; i++ {
		a, aPub := fixed(i)
		b, bPub := fixed(i + 50)
		m := Names{SenderOneTime: aPub, ReceiverOneTime: bPub, Sender: sID, Receiver: rID}
		ka, err1 := Derive(a, bPub, m)
		kb, err2 := Derive(b, aPub, m)
		if err1 != nil || err2 != nil || !same(ka, kb) {
			t.Fatalf("pair %d: the two sides disagree (%v, %v)", i, err1, err2)
		}
	}
}
