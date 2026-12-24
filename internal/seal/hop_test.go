package seal

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"strings"
	"testing"

	"github.com/lightwebinc/bgateway/internal/record"
)

// TestHopSealVector seals a hop carrier's body (payload type 5) on the hop
// link from a station to a gateway, as record/testdata/hop.py does with no
// code of this package: the same key reference, the same sealed body, and it
// opens to the generator's body.
func TestHopSealVector(t *testing.T) {
	f, err := os.Open("../record/testdata/hop.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	v := map[string][]byte{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		name, val, _ := strings.Cut(sc.Text(), " ")
		v[name], _ = hex.DecodeString(val)
	}
	e, ePub := fixed(0x11)
	r, rPub := fixed(0x22)
	_, station := fixed(0x43)
	_, gateway := fixed(0x42)
	n := Names{SenderOneTime: ePub, ReceiverOneTime: rPub, Sender: station, Receiver: gateway, Network: sha256.Sum256([]byte("tm_lab_transit"))}
	if !bytes.Equal(n.Network[:], v["network"]) {
		t.Fatal("the transit topic differs")
	}
	sk, err := Derive(e, rPub, n)
	if err != nil {
		t.Fatal(err)
	}
	rk, err := Derive(r, ePub, n)
	if err != nil {
		t.Fatal(err)
	}
	ref := KeyRef(ePub, rPub)
	if !bytes.Equal(ref, v["ref"]) {
		t.Fatalf("key reference %x", ref)
	}
	aad := AAD(record.Magic2, station, n.Network, record.TypeHop, Suite, ref)
	ct, err := sk.Seal(nil, 9, aad, v["second"])
	if err != nil || !bytes.Equal(ct, v["sealed"]) {
		t.Fatalf("sealed %x, want %x (%v)", ct, v["sealed"], err)
	}
	if got, err := rk.Open(9, aad, ct); err != nil || !bytes.Equal(got, v["second"]) {
		t.Fatalf("open: %v", err)
	}
}
