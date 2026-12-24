package seal

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lightwebinc/bgateway/internal/record"
)

// vectors reads testdata/suite2.txt, which testdata/vector2.py writes.
func vectors(t *testing.T) map[string][]byte {
	t.Helper()
	f, err := os.Open("testdata/suite2.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	out := map[string][]byte{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		name, val, ok := strings.Cut(sc.Text(), " ")
		b, err := hex.DecodeString(val)
		if !ok || err != nil {
			t.Fatalf("vector line %q", sc.Text())
		}
		out[name] = b
	}
	if len(out) != 20 {
		t.Fatalf("%d vectors, want 20", len(out))
	}
	return out
}

func vecNames(v map[string][]byte, period uint32) TopicNames {
	n := TopicNames{Period: period}
	copy(n.Publisher[:], v["publisher"])
	copy(n.Network[:], v["network"])
	copy(n.Run[:], v["run"])
	return n
}

// TestTopicVector holds suite 2 to the independent generator's values: the
// period keys, the key reference, the nonce, the associated data, two
// sealed bodies, the handover body and both whole records (the note's V2
// to V9).
func TestTopicVector(t *testing.T) {
	v := vectors(t)
	var count atomic.Uint64
	count.Store(6) // the next seq is 7
	s, err := newTopicSender(vecNames(v, 1).Publisher, vecNames(v, 1).Network, &count,
		bytes.NewReader(bytes.Join([][]byte{v["run"], v["h1"], v["h2"]}, nil)))
	if err != nil {
		t.Fatal(err)
	}
	if s.cur.mark != sha256.Sum256(v["k1"]) {
		t.Fatalf("K(1) is not %x", v["k1"])
	}
	if got := nonce(7); !bytes.Equal(got, v["nonce7"]) {
		t.Fatalf("nonce %x", got)
	}
	if got := nonce(0x0102030405060708); !bytes.Equal(got, v["nonce_long"]) {
		t.Fatalf("long nonce %x", got)
	}
	seq, ref, sealed, err := s.Seal(record.Magic2, record.TypeIPPackets, v["plain"])
	if err != nil || seq != 7 || count.Load() != 7 {
		t.Fatalf("seal: seq %d, count %d, %v", seq, count.Load(), err)
	}
	if !bytes.Equal(ref, v["ref1"]) || !bytes.Equal(sealed, v["sealed7"]) {
		t.Fatalf("ref %x sealed %x", ref, sealed)
	}
	n1 := vecNames(v, 1)
	if got := AAD(record.Magic2, n1.Publisher, n1.Network, record.TypeIPPackets, SuiteTopic, ref); !bytes.Equal(got, v["aad"]) {
		t.Fatalf("associated data %x", got)
	}
	// V8: the whole record, by the package's own encoder.
	rec := &record.Batch{Publisher: n1.Publisher, Network: n1.Network, Seq: seq, Type: record.TypeIPPackets,
		Suite: record.SuiteTopic, KeyRef: ref, Body: sealed, Created: 1}
	if enc, err := rec.Encode(); err != nil || !bytes.Equal(enc, v["record_v8"]) {
		t.Fatalf("record V8: %x (%v)", enc, err)
	}
	// The long seq, and the member's side: the key a handover gives.
	count.Store(0x0102030405060707)
	if _, _, got, err := s.Seal(record.Magic2, record.TypeIPPackets, v["plain"]); err != nil || !bytes.Equal(got, v["sealed_long"]) {
		t.Fatalf("long seq: %x (%v)", got, err)
	}
	var h1 [HandLen]byte
	copy(h1[:], v["h1"])
	k, err := OpenOnly(&h1, n1)
	if err != nil || k.mark != sha256.Sum256(v["k1"]) {
		t.Fatalf("the member's K(1): %v", err)
	}
	if got, err := k.Open(7, v["aad"], v["sealed7"]); err != nil || !bytes.Equal(got, v["plain"]) {
		t.Fatalf("open: %v", err)
	}
	// Period 2, and the handover that carries it.
	if err := s.Step(); err != nil {
		t.Fatal(err)
	}
	var hand [HandLen]byte
	p, ok := s.Current(&hand)
	if !ok || p != 2 || !bytes.Equal(hand[:], v["h2"]) || s.cur.mark != sha256.Sum256(v["k2"]) {
		t.Fatalf("period %d: H %x", p, hand)
	}
	ho := record.Handover{Run: s.Run(), Period: p, Hand: hand, NotAfter: 1798765432}
	if !bytes.Equal(ho.Bytes(), v["handover"]) {
		t.Fatalf("handover %x", ho.Bytes())
	}
	// V7 and V9: the handover on a link, under suite 1.
	e, ePub := fixed(0x11)
	_, rPub := fixed(0x22)
	_, rID := fixed(0x52)
	lk, err := Derive(e, rPub, Names{SenderOneTime: ePub, ReceiverOneTime: rPub, Sender: n1.Publisher, Receiver: rID, Network: n1.Network})
	if err != nil {
		t.Fatal(err)
	}
	lref := KeyRef(ePub, rPub)
	if !bytes.Equal(lref, v["link_ref"]) {
		t.Fatalf("link key reference %x", lref)
	}
	hct, err := lk.Seal(nil, 8, AAD(record.Magic2, n1.Publisher, n1.Network, record.TypeHandover, Suite, lref), ho.Bytes())
	if err != nil || !bytes.Equal(hct, v["handover_sealed8"]) {
		t.Fatalf("sealed handover %x (%v)", hct, err)
	}
	rec9 := &record.Batch{Publisher: n1.Publisher, Network: n1.Network, Seq: 8, Type: record.TypeHandover,
		Suite: record.SuiteOneTime, KeyRef: lref, Body: hct, Created: 1}
	if enc, err := rec9.Encode(); err != nil || !bytes.Equal(enc, v["record_v9"]) {
		t.Fatalf("record V9: %x (%v)", enc, err)
	}
}

// TestTopicKeyNames: every name changes the key, so a hand secret passed on
// under another sender's name, or for another network, run or period, gives
// a key that opens nothing of the first (M cannot hand as S).
func TestTopicKeyNames(t *testing.T) {
	v := vectors(t)
	var h [HandLen]byte
	copy(h[:], v["h1"])
	base, err := OpenOnly(&h, vecNames(v, 1))
	if err != nil {
		t.Fatal(err)
	}
	_, other := fixed(0x33)
	for name, f := range map[string]func(*TopicNames){
		"publisher": func(n *TopicNames) { n.Publisher = other },
		"network":   func(n *TopicNames) { n.Network[0] ^= 1 },
		"run":       func(n *TopicNames) { n.Run[15] ^= 1 },
		"period":    func(n *TopicNames) { n.Period = 2 },
	} {
		n := vecNames(v, 1)
		f(&n)
		k, err := OpenOnly(&h, n)
		if err != nil || k.Equal(base) {
			t.Errorf("%s does not change the key (%v)", name, err)
		}
		if _, err := k.Open(7, v["aad"], v["sealed7"]); !errors.Is(err, ErrOpen) {
			t.Errorf("%s: the other key opened the body", name)
		}
	}
	// The associated data holds the network and the sender too.
	n := vecNames(v, 1)
	wrong := n.Network
	wrong[0] ^= 1
	if _, err := base.Open(7, AAD(record.Magic2, n.Publisher, wrong, 1, SuiteTopic, v["ref1"]), v["sealed7"]); !errors.Is(err, ErrOpen) {
		t.Error("a body opened under another network's associated data")
	}
	if _, err := base.Open(8, v["aad"], v["sealed7"]); !errors.Is(err, ErrOpen) {
		t.Error("a body opened under another seq")
	}
	bad := vecNames(v, 0)
	if _, err := OpenOnly(&h, bad); !errors.Is(err, ErrKey) {
		t.Errorf("period 0: %v", err)
	}
	bad = vecNames(v, 1)
	bad.Publisher[0] = 4
	if _, err := OpenOnly(&h, bad); !errors.Is(err, ErrKey) {
		t.Errorf("a publisher that is no key: %v", err)
	}
	again, _ := OpenOnly(&h, vecNames(v, 1))
	if !again.Equal(base) {
		t.Error("one derivation gives two keys")
	}
	again.Forget()
	if again.mark != ([32]byte{}) || again.Equal(base) {
		t.Error("a forgotten key keeps its bytes")
	}
	if _, err := again.Open(7, v["aad"], v["sealed7"]); !errors.Is(err, ErrOpen) {
		t.Error("a forgotten key opened")
	}
}

// TestTopicSender: the sender's rules. No sender without the shared count;
// every seal draws one seq from it; a wrapped count and a spent key seal
// nothing; what is destroyed is zero; two runs share nothing.
func TestTopicSender(t *testing.T) {
	_, pub := fixed(0x51)
	var net [32]byte
	if _, err := NewTopicSender(pub, net, nil); !errors.Is(err, ErrKey) {
		t.Fatalf("a sender with no count: %v", err)
	}
	var count atomic.Uint64
	a, err := NewTopicSender(pub, net, &count)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := NewTopicSender(pub, net, &count)
	if a.Run() == b.Run() || a.cur.mark == b.cur.mark || a.cur.hand == b.cur.hand {
		t.Fatal("two runs share an id or a secret")
	}
	seen := map[uint64]bool{}
	for i := range 100 {
		s := a
		if i%2 == 1 {
			s = b
		}
		seq, _, _, err := s.Seal(record.Magic2, 1, []byte("x"))
		if err != nil || seen[seq] {
			t.Fatalf("seq %d drawn twice (%v)", seq, err)
		}
		seen[seq] = true
	}
	if count.Load() != 100 {
		t.Fatalf("the count is %d after 100 seals", count.Load())
	}
	// No next period until it is prepared; then one, and the same until
	// the step.
	if _, ok := a.Next(nil); ok {
		t.Fatal("a next period before it was prepared")
	}
	if err := a.Prepare(); err != nil {
		t.Fatal(err)
	}
	var h, again [HandLen]byte
	p, ok := a.Next(&h)
	if !ok || p != 2 || h == a.cur.hand || h == ([HandLen]byte{}) {
		t.Fatalf("next period %d", p)
	}
	_ = a.Prepare()
	if a.Next(&again); again != h {
		t.Fatal("preparing twice drew twice")
	}
	old := a.cur
	if err := a.Step(); err != nil {
		t.Fatal(err)
	}
	if old.hand != ([HandLen]byte{}) || old.mark != ([32]byte{}) || old.aead != nil {
		t.Fatal("the period before was not destroyed")
	}
	if p, _ := a.Current(&again); p != 2 || again != h {
		t.Fatal("the step did not move to the prepared period")
	}
	// A spent key seals nothing and draws no seq.
	a.limit = 2
	before := count.Load()
	if _, _, _, err := a.Seal(record.Magic2, 1, make([]byte, 33)); !errors.Is(err, ErrSpent) {
		t.Fatalf("three blocks under a limit of two: %v", err)
	}
	if _, _, _, err := a.Seal(record.Magic2, 1, make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := a.Seal(record.Magic2, 1, []byte{1}); !errors.Is(err, ErrSpent) || count.Load() != before+1 {
		t.Fatalf("a spent key sealed, or a refused seal drew a seq: %v", err)
	}
	// A wrapped count seals nothing.
	count.Store(math.MaxUint64)
	if _, _, sealed, err := b.Seal(record.Magic2, 1, []byte{1}); !errors.Is(err, ErrSeq) || sealed != nil {
		t.Fatalf("seq 0: %v", err)
	}
	// The last period has no next.
	b.cur.period = math.MaxUint32
	if err := b.Step(); !errors.Is(err, ErrPeriod) {
		t.Fatalf("a period past the last: %v", err)
	}
	cur := b.cur
	b.Destroy()
	if cur.hand != ([HandLen]byte{}) || cur.mark != ([32]byte{}) {
		t.Fatal("a destroyed sender keeps its secrets")
	}
	if _, _, _, err := b.Seal(record.Magic2, 1, []byte{1}); !errors.Is(err, ErrGone) {
		t.Fatalf("a destroyed sender sealed: %v", err)
	}
	if _, ok := b.Current(&again); ok || again != h {
		t.Fatal("a destroyed sender hands a secret")
	}
}
