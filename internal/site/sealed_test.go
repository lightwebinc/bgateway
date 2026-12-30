package site

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/fabric"
	"github.com/lightwebinc/bgateway/internal/grants"
	"github.com/lightwebinc/bgateway/internal/link"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/seal"
)

// The schedule is looked over often in tests.
func init() { sealEvery = 20 * time.Millisecond }

// holds reports whether n holds from's key for a period.
func holds(n *Network, from [33]byte, period uint32) *heldKey {
	n.keys.mu.RLock()
	defer n.keys.mu.RUnlock()
	for id, h := range n.keys.m {
		if [33]byte(id[:33]) == from && binary.BigEndian.Uint32(id[len(id)-4:]) == period {
			return h
		}
	}
	return nil
}

// opens reports whether a key opens the batch of a delivery record.
func opens(t *testing.T, k fabric.Opener, rec []byte) bool {
	t.Helper()
	r, _ := batchOf(t, rec)
	_, err := k.Open(r.Seq, seal.AAD(record.Magic2, r.Publisher, r.Network, r.Type, r.Suite, r.KeyRef), r.Body)
	return err == nil
}

func periodOf(t *testing.T, rec []byte) uint32 {
	t.Helper()
	r, _ := batchOf(t, rec)
	if r.Suite != record.SuiteTopic || len(r.KeyRef) != record.KeyRefSuite2 {
		t.Fatalf("suite %d with a key reference of %d bytes: not sealed to the topic", r.Suite, len(r.KeyRef))
	}
	return binary.BigEndian.Uint32(r.KeyRef[record.RunIDSize:])
}

func noKey(g *gw) uint64 { return g.n.chk.Counters.Refused[fabric.NoKey].Load() }

// The topic is sealed unless the owner and the operator both say otherwise.
// A group packet crosses sealed and is delivered once. A gateway that holds
// no key refuses the batch before its stamp, so the same batch is delivered
// once the key is there, and once only. A sealed topic batch shown on a link
// stops at the link's screen.
func TestSealedTopicCrosses(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_sealed", false, 0x20)
	cap := newCapture(t)
	w.start(a, tab, false, b1.dl.Addr().String(), cap.ln.Addr().String())
	w.start(b1, tab, false)
	b2.n = w.network(b2, tab, false) // made, and not yet run: no link, no key
	wait(t, "the handover to b1", func() bool { return holds(b1.n, a.id, 1) != nil })
	pkt := udp("2001:db8:a::10", "ff15::97", 1, 10)
	a.n.Out(pkt)
	wait(t, "the group at b1", func() bool { return b1.n.Counters.InDelivered.Load() == 1 })
	wait(t, "the capture", func() bool { return len(cap.records(t)) == 1 })
	rec := cap.records(t)[0]
	r, car := batchOf(t, rec)
	if periodOf(t, rec) != 1 || bytes.Contains(rec, pkt) {
		t.Fatal("the packet is on the topic in the clear")
	}
	if _, err := record.DecodePackets(r.Body); err == nil {
		t.Fatal("the body reads as packets")
	}
	if got := drain(b1.dev); len(got) != 1 || !bytes.Equal(got[0], pkt) {
		t.Fatalf("b1 delivered %d packets", len(got))
	}
	// The same record again is a duplicate.
	b1.n.Delivery(context.Background(), rec)
	if b1.n.chk.Counters.Refused[fabric.Duplicate].Load() != 1 || b1.n.Counters.InDelivered.Load() != 1 {
		t.Fatal("a sealed batch shown twice was delivered twice")
	}
	// On a link it stops at the screen, before the link's verifier.
	if b1.n.pass(link.KindCarrier, car) || b2.n.pass(link.KindCarrier, car) {
		t.Fatal("a sealed topic batch passed the link's screen")
	}
	// No key: refused, however often, and the stamp is not used.
	b2.n.Delivery(context.Background(), rec)
	b2.n.Delivery(context.Background(), rec)
	if noKey(b2) != 2 || b2.n.Counters.InDelivered.Load() != 0 || len(b2.seen.m) != 0 {
		t.Fatalf("with no key: %d refused, %d stamps recorded", noKey(b2), len(b2.seen.m))
	}
	if s := b2.n.Snapshot(); s["topic_refused_no_key"] != 2 || s["topic_keys"] != 0 {
		t.Fatalf("counters by name: %d refused, %d keys", s["topic_refused_no_key"], s["topic_keys"])
	}
	// Under another topic it is not this network's.
	_, payload, _, err := objfmt.DecodeBEEFDelivery(rec)
	if err != nil {
		t.Fatal(err)
	}
	b2.n.Delivery(context.Background(), objfmt.EncodeBEEFDelivery(objfmt.TopicID("tm_other"), payload))
	if b2.n.Counters.TopicWrongNet.Load() != 1 {
		t.Fatal("another topic's record was taken")
	}
	// Once it runs it is handed the key, and the batch it refused opens.
	w.run(b2)
	wait(t, "the handover to b2", func() bool { return holds(b2.n, a.id, 1) != nil })
	b2.n.Delivery(context.Background(), rec)
	b2.n.Delivery(context.Background(), rec)
	if took(b2) != 1 || b2.n.chk.Counters.Refused[fabric.Duplicate].Load() != 1 {
		t.Fatalf("after the handover: %d taken", took(b2))
	}
	if s := a.n.Snapshot(); s["handovers_sent"] != 2 || s["runs_started"] != 1 {
		t.Fatalf("a's counters: %d handed, %d runs", s["handovers_sent"], s["runs_started"])
	}
	if s := b2.n.Snapshot(); s["link_handovers"] != 1 || s["topic_keys"] != 1 {
		t.Fatalf("b2's counters: %d taken, %d keys", s["link_handovers"], s["topic_keys"])
	}
}

// One count numbers everything a gateway seals, on its links and on the
// topic: a sealed topic batch takes the next number after the link batches
// before it, and every stamp spent has one number.
func TestSealedSeqNeverRepeats(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_sealed", false, 0x24)
	cap := newCapture(t)
	w.start(a, tab, false, cap.ln.Addr().String())
	w.start(b1, tab, false)
	w.start(b2, tab, false)
	linked(t, a, b1, b2)
	wait(t, "the handovers", func() bool { return a.n.Counters.HandoversSent.Load() == 2 })
	group := udp("2001:db8:a::10", "ff15::97", 1, 10)
	a.n.Out(group)
	wait(t, "the first topic batch", func() bool { return len(cap.records(t)) == 1 })
	const flows = 16
	for i := range flows {
		a.n.Out(udp("2001:db8:a::10", "2001:db8:b::10", uint16(i), 10))
		wait(t, "a sealed batch", func() bool { return a.n.Counters.OutUnicast.Load() == uint64(i+1) }) //nolint:gosec // a small count
	}
	a.n.Out(group)
	wait(t, "the second topic batch", func() bool { return len(cap.records(t)) == 2 })
	recs := cap.records(t)
	s1, s2 := seqOf(t, recs[0]), seqOf(t, recs[1])
	if periodOf(t, recs[0]) != 1 || s2 != s1+flows+1 {
		t.Fatalf("topic batches numbered %d and %d around %d batches on the links: the links and the topic do not share one count", s1, s2, flows)
	}
	a.st.mu.Lock()
	spent := uint64(a.st.next)
	a.st.mu.Unlock()
	if got := a.n.seq.Load(); got != spent || got != s2 {
		t.Fatalf("%d stamps spent, the count at %d, the last batch numbered %d", spent, got, s2)
	}
}

// A gateway that takes the topic and is no member is handed nothing and
// opens nothing. Where the two ends read the group differently, a secret
// handed by a gateway the receiver does not hold a member opens that
// gateway's batches, and they are refused all the same.
func TestSealedNotMember(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_sealed", false, 0x28)
	grp := &group{in: map[[33]byte]bool{a.id: true, b1.id: true}}
	w.group = grp
	w.start(a, tab, false, b1.dl.Addr().String(), b2.dl.Addr().String())
	w.group = nil
	w.start(b1, tab, false)
	w.start(b2, tab, false, a.dl.Addr().String())
	linked(t, a, b1, b2)
	wait(t, "the handovers", func() bool { return holds(b1.n, a.id, 1) != nil && holds(a.n, b2.id, 1) != nil })
	time.Sleep(10 * sealEvery)
	if a.n.Counters.HandoversSent.Load() != 1 || b2.n.keys.len() != 0 {
		t.Fatalf("a handed %d secrets and b2 holds %d keys: a gateway outside the group was handed one", a.n.Counters.HandoversSent.Load(), b2.n.keys.len())
	}
	a.n.Out(udp("2001:db8:a::10", "ff15::97", 1, 10))
	wait(t, "the group", func() bool { return took(b1) == 1 && noKey(b2) == 1 })
	if b2.n.Counters.InDelivered.Load() != 0 || len(drain(b2.dev)) != 0 {
		t.Fatal("a gateway that is no member opened a batch")
	}
	// b2 holds itself a member and hands a its secret. a takes it, since
	// the link is proven, and refuses b2's batches as a non-member's.
	b2.n.Out(udp("2001:db8:b::10", "ff15::97", 1, 10))
	wait(t, "b2's batch at a", func() bool { return a.n.Counters.TopicNotMember.Load() == 1 })
	if a.n.Counters.InDelivered.Load() != 0 {
		t.Fatal("a batch of no member was delivered")
	}
	// A table that no longer names b2 ends its link, and its keys go.
	less := *tab
	less.Grants, less.Routes = tab.Grants[:2], tab.Routes[:2]
	a.n.Swap(tableFor(t, a, &less))
	wait(t, "b2's keys to go", func() bool { return holds(a.n, b2.id, 1) == nil })
	if a.n.Counters.TopicKeysDropped.Load() != 1 {
		t.Fatalf("%d keys dropped", a.n.Counters.TopicKeysDropped.Load())
	}
}

// fake is a clock a test moves.
type fake struct{ ns atomic.Int64 }

func (c *fake) now() time.Time      { return time.Unix(0, c.ns.Load()) }
func (c *fake) add(d time.Duration) { c.ns.Add(int64(d)) }

// A member that is removed is handed no further secret: it opens nothing
// after the last period it was handed, and the last key it held does not
// open what came after. Removed before a period's secret is drawn, that is
// the next period; removed after, the one after it.
func TestSealedMemberRemoved(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_sealed", false, 0x2c)
	clk := &fake{}
	clk.ns.Store(time.Now().UnixNano())
	w.now, w.period, w.probe = clk.now, 4*time.Minute, link.MaxProbe // the lead is two minutes
	grp := &group{in: map[[33]byte]bool{a.id: true, b1.id: true, b2.id: true}}
	w.group = grp
	cap := newCapture(t)
	w.start(a, tab, false, b1.dl.Addr().String(), b2.dl.Addr().String(), cap.ln.Addr().String())
	w.group = nil
	w.start(b1, tab, false)
	w.start(b2, tab, false)
	linked(t, a, b1, b2)
	sent := 0
	send := func() []byte {
		t.Helper()
		sent++
		a.n.Out(udp("2001:db8:a::10", "ff15::97", uint16(sent), 10)) //nolint:gosec // a small count
		wait(t, "a's batch", func() bool { return len(cap.records(t)) == sent })
		return cap.records(t)[sent-1]
	}
	in := took

	wait(t, "period 1 handed", func() bool { return holds(b1.n, a.id, 1) != nil && holds(b2.n, a.id, 1) != nil })
	rec1 := send()
	wait(t, "period 1 delivered", func() bool { return in(b1) == 1 && in(b2) == 1 })
	last2 := holds(b2.n, a.id, 1) // the last key b2 is handed

	// b2 leaves the group before period 2's secret is drawn.
	grp.set(b2.id, false)
	clk.add(2*time.Minute + time.Second)
	wait(t, "period 2 handed", func() bool { return holds(b1.n, a.id, 2) != nil })
	time.Sleep(10 * sealEvery)
	if holds(b2.n, a.id, 2) != nil {
		t.Fatal("a removed member was handed the next period's secret")
	}
	clk.add(2 * time.Minute)
	rec2 := send()
	wait(t, "period 2", func() bool { return in(b1) == 2 && noKey(b2) == 1 })
	if periodOf(t, rec2) != 2 || in(b2) != 1 {
		t.Fatalf("period %d, b2 delivered %d", periodOf(t, rec2), in(b2))
	}
	if !opens(t, last2, rec1) || opens(t, last2, rec2) {
		t.Fatal("the last key a removed member held opens the next period")
	}

	// b1 leaves after period 3's secret was drawn and handed: it opens
	// period 3, and nothing after.
	clk.add(2 * time.Minute)
	wait(t, "period 3 handed", func() bool { return holds(b1.n, a.id, 3) != nil })
	grp.set(b1.id, false)
	clk.add(2 * time.Minute)
	rec3 := send()
	wait(t, "period 3", func() bool { return in(b1) == 3 })
	// Two periods on, the keys of period 1 are destroyed where they were held.
	wait(t, "period 1's keys to go", func() bool { return holds(b1.n, a.id, 1) == nil && holds(b2.n, a.id, 1) == nil })
	if opens(t, last2, rec1) || b2.n.Counters.TopicKeysDropped.Load() != 1 || b2.n.Snapshot()["topic_keys"] != 0 {
		t.Fatal("a key outlived its period and the overlap")
	}
	last1 := holds(b1.n, a.id, 3)
	if periodOf(t, rec3) != 3 || last1 == nil {
		t.Fatalf("period %d", periodOf(t, rec3))
	}
	clk.add(2 * time.Minute) // period 4's secret is drawn: no member to hand it to
	time.Sleep(10 * sealEvery)
	clk.add(2 * time.Minute)
	rec4 := send()
	wait(t, "period 4", func() bool { return noKey(b1) == 1 })
	if periodOf(t, rec4) != 4 || in(b1) != 3 || holds(b1.n, a.id, 4) != nil {
		t.Fatalf("period %d, b1 delivered %d", periodOf(t, rec4), in(b1))
	}
	if !opens(t, last1, rec3) || opens(t, last1, rec4) {
		t.Fatal("the last key a removed member held opens a later period")
	}

	// A sender that is itself outside the group hands nothing. Back in the
	// group, it hands at once, with no new stream: the next period's
	// secret, and not that of a period within a minute of its end.
	// a leaves first: were b1 back while a was still in, a's seal turn
	// could hand b1 period 4's secret between the two.
	grp.set(a.id, false)
	grp.set(b1.id, true)
	clk.add(2 * time.Minute)            // period 5's secret is drawn
	time.Sleep(1500 * time.Millisecond) // the links renew their offers on a one second turn
	if holds(b1.n, a.id, 4) != nil || holds(b1.n, a.id, 5) != nil {
		t.Fatal("a sender outside the group handed a secret")
	}
	clk.add(time.Minute) // period 4 ends in 59 seconds
	// A turn that read the clock before it moved still holds period 4 a
	// minute from its end. It is let finish before a is back in the group:
	// the second turn from here read the clock after it moved.
	turns(t, grp, 2)
	streams := a.n.Counters.LinkStreams.Load()
	grp.set(a.id, true)
	wait(t, "period 5 handed", func() bool { return holds(b1.n, a.id, 5) != nil })
	time.Sleep(10 * sealEvery)
	if holds(b1.n, a.id, 4) != nil {
		t.Fatal("a period about to end was handed")
	}
	if got := a.n.Counters.LinkStreams.Load(); got != streams {
		t.Fatalf("the link was made again: %d streams, %d before", got, streams)
	}
	if a.n.Counters.RunsStarted.Load() != 1 {
		t.Fatalf("%d runs", a.n.Counters.RunsStarted.Load())
	}
}

// turns waits until the group was read n times, each by a seal turn of the
// one gateway that reads it.
func turns(t *testing.T, g *group, n int) {
	t.Helper()
	for range n {
		read := make(chan struct{})
		g.onRead(func() { close(read) })
		select {
		case <-read:
		case <-time.After(10 * time.Second):
			t.Fatal("no seal turn read the group")
		}
	}
}

// keyOf derives a period key outside the seal package, as the note gives it.
func keyOf(hand [32]byte, pub [33]byte, network [32]byte, run [16]byte, period uint32) []byte {
	info := append([]byte("ip gateway topic seal v1"), 2)
	info = append(info, pub[:]...)
	info = append(info, network[:]...)
	info = append(info, run[:]...)
	info = binary.BigEndian.AppendUint32(info, period)
	k, err := hkdf.Expand(sha256.New, hand[:], string(info), 32)
	if err != nil {
		panic(err)
	}
	return k
}

// Nothing a gateway writes holds a hand secret or a period key: after a
// stop, what is on disk does not open a batch captured from the topic, and
// the keys held in memory are destroyed.
func TestSealedNothingOnDisk(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_sealed", false, 0x30)
	dir := t.TempDir()
	var logMu sync.Mutex
	var logged bytes.Buffer
	w.logf = func(format string, args ...any) {
		logMu.Lock()
		defer logMu.Unlock()
		fmt.Fprintf(&logged, format+"\n", args...)
	}
	var logs []*postage.Log
	for i, g := range []*gw{a, b1, b2} {
		l, err := postage.OpenLog(filepath.Join(dir, fmt.Sprintf("gw%d", i), "stamps-used.log"))
		if errors.Is(err, os.ErrNotExist) {
			if err = os.MkdirAll(filepath.Join(dir, fmt.Sprintf("gw%d", i)), 0o700); err == nil {
				l, err = postage.OpenLog(filepath.Join(dir, fmt.Sprintf("gw%d", i), "stamps-used.log"))
			}
		}
		if err != nil {
			t.Fatal(err)
		}
		logs, g.disk = append(logs, l), l
	}
	cap := newCapture(t)
	w.start(a, tab, false, b1.dl.Addr().String(), b2.dl.Addr().String(), cap.ln.Addr().String())
	w.start(b1, tab, false, a.dl.Addr().String())
	w.start(b2, tab, false)
	linked(t, a, b1, b2)
	wait(t, "the handovers", func() bool {
		return holds(b1.n, a.id, 1) != nil && holds(b2.n, a.id, 1) != nil && holds(a.n, b1.id, 1) != nil
	})
	a.n.Out(udp("2001:db8:a::10", "ff15::97", 1, 10))
	b1.n.Out(udp("2001:db8:b::10", "ff15::97", 1, 10))
	wait(t, "the groups", func() bool {
		return took(b1) == 1 && took(b2) == 1 && a.n.Counters.InDelivered.Load() == 1
	})
	wait(t, "the capture", func() bool { return len(cap.records(t)) == 1 })
	rec := cap.records(t)[0]
	r, _ := batchOf(t, rec)

	// The secrets as they are in memory, and proof they are the ones that
	// open the captured batch.
	var secrets [][]byte
	for _, g := range []*gw{a, b1} {
		g.n.send.mu.Lock()
		var hand [seal.HandLen]byte
		p, ok := g.n.send.run.Current(&hand)
		run := g.n.send.run.Run()
		g.n.send.mu.Unlock()
		if !ok {
			t.Fatal("no current period")
		}
		secrets = append(secrets, bytes.Clone(hand[:]), keyOf(hand, g.id, g.n.network, run, p))
	}
	block, err := aes.NewCipher(secrets[1])
	if err != nil {
		t.Fatal(err)
	}
	gcm, _ := cipher.NewGCM(block)
	nonce := binary.BigEndian.AppendUint64(make([]byte, 4, 12), r.Seq)
	if _, err := gcm.Open(nil, nonce, r.Body, seal.AAD(record.Magic2, r.Publisher, r.Network, r.Type, r.Suite, r.KeyRef)); err != nil {
		t.Fatalf("the key in memory does not open the captured batch: %v", err)
	}
	held := holds(b1.n, a.id, 1)
	if !opens(t, held, rec) {
		t.Fatal("the key b1 holds does not open the batch")
	}

	for i, g := range []*gw{a, b1, b2} {
		g.stop()
		g.n.Close()
		if g.n.keys.len() != 0 || g.n.send.run != nil {
			t.Fatalf("gateway %d kept keys after its stop", i)
		}
		if err := logs[i].Close(); err != nil {
			t.Fatal(err)
		}
	}
	if opens(t, held, rec) {
		t.Fatal("a key held opens after the stop")
	}
	files := 0
	scan := func(name string, b []byte) {
		for _, s := range secrets {
			if bytes.Contains(b, s) || bytes.Contains(bytes.ToLower(b), []byte(hex.EncodeToString(s))) {
				t.Fatalf("%s holds a hand secret or a period key", name)
			}
		}
	}
	err = filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		files++
		scan(path, b)
		return nil
	})
	if err != nil || files == 0 {
		t.Fatalf("%d files scanned: %v", files, err)
	}
	logMu.Lock()
	scan("the log", logged.Bytes())
	logMu.Unlock()
	cap.mu.Lock()
	scan("the capture", cap.buf.Bytes())
	cap.mu.Unlock()
}

func pubOf(seed byte) (id [33]byte) {
	k, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{seed}, 32))
	copy(id[:], k.PubKey().Compressed())
	return id
}

func newStore() *keyStore { return &keyStore{m: map[keyID]*heldKey{}, dropped: new(atomic.Uint64)} }

// The rules a handover is judged by (docs/topic-sealing.md, section 6.4).
func TestHandoverRules(t *testing.T) {
	network := objfmt.TopicID("tm_site_keys")
	s, m := pubOf(0x51), pubOf(0x52)
	now := time.Unix(1_800_000_000, 0)
	var count atomic.Uint64
	sender, err := seal.NewTopicSender(s, network, &count)
	if err != nil {
		t.Fatal(err)
	}
	var hand [seal.HandLen]byte
	period, _ := sender.Current(&hand)
	h := record.Handover{Run: sender.Run(), Period: period, Hand: hand, NotAfter: uint32(now.Add(time.Hour).Unix())} //nolint:gosec // a test time
	plain := []byte("a packets body, long enough to seal")
	seq, ref, body, err := sender.Seal(record.Magic2, record.TypeIPPackets, plain)
	if err != nil {
		t.Fatal(err)
	}
	aad := seal.AAD(record.Magic2, s, network, record.TypeIPPackets, record.SuiteTopic, ref)
	open := func(k fabric.Opener) bool {
		if k == nil {
			return false
		}
		_, err := k.Open(seq, aad, body)
		return err == nil
	}

	// M hands S's secret as its own: the key is M's, and S's batch stays shut.
	ks := newStore()
	if v := ks.take(m, network, &h, now); v != link.HandoverTaken {
		t.Fatalf("verdict %d", v)
	}
	if ks.find(s, h.KeyRef(), now) != nil || open(ks.find(m, h.KeyRef(), now)) {
		t.Fatal("a member handed another sender's key")
	}
	// The same secret for another network opens nothing either.
	ks = newStore()
	ks.take(s, objfmt.TopicID("tm_other"), &h, now)
	if open(ks.find(s, h.KeyRef(), now)) {
		t.Fatal("a key for another network opened the batch")
	}

	ks = newStore()
	if v := ks.take(s, network, &h, now); v != link.HandoverTaken || !open(ks.find(s, h.KeyRef(), now)) {
		t.Fatalf("the sender's own handover: verdict %d", v)
	}
	// Again: kept, nothing changes.
	if v := ks.take(s, network, &h, now); v != link.HandoverKept || ks.len() != 1 {
		t.Fatalf("a handover again: verdict %d", v)
	}
	// Another secret, or another end, under the same reference: the key
	// held stays.
	other := h
	other.Hand[0] ^= 1
	if v := ks.take(s, network, &other, now); v != link.HandoverConflict || !open(ks.find(s, h.KeyRef(), now)) {
		t.Fatalf("another secret for the period: verdict %d", v)
	}
	other = h
	other.NotAfter++
	if v := ks.take(s, network, &other, now); v != link.HandoverConflict || ks.len() != 1 {
		t.Fatalf("another end for the period: verdict %d", v)
	}
	// A period that has ended, and one that ends too far ahead.
	late := h
	late.Period, late.NotAfter = 2, uint32(now.Unix()) //nolint:gosec // a test time
	if v := ks.take(s, network, &late, now); v != link.HandoverLate {
		t.Fatalf("a period that ended: verdict %d", v)
	}
	far := h
	far.Period, far.NotAfter = 2, uint32(now.Add(2*MaxPeriod).Unix())+1 //nolint:gosec // a test time
	if v := ks.take(s, network, &far, now); v != link.HandoverBad {
		t.Fatalf("an end past two days: verdict %d", v)
	}
	far.NotAfter--
	if v := ks.take(s, network, &far, now); v != link.HandoverTaken {
		t.Fatalf("an end in two days: verdict %d", v)
	}
	// A key that is not a point is refused.
	var none [33]byte
	if v := ks.take(none, network, &h, now); v != link.HandoverBad {
		t.Fatalf("no sender: verdict %d", v)
	}
	if ks.dropped.Load() != 0 {
		t.Fatal("keys dropped")
	}

	// A key opens for the overlap after its period's end, and is destroyed
	// then.
	end := now.Add(time.Hour)
	if !open(ks.find(s, h.KeyRef(), end.Add(KeyOverlap))) || ks.find(s, h.KeyRef(), end.Add(KeyOverlap+time.Second)) != nil {
		t.Fatal("the overlap")
	}
	held := ks.find(s, h.KeyRef(), now)
	ks.sweep(end.Add(KeyOverlap))
	if ks.len() != 2 {
		t.Fatal("swept early")
	}
	ks.sweep(end.Add(KeyOverlap + time.Second))
	if ks.len() != 1 || ks.dropped.Load() != 1 || open(held) {
		t.Fatalf("after the overlap: %d keys, %d dropped", ks.len(), ks.dropped.Load())
	}
}

// At most eight keys are held for one sender: the one that ends first makes
// room, then the lowest key reference. Another sender's keys are untouched.
func TestSenderKeyBound(t *testing.T) {
	network := objfmt.TopicID("tm_site_keys")
	s, o := pubOf(0x53), pubOf(0x54)
	now := time.Unix(1_800_000_000, 0)
	hand := func(p uint32, end time.Duration) *record.Handover {
		h := &record.Handover{Period: p, NotAfter: uint32(now.Add(end).Unix())} //nolint:gosec // a test time
		h.Run[0], h.Hand[0] = 7, byte(p)
		return h
	}
	ks := newStore()
	ks.take(o, network, hand(1, time.Minute), now)
	// Period 3 ends first; 1 and 2 end together next.
	ends := map[uint32]time.Duration{1: 2 * time.Hour, 2: 2 * time.Hour, 3: time.Hour}
	for p := uint32(1); p <= MaxSenderKeys; p++ {
		end, ok := ends[p]
		if !ok {
			end = 3*time.Hour + time.Duration(p)*time.Minute
		}
		if v := ks.take(s, network, hand(p, end), now); v != link.HandoverTaken {
			t.Fatalf("period %d: verdict %d", p, v)
		}
	}
	if ks.len() != MaxSenderKeys+1 || ks.dropped.Load() != 0 {
		t.Fatalf("%d keys", ks.len())
	}
	has := func(pub [33]byte, p uint32) bool { return ks.find(pub, hand(p, 0).KeyRef(), now) != nil }
	for i, gone := range []uint32{3, 1, 2} {
		p := uint32(MaxSenderKeys + 1 + i) //nolint:gosec // a small count
		if v := ks.take(s, network, hand(p, 5*time.Hour), now); v != link.HandoverTaken {
			t.Fatalf("period %d: verdict %d", p, v)
		}
		if has(s, gone) || !has(s, p) || ks.len() != MaxSenderKeys+1 || ks.dropped.Load() != uint64(i+1) { //nolint:gosec // a small count
			t.Fatalf("key %d over the bound: period %d still held, or the count is %d", p, gone, ks.len())
		}
	}
	if !has(o, 1) {
		t.Fatal("another sender's key made room")
	}
	ks.forget(s)
	if ks.len() != 1 || !has(o, 1) {
		t.Fatal("forgetting one sender")
	}
}

// The schedule: the next period's secret is drawn at the lead time with the
// period length in force then, the step is at the period's end, and a clock
// that has lost the schedule starts a new run.
func TestSchedule(t *testing.T) {
	w, a, _, _, tab := three(t, "tm_site_sealed", false, 0x34)
	clk := &fake{}
	clk.ns.Store(time.Now().UnixNano())
	w.now, w.period = clk.now, 10*time.Minute
	n := w.network(a, tab, false)
	t.Cleanup(n.Close)
	t0 := clk.now()
	at := func(d time.Duration) *seal.TopicSender {
		t.Helper()
		n.send.mu.Lock()
		defer n.send.mu.Unlock()
		run, err := n.advance(t0.Add(d))
		if err != nil {
			t.Fatal(err)
		}
		return run
	}
	cur := func(r *seal.TopicSender) uint32 { p, _ := r.Current(nil); return p }
	next := func(r *seal.TopicSender) bool { _, ok := r.Next(nil); return ok }
	r1 := at(0)
	if cur(r1) != 1 || next(r1) || n.Counters.RunsStarted.Load() != 1 {
		t.Fatal("the first period")
	}
	if r := at(8*time.Minute - time.Second); r != r1 || next(r) {
		t.Fatal("drawn before the lead")
	}
	if r := at(8 * time.Minute); r != r1 || !next(r) || cur(r) != 1 {
		t.Fatal("not drawn at the lead")
	}
	// The period changes: the one already drawn keeps its length.
	n.period.Store(int64(4 * time.Minute))
	if r := at(10*time.Minute - time.Second); cur(r) != 1 {
		t.Fatal("stepped early")
	}
	if r := at(10 * time.Minute); r != r1 || cur(r) != 2 || next(r) {
		t.Fatal("no step at the period's end")
	}
	if n.send.end != t0.Add(20*time.Minute) {
		t.Fatalf("period 2 ends after %s: its length was not fixed when it was drawn", n.send.end.Sub(t0))
	}
	// A clock that goes back within the allowance changes nothing; further
	// back, and a new run starts.
	if r := at(10*time.Minute - link.Skew); r != r1 || cur(r) != 2 {
		t.Fatal("a clock back by a minute")
	}
	r2 := at(10*time.Minute - link.Skew - time.Second)
	if r2 == r1 || r2.Run() == r1.Run() || cur(r2) != 1 || n.Counters.RunsStarted.Load() != 2 {
		t.Fatal("a clock back by more started no new run")
	}
	if _, _, _, err := r1.Seal(record.Magic2, record.TypeIPPackets, make([]byte, 20)); !errors.Is(err, seal.ErrGone) {
		t.Fatalf("the old run still seals: %v", err)
	}
	// A clock two periods on: the schedule is lost, a new run.
	base := 10*time.Minute - link.Skew - time.Second
	if r := at(base + 8*time.Minute - time.Second); r != r2 || cur(r) != 2 {
		t.Fatal("a new run inside two periods")
	}
	r3 := at(base + 12*time.Minute)
	if r3 == r2 || cur(r3) != 1 || n.Counters.RunsStarted.Load() != 3 {
		t.Fatal("a clock two periods on started no new run")
	}
	// A count that wrapped seals nothing and ends the run.
	n.seq.Store(^uint64(0))
	clk.ns.Store(t0.Add(base + 12*time.Minute).UnixNano())
	if _, _, _, err := n.sealBody(make([]byte, 20)); !errors.Is(err, seal.ErrSeq) || n.send.run != nil {
		t.Fatalf("a wrapped count: %v", err)
	}
}

// A period longer than a day is refused: a period key would live too long.
func TestPeriodBound(t *testing.T) {
	if err := (Settings{SizeLimit: 1280, Period: MaxPeriod}).Check(0); err != nil {
		t.Fatal(err)
	}
	if err := (Settings{SizeLimit: 1280, Period: MaxPeriod + time.Second}).Check(0); !errors.Is(err, ErrConfig) {
		t.Fatalf("a period over a day: %v", err)
	}
	w, a, _, _, tab := three(t, "tm_site_sealed", false, 0x38)
	tb := tableFor(t, a, tab)
	_, err := New(Config{Topic: a.network, Wallet: a.w, Originator: orig, Identity: a.id, Table: tb, Period: MaxPeriod + time.Second,
		Verifier: w.verifier(a), Stamps: a.st, Device: a.dev, MTU: 1280, Address: mustAddr("2001:db8:a::2"), LinkListener: a.ll, DeliverListener: a.dl})
	if !errors.Is(err, ErrConfig) {
		t.Fatalf("a period over a day at the start: %v", err)
	}
}

// A network that does not use its topic (a name the plane cannot carry, and
// no carry name) takes no handover: it has no checker to open with and
// nothing that would destroy a key on schedule. One that comes is skipped
// and counted on the link.
func TestNoHandoverWithoutTopic(t *testing.T) {
	w, a, b1, _, tab := three(t, "tm_site_"+strings.Repeat("s", 64), false, 0x3c)
	tab.Grants, tab.Routes = tab.Grants[:2], tab.Routes[:2]
	sink := newCapture(t)
	w.carry = "lane_sealed"
	w.start(a, tab, false, sink.ln.Addr().String())
	w.carry = ""
	w.start(b1, tab, false)
	linked(t, a, b1)
	if a.n.chk == nil || b1.n.chk != nil {
		t.Fatal("the checkers")
	}
	wait(t, "a's handover", func() bool { return a.n.Counters.HandoversSent.Load() == 1 })
	wait(t, "the handover skipped", func() bool { return b1.n.Snapshot()["link_skipped"] == 1 })
	if s := b1.n.Snapshot(); b1.n.keys.len() != 0 || s["link_handovers"] != 0 {
		t.Fatalf("a network with no topic holds %d keys", b1.n.keys.len())
	}
}

// A party that takes the topic's batches and holds no grant in the network
// is handed nothing and opens nothing, whatever table it runs by itself.
func TestSealedNoGrant(t *testing.T) {
	w, a, b1, _, tab := three(t, "tm_site_sealed", false, 0x70)
	tab.Grants, tab.Routes = tab.Grants[:2], tab.Routes[:2]
	x := w.gateway(0x7f, "tm_site_sealed")
	net := objfmt.TopicID("tm_site_sealed")
	// The table x runs by names x too. Nobody else's does.
	own := *tab
	own.Grants = append(append([]grants.Grant{}, tab.Grants...), grantOf(net, x, "2001:db8:b::/48"))
	own.Routes = append(append([]grants.Route{}, tab.Routes...), routeOf(net, x, "b", "2001:db8:b::/64"))
	w.start(a, tab, false, b1.dl.Addr().String(), x.dl.Addr().String())
	w.start(b1, tab, false)
	w.start(x, &own, false)
	linked(t, a, b1)
	wait(t, "the handover to b1", func() bool { return holds(b1.n, a.id, 1) != nil })
	for i := range 3 {
		a.n.Out(udp("2001:db8:a::10", "ff15::97", uint16(i), 10))                                                               //nolint:gosec // a small count
		wait(t, "the group", func() bool { return b1.n.Counters.InDelivered.Load() == uint64(i+1) && noKey(x) == uint64(i+1) }) //nolint:gosec // a small count
	}
	if x.n.keys.len() != 0 || x.n.Counters.InDelivered.Load() != 0 || len(drain(x.dev)) != 0 {
		t.Fatal("a party with no grant opened a batch")
	}
	if a.n.Counters.HandoversSent.Load() != 1 || a.n.Snapshot()["link_handovers"] != 0 {
		t.Fatalf("a handed %d secrets", a.n.Counters.HandoversSent.Load())
	}
}

// One identity on two networks has two runs, and their keys differ: a batch
// of one network does not open under the key held for the other, and shown
// under the other network's name it is refused before its stamp.
func TestSealedTwoNetworks(t *testing.T) {
	wx, ax, bx, _, tabx := three(t, "tm_site_sealed_x", false, 0x74)
	wy, ay, by, _, taby := three(t, "tm_site_sealed_y", false, 0x74)
	if ax.id != ay.id || bx.id != by.id {
		t.Fatal("the identities differ")
	}
	for _, tab := range []*grants.Table{tabx, taby} {
		tab.Grants, tab.Routes = tab.Grants[:2], tab.Routes[:2]
	}
	capx, capy := newCapture(t), newCapture(t)
	wx.start(ax, tabx, false, capx.ln.Addr().String())
	wy.start(ay, taby, false, capy.ln.Addr().String())
	wx.start(bx, tabx, false)
	wy.start(by, taby, false)
	linked(t, ax, bx, ay, by)
	wait(t, "the handovers", func() bool { return holds(bx.n, ax.id, 1) != nil && holds(by.n, ay.id, 1) != nil })
	run := func(g *gw) [16]byte {
		g.n.send.mu.Lock()
		defer g.n.send.mu.Unlock()
		return g.n.send.run.Run()
	}
	kx, ky := holds(bx.n, ax.id, 1), holds(by.n, ay.id, 1)
	if run(ax) == run(ay) || kx.key.Equal(ky.key) {
		t.Fatal("one identity's two networks share a run or a key")
	}
	ax.n.Out(udp("2001:db8:a::10", "ff15::97", 1, 10))
	ay.n.Out(udp("2001:db8:a::10", "ff15::97", 1, 10))
	wait(t, "the captures", func() bool { return len(capx.records(t)) == 1 && len(capy.records(t)) == 1 })
	rx, ry := capx.records(t)[0], capy.records(t)[0]
	if !opens(t, kx, rx) || !opens(t, ky, ry) || opens(t, ky, rx) || opens(t, kx, ry) {
		t.Fatal("a batch of one network opens under the other's key")
	}
	// x's batch shown to the gateway on y, under y's name.
	_, payload, _, err := objfmt.DecodeBEEFDelivery(rx)
	if err != nil {
		t.Fatal(err)
	}
	by.n.Delivery(context.Background(), objfmt.EncodeBEEFDelivery(objfmt.TopicID("tm_site_sealed_y"), payload))
	if by.n.chk.Counters.Refused[fabric.WrongNet].Load() != 1 || by.n.Counters.InDelivered.Load() != 0 {
		t.Fatal("another network's batch was taken")
	}
	bx.n.Delivery(context.Background(), rx)
	if bx.n.Counters.InDelivered.Load() != 1 {
		t.Fatal("the stamp was used by the refusal on the other network")
	}
}

// In clear mode nothing is sealed, so no run is kept and nothing is handed.
// Back in sealed mode a new run starts.
func TestClearModeKeepsNoRun(t *testing.T) {
	w, a, b1, _, tab := three(t, "tm_site_sealed", true, 0x78)
	tab.Grants, tab.Routes = tab.Grants[:2], tab.Routes[:2]
	cap := newCapture(t)
	w.bars = true // the owner does not allow clear traffic: sealed
	w.start(a, tab, true, cap.ln.Addr().String())
	w.start(b1, tab, true)
	linked(t, a, b1)
	wait(t, "the first handover", func() bool { return holds(b1.n, a.id, 1) != nil })
	run := func() *seal.TopicSender {
		a.n.send.mu.Lock()
		defer a.n.send.mu.Unlock()
		return a.n.send.run
	}
	first := run()
	if first == nil {
		t.Fatal("no run in sealed mode")
	}
	id := first.Run()
	if err := a.n.Apply(Settings{SizeLimit: 1280, Period: time.Hour, ClearTopic: true}); err != nil {
		t.Fatal(err)
	}
	wait(t, "the run to end", func() bool { return run() == nil })
	if _, ok := first.Current(nil); ok {
		t.Fatal("the run was dropped and not destroyed")
	}
	a.n.Out(udp("2001:db8:a::10", "ff15::97", 1, 10))
	wait(t, "a clear batch", func() bool { return len(cap.records(t)) == 1 })
	if r, _ := batchOf(t, cap.records(t)[0]); r.Suite != record.SuiteNone || run() != nil {
		t.Fatalf("suite %d in clear mode", r.Suite)
	}
	sent := a.n.Counters.HandoversSent.Load()
	a.n.BarTopic()
	wait(t, "a new run", func() bool { r := run(); return r != nil && r.Run() != id })
	wait(t, "its handover", func() bool { return a.n.Counters.HandoversSent.Load() == sent+1 })
	if a.n.Counters.RunsStarted.Load() != 2 {
		t.Fatalf("%d runs", a.n.Counters.RunsStarted.Load())
	}
}

// The keys go when the network's run ends, and when it is closed: each on
// its own.
func TestKeysGoAtTheEnd(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_sealed", false, 0x7c)
	sink := newCapture(t)
	w.start(a, tab, false, sink.ln.Addr().String())
	w.start(b1, tab, false)
	wait(t, "the handover", func() bool { return holds(b1.n, a.id, 1) != nil })
	held := holds(b1.n, a.id, 1)
	a.n.send.mu.Lock()
	run := a.n.send.run
	a.n.send.mu.Unlock()
	// The run of each ends, and nothing is closed yet.
	a.stop()
	b1.stop()
	if _, ok := run.Current(nil); ok || a.n.send.run != nil {
		t.Fatal("a stopped network kept its run")
	}
	if b1.n.keys.len() != 0 || held.key.Equal(held.key) {
		t.Fatal("a stopped network kept a key")
	}
	// A network that never ran: Close destroys what it holds.
	b2.n = w.network(b2, tab, false, sink.ln.Addr().String())
	h := record.Handover{Period: 1, NotAfter: uint32(time.Now().Add(time.Hour).Unix())} //nolint:gosec // a test time
	h.Hand[0] = 1
	if v := b2.n.keys.take(a.id, b2.n.network, &h, time.Now()); v != link.HandoverTaken {
		t.Fatalf("verdict %d", v)
	}
	if _, _, _, err := b2.n.sealBody(make([]byte, 20)); err != nil {
		t.Fatal(err)
	}
	run, held = b2.n.send.run, holds(b2.n, a.id, 1)
	b2.n.Close()
	if _, ok := run.Current(nil); ok || b2.n.send.run != nil || b2.n.keys.len() != 0 || held.key.Equal(held.key) {
		t.Fatal("a closed network kept its run or a key")
	}
}

// A handover that cannot be signed or written is counted, and its peer is
// not tried again at every turn: the link waits an interval first.
func TestHandoverErrorWaits(t *testing.T) {
	w, a, b1, _, tab := three(t, "tm_site_sealed", false, 0x80)
	tab.Grants, tab.Routes = tab.Grants[:2], tab.Routes[:2]
	clk := &fake{}
	clk.ns.Store(time.Now().UnixNano())
	w.now = clk.now
	grp := &group{in: map[[33]byte]bool{a.id: true}}
	w.group = grp
	sink := newCapture(t)
	w.start(a, tab, false, sink.ln.Addr().String())
	w.group = nil
	w.start(b1, tab, false)
	linked(t, a, b1)
	time.Sleep(5 * sealEvery)
	a.st.mu.Lock()
	a.st.fail = errors.New("the wallet is away")
	a.st.mu.Unlock()
	grp.set(b1.id, true)
	wait(t, "the handover that fails", func() bool { return a.n.Counters.HandoverErrors.Load() == 1 })
	a.st.mu.Lock()
	a.st.fail = nil
	a.st.mu.Unlock()
	time.Sleep(10 * sealEvery)
	if a.n.Counters.HandoverErrors.Load() != 1 || a.n.Counters.HandoversSent.Load() != 0 || holds(b1.n, a.id, 1) != nil {
		t.Fatalf("%d errors and %d handed: the peer was tried again at once", a.n.Counters.HandoverErrors.Load(), a.n.Counters.HandoversSent.Load())
	}
	clk.add(link.DefaultProbe + time.Second)
	wait(t, "the handover an interval later", func() bool { return holds(b1.n, a.id, 1) != nil })
	if s := a.n.Snapshot(); s["handover_errors"] != 1 || s["handovers_sent"] != 1 {
		t.Fatalf("%d errors, %d handed", s["handover_errors"], s["handovers_sent"])
	}
}

// One seal turn judges this gateway and its peers by one reading of the
// group. The group changes right after a turn read it: the sender leaves
// and its peer joins. No state of the group has both in it, so no secret is
// handed, in that turn or after it.
//
// The test relies on the seal turn being the only reader of the group on
// gateway a: a sends and takes nothing here, so nothing else asks.
func TestSealTurnOneGroupView(t *testing.T) {
	w, a, b1, _, tab := three(t, "tm_site_sealed", false, 0x84)
	tab.Grants, tab.Routes = tab.Grants[:2], tab.Routes[:2]
	grp := &group{in: map[[33]byte]bool{a.id: true}}
	w.group = grp
	sink := newCapture(t)
	w.start(a, tab, false, sink.ln.Addr().String())
	w.group = nil
	w.start(b1, tab, false)
	linked(t, a, b1)
	for range 20 {
		read := make(chan struct{})
		grp.onRead(func() {
			grp.set(a.id, false)
			grp.set(b1.id, true)
			close(read)
		})
		select {
		case <-read:
		case <-time.After(10 * time.Second):
			t.Fatal("no seal turn read the group")
		}
		time.Sleep(3 * sealEvery)
		if a.n.Counters.HandoversSent.Load() != 0 || holds(b1.n, a.id, 1) != nil {
			t.Fatal("a turn that read the group twice handed a secret to a peer that was never in the group with its sender")
		}
		grp.set(b1.id, false)
		grp.set(a.id, true)
	}
}

// The group is read again before each peer's handovers. Both peers leave
// the group right after the first peer of a turn was judged: that one is
// handed, as the group stood when it was judged, and the second is handed
// nothing, though the view the turn began with still held it.
//
// As above, the seal turn is the only reader of the group on gateway a.
func TestSealTurnJudgesEachPeerAfresh(t *testing.T) {
	w, a, b1, b2, tab := three(t, "tm_site_sealed", false, 0x88)
	grp := &group{in: map[[33]byte]bool{b1.id: true, b2.id: true}}
	w.group = grp
	sink := newCapture(t)
	w.start(a, tab, false, sink.ln.Addr().String())
	w.group = nil
	w.start(b1, tab, false)
	w.start(b2, tab, false)
	linked(t, a, b1, b2)
	turns(t, grp, 2) // a is outside the group: its turns hand nothing
	if a.n.Counters.HandoversSent.Load() != 0 {
		t.Fatal("a sender outside the group handed a secret")
	}
	done := make(chan struct{})
	// A turn that finds a outside: a joins. The next turn's own reading
	// holds all three. The reading after it is the first peer's: both
	// peers leave once it is taken.
	grp.onRead(func() {
		grp.set(a.id, true)
		grp.onRead(func() {
			grp.onRead(func() {
				grp.set(b1.id, false)
				grp.set(b2.id, false)
				close(done)
			})
		})
	})
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("no seal turn read the group before a peer's handovers")
	}
	wait(t, "the first peer's handover", func() bool { return a.n.Counters.HandoversSent.Load() >= 1 })
	time.Sleep(10 * sealEvery)
	h1, h2 := holds(b1.n, a.id, 1) != nil, holds(b2.n, a.id, 1) != nil
	if h1 == h2 || a.n.Counters.HandoversSent.Load() != 1 {
		t.Fatalf("b1 handed %v, b2 handed %v, %d handovers: a peer that left during the turn was handed a secret", h1, h2, a.n.Counters.HandoversSent.Load())
	}
}
