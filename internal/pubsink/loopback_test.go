package pubsink

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/spv"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/record"
)

const testTopic = "tm_bgw_lab"

// lockedBuffer is a bytes.Buffer safe for the sink's goroutines.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func newTestPublisher(t *testing.T, chain *lab.Chain, log io.Writer, m int) *Publisher {
	t.Helper()
	p, err := NewPublisher(context.Background(), PublisherConfig{
		Identity:    lab.Key("pubsink test publisher"),
		Topic:       testTopic,
		Chain:       chain,
		TreeOutputs: m,
		Log:         log,
		Host:        "loopback",
	})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// TestLoopback runs the whole harness over loopback TCP: publisher to a fake
// ingress, the ingress relays each submission record to the sink as the
// delivery record the plane would write, the sink verifies and logs, and
// the joined report shows every batch arrived once, in order, intact.
func TestLoopback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	chain := lab.NewChain(7, lab.DefaultDepth)

	var sendLog bytes.Buffer
	recvLog := &lockedBuffer{}
	errLog := &lockedBuffer{}
	ver, err := NewSPVVerifier(chain.Store, 0)
	if err != nil {
		t.Fatal(err)
	}
	sink, err := NewSink(SinkConfig{Topics: []string{testTopic}, Verifier: ver, Log: recvLog, Errors: errLog, Host: "loopback"})
	if err != nil {
		t.Fatal(err)
	}
	sinkLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- sink.Serve(ctx, sinkLn) }()

	// The fake ingress: one publisher connection, relayed to one lane
	// connection into the sink.
	ingLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	relayed := make(chan int, 1)
	relayErr := make(chan error, 1)
	go func() {
		in, err := ingLn.Accept()
		if err != nil {
			relayErr <- err
			return
		}
		defer in.Close()
		lane, err := net.Dial("tcp", sinkLn.Addr().String())
		if err != nil {
			relayErr <- err
			return
		}
		defer lane.Close()
		n, err := Relay(in, lane, 0)
		relayed <- n
		relayErr <- err
	}()

	pub := newTestPublisher(t, chain, &sendLog, 16)
	conn, err := net.Dial("tcp", ingLn.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	src, _ := NewSyntheticSource(1280)
	phases := []struct{ size, batches int }{{1, 40}, {8, 20}, {64, 5}}
	total := 0
	for _, ph := range phases {
		b, err := NewBatcher(Policy{MaxPackets: ph.size, MaxBytes: MaxBatchBytes, MaxWait: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < ph.size*ph.batches; i++ {
			closed, err := b.Add(src.Next(), time.Now())
			if err != nil {
				t.Fatal(err)
			}
			for _, bt := range closed {
				if _, err := pub.Publish(ctx, conn, bt); err != nil {
					t.Fatal(err)
				}
				total++
			}
		}
	}
	_ = conn.Close()
	if n := <-relayed; n != total {
		t.Fatalf("relayed %d of %d", n, total)
	}
	if err := <-relayErr; err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for sink.Stats().Batches < uint64(total) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-serveDone; err != nil {
		t.Fatal(err)
	}
	st := sink.Stats()
	if st.Batches != uint64(total) || st.ParseErrors != 0 || st.FramingDrops != 0 || st.VerifyFail != 0 || st.VerifyOK != uint64(total) {
		t.Fatalf("sink stats %+v, want %d batches all verified; errors:\n%s", st, total, errLog.String())
	}

	rep, err := JoinReaders(strings.NewReader(sendLog.String()), strings.NewReader(recvLog.String()))
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := rep.Write(&out); err != nil {
		t.Fatal(err)
	}
	t.Logf("\n%s", out.String())
	if rep.Sent != total || rep.Matched != total || rep.Lost != 0 || rep.Duplicates != 0 || rep.Reordered != 0 ||
		rep.Unknown != 0 || rep.ContentMismatch != 0 || rep.TopicMismatch != 0 || rep.RecvErrors != 0 || rep.VerifyOK != total {
		t.Fatalf("report: %+v", rep)
	}
	if !rep.SameHost() || !strings.Contains(out.String(), "SAME-HOST RUN") || !strings.Contains(out.String(), "chrony") {
		t.Fatal("report does not state the clock caveat for a same-host run")
	}
	if len(rep.Groups) != len(phases) {
		t.Fatalf("groups %+v", rep.Groups)
	}
	trees := 0
	for i, ph := range phases {
		g := rep.Groups[i]
		if g.Packets != ph.size || g.Sent != ph.batches || g.Received != ph.batches || g.Lost != 0 {
			t.Fatalf("group %d: %+v", i, g)
		}
		trees += g.Atomic
	}
	// 65 batches over 16-output trees: five trees used, each first batch atomic.
	if trees != 5 || pub.Trees() < 5 || ver.Trees() != 5 {
		t.Fatalf("atomic batches %d, trees minted %d, cached %d", trees, pub.Trees(), ver.Trees())
	}
}

// TestPublisherObjects checks the carrier forms: atomic first per tree, V2
// after, ContentID over the submission record, seq strictly increasing,
// packets intact through the batch record.
func TestPublisherObjects(t *testing.T) {
	ctx := context.Background()
	chain := lab.NewChain(3, 12)
	var log bytes.Buffer
	pub := newTestPublisher(t, chain, &log, 2)
	src, _ := NewSyntheticSource(512)
	var sent []*Sent
	for i := 0; i < 5; i++ {
		bt := &Batch{Packets: [][]byte{src.Next(), src.Next()}, Trip: TripFlush}
		var w bytes.Buffer
		s, err := pub.Publish(ctx, &w, bt)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(w.Bytes(), s.Submission) {
			t.Fatal("wrote something other than the submission record")
		}
		sent = append(sent, s)
	}
	wantEnc := []string{EncodingAtomic, EncodingV2, EncodingAtomic, EncodingV2, EncodingAtomic}
	for i, s := range sent {
		e := s.Entry
		if e.Encoding != wantEnc[i] || encodingOf(s.Object) != wantEnc[i] {
			t.Fatalf("batch %d: encoding %s", i, e.Encoding)
		}
		if e.Seq != uint64(i+1) || e.Packets != 2 || e.PacketBytes != 1024 {
			t.Fatalf("batch %d: %+v", i, e)
		}
		if e.ContentID != objfmt.ContentID(s.Submission) {
			t.Fatal("content id is not over the submission record")
		}
		r, n, err := objfmt.DecodeBEEFRecord(s.Submission)
		if err != nil || n != len(s.Submission) || len(r.Topics) != 1 || r.Topics[0] != testTopic || !bytes.Equal(r.Object, s.Object) {
			t.Fatalf("batch %d: submission record %v", i, err)
		}
		tx, _, err := carrier.DecodeBEEF(s.Object, carrier.MaxObjectOpen)
		if err != nil {
			t.Fatal(err)
		}
		pc, err := carrier.ParseCarrier(tx)
		if err != nil {
			t.Fatal(err)
		}
		rec, err := record.Decode(pc.Record)
		if err != nil || rec.Seq != e.Seq || rec.Created != e.CreatedUs || rec.Mode != record.ModeStripEmit || len(rec.Packets) != 2 {
			t.Fatalf("batch %d: record %v", i, err)
		}
		for _, p := range rec.Packets {
			if err := CheckUDP6(p); err != nil {
				t.Fatal(err)
			}
		}
	}
	lines := strings.Count(log.String(), "\nsend ")
	if lines != 5 {
		t.Fatalf("%d send lines", lines)
	}
}

func TestSPVVerifier(t *testing.T) {
	ctx := context.Background()
	chain := lab.NewChain(5, 10)
	pub := newTestPublisher(t, chain, nil, 4)
	src, _ := NewSyntheticSource(64)
	var objs [][]byte
	for i := 0; i < 3; i++ {
		s, err := pub.Build(ctx, &Batch{Packets: [][]byte{src.Next()}})
		if err != nil {
			t.Fatal(err)
		}
		objs = append(objs, s.Object)
	}
	if _, err := NewSPVVerifier(nil, 0); !errors.Is(err, ErrTracker) {
		t.Fatal("nil tracker accepted")
	}
	v, _ := NewSPVVerifier(chain.Store, 0)
	// A txid-only carrier before its tree was seen is a cache miss.
	if err := v.Verify(ctx, [32]byte{}, objs[1]); !errors.Is(err, ErrTreeMiss) {
		t.Fatalf("miss: %v", err)
	}
	for i, o := range objs {
		if err := v.Verify(ctx, [32]byte{}, o); err != nil {
			t.Fatalf("object %d: %v", i, err)
		}
	}
	// A tree whose root the tracker does not know is refused and not cached.
	other, _ := NewSPVVerifier(lab.NewHeaderStore(), 0)
	if err := other.Verify(ctx, [32]byte{}, objs[0]); !errors.Is(err, ErrVerify) || other.Trees() != 0 {
		t.Fatalf("unknown root: %v, cached %d", err, other.Trees())
	}
	// With a gullible tracker the same object verifies: signatures and path
	// are checked, roots are not.
	g, _ := NewSPVVerifier(&spv.GullibleHeadersClient{}, 0)
	if err := g.Verify(ctx, [32]byte{}, objs[0]); err != nil {
		t.Fatal(err)
	}
	// A flipped byte in the record breaks the signature.
	bad := bytes.Clone(objs[2])
	bad[len(bad)-40] ^= 0x01
	if err := v.Verify(ctx, [32]byte{}, bad); err == nil {
		t.Fatal("tampered carrier verified")
	}
}
