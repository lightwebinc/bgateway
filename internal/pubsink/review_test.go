package pubsink

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/spv"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/record"
)

// forgeProvenCarrier takes a genuine txid-only object, replaces the
// carrier's input signature with 72 zero bytes, and (when bump) attaches a
// Merkle proof to the carrier itself.
func forgeProvenCarrier(t *testing.T, obj []byte, bump bool) *transaction.Transaction {
	t.Helper()
	tx, _, err := carrier.DecodeBEEF(obj, carrier.MaxObjectOpen)
	if err != nil {
		t.Fatal(err)
	}
	s := &script.Script{}
	if err := s.AppendPushData(make([]byte, 72)); err != nil {
		t.Fatal(err)
	}
	tx.Inputs[0].UnlockingScript = s
	if bump {
		mp, _, err := lab.MerkleProof(*tx.TxID(), 4, 5000, lab.Rand(11))
		if err != nil {
			t.Fatal(err)
		}
		tx.MerklePath = mp
	}
	return tx
}

// TestVerifyRefusesProvenCarrier is the regression for the fail-open
// verifier: a carrier with a garbage signature and a Merkle proof of its own
// must never verify, in any BEEF form, against a cached tree.
func TestVerifyRefusesProvenCarrier(t *testing.T) {
	ctx := context.Background()
	chain := lab.NewChain(21, 10)
	pub := newTestPublisher(t, chain, nil, 4)
	src, _ := NewSyntheticSource(64)
	var objs [][]byte
	for i := 0; i < 2; i++ {
		s, err := pub.Build(ctx, &Batch{Packets: [][]byte{src.Next()}})
		if err != nil {
			t.Fatal(err)
		}
		objs = append(objs, s.Object)
	}
	// The sink's only verify mode: every root accepted.
	v, _ := NewSPVVerifier(&spv.GullibleHeadersClient{}, 0)
	if err := v.Verify(ctx, [32]byte{}, objs[0]); err != nil || v.Trees() != 1 {
		t.Fatalf("genuine atomic batch: %v (trees %d)", err, v.Trees())
	}

	// Control: garbage signature, no proof, V2: the script fails.
	ctrl := forgeProvenCarrier(t, objs[1], false)
	ctrlObj, err := carrier.BEEFTxidOnly(ctrl)
	if err != nil {
		t.Fatal(err)
	}
	if err := v.Verify(ctx, [32]byte{}, ctrlObj); !errors.Is(err, ErrScript) || VerifyReason(err) != ReasonScript {
		t.Fatalf("control: %v", err)
	}

	forged := forgeProvenCarrier(t, objs[1], true)
	// V1 BEEF (0100BEEF), the reviewer's construction.
	v1, err := forged.BEEF()
	if err != nil {
		t.Fatal(err)
	}
	if w, _ := objfmt.BEEFVersionWord(v1); w != objfmt.BEEFMarkerV1 {
		t.Fatalf("not V1: %#x", w)
	}
	if err := v.Verify(ctx, [32]byte{}, v1); err == nil || !errors.Is(err, ErrEncoding) {
		t.Fatalf("V1 forged carrier: %v", err)
	}
	// Atomic BEEF with the carrier's own BUMP.
	atomic, err := forged.AtomicBEEF(false)
	if err != nil {
		t.Fatal(err)
	}
	if err := v.Verify(ctx, [32]byte{}, atomic); !errors.Is(err, ErrCarrierProven) || VerifyReason(err) != ReasonCarrierProven {
		t.Fatalf("atomic forged carrier: %v", err)
	}
	// BEEF V2 with the carrier's own BUMP and the tree txid-only.
	b := transaction.NewBeefV2()
	b.MergeTxidOnly(forged.Inputs[0].SourceTXID)
	if _, err := b.MergeTransaction(forged); err != nil {
		t.Fatal(err)
	}
	v2, err := b.Bytes()
	if err != nil {
		t.Fatal(err)
	}
	if err := v.Verify(ctx, [32]byte{}, v2); err == nil {
		t.Fatal("V2 forged carrier verified")
	} else if !errors.Is(err, ErrCarrierProven) {
		t.Logf("V2 forged carrier refused before the proof check: %v", err)
	}

	// Through the sink: logged as a failure with its reason, never ok.
	var log bytes.Buffer
	sink, _ := NewSink(SinkConfig{Topics: []string{testTopic}, Verifier: v, Log: &log, Host: "h"})
	var stream []byte
	for _, o := range [][]byte{v1, atomic} {
		sub, err := carrier.Submission(testTopic, o, carrier.MaxObjectOpen)
		if err != nil {
			t.Fatal(err)
		}
		stream = append(stream, objfmt.EncodeBEEFDelivery(objfmt.TopicID(testTopic), sub)...)
	}
	if err := sink.ServeConn(ctx, bytes.NewReader(stream)); err != nil {
		t.Fatal(err)
	}
	if st := sink.Stats(); st.VerifyOK != 0 || st.VerifyFail != 2 {
		t.Fatalf("sink %+v", st)
	}
	l, err := ParseLogs(&log)
	if err != nil {
		t.Fatal(err)
	}
	if len(l.Recvs) != 2 || l.Recvs[0].VerifyReason != ReasonEncoding || l.Recvs[1].VerifyReason != ReasonCarrierProven {
		t.Fatalf("receive lines %+v", l.Recvs)
	}
}

// TestSeedsMakeUniqueTrees is the regression for runs that re-spend the
// same outpoints: different seeds mint different trees, and the report
// flags reuse when two runs shared a seed.
func TestSeedsMakeUniqueTrees(t *testing.T) {
	ctx := context.Background()
	run := func(seed, seqStart uint64) (*Publisher, string) {
		var log bytes.Buffer
		p, err := NewPublisher(ctx, PublisherConfig{
			Identity: lab.Key("same identity"), Topic: testTopic, Chain: lab.NewChain(1, 8),
			TreeOutputs: 4, Log: &log, Host: "h", Seed: seed, SeqStart: seqStart,
		})
		if err != nil {
			t.Fatal(err)
		}
		src, _ := NewSyntheticSource(64)
		for i := 0; i < 3; i++ {
			if _, err := p.Publish(ctx, &bytes.Buffer{}, &Batch{Packets: [][]byte{src.Next()}}); err != nil {
				t.Fatal(err)
			}
		}
		return p, log.String()
	}
	a, la := run(0, 1)
	b, lb := run(0, 100)
	if a.Seed() == 0 || a.Seed() == b.Seed() {
		t.Fatalf("seeds %d %d", a.Seed(), b.Seed())
	}
	if !strings.Contains(la, fmt.Sprintf("seed=%d", a.Seed())) || !strings.Contains(la, "# bgw-tree txid=") {
		t.Fatalf("send log lacks the seed or tree line:\n%s", la)
	}
	join := func(logs string) *Report {
		rep, err := JoinReaders(strings.NewReader(logs), strings.NewReader(""))
		if err != nil {
			t.Fatal(err)
		}
		return rep
	}
	if rep := join(la + lb); rep.OutpointReuse != 0 || rep.Sent != 6 {
		t.Fatalf("random seeds: reuse %d, sent %d", rep.OutpointReuse, rep.Sent)
	}
	_, lc := run(42, 1)
	_, ld := run(42, 100)
	rep := join(lc + ld)
	if rep.OutpointReuse != 3 || !hasWarning(rep, "double spends") {
		t.Fatalf("shared seed: reuse %d, warnings %v", rep.OutpointReuse, rep.Warnings)
	}
}

func hasWarning(r *Report, sub string) bool {
	for _, w := range r.Warnings {
		if strings.Contains(w, sub) {
			return true
		}
	}
	return false
}

// TestReportGroupsByConfiguredSize is the regression for the missing
// 64-packet row: a 64-packet phase at 1000 pps with a 50 ms wait closes
// every batch on wait near 50 packets; the report must keep one 64 row and
// say the size was not measured.
func TestReportGroupsByConfiguredSize(t *testing.T) {
	ctx := context.Background()
	var log bytes.Buffer
	pub, err := NewPublisher(ctx, PublisherConfig{Identity: lab.Key("g"), Topic: testTopic, Chain: lab.NewChain(2, 8), TreeOutputs: 64, Log: &log, Host: "h"})
	if err != nil {
		t.Fatal(err)
	}
	b, _ := NewBatcher(Policy{MaxPackets: 64, MaxBytes: MaxBatchBytes, MaxWait: 50 * time.Millisecond})
	src, _ := NewSyntheticSource(64)
	t0 := time.Unix(1_800_000_000, 0)
	var batches []*Batch
	for i := 0; i < 1000; i++ {
		now := t0.Add(time.Duration(i) * time.Millisecond)
		if bt, ok := b.Expire(now); ok {
			batches = append(batches, bt)
		}
		closed, err := b.Add(src.Next(), now)
		if err != nil {
			t.Fatal(err)
		}
		batches = append(batches, closed...)
	}
	if bt, err := b.Flush(t0.Add(time.Second)); err == nil {
		batches = append(batches, bt)
	}
	for _, bt := range batches {
		s, err := pub.Publish(ctx, &bytes.Buffer{}, bt)
		if err != nil {
			t.Fatal(err)
		}
		if s.Entry.MaxPackets != 64 {
			t.Fatalf("send entry max_packets %d", s.Entry.MaxPackets)
		}
	}
	rep, err := JoinReaders(strings.NewReader(log.String()), strings.NewReader(""))
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Groups) != 1 || rep.Groups[0].Packets != 64 || rep.Groups[0].Sent != len(batches) {
		t.Fatalf("groups %+v", rep.Groups)
	}
	g := rep.Groups[0]
	if g.Trips["wait"] < len(batches)-1 || g.Size.P50 > 51 || !hasWarning(rep, "64-packet phase") {
		t.Fatalf("group %+v warnings %v", g, rep.Warnings)
	}
	var out bytes.Buffer
	_ = rep.Write(&out)
	if !strings.Contains(out.String(), "was not measured") {
		t.Fatalf("report hides the wait trips:\n%s", out.String())
	}
}

// TestReportSeparatesRefused is the regression for verify failures hidden
// in the loss figures: txid-only batches that arrive before their tree's
// Atomic batch are refused as tree_miss, counted apart from delivered and
// verified, and left out of the verify cost.
func TestReportSeparatesRefused(t *testing.T) {
	ctx := context.Background()
	chain := lab.NewChain(13, 8)
	var sendLog, recvLog bytes.Buffer
	pub := newTestPublisher(t, chain, &sendLog, 8)
	src, _ := NewSyntheticSource(64)
	var subs [][]byte
	for i := 0; i < 4; i++ {
		s, err := pub.Publish(ctx, &bytes.Buffer{}, &Batch{Packets: [][]byte{src.Next()}, MaxPackets: 1})
		if err != nil {
			t.Fatal(err)
		}
		subs = append(subs, s.Submission)
	}
	v, _ := NewSPVVerifier(chain.Store, 0)
	// The synchronous path (no parking): a tree miss is refused at once.
	sink, _ := NewSink(SinkConfig{Topics: []string{testTopic}, Verifier: VerifierFunc(v.Verify), Log: &recvLog, Host: "h"})
	sendText := sendLog.String()
	var stream []byte
	for _, i := range []int{1, 2, 3, 0} { // the Atomic batch repaired late
		stream = append(stream, objfmt.EncodeBEEFDelivery(objfmt.TopicID(testTopic), subs[i])...)
	}
	if err := sink.ServeConn(ctx, bytes.NewReader(stream)); err != nil {
		t.Fatal(err)
	}
	rep, err := JoinReaders(&sendLog, &recvLog)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Lost != 0 || rep.Matched != 4 || rep.Verified != 1 || rep.Refused != 3 || rep.VerifyReasons[ReasonTreeMiss] != 3 {
		t.Fatalf("report %+v", rep)
	}
	if rep.VerifyUs.N != 1 || !hasWarning(rep, "tree_miss") {
		t.Fatalf("verify cost n=%d, warnings %v", rep.VerifyUs.N, rep.Warnings)
	}
	var out bytes.Buffer
	_ = rep.Write(&out)
	for _, want := range []string{"lost or refused 3", "tree_miss 3", "passed verifies only, n=1"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("report lacks %q:\n%s", want, out.String())
		}
	}
	if strings.Contains(out.String(), "parked for their tree") {
		t.Fatal("an unparked run reports parking")
	}

	// The same stream through the parking path: the three txid-only
	// batches wait, the late Atomic batch releases them, none is refused.
	pv, _ := NewSPVVerifier(chain.Store, 0)
	var parkedLog bytes.Buffer
	psink, _ := NewSink(SinkConfig{Topics: []string{testTopic}, Verifier: pv, Log: &parkedLog, Host: "h"})
	if err := psink.ServeConn(ctx, bytes.NewReader(stream)); err != nil {
		t.Fatal(err)
	}
	sendLog.Reset()
	for _, l := range strings.SplitAfter(sendText, "\n") {
		sendLog.WriteString(l)
	}
	rep, err = JoinReaders(&sendLog, &parkedLog)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Verified != 4 || rep.Refused != 0 || rep.VerifyReasons[ReasonTreeMiss] != 0 || rep.Parked != 3 || rep.ParkedVerified != 3 || rep.ParkWait.N != 3 {
		t.Fatalf("parked report %+v", rep)
	}
	out.Reset()
	_ = rep.Write(&out)
	if !strings.Contains(out.String(), "parked for their tree 3: verified after the wait 3, refused after the wait 0, expired as tree_miss 0, park_full 0") {
		t.Fatalf("parked report text:\n%s", out.String())
	}
	if st := pv.ParkStats(); st.Parked != 3 || st.ReleasedVerified != 3 {
		t.Fatalf("park stats %+v", st)
	}
}

// TestSourceDelayAndRate is the regression for a missed offered rate: the
// batch carries its oldest packet's generation time into source_us, and a
// phase line whose achieved rate falls short is reported.
func TestSourceDelayAndRate(t *testing.T) {
	ctx := context.Background()
	var log bytes.Buffer
	now := time.Unix(1_800_000_000, 0)
	pub, err := NewPublisher(ctx, PublisherConfig{Identity: lab.Key("r"), Topic: testTopic, Chain: lab.NewChain(4, 8), TreeOutputs: 8, Log: &log, Host: "h",
		Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	b, _ := NewBatcher(Policy{MaxPackets: 1, MaxBytes: MaxBatchBytes, MaxWait: time.Second})
	src, _ := NewSyntheticSource(64)
	closed, err := b.AddAt(src.Next(), now.Add(-30*time.Millisecond), now.Add(-time.Millisecond))
	if err != nil || len(closed) != 1 {
		t.Fatal(err)
	}
	if !closed[0].Source.Equal(now.Add(-30 * time.Millisecond)) {
		t.Fatalf("source %v", closed[0].Source)
	}
	s, err := pub.Publish(ctx, &bytes.Buffer{}, closed[0])
	if err != nil {
		t.Fatal(err)
	}
	if s.Entry.SourceUs != 30_000 {
		t.Fatalf("source_us %d", s.Entry.SourceUs)
	}
	if err := pub.LogPhase(PhaseEntry{MaxPackets: 1, OfferedPPS: 20000, Packets: 10000, ElapsedUs: 6_154_000, AchievedPPS: 1625, MaxLagUs: 5_600_000}); err != nil {
		t.Fatal(err)
	}
	rep, err := JoinReaders(strings.NewReader(log.String()), strings.NewReader(""))
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Phases) != 1 || rep.Phases[0].AchievedPPS != 1625 || rep.Groups[0].Source.Max != 30_000 || !hasWarning(rep, "achieved 1625 pps of 20000") {
		t.Fatalf("phases %+v groups %+v warnings %v", rep.Phases, rep.Groups, rep.Warnings)
	}
	// Older send lines without the new fields still parse.
	old := "send pub=aa seq=1 created_us=1 packets=1 packet_bytes=1 object_bytes=1 record_bytes=1 encoding=v2 window_us=0 queue_us=0 trip=packets content_id=" +
		strings.Repeat("00", 32) + " tree=t vout=0\n"
	if l, err := ParseLogs(strings.NewReader(old)); err != nil || l.Sends[0].MaxPackets != 0 {
		t.Fatalf("old line: %v", err)
	}
}

// TestFitsRefusesLargeTree is the regression for MaxLabTreeOutputs: a tree
// too large for a full first batch is refused at startup by Fits, and the
// bound Fits uses covers a real worst-case first batch.
func TestFitsRefusesLargeTree(t *testing.T) {
	ctx := context.Background()
	pol := Policy{MaxPackets: record.MaxPackets, MaxBytes: MaxBatchBytes, MaxWait: time.Millisecond}
	big, err := NewPublisher(ctx, PublisherConfig{Identity: lab.Key("f"), Topic: testTopic, Chain: lab.NewChain(6, lab.MaxDepth), TreeOutputs: MaxLabTreeOutputs, Host: "h"})
	if err != nil {
		t.Fatal(err)
	}
	if err := big.Fits(pol); !errors.Is(err, ErrObject) {
		t.Fatalf("4096-output tree fits: %v", err)
	}
	ok, err := NewPublisher(ctx, PublisherConfig{Identity: lab.Key("f"), Topic: testTopic, Chain: lab.NewChain(6, lab.MaxDepth), TreeOutputs: 1024, Host: "h"})
	if err != nil {
		t.Fatal(err)
	}
	if err := ok.Fits(pol); err != nil {
		t.Fatalf("1024-output tree: %v", err)
	}
	// A real first batch at the byte bound: 9000-byte packets.
	src, _ := NewSyntheticSource(9000)
	bt := &Batch{}
	for bt.Bytes+9000 <= MaxBatchBytes {
		bt.Packets = append(bt.Packets, src.Next())
		bt.Bytes += 9000
	}
	s, err := ok.Build(ctx, bt)
	if err != nil {
		t.Fatal(err)
	}
	if s.Entry.Encoding != EncodingAtomic || len(s.Object) > ok.WorstObject(pol) {
		t.Fatalf("%s object of %d bytes, bound %d", s.Entry.Encoding, len(s.Object), ok.WorstObject(pol))
	}
}
