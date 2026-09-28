package pubsink

import (
	"bytes"
	"strings"
	"testing"
)

func TestReportDetects(t *testing.T) {
	var send, recv bytes.Buffer
	_ = writeHeader(&send, logKindSend, "pubhost", testTopic)
	_ = writeHeader(&recv, logKindRecv, "sinkhost", testTopic)
	cid := func(seq uint64) [32]byte { var c [32]byte; c[0] = byte(seq); return c }
	for seq := uint64(1); seq <= 10; seq++ {
		n := 1
		if seq > 5 {
			n = 8
		}
		e := SendEntry{Pub: "aa", Seq: seq, CreatedUs: 1000 * seq, Packets: n, PacketBytes: 100 * n, ObjectBytes: 500, RecordBytes: 520,
			Encoding: EncodingV2, Trip: "packets", ContentID: cid(seq), Tree: "t"}
		send.WriteString(e.line())
	}
	// Arrival order: 1, 3, 2 (reordered), 3 again (duplicate), 5 with a
	// wrong content id, 6..9, 10 lost, 4 lost, and one stranger.
	arr := []uint64{1, 3, 2, 3, 5, 6, 7, 8, 9}
	for i, seq := range arr {
		n := 1
		if seq > 5 {
			n = 8
		}
		c := cid(seq)
		if seq == 5 {
			c[1] = 1
		}
		e := RecvEntry{Pub: "aa", Seq: seq, CreatedUs: 1000 * seq, ArrivalUs: 10_000 + 10*uint64(i), Packets: n, PacketBytes: 100 * n,
			ObjectBytes: 500, PayloadBytes: 520, Encoding: EncodingV2, ContentID: c, TopicOK: true, Verify: "ok", VerifyNs: 50_000}
		recv.WriteString(e.line())
	}
	stranger := RecvEntry{Pub: "bb", Seq: 1, ArrivalUs: 99_999, Verify: "skip", TopicOK: true}
	recv.WriteString(stranger.line())
	re := RecvErr{ArrivalUs: 1, PayloadBytes: 3, Reason: "bad thing happened"}
	recv.WriteString(re.line())

	rep, err := JoinReaders(&send, &recv)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Sent != 10 || rep.Received != 10 || rep.Matched != 8 || rep.Lost != 2 || rep.Duplicates != 1 || rep.Reordered != 1 ||
		rep.Unknown != 1 || rep.ContentMismatch != 1 || rep.RecvErrors != 1 || rep.VerifyOK != 9 || rep.VerifySkip != 1 {
		t.Fatalf("%+v", rep)
	}
	if len(rep.LostSeqs) != 2 || rep.LostSeqs[0] != 4 || rep.LostSeqs[1] != 10 {
		t.Fatalf("lost %v", rep.LostSeqs)
	}
	if rep.SameHost() {
		t.Fatal("two hosts reported as one")
	}
	if len(rep.Groups) != 2 || rep.Groups[0].Packets != 1 || rep.Groups[0].Lost != 1 || rep.Groups[1].Lost != 1 {
		t.Fatalf("groups %+v", rep.Groups)
	}
	if rep.VerifyUs.P50 != 50 {
		t.Fatalf("verify %+v", rep.VerifyUs)
	}
	var out bytes.Buffer
	_ = rep.Write(&out)
	for _, want := range []string{"CROSS-HOST RUN", "chrony", "Repair is not visible", "lost 2"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("report lacks %q:\n%s", want, out.String())
		}
	}
}

func TestPercentiles(t *testing.T) {
	v := make([]int64, 1000)
	for i := range v {
		v[i] = int64(1000 - i)
	}
	p := percentiles(v)
	if p.N != 1000 || p.Min != 1 || p.P50 != 500 || p.P90 != 900 || p.P99 != 990 || p.P999 != 999 || p.Max != 1000 {
		t.Fatalf("%+v", p)
	}
	if (percentiles(nil) != Percentiles{}) {
		t.Fatal("empty sample")
	}
	one := percentiles([]int64{7})
	if one.P50 != 7 || one.P999 != 7 {
		t.Fatalf("%+v", one)
	}
}

func TestParseLogsRefuses(t *testing.T) {
	for _, bad := range []string{
		"send seq=x\n",
		"recv pub=aa\n",
		"send novalue\n",
		"send " + strings.Repeat("a=b ", 2000) + "\n",
	} {
		if _, err := ParseLogs(strings.NewReader(bad)); err == nil {
			t.Fatalf("accepted %.40q", bad)
		}
	}
	l, err := ParseLogs(strings.NewReader("# something else\n\nfuture x=1\n"))
	if err != nil || len(l.Headers) != 0 {
		t.Fatal(err)
	}
}
