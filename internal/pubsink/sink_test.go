package pubsink

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/lab"
)

func deliveries(t *testing.T, n int) (subs [][]byte, stream []byte) {
	t.Helper()
	pub := newTestPublisher(t, lab.NewChain(9, 8), nil, 8)
	src, _ := NewSyntheticSource(64)
	for i := 0; i < n; i++ {
		s, err := pub.Build(context.Background(), &Batch{Packets: [][]byte{src.Next(), src.Next()}})
		if err != nil {
			t.Fatal(err)
		}
		subs = append(subs, s.Submission)
		stream = append(stream, objfmt.EncodeBEEFDelivery(objfmt.TopicID(testTopic), s.Submission)...)
	}
	return subs, stream
}

func TestSinkBadPayloadContinues(t *testing.T) {
	subs, _ := deliveries(t, 2)
	var stream []byte
	stream = append(stream, objfmt.EncodeBEEFDelivery(objfmt.TopicID(testTopic), subs[0])...)
	// Frames correctly, but the object is not BEEF.
	stream = append(stream, objfmt.EncodeBEEFDelivery(objfmt.TopicID(testTopic), []byte("not a beef object"))...)
	// A submission record whose object is a BEEF marker and garbage.
	junk, _ := objfmt.EncodeBEEFRecord([]string{testTopic}, append([]byte{0x02, 0x00, 0xbe, 0xef}, make([]byte, 40)...))
	stream = append(stream, objfmt.EncodeBEEFDelivery(objfmt.TopicID(testTopic), junk)...)
	// Delivered under a TopicID the consumer did not elect.
	stream = append(stream, objfmt.EncodeBEEFDelivery(objfmt.TopicID("tm_other"), subs[1])...)

	var log bytes.Buffer
	s, _ := NewSink(SinkConfig{Topics: []string{testTopic}, Log: &log, Host: "h"})
	if err := s.ServeConn(context.Background(), bytes.NewReader(stream)); err != nil {
		t.Fatal(err)
	}
	st := s.Stats()
	if st.Records != 4 || st.Batches != 2 || st.ParseErrors != 2 {
		t.Fatalf("%+v", st)
	}
	l, err := ParseLogs(&log)
	if err != nil {
		t.Fatal(err)
	}
	if len(l.Recvs) != 2 || len(l.Errs) != 2 || !l.Recvs[0].TopicOK || l.Recvs[1].TopicOK || l.Recvs[0].Verify != "skip" {
		t.Fatalf("%+v", l)
	}
	if l.Recvs[0].ContentID != objfmt.ContentID(subs[0]) || l.Recvs[0].Packets != 2 || l.Recvs[0].PacketBytes != 128 {
		t.Fatalf("%+v", l.Recvs[0])
	}
}

func TestSinkFraming(t *testing.T) {
	var hdr [36]byte
	for _, n := range []uint32{0, uint32(carrier.MaxObjectOpen) + objfmt.BEEFRecordMaxEnvelope + 1, 0xffffffff} {
		binary.BigEndian.PutUint32(hdr[32:], n)
		s, _ := NewSink(SinkConfig{})
		err := s.ServeConn(context.Background(), bytes.NewReader(hdr[:]))
		if !errors.Is(err, ErrFraming) || s.Stats().FramingDrops != 1 {
			t.Fatalf("length %d: %v", n, err)
		}
	}
	// A declared length that fits the bound but never arrives: no panic, an
	// unexpected EOF.
	binary.BigEndian.PutUint32(hdr[32:], 1000)
	s, _ := NewSink(SinkConfig{})
	if err := s.ServeConn(context.Background(), bytes.NewReader(append(hdr[:], 1, 2, 3))); err == nil {
		t.Fatal("short payload accepted")
	}
}

// TestSinkGarbage throws random and mutated streams at the sink: it must
// never panic and never allocate past its bound.
func TestSinkGarbage(t *testing.T) {
	_, good := deliveries(t, 3)
	rng := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < 300; i++ {
		var in []byte
		if i%2 == 0 {
			in = bytes.Clone(good)
			for j := 0; j < 1+rng.IntN(8); j++ {
				in[rng.IntN(len(in))] ^= byte(1 + rng.IntN(255))
			}
		} else {
			in = make([]byte, rng.IntN(2000))
			for j := range in {
				in[j] = byte(rng.Uint32())
			}
		}
		s, _ := NewSink(SinkConfig{Idle: time.Second})
		_ = s.ServeConn(context.Background(), bytes.NewReader(in))
		if s.Stats().Panics != 0 {
			t.Fatalf("case %d: panic", i)
		}
	}
}

func TestRelayBounds(t *testing.T) {
	subs, _ := deliveries(t, 2)
	in := append(bytes.Clone(subs[0]), subs[1]...)
	var out bytes.Buffer
	n, err := Relay(bytes.NewReader(in), &out, 0)
	if err != nil || n != 2 {
		t.Fatal(n, err)
	}
	want := append(objfmt.EncodeBEEFDelivery(objfmt.TopicID(testTopic), subs[0]), objfmt.EncodeBEEFDelivery(objfmt.TopicID(testTopic), subs[1])...)
	if !bytes.Equal(out.Bytes(), want) {
		t.Fatal("relay output differs from the delivery records")
	}
	// Object length past the limit.
	big := bytes.Clone(subs[0])
	off := 4 + 1 + len(testTopic)
	binary.BigEndian.PutUint32(big[off:], 2<<20)
	if _, err := Relay(bytes.NewReader(big), &out, 0); !errors.Is(err, ErrFraming) {
		t.Fatal(err)
	}
	// Not a record.
	if _, err := Relay(strings.NewReader("GET / HTTP/1.1\r\n"), &out, 0); !errors.Is(err, ErrFraming) {
		t.Fatal(err)
	}
}
