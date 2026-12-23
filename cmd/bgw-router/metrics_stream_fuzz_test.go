package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"strings"
	"testing"

	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/fabric"
	"github.com/lightwebinc/bgateway/internal/lab"
)

// FuzzReadStream is the stream-framing fuzz for the TCP delivery-record
// reader: arbitrary bytes as one delivery stream into a fresh router. (It
// lives in a metrics-prefixed file because that is the lane that owns new
// files here; it also checks the meter against the plain counters.)
//
// Invariants: nothing panics; the stream's bytes held in flight are all
// released when ReadStream returns; no more records are handled than whole
// minimal records fit; a stream that is exactly a sequence of whole records
// ends cleanly; the intake recovers no panic; every packet the router
// emitted is metered as forwarded under exactly one publisher label; and the
// metrics exposition stays well formed with no series written twice.
func FuzzReadStream(f *testing.F) {
	a := newPubWith(f, nil, 0x75, 8)
	b := newPubWith(f, a, 0x76, 4)
	pol := meterPolicy(f, a, b)
	hs, err := lab.LoadHeaders(a.headersFile(f))
	if err != nil {
		f.Fatal(err)
	}
	pkt := udp6("[2001:db8:1::10]:4000", "[2001:db8:2::20]:5000", 64, "fuzz")
	grp := udp6("[2001:db8:1::11]:4001", "[ff3e::1]:5000", 64, "group")
	ssh := udp6("[2001:db8:1::12]:4002", "[2001:db8:2::21]:22", 64, "ssh")
	r1 := a.delivery(f, 0, 1, true, pkt, grp)
	r2 := a.delivery(f, 1, 2, false, pkt, ssh)
	r3 := b.delivery(f, 0, 1, true, grp)
	r4 := a.forged(f, 2, 3, pkt)
	whole := bytes.Join([][]byte{r1, r2, r2, r3, r4}, nil)
	f.Add(whole)
	f.Add(r1)
	f.Add(append(append([]byte{}, r1...), r2[:len(r2)/2]...))
	f.Add(r1[:36])
	f.Add(make([]byte, 36))
	huge := make([]byte, 36)
	binary.BigEndian.PutUint32(huge[32:], 0xffffffff)
	f.Add(huge)
	one := make([]byte, 37)
	binary.BigEndian.PutUint32(one[32:], 1)
	f.Add(one)
	f.Add(append(bytes.Repeat(one, 3), r1...))

	f.Fuzz(func(t *testing.T, data []byte) {
		r := meterRouterWith(t, hs, pol, 1)
		err := r.ReadStream(context.Background(), bytes.NewReader(data))
		if got := r.inFlight.Load(); got != 0 {
			t.Fatalf("%d bytes still held in flight", got)
		}
		if n := r.records.Load(); n > uint64(len(data)/(objfmt.BEEFDeliveryHeaderSize+1)) {
			t.Fatalf("%d records handled from %d bytes", n, len(data))
		}
		if r.in.refused[fabric.OK].Load() != 0 {
			t.Fatal("refusal counted with no reason")
		}
		if isWholeRecords(data) && err != nil {
			t.Fatalf("whole records refused as a stream: %v", err)
		}
		all, _ := r.meter.snapshot()
		var fwd uint64
		for _, s := range all {
			for _, v := range s.fwdP {
				fwd += v
			}
		}
		if fwd != r.emitted.Load() {
			t.Fatalf("meter forwarded %d packets, router emitted %d", fwd, r.emitted.Load())
		}
		text := metricsText(r)
		if strings.Contains(text, `reason="panic"} 1`) {
			t.Fatal("panic recovered in the intake")
		}
		checkExposition(t, text)
	})
}

// isWholeRecords reports whether data is a sequence of whole delivery
// records whose declared lengths the router admits.
func isWholeRecords(data []byte) bool {
	for len(data) > 0 {
		if len(data) < objfmt.BEEFDeliveryHeaderSize {
			return false
		}
		n := int(binary.BigEndian.Uint32(data[32:36]))
		if n == 0 || n > objfmt.BEEFRecordMaxEnvelope+(1<<20) || len(data) < objfmt.BEEFDeliveryHeaderSize+n {
			return false
		}
		data = data[objfmt.BEEFDeliveryHeaderSize+n:]
	}
	return true
}
