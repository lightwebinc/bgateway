package flowtap

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// clock is a settable clock.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) set(t time.Time) {
	c.mu.Lock()
	c.t = t
	c.mu.Unlock()
}

var t0 = time.Date(2026, 12, 23, 0, 0, 0, 0, time.UTC)

func key(b byte) [33]byte {
	var k [33]byte
	k[0] = 2
	k[1] = b
	return k
}

// The encoder writes bflow's golden flow5-v1 leaf byte for byte. The golden
// is bflow's internal/leaf/testdata/flow5-v1.json, copied: bgateway does
// not import bflow, and bflow's leaf package is internal to it.
func TestGolden(t *testing.T) {
	want, err := os.ReadFile(filepath.Join("testdata", "bflow-flow5-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	f := Flow5{BytesAB: 1000, BytesABCumulative: 5000, BytesBA: 200, BytesBACumulative: 900, Dport: 443, Dst: "2001:db8::b:1",
		FirstSeen: 1790553600, LastSeen: 1790553660, Link: "link-a", PacketsAB: 10, PacketsABCumulative: 50, PacketsBA: 2,
		PacketsBACumulative: 9, Proto: 6, Sport: 40000, Src: "::ffff:192.0.2.1"}
	if got := append(f.Encode(), '\n'); !bytes.Equal(got, want) {
		t.Fatalf("flow5-v1 encoding differs from bflow's golden:\n got %s\nwant %s", got, want)
	}
	// Every key appears once, in byte order, and the document is JSON.
	var m map[string]any
	if err := json.Unmarshal(want, &m); err != nil || len(m) != 17 {
		t.Fatalf("golden: %v, %d members", err, len(m))
	}
}

// Strings escape as bflow's canonical JSON does.
func TestCanonString(t *testing.T) {
	var b bytes.Buffer
	canonString(&b, "a\"b\\c\x01\x1f<>&\u00e9")
	if got := b.String(); got != `"a\"b\\c\u0001\u001f<>&`+"\u00e9"+`"` {
		t.Fatalf("got %s", got)
	}
}

// A link id is the same at both ends, differs by direction and network,
// and is a valid bflow subject (1 to 128 bytes of printable ASCII).
func TestLinkID(t *testing.T) {
	var n1, n2 [32]byte
	n2[0] = 1
	a, b := key(1), key(2)
	ab, ba := LinkID(n1, a, b), LinkID(n1, b, a)
	if ab == ba || ab != LinkID(n1, a, b) || ab == LinkID(n2, a, b) {
		t.Fatalf("ids: %s %s", ab, ba)
	}
	if len(ab) != 36 || !strings.HasPrefix(ab, "bgw-") {
		t.Fatalf("id %q", ab)
	}
	for _, c := range []byte(ab) {
		if c < 0x21 || c > 0x7e {
			t.Fatalf("id %q has byte %x", ab, c)
		}
	}
}

func get(t *testing.T, h http.Handler, path string) (*httptest.ResponseRecorder, []byte) {
	t.Helper()
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, path, nil))
	b, _ := io.ReadAll(rr.Body)
	return rr, b
}

type tapDoc struct {
	Cursor  uint64 `json:"cursor"`
	Epoch   uint64 `json:"epoch"`
	Records []struct {
		Leaves      []json.RawMessage `json:"leaves"`
		PeriodEnd   string            `json:"period_end"`
		PeriodStart string            `json:"period_start"`
		Seq         uint64            `json:"seq"`
	} `json:"records"`
	V uint64 `json:"v"`
}

type leafDoc struct {
	BytesAB             uint64 `json:"bytes_ab"`
	BytesABCumulative   uint64 `json:"bytes_ab_cumulative"`
	BytesBA             uint64 `json:"bytes_ba"`
	BytesBACumulative   uint64 `json:"bytes_ba_cumulative"`
	Dport               uint16 `json:"dport"`
	Dst                 string `json:"dst"`
	FirstSeen           uint64 `json:"first_seen"`
	LastSeen            uint64 `json:"last_seen"`
	Link                string `json:"link"`
	PacketsAB           uint64 `json:"packets_ab"`
	PacketsABCumulative uint64 `json:"packets_ab_cumulative"`
	PacketsBA           uint64 `json:"packets_ba"`
	PacketsBACumulative uint64 `json:"packets_ba_cumulative"`
	Proto               uint8  `json:"proto"`
	Schema              string `json:"schema"`
	Sport               uint16 `json:"sport"`
	Src                 string `json:"src"`
}

// decodeLeaf decodes a leaf strictly and checks bflow's flow5-v1 rules
// (bflow internal/leaf Flow5V1.Validate): the schema, the link id, RFC
// 5952 IPv6 addresses, first_seen not after last_seen, no delta above its
// cumulative, and canonical bytes (it encodes back to itself).
func decodeLeaf(t *testing.T, raw []byte) leafDoc {
	t.Helper()
	var l leafDoc
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&l); err != nil {
		t.Fatalf("leaf %s: %v", raw, err)
	}
	for _, a := range []string{l.Src, l.Dst} {
		ad, err := netip.ParseAddr(a)
		if err != nil || !ad.Is6() || ad.String() != a {
			t.Fatalf("leaf %s: address %q", raw, a)
		}
	}
	switch {
	case l.Schema != Schema, l.Link == "" || len(l.Link) > 128, l.FirstSeen > l.LastSeen,
		l.BytesAB > l.BytesABCumulative, l.BytesBA > l.BytesBACumulative,
		l.PacketsAB > l.PacketsABCumulative, l.PacketsBA > l.PacketsBACumulative:
		t.Fatalf("leaf breaks a flow5-v1 rule: %s", raw)
	}
	f := Flow5{l.BytesAB, l.BytesABCumulative, l.BytesBA, l.BytesBACumulative, l.Dport, l.Dst, l.FirstSeen, l.LastSeen, l.Link,
		l.PacketsAB, l.PacketsABCumulative, l.PacketsBA, l.PacketsBACumulative, l.Proto, l.Sport, l.Src}
	if !bytes.Equal(f.Encode(), raw) {
		t.Fatalf("leaf is not canonical:\n got %s\nwant %s", raw, f.Encode())
	}
	return l
}

func read(t *testing.T, tap *Tap, since uint64) tapDoc {
	t.Helper()
	rr, b := get(t, tap.Handler(), fmt.Sprintf("%s?since=%d", TapPath, since))
	if rr.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rr.Code, b)
	}
	var d tapDoc
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&d); err != nil || d.V != 1 {
		t.Fatalf("tap document %s: %v", b, err)
	}
	return d
}

// Periods, records, heartbeats, cumulatives and the cursor.
func TestPeriods(t *testing.T) {
	c := &clock{t: t0.Add(5 * time.Second)}
	tap, err := New(Config{Period: 10 * time.Second, Now: c.now})
	if err != nil {
		t.Fatal(err)
	}
	var net [32]byte
	ab, _ := tap.Link(net, key(1), key(2))
	ba, _ := tap.Link(net, key(2), key(1))
	if again, _ := tap.Link(net, key(1), key(2)); again != ab {
		t.Fatal("the same link registered twice")
	}
	quiet, _ := tap.Link(net, key(1), key(3))
	tap.Add(ab, 1000, 10)
	tap.Add(ab, 500, 5)
	tap.Add(ba, 100, 1)
	if d := read(t, tap, 0); len(d.Records) != 0 || d.Epoch < uint64(t0.Add(5*time.Second).UnixNano()) {
		t.Fatalf("an open period was served: %+v", d)
	}
	c.set(t0.Add(12 * time.Second)) // period 2
	tap.Add(ba, 200, 2)
	c.set(t0.Add(45 * time.Second)) // periods 3 and 4 make no record
	d := read(t, tap, 0)
	if len(d.Records) != 2 || d.Cursor != 2 {
		t.Fatalf("records %d, cursor %d", len(d.Records), d.Cursor)
	}
	r1, r2 := d.Records[0], d.Records[1]
	if r1.PeriodStart != "2026-12-23T00:00:00Z" || r1.PeriodEnd != "2026-12-23T00:00:10Z" || r2.PeriodStart != "2026-12-23T00:00:10Z" {
		t.Fatalf("periods: %+v %+v", r1, r2)
	}
	got := map[string]leafDoc{}
	for _, raw := range r2.Leaves {
		l := decodeLeaf(t, raw)
		got[l.Link] = l
	}
	if len(r1.Leaves) != 2 || len(r2.Leaves) != 2 {
		t.Fatalf("leaves: %d and %d (the quiet link %s has carried nothing and has none)", len(r1.Leaves), len(r2.Leaves), quiet.ID)
	}
	// In period 2 ab was quiet: its leaf is a heartbeat, delta 0.
	if l := got[ab.ID]; l.BytesAB != 0 || l.BytesABCumulative != 1500 || l.PacketsABCumulative != 15 || l.FirstSeen != uint64(t0.Unix()+5) {
		t.Fatalf("ab: %+v", l)
	}
	if l := got[ba.ID]; l.BytesAB != 200 || l.BytesABCumulative != 300 || l.PacketsAB != 2 || l.LastSeen != uint64(t0.Unix()+12) || l.BytesBACumulative != 0 {
		t.Fatalf("ba: %+v", l)
	}
	if d := read(t, tap, 2); len(d.Records) != 0 || d.Cursor != 2 {
		t.Fatalf("after the cursor: %+v", d)
	}
	// A clock stepped back counts in the open period, never a closed one.
	c.set(t0.Add(50 * time.Second))
	tap.Add(ab, 1, 1)
	c.set(t0.Add(3 * time.Second))
	tap.Add(ab, 1, 1)
	c.set(t0.Add(61 * time.Second))
	d = read(t, tap, 2)
	if len(d.Records) != 1 || d.Records[0].PeriodStart != "2026-12-23T00:00:50Z" {
		t.Fatalf("stepped back: %+v", d)
	}
	// A later count never moves first_seen, and a clock stepped back never
	// moves last_seen back.
	for _, raw := range d.Records[0].Leaves {
		if l := decodeLeaf(t, raw); l.Link == ab.ID && (l.FirstSeen != uint64(t0.Unix()+5) || l.LastSeen != uint64(t0.Unix()+50)) {
			t.Fatalf("ab after more counts: %+v", l)
		}
	}
	// The lines endpoint serves the same leaves.
	rr, b := get(t, tap.Handler(), LinesPath+"?since=2")
	if rr.Header().Get("Bgw-Usage-Cursor") != "3" || strings.Count(string(b), "\n") != 2 {
		t.Fatalf("lines: %s %v", b, rr.Header())
	}
	st := tap.Stats()
	if st.Links != 3 || st.Records != 3 {
		t.Fatalf("stats %+v", st)
	}
	if tt := tap.Totals(ab); tt.Bytes != 1502 || tt.Packets != 17 {
		t.Fatalf("totals %+v", tt)
	}
}

func TestBounds(t *testing.T) {
	for _, p := range []time.Duration{time.Millisecond, 1500 * time.Millisecond, 25 * time.Hour, -time.Second} {
		if _, err := New(Config{Period: p}); err == nil {
			t.Fatalf("period %v taken", p)
		}
	}
	if _, err := New(Config{Ring: MaxRing + 1}); err == nil {
		t.Fatal("ring taken")
	}
	tap, _ := New(Config{})
	var net [32]byte
	for i := range MaxLinks {
		var to [33]byte
		to[0], to[1], to[2] = 3, byte(i>>8), byte(i)
		if _, err := tap.Link(net, key(1), to); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tap.Link(net, key(1), key(0xff)); !errors.Is(err, ErrLinks) {
		t.Fatalf("link past the bound: %v", err)
	}
	h := tap.Handler()
	for _, q := range []string{"?limit=0", "?limit=257", "?since=x", "?since=" + strings.Repeat("1", 130)} {
		if rr, _ := get(t, h, TapPath+q); rr.Code != http.StatusBadRequest {
			t.Fatalf("%s: %d", q, rr.Code)
		}
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, TapPath, nil))
	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST: %d", rr.Code)
	}
	for addr, ok := range map[string]bool{"127.0.0.1:9751": true, "[::1]:9751": true, "0.0.0.0:9751": false, "192.0.2.1:1": false, "localhost:1": false, "127.0.0.1": false} {
		if (CheckLoopback(addr) == nil) != ok {
			t.Fatalf("%s: want %v", addr, ok)
		}
	}
}

// The ring keeps the newest records under its bound; a reader behind it
// sees a gap in seq and heals from the cumulatives.
func TestRing(t *testing.T) {
	c := &clock{t: t0}
	tap, _ := New(Config{Period: time.Second, Ring: 2, Now: c.now})
	var net [32]byte
	l, _ := tap.Link(net, key(1), key(2))
	for i := range 5 {
		c.set(t0.Add(time.Duration(i) * time.Second))
		tap.Add(l, 10, 1)
	}
	c.set(t0.Add(10 * time.Second))
	d := read(t, tap, 0)
	if len(d.Records) != 2 || d.Records[0].Seq != 4 || tap.Stats().RingDropped != 3 {
		t.Fatalf("ring: %+v, %+v", d, tap.Stats())
	}
	if l := decodeLeaf(t, d.Records[1].Leaves[0]); l.BytesABCumulative != 50 || l.BytesAB != 10 {
		t.Fatalf("leaf %+v", l)
	}
}

// Concurrent counting from many goroutines, as a gateway's links do.
func TestConcurrent(t *testing.T) {
	tap, _ := New(Config{Period: time.Second})
	var net [32]byte
	l, _ := tap.Link(net, key(1), key(2))
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 1000 {
				tap.Add(l, 100, 1)
				tap.Roll()
			}
		})
	}
	wg.Wait()
	if tt := tap.Totals(l); tt.Packets != 8000 || tt.Bytes != 800000 {
		t.Fatalf("totals %+v", tt)
	}
	var nilTap *Tap
	nilTap.Add(l, 1, 1) // a gateway without a meter
}

// A clock stepped back past the end of the last closed period counts in a
// period that starts no earlier than that end: periods never overlap.
func TestClockBackClamped(t *testing.T) {
	c := &clock{t: t0.Add(25 * time.Second)}
	tap, _ := New(Config{Period: 10 * time.Second, Now: c.now})
	var net [32]byte
	l, _ := tap.Link(net, key(1), key(2))
	tap.Add(l, 1, 1)
	c.set(t0.Add(31 * time.Second))
	tap.Roll() // closes 20s to 30s
	c.set(t0.Add(2 * time.Second))
	tap.Add(l, 1, 1)
	c.set(t0.Add(45 * time.Second))
	d := read(t, tap, 0)
	if len(d.Records) != 2 || d.Records[0].PeriodEnd != "2026-12-23T00:00:30Z" || d.Records[1].PeriodStart != "2026-12-23T00:00:30Z" {
		t.Fatalf("stepped back: %+v", d)
	}
	if l := decodeLeaf(t, d.Records[1].Leaves[0]); l.FirstSeen != uint64(t0.Unix()+25) || l.LastSeen != uint64(t0.Unix()+30) {
		t.Fatalf("seen after the step back: %+v", l)
	}
}

// Periods start on a unix second that is a multiple of the period, also
// for periods that do not divide a day.
func TestUnixAligned(t *testing.T) {
	for _, p := range []int64{7, 59} {
		at := time.Unix(1797984000+1000, 0).UTC() // a unix second, not a multiple of either
		c := &clock{t: at}
		tap, _ := New(Config{Period: time.Duration(p) * time.Second, Now: c.now})
		var net [32]byte
		l, _ := tap.Link(net, key(1), key(2))
		tap.Add(l, 1, 1)
		c.set(at.Add(time.Duration(p) * time.Second))
		d := read(t, tap, 0)
		sec := at.Unix()
		want := time.Unix(sec-sec%p, 0).UTC()
		if len(d.Records) != 1 || d.Records[0].PeriodStart != want.Format(timeLayout) ||
			d.Records[0].PeriodEnd != want.Add(time.Duration(p)*time.Second).Format(timeLayout) {
			t.Fatalf("period %ds: %+v, want start %s", p, d.Records, want.Format(timeLayout))
		}
		if at.Truncate(time.Duration(p) * time.Second).Equal(want) {
			t.Fatalf("period %ds: the test does not tell unix alignment from Truncate", p)
		}
	}
}

// Two taps made in the same instant have different epochs, so a restart
// within one second is still a new epoch.
func TestEpochUnique(t *testing.T) {
	c := &clock{t: t0}
	a, _ := New(Config{Now: c.now})
	b, _ := New(Config{Now: c.now})
	if a.Epoch() == b.Epoch() || a.Epoch() < uint64(t0.UnixNano()) {
		t.Fatalf("epochs %d and %d", a.Epoch(), b.Epoch())
	}
}

// Flush closes the open period before its end; a later count opens the
// next one.
func TestFlush(t *testing.T) {
	c := &clock{t: t0.Add(3 * time.Second)}
	tap, _ := New(Config{Period: 10 * time.Second, Now: c.now})
	tap.Flush() // nothing open: no record
	var net [32]byte
	l, _ := tap.Link(net, key(1), key(2))
	tap.Add(l, 7, 1)
	tap.Flush()
	if st := tap.Stats(); st.Records != 1 || st.RingRecords != 1 {
		t.Fatalf("after flush: %+v", st)
	}
	tap.Add(l, 5, 1)
	c.set(t0.Add(25 * time.Second))
	d := read(t, tap, 0)
	if len(d.Records) != 2 || d.Records[0].PeriodEnd != "2026-12-23T00:00:10Z" || d.Records[1].PeriodStart != "2026-12-23T00:00:10Z" {
		t.Fatalf("records: %+v", d)
	}
	if l := decodeLeaf(t, d.Records[0].Leaves[0]); l.BytesAB != 7 {
		t.Fatalf("flushed leaf %+v", l)
	}
}

// The cursor with nothing due is the lower of since and the tap's own
// last seq: a reader past a restart's records learns the new position, and
// one behind is never moved ahead.
func TestCursorOf(t *testing.T) {
	if c := cursorOf(nil, 9, 5); c != 5 {
		t.Fatalf("since past seq: %d", c)
	}
	if c := cursorOf(nil, 2, 5); c != 2 {
		t.Fatalf("since behind seq: %d", c)
	}
	if c := cursorOf([]*record{{seq: 3}, {seq: 4}}, 2, 5); c != 4 {
		t.Fatalf("records: %d", c)
	}
	// Over HTTP: a reader asking past the tap's records gets its seq.
	tap, _ := New(Config{})
	if d := read(t, tap, 100); d.Cursor != 0 {
		t.Fatalf("empty tap: cursor %d", d.Cursor)
	}
}

// A ring whose byte bound one record already passes still keeps the
// newest record.
func TestRingKeepsNewest(t *testing.T) {
	c := &clock{t: t0}
	tap, _ := New(Config{Period: time.Second, RingBytes: 1, Now: c.now})
	var net [32]byte
	l, _ := tap.Link(net, key(1), key(2))
	for i := range 3 {
		c.set(t0.Add(time.Duration(i) * time.Second))
		tap.Add(l, 10, 1)
	}
	c.set(t0.Add(10 * time.Second))
	d := read(t, tap, 0)
	if len(d.Records) != 1 || d.Records[0].Seq != 3 || tap.Stats().RingDropped != 2 {
		t.Fatalf("ring: %+v, %+v", d, tap.Stats())
	}
}
