package transit

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"

	"github.com/lightwebinc/bgateway/internal/flowtap"
	"github.com/lightwebinc/bgateway/internal/link"
	"github.com/lightwebinc/bgateway/internal/record"
)

func TestCapCheck(t *testing.T) {
	for _, c := range []Cap{{}, {Bytes: 1 << 20}, {Bytes: 1 << 20, Share: 101}, {Bytes: MaxCapBytes + 1, Share: 50}, {Bytes: 1 << 20, Share: 12}} {
		if err := c.Check(); !errors.Is(err, link.ErrConfig) {
			t.Fatalf("%+v: %v", c, err)
		}
	}
	for _, c := range []Cap{{Bytes: MinSenderShare, Share: 100}, {Bytes: MaxCapBytes, Share: 100}} {
		if err := c.Check(); err != nil {
			t.Fatalf("%+v: %v", c, err)
		}
	}
}

// testTap is a meter on the clock now, and a link of it.
func testTap(t *testing.T, period time.Duration, now func() time.Time) (*flowtap.Tap, *flowtap.Link) {
	t.Helper()
	tap, err := flowtap.New(flowtap.Config{Period: period, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	l, err := tap.Link([32]byte{1}, [33]byte{1}, [33]byte{9})
	if err != nil {
		t.Fatal(err)
	}
	return tap, l
}

// One sender takes its share and no more; another still has the rest; a
// new period frees what was sent, not what is held.
func TestSendCapShares(t *testing.T) {
	now := time.Unix(1000, 0)
	tap, l := testTap(t, 10*time.Second, func() time.Time { return now })
	c := newSendCaps(tap)
	x, y, z, to := [33]byte{1}, [33]byte{2}, [33]byte{3}, [33]byte{9}
	c.set(to, Cap{Bytes: 1000, Share: 60})
	if !c.hold(x, to, 600) || c.hold(x, to, 1) {
		t.Fatal("x's share is not 600")
	}
	if c.hold(y, to, 401) || !c.hold(y, to, 400) || c.hold(z, to, 1) {
		t.Fatal("the rest of the cap is not 400")
	}
	c.sent(x, to, 600, l)
	c.giveBack(y, to, 400)
	if !c.hold(z, to, 400) || c.hold(y, to, 1) {
		t.Fatal("what was given back is not free")
	}
	now = time.Unix(1010, 0) // z's 400 are held over the turn
	if c.hold(x, to, 601) || !c.hold(x, to, 600) || c.hold(y, to, 1) {
		t.Fatal("the new period does not count what is held")
	}
	c.sent(z, to, 400, l)
	c.sent(x, to, 600, l)
	now = time.Unix(1009, 0) // the clock steps back: no new period
	if c.hold(y, to, 1) {
		t.Fatal("a clock that went back freed the cap")
	}
	if !c.hold(x, [33]byte{8}, 1<<40) {
		t.Fatal("a neighbor with no cap is capped")
	}
}

// Whatever comes, and whatever the clock does, what the meter bills in one
// period never passes the cap or a sender's share, and nothing stays held
// once all has settled.
func TestSendCapInvariant(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	now := time.Unix(5000, 0)
	// The clock also moves between two reads of it, as it does live.
	tap, l := testTap(t, 5*time.Second, func() time.Time {
		switch r.IntN(200) {
		case 0:
			now = now.Add(time.Second)
		case 1:
			now = now.Add(-time.Second)
		case 2:
			now = now.Add(2 * time.Second)
		}
		return now
	})
	c := newSendCaps(tap)
	to, k := [33]byte{9}, Cap{Bytes: 10_000, Share: 40}
	c.set(to, k)
	type item struct {
		from [33]byte
		n    uint64
	}
	type billed struct {
		period int64
		from   [33]byte
	}
	var held []item
	all, by := map[int64]uint64{}, map[billed]uint64{}
	for range 200_000 {
		if r.IntN(500) == 0 {
			tap.Roll() // the gateway's timer
		}
		if r.IntN(2) == 0 {
			it := item{from: [33]byte{byte(r.IntN(4))}, n: r.Uint64N(900) + 1}
			if c.hold(it.from, to, it.n) {
				held = append(held, it)
			}
			continue
		}
		if len(held) == 0 {
			continue
		}
		i := r.IntN(len(held))
		it := held[i]
		held[i] = held[len(held)-1]
		held = held[:len(held)-1]
		if r.IntN(4) == 0 {
			c.giveBack(it.from, to, it.n)
			continue
		}
		c.sent(it.from, to, it.n, l)
		b := billed{c.cur, it.from}
		all[c.cur] += it.n
		by[b] += it.n
		if all[c.cur] > k.Bytes || by[b] > k.Sender() {
			t.Fatalf("billed %d in one period, %d of it by one sender", all[c.cur], by[b])
		}
	}
	if len(all) < 100 {
		t.Fatalf("only %d periods", len(all))
	}
	for _, it := range held {
		c.giveBack(it.from, to, it.n)
	}
	if u := c.m[to]; u.all.held != 0 {
		t.Fatalf("%d bytes still held", u.all.held)
	}
}

// What a full queue drops is given back, and a frame that held nothing
// gives nothing back.
func TestSendCapQueueFull(t *testing.T) {
	key := func(b byte) (k [33]byte) {
		pk, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{b}, 32))
		copy(k[:], pk.PubKey().Compressed())
		return k
	}
	from, next := key(1), key(2)
	h := record.Hop{Limit: 4, Origin: key(3), Destination: key(4), Previous: key(3), Stream: 1, Kind: record.HopCarrier, Object: []byte{1}}
	for _, n := range []uint64{0, 1} { // a frame that is not metered, from a sender that never held; a carrier
		tap, _ := testTap(t, time.Hour, nil)
		s := &Station{caps: newSendCaps(tap),
			outq: map[[33]byte]*outbox{next: {queues: map[[33]byte]chan outItem{}, wake: make(chan struct{}, 1)}}}
		s.caps.set(next, Cap{Bytes: 1 << 20, Share: 100})
		for range QueueLen + 3 {
			if n > 0 && !s.caps.hold(from, next, n) {
				t.Fatal("no room")
			}
			s.send(from, next, h, meterTo{n: n})
		}
		if got := s.caps.m[next].all.held; got != n*QueueLen || s.Counters.QueueFull.Load() != 3 {
			t.Fatalf("%d bytes held, %d dropped", got, s.Counters.QueueFull.Load())
		}
	}
}
