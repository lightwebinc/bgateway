package transit

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"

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

// One sender takes its share and no more; another still has the rest; a
// new period frees what was sent, not what is held.
func TestSendCapShares(t *testing.T) {
	now := time.Unix(1000, 0)
	c := newSendCaps(10*time.Second, func() time.Time { return now })
	x, y, z, to := [33]byte{1}, [33]byte{2}, [33]byte{3}, [33]byte{9}
	c.set(to, Cap{Bytes: 1000, Share: 60})
	if !c.hold(x, to, 600) || c.hold(x, to, 1) {
		t.Fatal("x's share is not 600")
	}
	if c.hold(y, to, 401) || !c.hold(y, to, 400) || c.hold(z, to, 1) {
		t.Fatal("the rest of the cap is not 400")
	}
	c.settle(x, to, 600, true)
	c.settle(y, to, 400, false) // not sent: given back
	if !c.hold(z, to, 400) || c.hold(y, to, 1) {
		t.Fatal("what was given back is not free")
	}
	now = time.Unix(1010, 0) // z's 400 are held over the turn
	if c.hold(x, to, 601) || !c.hold(x, to, 600) || c.hold(y, to, 1) {
		t.Fatal("the new period does not count what is held")
	}
	c.settle(z, to, 400, true)
	c.settle(x, to, 600, true)
	now = time.Unix(1009, 0) // the clock steps back: no new period
	if c.hold(y, to, 1) {
		t.Fatal("a clock that went back freed the cap")
	}
	if !c.hold(x, [33]byte{8}, 1<<40) {
		t.Fatal("a neighbor with no cap is capped")
	}
}

// Whatever comes, what is sent in a period never passes the cap or a
// sender's share, and nothing stays held once all has settled.
func TestSendCapInvariant(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	now := time.Unix(5000, 0)
	c := newSendCaps(5*time.Second, func() time.Time { return now })
	to, k := [33]byte{9}, Cap{Bytes: 10_000, Share: 40}
	c.set(to, k)
	type item struct {
		from [33]byte
		n    uint64
	}
	var held []item
	all, by, period := uint64(0), map[[33]byte]uint64{}, now.Unix()/5
	for range 200_000 {
		if r.IntN(50) == 0 {
			now = now.Add(time.Second)
			if p := now.Unix() / 5; p != period {
				all, by, period = 0, map[[33]byte]uint64{}, p
			}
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
		sent := r.IntN(4) != 0
		c.settle(it.from, to, it.n, sent)
		if sent {
			all += it.n
			by[it.from] += it.n
		}
		if all > k.Bytes || by[it.from] > k.Sender() {
			t.Fatalf("sent %d in all, %d by one sender", all, by[it.from])
		}
	}
	for _, it := range held {
		c.settle(it.from, to, it.n, false)
	}
	if u := c.m[to]; u.all.held != 0 {
		t.Fatalf("%d bytes still held", u.all.held)
	}
}

// What a full queue drops is given back.
func TestSendCapQueueFull(t *testing.T) {
	key := func(b byte) (k [33]byte) {
		pk, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{b}, 32))
		copy(k[:], pk.PubKey().Compressed())
		return k
	}
	from, next := key(1), key(2)
	s := &Station{caps: newSendCaps(time.Hour, nil),
		outq: map[[33]byte]*outbox{next: {queues: map[[33]byte]chan outItem{}, wake: make(chan struct{}, 1)}}}
	s.caps.set(next, Cap{Bytes: 1 << 20, Share: 100})
	h := record.Hop{Limit: 4, Origin: key(3), Destination: key(4), Previous: key(3), Stream: 1, Kind: record.HopCarrier, Object: []byte{1}}
	for range QueueLen + 3 {
		if !s.caps.hold(from, next, 1) {
			t.Fatal("no room")
		}
		s.send(from, next, h, meterTo{n: 1})
	}
	if got := s.caps.m[next].all.held; got != QueueLen || s.Counters.QueueFull.Load() != 3 {
		t.Fatalf("%d bytes held, %d dropped", got, s.Counters.QueueFull.Load())
	}
}
