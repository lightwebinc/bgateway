// Package hoptest is the hop above a gateway, for tests: shard-common's
// interest receiver on a loopback socket.
package hoptest

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/interestsig"
	"github.com/lightwebinc/shard-common/interest"
	"github.com/lightwebinc/shard-common/objfmt"
)

// Hop is the hop above the gateway: shard-common's receiver on a socket,
// taking signed interest from the keys it lists, and honoring a delivery
// address.
type Hop struct {
	mu       sync.Mutex
	keys     interestsig.KeySet
	live     map[interest.TopicID]bool
	deliver  map[interest.TopicID]netip.AddrPort
	signedBy map[string]bool
	unsigned int
	addr     netip.AddrPort
}

// Addr is where the hop listens.
func (h *Hop) Addr() netip.AddrPort { return h.addr }

// SignedBy reports whether a message signed by the key (hex) was taken,
// and how many messages came unsigned.
func (h *Hop) SignedBy(key string) (signed bool, unsigned int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.signedBy[key], h.unsigned
}

// DeliverTo is where the topic named asked for its delivery records.
func (h *Hop) DeliverTo(name string) netip.AddrPort {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.deliver[interest.TopicID(objfmt.TopicID(name))]
}

func (h *Hop) Identify(netip.AddrPort) (string, bool)        { return "gateway", true }
func (h *Hop) Scope(string) *interest.Scope                  { return nil }
func (h *Hop) Bound(string, interest.TopicID) interest.Bound { return interest.BoundFree }
func (h *Hop) Quota(string) int                              { return -1 }
func (h *Hop) Honor(string, netip.AddrPort, interest.TopicID, interest.Delivery) interest.Status {
	return interest.StatusOK
}

func (h *Hop) Verify(_ string, _ netip.AddrPort, signed, sig []byte) ([]byte, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if sig == nil {
		h.unsigned++
		return nil, false
	}
	key, err := h.keys.Verify(signed, sig)
	if err != nil {
		return nil, false
	}
	h.signedBy[fmt.Sprintf("%x", key)] = true
	return key, true
}

func (h *Hop) Admit(string, []byte, interest.TopicID, []byte) interest.Status {
	return interest.StatusUnsupported
}
func (h *Hop) Object(string, []byte, byte, []byte) interest.Status { return interest.StatusUnsupported }
func (h *Hop) Terms(string) []byte                                 { return nil }

// New starts a hop that takes interest signed by the keys listed (hex,
// comma separated), until the test ends.
func New(t testing.TB, keys string) *Hop {
	t.Helper()
	ks, err := interestsig.ParseKeys(keys)
	if err != nil {
		t.Fatal(err)
	}
	h := &Hop{keys: ks, live: map[interest.TopicID]bool{}, deliver: map[interest.TopicID]netip.AddrPort{}, signedBy: map[string]bool{}}
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	h.addr = conn.LocalAddr().(*net.UDPAddr).AddrPort()
	r := interest.NewReceiver(interest.ReceiverConfig{Policy: h, Authorizer: h,
		OnChange: func(_ string, x interest.TopicID, on bool) {
			h.mu.Lock()
			defer h.mu.Unlock()
			if on {
				h.live[x] = true
			} else {
				delete(h.live, x)
			}
		},
		OnDelivery: func(x interest.TopicID, d interest.Delivery, on bool) {
			h.mu.Lock()
			defer h.mu.Unlock()
			if on {
				h.deliver[x] = netip.AddrPortFrom(d.Addr, d.Port)
			} else {
				delete(h.deliver, x)
			}
		}})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = interest.ServeReceiver(ctx, conn, r, interest.ServeOptions{Tick: 20 * time.Millisecond})
	}()
	t.Cleanup(func() { cancel(); <-done; _ = conn.Close() })
	return h
}

// Holds reports whether the hop holds exactly the topics named.
func (h *Hop) Holds(names ...string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.live) != len(names) {
		return false
	}
	for _, n := range names {
		if !h.live[interest.TopicID(objfmt.TopicID(n))] {
			return false
		}
	}
	return true
}
