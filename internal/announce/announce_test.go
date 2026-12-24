package announce

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/interestsig"
	"github.com/lightwebinc/shard-common/interest"
	"github.com/lightwebinc/shard-common/objfmt"
)

// hop is the hop above the gateway: shard-common's receiver on a socket,
// taking signed interest from the keys it lists, and honoring a delivery
// address.
type hop struct {
	mu       sync.Mutex
	keys     interestsig.KeySet
	live     map[interest.TopicID]bool
	deliver  map[interest.TopicID]netip.AddrPort
	signedBy map[string]bool
	unsigned int
	addr     netip.AddrPort
}

func (h *hop) Identify(netip.AddrPort) (string, bool)        { return "gateway", true }
func (h *hop) Scope(string) *interest.Scope                  { return nil }
func (h *hop) Bound(string, interest.TopicID) interest.Bound { return interest.BoundFree }
func (h *hop) Quota(string) int                              { return -1 }
func (h *hop) Honor(string, netip.AddrPort, interest.TopicID, interest.Delivery) interest.Status {
	return interest.StatusOK
}

func (h *hop) Verify(_ string, _ netip.AddrPort, signed, sig []byte) ([]byte, bool) {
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

func (h *hop) Admit(string, []byte, interest.TopicID, []byte) interest.Status {
	return interest.StatusUnsupported
}
func (h *hop) Object(string, []byte, byte, []byte) interest.Status { return interest.StatusUnsupported }
func (h *hop) Terms(string) []byte                                 { return nil }

func newHop(t *testing.T, keys string) *hop {
	t.Helper()
	ks, err := interestsig.ParseKeys(keys)
	if err != nil {
		t.Fatal(err)
	}
	h := &hop{keys: ks, live: map[interest.TopicID]bool{}, deliver: map[interest.TopicID]netip.AddrPort{}, signedBy: map[string]bool{}}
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

func (h *hop) holds(names ...string) bool {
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

func wait(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

type logs struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *logs) logf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	fmt.Fprintf(&l.b, format+"\n", args...)
}

func (l *logs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// The gateway's interest in a network's data topic and control topic is
// seen at the hop, signed by the gateway's interest key, with where to
// deliver; a network that stops is withdrawn alone; a stop withdraws the
// rest.
func TestAnnounceAndWithdraw(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "interest.key")
	// The key is made first, so the hop can list it.
	mk, err := New(Config{Upstreams: []netip.AddrPort{netip.MustParseAddrPort("127.0.0.1:9")}, KeyFile: file})
	if err != nil {
		t.Fatal(err)
	}
	h := newHop(t, mk.Key())
	var l logs
	to := netip.MustParseAddrPort("192.0.2.7:9171")
	a, err := New(Config{Upstreams: []netip.AddrPort{h.addr}, Bind: netip.MustParseAddrPort("127.0.0.1:0"), KeyFile: file, DeliverTo: to, Logf: l.logf})
	if err != nil {
		t.Fatal(err)
	}
	if a.Key() != mk.Key() {
		t.Fatal("the key read back is another key")
	}
	blue := []string{"blue_data", "tm_bvpc_" + strings.Repeat("ab", 28)}
	red := []string{"red_data", "tm_bvpc_" + strings.Repeat("cd", 28)}
	a.Add(blue...)
	a.Add(red...)
	if a.Wanted() != 4 {
		t.Fatalf("%d topics wanted", a.Wanted())
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); a.Run(ctx) }()
	defer func() { cancel(); <-done }()
	wait(t, "both networks' topics at the hop", func() bool { return h.holds(append(blue, red...)...) })
	h.mu.Lock()
	signed, unsigned := h.signedBy[a.Key()], h.unsigned
	got := h.deliver[interest.TopicID(objfmt.TopicID(blue[1]))]
	h.mu.Unlock()
	if !signed || unsigned != 0 {
		t.Fatalf("signed by the gateway's key: %v; unsigned messages: %d", signed, unsigned)
	}
	if got != to {
		t.Fatalf("the delivery address at the hop: %v", got)
	}
	// One network stops: its two topics are withdrawn, the other's stay.
	a.Remove(red...)
	wait(t, "one network withdrawn", func() bool { return h.holds(blue...) })
	// The gateway stops: everything is withdrawn at once.
	cancel()
	<-done
	wait(t, "everything withdrawn", func() bool { return h.holds() })
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(l.String(), strings.TrimSpace(string(raw))) {
		t.Fatal("the private key was logged")
	}
}

// A hop that does not list the gateway's key holds nothing, and the
// gateway says so.
func TestKeyNotListed(t *testing.T) {
	dir := t.TempDir()
	other, err := New(Config{Upstreams: []netip.AddrPort{netip.MustParseAddrPort("127.0.0.1:9")}, KeyFile: filepath.Join(dir, "other.key")})
	if err != nil {
		t.Fatal(err)
	}
	h := newHop(t, other.Key())
	a, err := New(Config{Upstreams: []netip.AddrPort{h.addr}, KeyFile: filepath.Join(dir, "interest.key")})
	if err != nil {
		t.Fatal(err)
	}
	a.Add("blue_data")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); a.Run(ctx) }()
	defer func() { cancel(); <-done }()
	wait(t, "the refusal", func() bool {
		for _, u := range a.client.Upstreams() {
			if u.Stats.Signature > 0 {
				return true
			}
		}
		return false
	})
	if !h.holds() {
		t.Fatal("the hop holds a topic for a key it does not list")
	}
}

func TestKeyFile(t *testing.T) {
	dir := t.TempDir()
	up := []netip.AddrPort{netip.MustParseAddrPort("127.0.0.1:9")}
	file := filepath.Join(dir, "interest.key")
	a, err := New(Config{Upstreams: up, KeyFile: file})
	if err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(file)
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("the key file made: %v %v", fi.Mode(), err)
	}
	if len(a.Key()) != 66 {
		t.Fatalf("public key %q", a.Key())
	}
	// A check reads the file as New does and makes none.
	if found, err := CheckKey(file); !found || err != nil {
		t.Fatalf("a check of the key made: %v %v", found, err)
	}
	none := filepath.Join(dir, "none.key")
	if found, err := CheckKey(none); found || err != nil {
		t.Fatalf("a check of no file: %v %v", found, err)
	}
	if _, err := os.Stat(none); err == nil {
		t.Fatal("a check made a key file")
	}
	if err := os.Chmod(file, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := New(Config{Upstreams: up, KeyFile: file}); err == nil {
		t.Fatal("a key file others can read was taken")
	}
	if _, err := CheckKey(file); err == nil {
		t.Fatal("a check passed a key file others can read")
	}
	for name, body := range map[string]string{"short": "abcd", "zero": strings.Repeat("00", 32), "above the order": strings.Repeat("ff", 32), "not hex": strings.Repeat("zz", 32)} {
		bad := filepath.Join(dir, "bad.key")
		if err := os.WriteFile(bad, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := New(Config{Upstreams: up, KeyFile: bad}); err == nil {
			t.Errorf("%s: taken", name)
		} else if strings.Contains(err.Error(), body) {
			t.Errorf("%s: the error names the file's content", name)
		}
	}
	for name, c := range map[string]Config{
		"no upstream":            {KeyFile: file},
		"no key file":            {Upstreams: up},
		"an upstream twice":      {Upstreams: append(up, up...), KeyFile: file},
		"an upstream of no port": {Upstreams: []netip.AddrPort{netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), 0)}, KeyFile: file},
		"delivery to no address": {Upstreams: up, KeyFile: file, DeliverTo: netip.MustParseAddrPort("0.0.0.0:9171")},
		"a lifetime of days":     {Upstreams: up, KeyFile: file, Lifetime: 48 * time.Hour},
	} {
		if _, err := New(c); !errors.Is(err, ErrConfig) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
