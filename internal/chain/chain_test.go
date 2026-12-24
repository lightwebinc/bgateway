package chain

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/block"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/lightwebinc/bcommon/headerwork"
)

var ctx = context.Background()

// tracks is a chaintracks v2 service over headers a test adds.
type tracks struct {
	mu      sync.Mutex
	headers map[uint32]*block.Header
	tip     uint32
	down    bool
	srv     *httptest.Server
}

func newTracks(t *testing.T) *tracks {
	t.Helper()
	k := &tracks{headers: map[uint32]*block.Header{}}
	k.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		k.mu.Lock()
		defer k.mu.Unlock()
		switch {
		case k.down:
			w.WriteHeader(http.StatusBadGateway)
		case r.URL.Path == "/height":
			_ = json.NewEncoder(w).Encode(map[string]any{"height": k.tip})
		case strings.HasPrefix(r.URL.Path, "/header/height/"):
			n, _ := strconv.ParseUint(strings.TrimPrefix(r.URL.Path, "/header/height/"), 10, 32)
			h, ok := k.headers[uint32(n)]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"height": n, "version": h.Version, "hash": h.Hash().String(),
				"merkleRoot": h.MerkleRoot.String(), "previousHash": h.PrevHash.String(), "time": h.Timestamp, "bits": h.Bits, "nonce": h.Nonce})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(k.srv.Close)
	return k
}

// add puts a block with the root given at height, and makes it the tip.
func (k *tracks) add(t *testing.T, height uint32, root chainhash.Hash) *block.Header {
	t.Helper()
	h := &block.Header{Version: 0x20000000, MerkleRoot: root, Timestamp: 1_790_000_000 + height, Bits: 0x207fffff}
	if _, err := headerwork.Grind(h, 1); err != nil {
		t.Fatal(err)
	}
	k.take(height, h)
	return h
}

func (k *tracks) take(height uint32, h *block.Header) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.headers[height] = h
	k.tip = max(k.tip, height)
}

func (k *tracks) spec() string { return "chaintracks:" + k.srv.URL }

// A file's headers end where the file ended.
func TestFile(t *testing.T) {
	s := headerwork.NewStore()
	h := &block.Header{Version: 1, MerkleRoot: chainhash.Hash{7}}
	s.RegisterHeader(5, h)
	s.Register(6, chainhash.Hash{8})
	f := File(s)
	if got, err := f.HashAt(ctx, 5); err != nil || got != h.Hash() {
		t.Fatalf("the hash of a header held: %v", err)
	}
	if _, err := f.HashAt(ctx, 6); err == nil {
		t.Fatal("a hash where the file holds only a root")
	}
	if tip, _ := f.CurrentHeight(ctx); tip != 6 {
		t.Fatalf("tip %d", tip)
	}
}

func (k *tracks) set(down bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.down = down
}

// One source, on this host. A source on another host is refused, and the
// error says where the header daemon belongs.
func TestOpen(t *testing.T) {
	for name, c := range map[string]struct{ spec, network string }{
		"no source":                    {"", ""},
		"not a source":                 {"ftp://x", ""},
		"a network that is none":       {"chaintracks:http://127.0.0.1:8090/v2", "dev"},
		"another host":                 {"chaintracks:https://headers.example/v2", ""},
		"another host by address":      {"chaintracks:http://192.0.2.7:8090/v2", ""},
		"bare routes on another host":  {"http://headers.example:8090", ""},
		"a name for this host":         {"chaintracks:http://localhost:8090/v2", ""},
		"the public API":               {"woc:main", ""},
		"a wallet on this host":        {"wallet:http://127.0.0.1:3321", ""},
		"two sources":                  {"chaintracks:http://127.0.0.1:8090/v2,chaintracks:http://127.0.0.1:8091/v2", ""},
		"two sources, one on its host": {"chaintracks:http://127.0.0.1:8090/v2 chaintracks:https://headers.example/v2", ""},
	} {
		if _, err := Open(c.spec, c.network); !errors.Is(err, ErrConfig) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := Open("chaintracks:https://headers.example/v2", ""); err == nil || !strings.Contains(err.Error(), "Run the header daemon on this host") {
		t.Fatalf("what a source on another host is told: %v", err)
	}
	for _, spec := range []string{"chaintracks:http://127.0.0.1:8090/v2", "chaintracks:http://[::1]:8090/v2"} {
		if s, err := Open(spec, Regtest); err != nil || !s.Hashes() {
			t.Fatalf("%s: %v", spec, err)
		}
	}
	// Bare routes answer no block hash.
	s, err := Open("http://127.0.0.1:8090", Regtest)
	if err != nil || s.Hashes() {
		t.Fatalf("this host's bare routes: %v", err)
	}
	if _, err := s.HashAt(ctx, 1); !errors.Is(err, ErrConfig) {
		t.Fatalf("a hash from bare routes: %v", err)
	}
}

// Roots, block hashes and the tip are the one source's.
func TestSource(t *testing.T) {
	a := newTracks(t)
	h := a.add(t, 100, chainhash.Hash{1})
	s, err := Open(a.spec(), Regtest)
	if err != nil {
		t.Fatal(err)
	}
	valid := func(height uint32, r chainhash.Hash) (bool, error) { return s.IsValidRootForHeight(ctx, &r, height) }
	if ok, err := valid(100, chainhash.Hash{1}); !ok || err != nil {
		t.Fatalf("the root the source holds: %v %v", ok, err)
	}
	if ok, err := valid(100, chainhash.Hash{2}); ok || err != nil {
		t.Fatalf("another root: %v %v", ok, err)
	}
	if got, err := s.HashAt(ctx, 100); err != nil || got != h.Hash() {
		t.Fatalf("the block's hash: %v", err)
	}
	if lo, hi, err := s.TipRange(ctx); err != nil || lo != 100 || hi != 100 {
		t.Fatalf("the tip: %d to %d, %v", lo, hi, err)
	}
	// A header whose hash is above its target is an error, not a yes.
	a.take(101, &block.Header{Version: 0x20000000, MerkleRoot: chainhash.Hash{4}, Timestamp: 5, Bits: 0x1d00ffff})
	if ok, err := valid(101, chainhash.Hash{4}); ok || err == nil {
		t.Fatalf("a header without its work: %v %v", ok, err)
	}
	if _, err := s.HashAt(ctx, 101); err == nil {
		t.Fatal("the hash of a header without its work")
	}
	// A source that fails gives no tip: an error, never a height.
	a.set(true)
	if tip, err := s.CurrentHeight(ctx); err == nil {
		t.Fatalf("a tip from a source that is down: %d", tip)
	}
	if _, _, err := s.TipRange(ctx); err == nil {
		t.Fatal("a tip range from a source that is down")
	}
}

// The source cannot send a question to another host: a redirect is not
// followed, and the client connects to no address that is not loopback.
func TestNoOtherHost(t *testing.T) {
	other := newTracks(t)
	other.add(t, 100, chainhash.Hash{1})
	var asked atomic.Int32
	elsewhere := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		other.srv.Config.Handler.ServeHTTP(w, r)
	}))
	t.Cleanup(elsewhere.Close)
	for _, code := range []int{http.StatusFound, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		here := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, elsewhere.URL+r.URL.Path, code)
		}))
		t.Cleanup(here.Close)
		s, err := Open("chaintracks:"+here.URL, Regtest)
		if err != nil {
			t.Fatal(err)
		}
		r := chainhash.Hash{1}
		if ok, err := s.IsValidRootForHeight(ctx, &r, 100); ok || err == nil {
			t.Fatalf("%d: a root by way of a redirect: %v %v", code, ok, err)
		}
		if tip, err := s.CurrentHeight(ctx); err == nil {
			t.Fatalf("%d: a tip by way of a redirect: %d", code, tip)
		}
		if _, err := s.HashAt(ctx, 100); err == nil {
			t.Fatalf("%d: a hash by way of a redirect", code)
		}
	}
	if asked.Load() != 0 {
		t.Fatalf("the redirect was followed %d times", asked.Load())
	}
	// Whatever address the client is handed, it connects to loopback only.
	c := client()
	_, err := c.Get("http://192.0.2.7:8090/height")
	if !errors.Is(err, ErrRemote) {
		t.Fatalf("a connection to another host: %v", err)
	}
	if c.Timeout != Timeout || Timeout >= 30*time.Second/3 {
		t.Fatalf("a question has %s", c.Timeout)
	}
}

// Run keeps the source's tip as it follows, and the tip then asks nobody.
// The kept tip stays fresh while the source answers, with no new block,
// and is given up only when the source stops answering.
func TestRunKeepsTip(t *testing.T) {
	a := newTracks(t)
	a.add(t, 100, chainhash.Hash{1})
	s, err := Open(a.spec(), Regtest)
	if err != nil {
		t.Fatal(err)
	}
	s.every = 20 * time.Millisecond
	rctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); s.Run(rctx) }()
	defer func() { cancel(); <-done }()
	a.add(t, 101, chainhash.Hash{2})
	until := func(what string, ok func() bool) {
		t.Helper()
		for end := time.Now().Add(5 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatal(what)
			}
		}
	}
	until("the tip was not followed", func() bool { return s.tip.Load() == 101 })
	// No new block for many intervals: the kept tip goes on being renewed.
	first := s.at.Load()
	time.Sleep(10 * s.every)
	until("the kept tip was not renewed with no new block", func() bool { return s.at.Load() > first+int64(5*s.every) })
	if at := s.at.Load(); time.Since(time.Unix(0, at)) > 3*s.every+time.Second {
		t.Fatal("the kept tip lapsed while the source answered")
	}
	// The source stops answering: the kept tip is used for three
	// intervals and then no longer.
	a.set(true)
	if tip, err := s.CurrentHeight(ctx); err != nil || tip != 101 {
		t.Fatalf("the kept tip: %d %v", tip, err)
	}
	stopped := s.at.Load()
	time.Sleep(10 * s.every)
	if s.at.Load() > stopped+int64(2*s.every) {
		t.Fatal("the kept tip was renewed by a source that does not answer")
	}
	until("a tip kept too long was used", func() bool { _, err := s.CurrentHeight(ctx); return err != nil })
}
