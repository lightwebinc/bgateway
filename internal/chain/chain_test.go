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

func TestOpenRefused(t *testing.T) {
	for name, c := range map[string]struct {
		specs   []string
		network string
	}{
		"no source":                     {nil, ""},
		"too many":                      {strings.Fields(strings.Repeat("woc:main ", 9)), ""},
		"not a source":                  {[]string{"ftp://x"}, ""},
		"a network that is none":        {[]string{"woc:main"}, "dev"},
		"one source twice":              {[]string{"chaintracks:http://a.example/v2", "chaintracks:http://a.example/v2/"}, ""},
		"bare routes on another host":   {[]string{"http://headers.example:8090"}, ""},
		"the public API of another net": {[]string{"woc:main"}, Regtest},
	} {
		if _, err := Open(c.specs, c.network); !errors.Is(err, ErrConfig) {
			t.Errorf("%s: %v", name, err)
		}
	}
	s, err := Open([]string{"http://127.0.0.1:8090"}, Regtest)
	if err != nil || s.Hashes() {
		t.Fatalf("this host's own daemon: %v", err)
	}
	if _, err := s.HashAt(ctx, 1); !errors.Is(err, ErrConfig) {
		t.Fatalf("a hash from bare routes: %v", err)
	}
}

// Sources follow the chain: a block added after the start is answered, one
// source that is down or behind costs nothing, and a header without its
// work is not believed.
func TestSourcesFollow(t *testing.T) {
	a, b := newTracks(t), newTracks(t)
	root := func(n byte) chainhash.Hash { return chainhash.Hash{n} }
	for _, k := range []*tracks{a, b} {
		k.add(t, 100, root(1))
	}
	s, err := Open([]string{a.spec(), b.spec()}, Regtest)
	if err != nil || !s.Hashes() {
		t.Fatal(err)
	}
	valid := func(height uint32, r chainhash.Hash) bool {
		t.Helper()
		ok, err := s.IsValidRootForHeight(ctx, &r, height)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	if tip, err := s.CurrentHeight(ctx); err != nil || tip != 100 {
		t.Fatalf("tip %d %v", tip, err)
	}
	if !valid(100, root(1)) || valid(100, root(2)) || valid(101, root(2)) {
		t.Fatal("roots at the start")
	}
	// The chain moves on at b only: a is behind.
	h := b.add(t, 101, root(2))
	if tip, _ := s.CurrentHeight(ctx); tip != 101 {
		t.Fatalf("tip %d after a block", tip)
	}
	if !valid(101, root(2)) {
		t.Fatal("a block one source holds is not answered")
	}
	if got, err := s.HashAt(ctx, 101); err != nil || got != h.Hash() {
		t.Fatalf("the hash of the new block: %v", err)
	}
	// a goes down: b answers alone.
	a.mu.Lock()
	a.down = true
	a.mu.Unlock()
	b.add(t, 102, root(3))
	if tip, err := s.CurrentHeight(ctx); err != nil || tip != 102 || !valid(102, root(3)) {
		t.Fatalf("with one source down: tip %d %v", tip, err)
	}
	b.mu.Lock()
	b.down = true
	b.mu.Unlock()
	if _, err := s.CurrentHeight(ctx); err == nil {
		t.Fatal("a tip with every source down")
	}
	r := root(9)
	if _, err := s.IsValidRootForHeight(ctx, &r, 103); err == nil {
		t.Fatal("an answer with every source down")
	}
	b.mu.Lock()
	b.down = false
	b.mu.Unlock()
	// A header whose hash is above its target is an error, not a yes.
	bad := &block.Header{Version: 0x20000000, MerkleRoot: root(4), Timestamp: 5, Bits: 0x1d00ffff}
	b.take(103, bad)
	r = root(4)
	if ok, err := s.IsValidRootForHeight(ctx, &r, 103); ok || err == nil {
		t.Fatalf("a header without its work: %v %v", ok, err)
	}
}

// Run keeps each source's tip as it follows, and CurrentHeight then asks
// nobody.
func TestRunKeepsTip(t *testing.T) {
	a := newTracks(t)
	a.add(t, 100, chainhash.Hash{1})
	s, err := Open([]string{a.spec()}, Regtest)
	if err != nil {
		t.Fatal(err)
	}
	s.every = 20 * time.Millisecond
	rctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); s.Run(rctx) }()
	defer func() { cancel(); <-done }()
	a.add(t, 101, chainhash.Hash{2})
	deadline := time.Now().Add(5 * time.Second)
	for s.srcs[0].tip.Load() != 101 {
		if time.Now().After(deadline) {
			t.Fatal("the tip was not followed")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	a.mu.Lock()
	a.down = true
	a.mu.Unlock()
	if tip, err := s.CurrentHeight(ctx); err != nil || tip != 101 {
		t.Fatalf("the kept tip: %d %v", tip, err)
	}
	// Past three intervals a kept tip is not used.
	s.now = func() time.Time { return time.Now().Add(time.Minute) }
	if _, err := s.CurrentHeight(ctx); err == nil {
		t.Fatal("a tip kept too long was used")
	}
}
