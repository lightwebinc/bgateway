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
	two := "chaintracks:https://b.example/v2"
	for name, c := range map[string]struct {
		specs   []string
		network string
	}{
		"no source":                     {nil, ""},
		"too many":                      {strings.Fields(strings.Repeat("woc:main ", 9)), ""},
		"not a source":                  {[]string{"ftp://x", two}, ""},
		"a network that is none":        {[]string{"woc:main", two}, "dev"},
		"one source twice":              {[]string{"chaintracks:http://a.example/v2", "chaintracks:http://a.example/v2/"}, ""},
		"bare routes on another host":   {[]string{"http://headers.example:8090", two}, ""},
		"the public API of another net": {[]string{"woc:main", two}, Regtest},
		"one remote source alone":       {[]string{two}, ""},
		"the public API alone":          {[]string{"woc:main"}, ""},
	} {
		if _, err := Open(c.specs, c.network, nil); !errors.Is(err, ErrConfig) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if s, err := Open([]string{"chaintracks:https://a.example/v2", two}, "", nil); err != nil || s.need != 2 || !s.Hashes() {
		t.Fatalf("two remote sources: %v", err)
	}
	if s, err := Open([]string{"chaintracks:http://127.0.0.1:8090/v2"}, Regtest, nil); err != nil || s.need != 1 || !s.Hashes() {
		t.Fatalf("this host's own daemon alone: %v", err)
	}
	// Bare routes answer no block hash, and one source that does is not
	// two that agree.
	s, err := Open([]string{"http://127.0.0.1:8090"}, Regtest, nil)
	if err != nil || s.Hashes() {
		t.Fatalf("this host's bare routes: %v", err)
	}
	if _, err := s.HashAt(ctx, 1); !errors.Is(err, ErrAgreement) {
		t.Fatalf("a hash from bare routes: %v", err)
	}
	if s, err := Open([]string{"http://127.0.0.1:8090", two}, "", nil); err != nil || s.Hashes() {
		t.Fatalf("bare routes and one remote source: %v", err)
	}
}

// pair is two sources that must agree. The test servers are on loopback,
// so need is set as it is for sources on other hosts.
func pair(t *testing.T, a, b *tracks, logf func(string, ...any)) *Sources {
	t.Helper()
	s, err := Open([]string{a.spec(), b.spec()}, Regtest, logf)
	if err != nil || s.need != 2 {
		t.Fatal(err)
	}
	return s
}

func (k *tracks) set(down bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.down = down
}

// A root is accepted only when two sources say yes and none says no. One
// source alone, whatever it serves, makes nothing valid.
func TestRootsNeedAgreement(t *testing.T) {
	a, b := newTracks(t), newTracks(t)
	root := func(n byte) chainhash.Hash { return chainhash.Hash{n} }
	for _, k := range []*tracks{a, b} {
		k.add(t, 100, root(1))
	}
	var logged []string
	s := pair(t, a, b, func(f string, args ...any) { logged = append(logged, f) })
	valid := func(height uint32, r chainhash.Hash) (bool, error) { return s.IsValidRootForHeight(ctx, &r, height) }
	if ok, err := valid(100, root(1)); !ok || err != nil {
		t.Fatalf("a root both hold: %v %v", ok, err)
	}
	if ok, err := valid(100, root(2)); ok || err != nil {
		t.Fatalf("a root neither holds: %v %v", ok, err)
	}
	// One source serves a header, with its work, at a height the other has
	// not reached: a real header relabeled, or a block not yet seen. It is
	// not accepted on that source's word.
	a.add(t, 200, root(7))
	if ok, err := valid(200, root(7)); ok || !errors.Is(err, ErrAgreement) {
		t.Fatalf("a root one source alone holds: %v %v", ok, err)
	}
	// The other is down: the same.
	a.add(t, 201, root(8))
	b.set(true)
	if ok, err := valid(201, root(8)); ok || !errors.Is(err, ErrAgreement) {
		t.Fatalf("a root with the other source down: %v %v", ok, err)
	}
	b.set(false)
	// The other reaches the height with the same block: accepted.
	b.add(t, 201, root(8))
	if ok, err := valid(201, root(8)); !ok || err != nil {
		t.Fatalf("a root both came to hold: %v %v", ok, err)
	}
	// The two hold different blocks at one height: refused for both
	// roots, counted and logged.
	a.add(t, 202, root(9))
	b.add(t, 202, root(10))
	for _, r := range []chainhash.Hash{root(9), root(10)} {
		if ok, err := valid(202, r); ok || err != nil {
			t.Fatalf("a root the sources disagree on: %v %v", ok, err)
		}
	}
	if s.Snapshot()["headers_disagreements"] != 2 || len(logged) != 1 {
		t.Fatalf("disagreements %d, logged %d", s.Snapshot()["headers_disagreements"], len(logged))
	}
	// A header whose hash is above its target is an error, not a yes.
	bad := &block.Header{Version: 0x20000000, MerkleRoot: root(4), Timestamp: 5, Bits: 0x1d00ffff}
	a.take(203, bad)
	b.take(203, bad)
	if ok, err := valid(203, root(4)); ok || err == nil {
		t.Fatalf("a header without its work: %v %v", ok, err)
	}
}

// A block's hash is the one two sources give, when none gives another.
func TestHashNeedsAgreement(t *testing.T) {
	a, b := newTracks(t), newTracks(t)
	h := a.add(t, 100, chainhash.Hash{1})
	b.take(100, h)
	s := pair(t, a, b, nil)
	if got, err := s.HashAt(ctx, 100); err != nil || got != h.Hash() {
		t.Fatalf("a hash both give: %v", err)
	}
	a.add(t, 101, chainhash.Hash{2})
	if _, err := s.HashAt(ctx, 101); !errors.Is(err, ErrAgreement) {
		t.Fatalf("a hash one source alone gives: %v", err)
	}
	b.add(t, 101, chainhash.Hash{3})
	if _, err := s.HashAt(ctx, 101); !errors.Is(err, ErrDisagree) {
		t.Fatalf("two hashes at one height: %v", err)
	}
	if s.Snapshot()["headers_disagreements"] != 1 {
		t.Fatal("the disagreement was not counted")
	}
}

// The tip is the lowest the sources report; a source far ahead of the
// others is left out; one source's word alone is no tip.
func TestTip(t *testing.T) {
	a, b, c := newTracks(t), newTracks(t), newTracks(t)
	a.add(t, 100, chainhash.Hash{1})
	b.add(t, 102, chainhash.Hash{1})
	c.add(t, 103, chainhash.Hash{1})
	s, err := Open([]string{a.spec(), b.spec(), c.spec()}, Regtest, nil)
	if err != nil {
		t.Fatal(err)
	}
	rng := func() (uint32, uint32) {
		t.Helper()
		lo, hi, err := s.TipRange(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if tip, _ := s.CurrentHeight(ctx); tip != lo {
			t.Fatalf("the tip %d is not the lowest %d", tip, lo)
		}
		return lo, hi
	}
	if lo, hi := rng(); lo != 100 || hi != 103 {
		t.Fatalf("tips within the bound: %d to %d", lo, hi)
	}
	// One source says the chain is far ahead: it moves nothing.
	c.add(t, 4_000_000_000, chainhash.Hash{2})
	was := s.Snapshot()["headers_sources_ahead"]
	if lo, hi := rng(); lo != 100 || hi != 102 {
		t.Fatalf("with one source far ahead: %d to %d", lo, hi)
	}
	if s.Snapshot()["headers_sources_ahead"] <= was {
		t.Fatal("the source ahead was not counted")
	}
	// Exactly at the bound counts; one past it does not.
	b.add(t, 103, chainhash.Hash{3})
	a.set(true)
	c.set(true)
	if _, _, err := s.TipRange(ctx); !errors.Is(err, ErrAgreement) {
		t.Fatalf("one source's tip alone: %v", err)
	}
	a.set(false)
	if lo, hi := rng(); lo != 100 || hi != 103 {
		t.Fatalf("at the bound: %d to %d", lo, hi)
	}
	b.add(t, 104, chainhash.Hash{4})
	if lo, hi := rng(); lo != 100 || hi != 100 {
		t.Fatalf("past the bound: %d to %d", lo, hi)
	}
}

// Run keeps each source's tip as it follows, and the tip then asks nobody.
func TestRunKeepsTip(t *testing.T) {
	a := newTracks(t)
	a.add(t, 100, chainhash.Hash{1})
	s, err := Open([]string{a.spec()}, Regtest, nil)
	if err != nil || s.need != 1 {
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
	a.set(true)
	if tip, err := s.CurrentHeight(ctx); err != nil || tip != 101 {
		t.Fatalf("the kept tip: %d %v", tip, err)
	}
	// This host's own daemon alone answers for a block.
	a.set(false)
	r := chainhash.Hash{2}
	if ok, err := s.IsValidRootForHeight(ctx, &r, 101); !ok || err != nil {
		t.Fatalf("one source on this host: %v %v", ok, err)
	}
	a.set(true)
	// Past three intervals a kept tip is not used.
	s.now = func() time.Time { return time.Now().Add(time.Minute) }
	if _, err := s.CurrentHeight(ctx); err == nil {
		t.Fatal("a tip kept too long was used")
	}
}
