package treesource

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/lab"
)

type labTree struct {
	chain *lab.Chain
	id    *ec.PrivateKey
	tree  *transaction.Transaction
	beef  []byte
}

func newLabTree(t *testing.T, seed uint64, who string) *labTree {
	t.Helper()
	c := lab.NewChain(seed, 12)
	c.GrindBits = 1
	return newLabTreeOn(t, c, who)
}

// newLabTreeOn mines a transaction on c: any proven transaction serves as
// a sheet here, since a source checks no lock.
func newLabTreeOn(t *testing.T, c *lab.Chain, who string) *labTree {
	t.Helper()
	id := lab.Key(who)
	src, unlock, err := c.Fund(lab.Key(who+" funder"), 100_000)
	if err != nil {
		t.Fatal(err)
	}
	tree := transaction.NewTransaction()
	tree.AddInputFromTx(src, 0, unlock)
	for range 8 {
		tree.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: src.Outputs[0].LockingScript})
	}
	if err := tree.Sign(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Mine(tree); err != nil {
		t.Fatal(err)
	}
	beef, err := tree.AtomicBEEF(false)
	if err != nil {
		t.Fatal(err)
	}
	return &labTree{chain: c, id: id, tree: tree, beef: beef}
}

func (l *labTree) txid() chainhash.Hash { return *l.tree.TxID() }
func (l *labTree) pub() [33]byte        { return [33]byte(l.id.PubKey().Compressed()) }

// TestDecodeTreeBEEF: a served sheet must be Atomic BEEF of exactly the
// asked txid with its BUMP, within the bound.
func TestDecodeTreeBEEF(t *testing.T) {
	l := newLabTree(t, 74, "decode publisher")
	id := l.txid()
	tx, err := DecodeTreeBEEF(l.beef, id, carrier.MaxObjectOpen)
	if err != nil || *tx.TxID() != id || tx.MerklePath == nil {
		t.Fatalf("good tree: %v", err)
	}
	// A transaction that spends the sheet: Atomic BEEF whose subject is
	// not the sheet, and the same as a bare BEEF V2 object.
	child := transaction.NewTransaction()
	child.AddInputFromTx(l.tree, 0, nil)
	child.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: l.tree.Outputs[0].LockingScript})
	childObj, err := child.AtomicBEEF(true)
	if err != nil {
		t.Fatal(err)
	}
	v2, err := carrier.BEEFTxidOnly(child)
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		obj   []byte
		want  chainhash.Hash
		limit int
	}{
		"wrong txid":    {l.beef, chainhash.Hash{1}, carrier.MaxObjectOpen},
		"oversize":      {l.beef, id, len(l.beef) - 1},
		"truncated":     {l.beef[:len(l.beef)-3], id, carrier.MaxObjectOpen},
		"child":         {childObj, id, carrier.MaxObjectOpen},
		"child subject": {childObj, *child.TxID(), carrier.MaxObjectOpen},
		"v2":            {v2, id, carrier.MaxObjectOpen},
		"not beef":      {[]byte("tree"), id, carrier.MaxObjectOpen},
		"trailing byte": {append(append([]byte{}, l.beef...), 0), id, carrier.MaxObjectOpen},
	} {
		if _, err := DecodeTreeBEEF(c.obj, c.want, c.limit); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
}

// server is an httptest server with a programmable handler and a request
// count.
type server struct {
	*httptest.Server
	hits atomic.Int64
}

func newServer(t *testing.T, h http.HandlerFunc) *server {
	t.Helper()
	s := &server{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.hits.Add(1)
		h(w, r)
	}))
	t.Cleanup(s.Close)
	return s
}

func serveTree(beef []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(beef) }
}

func newHTTP(t *testing.T, o HTTPOptions) *HTTPTreeSource {
	t.Helper()
	s, err := NewHTTPTreeSource(o)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// TestHTTPTreeSourceGood fetches the tree at <base>/tree/<txid>.
func TestHTTPTreeSourceGood(t *testing.T) {
	l := newLabTree(t, 42, "http source publisher")
	var path string
	srv := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		_, _ = w.Write(l.beef)
	})
	s := newHTTP(t, HTTPOptions{Base: srv.URL + "/prefix/"})
	tx, err := s.FetchTree(context.Background(), l.txid(), l.pub())
	if err != nil || *tx.TxID() != l.txid() || tx.MerklePath == nil {
		t.Fatalf("fetch: %v", err)
	}
	if path != "/prefix/tree/"+l.txid().String() {
		t.Fatalf("path %s", path)
	}
	if st := s.Stats(); st.Requests != 1 || st.Found != 1 {
		t.Fatalf("stats %+v", st)
	}
}

// TestHTTPTreeSourceMisses: not found, oversize (declared or streamed), a
// body that is not the asked tree: each is a miss, remembered for the
// negative TTL and then asked again.
func TestHTTPTreeSourceMisses(t *testing.T) {
	l := newLabTree(t, 43, "http source publisher")
	other := newLabTreeOn(t, l.chain, "http source other")
	big := bytes.Repeat([]byte{1}, 1025)
	for name, h := range map[string]http.HandlerFunc{
		"not found": func(w http.ResponseWriter, _ *http.Request) { http.NotFound(w, nil) },
		"declared oversize": func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "1025")
			_, _ = w.Write(big)
		},
		"streamed oversize": func(w http.ResponseWriter, _ *http.Request) {
			w.(http.Flusher).Flush() // chunked: no length declared
			_, _ = w.Write(big)
		},
		"wrong tree": serveTree(other.beef),
		"not beef":   serveTree([]byte("not a tree")),
		"truncated":  serveTree(l.beef[:len(l.beef)/2]),
	} {
		t.Run(name, func(t *testing.T) {
			srv := newServer(t, h)
			now := time.Unix(1000, 0)
			var mu sync.Mutex
			clock := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
			limit := int64(1024)
			if name == "wrong tree" || name == "not beef" || name == "truncated" {
				limit = 0
			}
			s := newHTTP(t, HTTPOptions{Base: srv.URL, MaxResponse: limit, Now: clock})
			ctx := context.Background()
			if _, err := s.FetchTree(ctx, l.txid(), l.pub()); !errors.Is(err, ErrTreeNotFound) {
				t.Fatalf("first: %v", err)
			}
			if _, err := s.FetchTree(ctx, l.txid(), l.pub()); !errors.Is(err, ErrNegative) || srv.hits.Load() != 1 {
				t.Fatalf("second: %v after %d requests", err, srv.hits.Load())
			}
			mu.Lock()
			now = now.Add(DefaultNegativeTTL + time.Millisecond)
			mu.Unlock()
			_, _ = s.FetchTree(ctx, l.txid(), l.pub())
			if srv.hits.Load() != 2 {
				t.Fatalf("after the TTL: %d requests", srv.hits.Load())
			}
			if st := s.Stats(); st.Misses != 2 || st.NegativeHits != 1 || st.Found != 0 {
				t.Fatalf("stats %+v", st)
			}
		})
	}
}

// TestHTTPTreeSourceSlow: a slow answer (headers or body) ends at the
// timeout, is not remembered as a miss, and a status other than 200 or 404
// is an error, not a miss.
func TestHTTPTreeSourceSlow(t *testing.T) {
	l := newLabTree(t, 44, "http source publisher")
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	for name, h := range map[string]http.HandlerFunc{
		"slow headers": func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-release:
			case <-r.Context().Done():
			}
		},
		"slow body": func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "100000")
			_, _ = w.Write(l.beef[:10])
			w.(http.Flusher).Flush()
			select {
			case <-release:
			case <-r.Context().Done():
			}
		},
		"server error": func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "down", http.StatusInternalServerError) },
		"redirect": func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "http://192.0.2.1/elsewhere", http.StatusFound)
		},
	} {
		t.Run(name, func(t *testing.T) {
			srv := newServer(t, h)
			s := newHTTP(t, HTTPOptions{Base: srv.URL, Timeout: 100 * time.Millisecond})
			start := time.Now()
			_, err := s.FetchTree(context.Background(), l.txid(), l.pub())
			if err == nil || errors.Is(err, ErrTreeNotFound) {
				t.Fatalf("want a transient error, got %v", err)
			}
			if el := time.Since(start); el > 2*time.Second {
				t.Fatalf("returned after %v", el)
			}
			_, _ = s.FetchTree(context.Background(), l.txid(), l.pub())
			if srv.hits.Load() != 2 {
				t.Fatalf("a transient failure was remembered: %d requests", srv.hits.Load())
			}
			if st := s.Stats(); st.Errors != 2 || st.Misses != 0 {
				t.Fatalf("stats %+v", st)
			}
		})
	}
	// The caller's context bounds the fetch too.
	srv := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	})
	s := newHTTP(t, HTTPOptions{Base: srv.URL, Timeout: time.Minute})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := s.FetchTree(ctx, l.txid(), l.pub()); err == nil {
		t.Fatal("fetch outlived its context")
	}
}

// TestHTTPTreeSourceOneInFlight: concurrent calls for one txid send one
// request and share its answer.
func TestHTTPTreeSourceOneInFlight(t *testing.T) {
	l := newLabTree(t, 45, "http source publisher")
	gate := make(chan struct{})
	srv := newServer(t, func(w http.ResponseWriter, _ *http.Request) {
		<-gate
		_, _ = w.Write(l.beef)
	})
	s := newHTTP(t, HTTPOptions{Base: srv.URL, Burst: 100})
	const n = 8
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tx, err := s.FetchTree(context.Background(), l.txid(), l.pub())
			if err == nil && *tx.TxID() != l.txid() {
				err = errors.New("wrong tree")
			}
			errs <- err
		}()
	}
	for s.Stats().Shared+s.Stats().Requests < n {
		time.Sleep(time.Millisecond)
	}
	close(gate)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if srv.hits.Load() != 1 || s.Stats().Shared != n-1 {
		t.Fatalf("%d requests, %d shared", srv.hits.Load(), s.Stats().Shared)
	}
}

// TestHTTPTreeSourceRate: one known claimed publisher gets Burst requests,
// then Rate per second; another publisher is not affected; the limiter's
// entries are bounded.
func TestHTTPTreeSourceRate(t *testing.T) {
	srv := newServer(t, func(w http.ResponseWriter, _ *http.Request) { http.NotFound(w, nil) })
	now := time.Unix(1000, 0)
	s := newHTTP(t, HTTPOptions{Base: srv.URL, Rate: 1, Burst: 2, MaxPublishers: 2, Now: func() time.Time { return now },
		Known: func([33]byte) bool { return true }})
	ctx := context.Background()
	a, b, c := [33]byte{2, 1}, [33]byte{2, 2}, [33]byte{2, 3}
	for i := byte(0); i < 2; i++ {
		if _, err := s.FetchTree(ctx, chainhash.Hash{i}, a); errors.Is(err, ErrRateLimited) {
			t.Fatalf("request %d limited", i)
		}
	}
	if _, err := s.FetchTree(ctx, chainhash.Hash{9}, a); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("past the burst: %v", err)
	}
	if _, err := s.FetchTree(ctx, chainhash.Hash{10}, b); errors.Is(err, ErrRateLimited) {
		t.Fatal("another publisher limited")
	}
	now = now.Add(time.Second)
	if _, err := s.FetchTree(ctx, chainhash.Hash{11}, a); errors.Is(err, ErrRateLimited) {
		t.Fatal("the rate did not refill")
	}
	_, _ = s.FetchTree(ctx, chainhash.Hash{12}, c)
	s.mu.Lock()
	n := len(s.pubs)
	s.mu.Unlock()
	if n != 2 || s.Stats().RateLimited != 1 {
		t.Fatalf("limiter holds %d publishers, limited %d", n, s.Stats().RateLimited)
	}
}

// TestHTTPTreeSourceUnknownAndGlobal is the review's fetch flood: records
// under random claims naming random trees each ask for a fetch. Unknown
// claims share one small bucket, so the flood sends UnknownBurst requests
// and no more, and a known publisher's fetch still goes out; the global
// bucket bounds every request whatever the claims.
func TestHTTPTreeSourceUnknownAndGlobal(t *testing.T) {
	srv := newServer(t, func(w http.ResponseWriter, _ *http.Request) { http.NotFound(w, nil) })
	now := time.Unix(1000, 0)
	victim := [33]byte{2, 0xaa}
	s := newHTTP(t, HTTPOptions{Base: srv.URL, UnknownRate: 1, UnknownBurst: 3, GlobalRate: 1, GlobalBurst: 6,
		Now: func() time.Time { return now }, Known: func(p [33]byte) bool { return p == victim }})
	ctx := context.Background()
	for i := range 200 {
		_, _ = s.FetchTree(ctx, chainhash.Hash{0xf1, byte(i)}, [33]byte{3, byte(i), byte(i >> 8)})
	}
	if srv.hits.Load() != 3 || s.Stats().RateLimited != 197 {
		t.Fatalf("flood sent %d requests, %d limited", srv.hits.Load(), s.Stats().RateLimited)
	}
	s.mu.Lock()
	n := len(s.pubs)
	s.mu.Unlock()
	if n != 0 {
		t.Fatalf("unknown claims took %d limiter entries", n)
	}
	if _, err := s.FetchTree(ctx, chainhash.Hash{0xaa}, victim); errors.Is(err, ErrRateLimited) || errors.Is(err, ErrGlobalLimit) {
		t.Fatalf("the known publisher's fetch was limited: %v", err)
	}
	// Known claims each have a bucket, but all share the global one: 6 in
	// all, 4 already spent.
	for i := range 4 {
		_, err := s.FetchTree(ctx, chainhash.Hash{0xbb, byte(i)}, victim)
		if want := i >= 2; errors.Is(err, ErrGlobalLimit) != want {
			t.Fatalf("known request %d: %v", i, err)
		}
	}
	if srv.hits.Load() != 6 || s.Stats().GlobalLimit != 2 {
		t.Fatalf("%d requests, %d globally limited", srv.hits.Load(), s.Stats().GlobalLimit)
	}
	now = now.Add(time.Second)
	if _, err := s.FetchTree(ctx, chainhash.Hash{0xcc}, [33]byte{3, 0xcc}); errors.Is(err, ErrRateLimited) || errors.Is(err, ErrGlobalLimit) {
		t.Fatalf("the buckets did not refill: %v", err)
	}
}

// TestHTTPTreeSourceOptions refuses bases and bounds that are not usable.
func TestHTTPTreeSourceOptions(t *testing.T) {
	for _, base := range []string{"", "ftp://h/", "http://", "http://h/?q=1", "http://u:p@h/", "::"} {
		if _, err := NewHTTPTreeSource(HTTPOptions{Base: base}); err == nil {
			t.Fatalf("base %q accepted", base)
		}
	}
	for _, o := range []HTTPOptions{
		{Base: "http://h", Timeout: -1},
		{Base: "http://h", MaxResponse: carrier.MaxObjectAuthenticated + 1},
		{Base: "http://h", Rate: -1},
		{Base: "http://h", UnknownRate: -1},
		{Base: "http://h", GlobalBurst: -1},
	} {
		if _, err := NewHTTPTreeSource(o); err == nil {
			t.Fatalf("options %+v accepted", o)
		}
	}
	s := newHTTP(t, HTTPOptions{Base: "http://h"})
	if o := s.Options(); o.Timeout != DefaultFetchTimeout || o.MaxResponse != DefaultMaxResponse || o.Rate != DefaultRate ||
		o.UnknownRate != DefaultUnknownRate || o.UnknownBurst != DefaultUnknownBurst || o.GlobalRate != DefaultGlobalRate || o.GlobalBurst != DefaultGlobalBurst {
		t.Fatalf("defaults %+v", o)
	}
}
