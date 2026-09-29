package treesource

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/verify"
)

// HTTPTreeSource defaults.
const (
	// DefaultFetchTimeout bounds one request, response body included. It is
	// half the default park age, so a fetch answers while the batches it
	// serves still wait.
	DefaultFetchTimeout = time.Second
	// DefaultMaxResponse is the open object bound: a tree the plane could
	// carry in a batch is never larger.
	DefaultMaxResponse = carrier.MaxObjectOpen
	// DefaultNegativeTTL is how long a miss (not found, oversize, not a
	// valid tree object) is remembered.
	DefaultNegativeTTL = 5 * time.Second
	// DefaultMaxNegative bounds the remembered misses.
	DefaultMaxNegative = 4096
	// DefaultRate and DefaultBurst are the requests per second, and the
	// burst, one claimed publisher may cause.
	DefaultRate  = 4.0
	DefaultBurst = 8
	// DefaultMaxPublishers bounds the rate limiter's entries (least recently
	// used first out).
	DefaultMaxPublishers = 1024
)

// TreePath is the path prefix a tree is served under: GET <base>/tree/<txid>
// with the txid in the usual reversed hex.
const TreePath = "/tree/"

// HTTPTreeSource errors. A miss wraps verify.ErrTreeNotFound.
var (
	ErrNegative    = fmt.Errorf("treesource: remembered miss: %w", verify.ErrTreeNotFound)
	ErrRateLimited = errors.New("treesource: the publisher's fetch rate is spent")
	ErrOversize    = fmt.Errorf("treesource: response exceeds the bound: %w", verify.ErrTreeNotFound)
)

// HTTPOptions configure an HTTPTreeSource. Zero fields take the defaults.
type HTTPOptions struct {
	// Base is http:// or https:// with a host and an optional path prefix.
	// Required.
	Base          string
	Timeout       time.Duration
	MaxResponse   int64
	NegativeTTL   time.Duration
	MaxNegative   int
	Rate          float64
	Burst         int
	MaxPublishers int
	// Client, when set, replaces the default client (no redirects, no
	// proxy, Timeout on the whole exchange).
	Client *http.Client
	// Now is the clock for the negative cache and the rate limiter; nil
	// means time.Now.
	Now func() time.Time
}

// HTTPStats counts an HTTPTreeSource's work.
type HTTPStats struct {
	Requests     uint64 // requests sent
	Found        uint64 // requests answered with a tree object that decoded
	Misses       uint64 // requests answered with a miss (404, oversize, invalid)
	Errors       uint64 // requests that failed otherwise (timeout, network, status)
	Shared       uint64 // calls answered by a request already in flight for the txid
	NegativeHits uint64 // calls answered by the negative cache
	RateLimited  uint64 // calls refused by the per-publisher rate
}

// HTTPTreeSource fetches trees as Atomic BEEF over HTTP. It is safe for
// concurrent use.
type HTTPTreeSource struct {
	base    string
	o       HTTPOptions
	client  *http.Client
	now     func() time.Time
	mu      sync.Mutex
	flights map[chainhash.Hash]*httpCall
	neg     map[chainhash.Hash]*list.Element
	negList *list.List
	pubs    map[[33]byte]*list.Element
	pubList *list.List

	requests, found, misses, errs, shared, negHits, limited atomic.Uint64
}

type httpCall struct {
	done chan struct{}
	body []byte
	err  error
}

type negEntry struct {
	txid    chainhash.Hash
	expires time.Time
}

type bucket struct {
	pub    [33]byte
	tokens float64
	last   time.Time
}

// missError marks a response that is remembered as a miss.
type missError struct{ err error }

func (e missError) Error() string { return e.err.Error() }
func (e missError) Unwrap() error { return e.err }

// NewHTTPTreeSource checks o.
func NewHTTPTreeSource(o HTTPOptions) (*HTTPTreeSource, error) {
	u, err := url.Parse(o.Base)
	if err != nil {
		return nil, fmt.Errorf("treesource: base %q: %w", o.Base, err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.RawQuery != "" || u.Fragment != "" || u.User != nil {
		return nil, fmt.Errorf("treesource: base %q is not http(s)://host[:port][/path]", o.Base)
	}
	if o.Timeout < 0 || o.MaxResponse < 0 || o.NegativeTTL < 0 || o.MaxNegative < 0 || o.Rate < 0 || o.Burst < 0 || o.MaxPublishers < 0 {
		return nil, errors.New("treesource: bounds must not be negative")
	}
	if o.Timeout == 0 {
		o.Timeout = DefaultFetchTimeout
	}
	if o.MaxResponse == 0 {
		o.MaxResponse = DefaultMaxResponse
	}
	if o.MaxResponse > carrier.MaxObjectAuthenticated {
		return nil, fmt.Errorf("treesource: response bound %d exceeds %d", o.MaxResponse, carrier.MaxObjectAuthenticated)
	}
	if o.NegativeTTL == 0 {
		o.NegativeTTL = DefaultNegativeTTL
	}
	if o.MaxNegative == 0 {
		o.MaxNegative = DefaultMaxNegative
	}
	if o.Rate == 0 {
		o.Rate = DefaultRate
	}
	if o.Burst == 0 {
		o.Burst = DefaultBurst
	}
	if o.MaxPublishers == 0 {
		o.MaxPublishers = DefaultMaxPublishers
	}
	s := &HTTPTreeSource{
		base:    strings.TrimSuffix(u.String(), "/"),
		o:       o,
		client:  o.Client,
		now:     o.Now,
		flights: make(map[chainhash.Hash]*httpCall),
		neg:     make(map[chainhash.Hash]*list.Element),
		negList: list.New(),
		pubs:    make(map[[33]byte]*list.Element),
		pubList: list.New(),
	}
	if s.now == nil {
		s.now = time.Now
	}
	if s.client == nil {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		tr.Proxy = nil
		tr.ResponseHeaderTimeout = o.Timeout
		tr.MaxIdleConnsPerHost = 4
		s.client = &http.Client{
			Transport:     tr,
			Timeout:       o.Timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	return s, nil
}

// Options returns the options as the source applies them.
func (s *HTTPTreeSource) Options() HTTPOptions { return s.o }

// Stats returns the counters.
func (s *HTTPTreeSource) Stats() HTTPStats {
	return HTTPStats{
		Requests:     s.requests.Load(),
		Found:        s.found.Load(),
		Misses:       s.misses.Load(),
		Errors:       s.errs.Load(),
		Shared:       s.shared.Load(),
		NegativeHits: s.negHits.Load(),
		RateLimited:  s.limited.Load(),
	}
}

// FetchTree implements verify.TreeSource. A call for a txid already being
// fetched waits for that request instead of sending another; a remembered
// miss and a publisher past its rate are answered at once.
func (s *HTTPTreeSource) FetchTree(ctx context.Context, txid chainhash.Hash, publisher [33]byte) (*transaction.Transaction, error) {
	now := s.now()
	s.mu.Lock()
	if s.negativeLocked(txid, now) {
		s.mu.Unlock()
		s.negHits.Add(1)
		return nil, ErrNegative
	}
	if c, ok := s.flights[txid]; ok {
		s.mu.Unlock()
		s.shared.Add(1)
		select {
		case <-c.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if c.err != nil {
			return nil, c.err
		}
		return verify.DecodeTreeBEEF(c.body, txid, int(s.o.MaxResponse))
	}
	if !s.allowLocked(publisher, now) {
		s.mu.Unlock()
		s.limited.Add(1)
		return nil, ErrRateLimited
	}
	c := &httpCall{done: make(chan struct{})}
	s.flights[txid] = c
	s.mu.Unlock()

	var tx *transaction.Transaction
	c.body, c.err = s.get(ctx, txid)
	if c.err == nil {
		if tx, c.err = verify.DecodeTreeBEEF(c.body, txid, int(s.o.MaxResponse)); c.err != nil {
			c.err = missError{fmt.Errorf("treesource: tree %s: %w: %w", txid, verify.ErrTreeNotFound, c.err)}
		}
	}
	var miss missError
	switch {
	case c.err == nil:
		s.found.Add(1)
	case errors.As(c.err, &miss):
		s.misses.Add(1)
	default:
		s.errs.Add(1)
	}
	s.mu.Lock()
	delete(s.flights, txid)
	if errors.As(c.err, &miss) {
		s.putNegativeLocked(txid, s.now())
	}
	s.mu.Unlock()
	close(c.done)
	if c.err != nil {
		return nil, c.err
	}
	return tx, nil
}

// get sends one request and reads a bounded body.
func (s *HTTPTreeSource) get(ctx context.Context, txid chainhash.Hash) ([]byte, error) {
	s.requests.Add(1)
	ctx, cancel := context.WithTimeout(ctx, s.o.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.base+TreePath+txid.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/octet-stream")
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("treesource: tree %s: %w", txid, err)
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		return nil, missError{fmt.Errorf("treesource: tree %s: %w", txid, verify.ErrTreeNotFound)}
	default:
		return nil, fmt.Errorf("treesource: tree %s: status %d", txid, resp.StatusCode)
	}
	if resp.ContentLength > s.o.MaxResponse {
		return nil, missError{fmt.Errorf("treesource: tree %s: %d bytes declared: %w", txid, resp.ContentLength, ErrOversize)}
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, s.o.MaxResponse+1))
	if err != nil {
		return nil, fmt.Errorf("treesource: tree %s: %w", txid, err)
	}
	if int64(len(body)) > s.o.MaxResponse {
		return nil, missError{fmt.Errorf("treesource: tree %s: %w", txid, ErrOversize)}
	}
	return body, nil
}

func (s *HTTPTreeSource) negativeLocked(txid chainhash.Hash, now time.Time) bool {
	el, ok := s.neg[txid]
	if !ok {
		return false
	}
	if now.Before(el.Value.(*negEntry).expires) {
		return true
	}
	s.negList.Remove(el)
	delete(s.neg, txid)
	return false
}

func (s *HTTPTreeSource) putNegativeLocked(txid chainhash.Hash, now time.Time) {
	if el, ok := s.neg[txid]; ok {
		el.Value.(*negEntry).expires = now.Add(s.o.NegativeTTL)
		s.negList.MoveToBack(el)
		return
	}
	for s.negList.Len() >= s.o.MaxNegative {
		front := s.negList.Front()
		delete(s.neg, front.Value.(*negEntry).txid)
		s.negList.Remove(front)
	}
	s.neg[txid] = s.negList.PushBack(&negEntry{txid: txid, expires: now.Add(s.o.NegativeTTL)})
}

// allowLocked takes one token from publisher's bucket.
func (s *HTTPTreeSource) allowLocked(publisher [33]byte, now time.Time) bool {
	el, ok := s.pubs[publisher]
	if !ok {
		for s.pubList.Len() >= s.o.MaxPublishers {
			back := s.pubList.Back()
			delete(s.pubs, back.Value.(*bucket).pub)
			s.pubList.Remove(back)
		}
		el = s.pubList.PushFront(&bucket{pub: publisher, tokens: float64(s.o.Burst), last: now})
		s.pubs[publisher] = el
	}
	s.pubList.MoveToFront(el)
	b := el.Value.(*bucket)
	if d := now.Sub(b.last); d > 0 {
		b.tokens = min(float64(s.o.Burst), b.tokens+d.Seconds()*s.o.Rate)
		b.last = now
	}
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}
