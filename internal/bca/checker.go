package bca

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"
)

// Checker defaults.
const (
	// DefaultCacheSize is the certified-address cache's capacity.
	DefaultCacheSize = 4096
	// DefaultCertCacheSize is the verified-cert cache's capacity.
	DefaultCertCacheSize = 256
	// DefaultColdBurst is how many cold checks a publisher may make at once.
	DefaultColdBurst = 8
	// DefaultColdPerSecond is the rate a publisher's cold checks refill at.
	DefaultColdPerSecond = 2.0
	// maxPublisherBuckets bounds the cold-check limiter's per-publisher state.
	maxPublisherBuckets = 4096
)

// ErrRateLimited is the checker's refusal when a publisher has used up its
// cold checks: the address was not examined, and a later packet may pass.
var ErrRateLimited = errors.New("bca: publisher's cold checks rate limited")

// Verdict is the CertChecker's answer for one inner source address.
type Verdict struct {
	// Certified is true when the publisher's BCA parameters certify the
	// address.
	Certified bool
	// Cached is true when a previously certified address answered, with no
	// hashing.
	Cached bool
	// Reason is nil when certified, otherwise the refusal (one of the
	// package's Err values, wrapped).
	Reason error
}

// CheckerConfig configures a CertChecker.
type CheckerConfig struct {
	// Params is the verification policy.
	Params Params
	// Capacity bounds the certified-address cache (DefaultCacheSize when not
	// positive).
	Capacity int
	// CertCapacity bounds the verified-cert cache (DefaultCertCacheSize when
	// not positive).
	CertCapacity int
	// ColdBurst is each publisher's token bucket size for cold checks
	// (DefaultColdBurst when 0; a negative value disables the limit).
	ColdBurst int
	// ColdPerSecond is the bucket's refill rate (DefaultColdPerSecond when not
	// positive).
	ColdPerSecond float64
	// Now is the limiter's clock (time.Now when nil).
	Now func() time.Time
}

// CheckerStats counts what the CertChecker's answers cost.
type CheckerStats struct {
	// Cached answers came from the certified-address cache: no hashing.
	Cached uint64
	// CertHits recomputed Hash1 only: the cert had been verified before.
	CertHits uint64
	// FullVerifies parsed the transaction and checked every proof.
	FullVerifies uint64
	// Limited were refused by the cold-check limiter without hashing.
	Limited uint64
}

// addrKey names one certified address up to the bits Verify ignores: the
// prefix and the IID with sec, u and g cleared.
type addrKey struct {
	publisher [PublicKeySize]byte
	masked    [16]byte
}

// certKey names one verified Cert: the publisher and Hash1's whole digest,
// which commits to the modifier, header, prefix, collision count and
// transaction.
type certKey struct {
	publisher [PublicKeySize]byte
	digest    [32]byte
}

type bucket struct {
	tokens float64
	last   time.Time
}

// CertChecker answers the router's policy question "is this inner source
// address certified by this publisher" (design section 4). It is built so a
// publisher's traffic cannot be turned into router CPU:
//
//   - Certified addresses are cached by (publisher, prefix, IID with sec, u
//     and g cleared) with the set of sec values the header's work allows, so
//     every u, g and sec variant Verify would accept is answered by one map
//     lookup, whatever cert the packet's descriptor carries.
//   - Verified certs are cached by (publisher, SHA-256 digest whose leftmost
//     64 bits are Hash1). A miss on the address cache with a known cert costs
//     one SHA-256 pass over the transaction and no parsing or proof checks.
//   - Every check that would hash (any miss on the address cache) first takes
//     a token from the publisher's bucket; with none left it is refused with
//     ErrRateLimited before any hashing. A legitimate publisher needs a cold
//     check only for the first packet from each new address, so a spoofing
//     publisher throttles only itself.
//
// Refusals are not cached: the limiter bounds their cost instead, and a
// publisher that fixes its descriptor is not held to an old refusal. The
// caches and the limiter are bounded (oldest entry evicted first) and never
// expire on their own: call Reset after a reorganisation that may orphan a
// registering transaction. It is safe for concurrent use.
type CertChecker struct {
	params    Params
	burst     float64
	perSecond float64
	limited   bool
	now       func() time.Time

	mu      sync.RWMutex
	addrs   *fifo[addrKey, uint8]
	certs   *fifo[certKey, int]
	buckets *fifo[[PublicKeySize]byte, *bucket]

	stats struct{ cached, certHits, full, limited atomic.Uint64 }
}

// NewCertChecker verifies under p with a certified-address cache of capacity
// entries (DefaultCacheSize when not positive) and the default cert cache and
// cold-check limit.
func NewCertChecker(p Params, capacity int) *CertChecker {
	return NewCertCheckerConfig(CheckerConfig{Params: p, Capacity: capacity})
}

// NewCertCheckerConfig builds a CertChecker from cfg.
func NewCertCheckerConfig(cfg CheckerConfig) *CertChecker {
	if cfg.Capacity <= 0 {
		cfg.Capacity = DefaultCacheSize
	}
	if cfg.CertCapacity <= 0 {
		cfg.CertCapacity = DefaultCertCacheSize
	}
	if cfg.ColdBurst == 0 {
		cfg.ColdBurst = DefaultColdBurst
	}
	if cfg.ColdPerSecond <= 0 {
		cfg.ColdPerSecond = DefaultColdPerSecond
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &CertChecker{
		params:    cfg.Params,
		burst:     float64(cfg.ColdBurst),
		perSecond: cfg.ColdPerSecond,
		limited:   cfg.ColdBurst > 0,
		now:       cfg.Now,
		addrs:     newFIFO[addrKey, uint8](cfg.Capacity),
		certs:     newFIFO[certKey, int](cfg.CertCapacity),
		buckets:   newFIFO[[PublicKeySize]byte, *bucket](maxPublisherBuckets),
	}
}

func maskAddr(a [16]byte) [16]byte {
	a[8] &= hashBits
	return a
}

// secMask is the set of sec values (bit s for sec s) whose work requirement
// under p a header with zeroBits leading zero bits meets.
func secMask(zeroBits int, p Params) (uint8, error) {
	var m uint8
	for s := uint8(0); s <= MaxSec; s++ {
		need, err := p.RequiredZeroBits(s)
		if err != nil {
			return 0, err
		}
		if zeroBits >= need {
			m |= 1 << s
		}
	}
	return m, nil
}

// Check answers whether src is certified for publisher (its compressed
// identity key, as the batch record carries it) by c, the BCA parameters
// from the publisher's flow descriptor. c.PublicKey must be the publisher's.
func (k *CertChecker) Check(ctx context.Context, publisher [PublicKeySize]byte, src netip.Addr, c *Cert) Verdict {
	if c == nil {
		return Verdict{Reason: fmt.Errorf("%w: nil cert", ErrParams)}
	}
	if len(c.PublicKey) != PublicKeySize || [PublicKeySize]byte(c.PublicKey) != publisher {
		return Verdict{Reason: fmt.Errorf("%w: cert names another key than the publisher", ErrKey)}
	}
	if !src.Is6() || src.Is4In6() {
		return Verdict{Reason: fmt.Errorf("%w: %v is not an IPv6 address", ErrPrefix, src)}
	}
	a := src.As16()
	sec := a[8] >> secShift
	ak := addrKey{publisher: publisher, masked: maskAddr(a)}
	k.mu.RLock()
	m, ok := k.addrs.get(ak)
	k.mu.RUnlock()
	if ok && m&(1<<sec) != 0 {
		k.stats.cached.Add(1)
		return Verdict{Certified: true, Cached: true}
	}

	// Cheap refusals first: nothing below here is free.
	if c.CollisionCount > MaxCollisionCount {
		return Verdict{Reason: fmt.Errorf("%w: %d", ErrCollisionCount, c.CollisionCount)}
	}
	if err := checkAddrPrefix(src, c.Prefix); err != nil {
		return Verdict{Reason: err}
	}
	if len(c.Header) != HeaderSize {
		return Verdict{Reason: fmt.Errorf("%w: %d bytes", ErrHeader, len(c.Header))}
	}
	if len(c.Tx) > MaxTxBytes {
		return Verdict{Reason: fmt.Errorf("%w: transaction of %d bytes exceeds %d", ErrMalformed, len(c.Tx), MaxTxBytes)}
	}
	need, err := k.params.RequiredZeroBits(sec)
	if err != nil {
		return Verdict{Reason: err}
	}
	if !k.take(publisher) {
		k.stats.limited.Add(1)
		return Verdict{Reason: ErrRateLimited}
	}

	digest := hash1Digest(c)
	ck := certKey{publisher: publisher, digest: digest}
	k.mu.RLock()
	zeroBits, ok := k.certs.get(ck)
	k.mu.RUnlock()
	if ok {
		k.stats.certHits.Add(1)
	} else {
		k.stats.full.Add(1)
		if err := verifyCert(ctx, c, k.params); err != nil {
			return Verdict{Reason: err}
		}
		zeroBits = LeadingZeroBits(HeaderHash(c.Header))
		k.mu.Lock()
		k.certs.put(ck, zeroBits)
		k.mu.Unlock()
	}
	if zeroBits < need {
		return Verdict{Reason: fmt.Errorf("%w: header hash has %d leading zero bits, sec %d needs %d", ErrWork, zeroBits, sec, need)}
	}
	if !iidMatches(a, [8]byte(digest[:8])) {
		return Verdict{Reason: fmt.Errorf("%w: %v", ErrMismatch, src)}
	}
	mask, err := secMask(zeroBits, k.params)
	if err != nil {
		return Verdict{Reason: err}
	}
	k.mu.Lock()
	prev, _ := k.addrs.get(ak)
	k.addrs.put(ak, prev|mask)
	k.mu.Unlock()
	return Verdict{Certified: true}
}

// take spends one of publisher's cold-check tokens, reporting false when
// none is left.
func (k *CertChecker) take(publisher [PublicKeySize]byte) bool {
	if !k.limited {
		return true
	}
	now := k.now()
	k.mu.Lock()
	defer k.mu.Unlock()
	b, ok := k.buckets.get(publisher)
	if !ok {
		b = &bucket{tokens: k.burst, last: now}
		k.buckets.put(publisher, b)
	} else if d := now.Sub(b.last); d > 0 {
		b.tokens = min(k.burst, b.tokens+d.Seconds()*k.perSecond)
		b.last = now
	}
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// Len is the number of cached certified addresses.
func (k *CertChecker) Len() int {
	k.mu.RLock()
	defer k.mu.RUnlock()
	return k.addrs.len()
}

// Stats returns the checker's counters.
func (k *CertChecker) Stats() CheckerStats {
	return CheckerStats{
		Cached:       k.stats.cached.Load(),
		CertHits:     k.stats.certHits.Load(),
		FullVerifies: k.stats.full.Load(),
		Limited:      k.stats.limited.Load(),
	}
}

// Reset empties both caches and the limiter.
func (k *CertChecker) Reset() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.addrs.reset()
	k.certs.reset()
	k.buckets.reset()
}

// fifo is a map bounded to cap entries, evicting the oldest inserted first.
// It is not safe for concurrent use.
type fifo[K comparable, V any] struct {
	m     map[K]V
	order []K
	next  int
	cap   int
}

func newFIFO[K comparable, V any](capacity int) *fifo[K, V] {
	return &fifo[K, V]{m: make(map[K]V, capacity), cap: capacity}
}

func (f *fifo[K, V]) get(k K) (V, bool) {
	v, ok := f.m[k]
	return v, ok
}

func (f *fifo[K, V]) put(k K, v V) {
	if _, ok := f.m[k]; ok {
		f.m[k] = v
		return
	}
	if len(f.order) < f.cap {
		f.order = append(f.order, k)
	} else {
		delete(f.m, f.order[f.next])
		f.order[f.next] = k
		f.next = (f.next + 1) % f.cap
	}
	f.m[k] = v
}

func (f *fifo[K, V]) len() int { return len(f.m) }

func (f *fifo[K, V]) reset() {
	clear(f.m)
	f.order = f.order[:0]
	f.next = 0
}
