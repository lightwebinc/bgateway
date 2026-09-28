package bca

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/netip"
	"strconv"
	"sync/atomic"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/flowdesc"
)

// AdapterReason is why the Adapter refused an inner source address.
type AdapterReason uint8

// Adapter refusal reasons. The first three are the Adapter's own, answered
// with no hashing; the rest name the CertChecker's refusal.
const (
	// RefusedNotIPv6: the inner source is not an IPv6 address (BCA is IPv6
	// only).
	RefusedNotIPv6 AdapterReason = iota
	// RefusedUnregistered: no flow descriptor of the batch's publisher
	// certifies this address under the batch's funding tree.
	RefusedUnregistered
	// RefusedRegistration: the descriptor's prefix is not the one the
	// funding tree's registration output names.
	RefusedRegistration
	RefusedRateLimited
	RefusedCollisionCount
	RefusedPrefix
	RefusedKey
	RefusedRegistrationOutput
	RefusedMalformed
	RefusedHeader
	RefusedTxProof
	RefusedChain
	RefusedModifierProof
	RefusedWork
	RefusedMismatch
	RefusedParams
	RefusedOther
	numAdapterReasons
)

var adapterReasonNames = [numAdapterReasons]string{
	"not_ipv6", "unregistered", "registration", "rate_limited", "collision_count",
	"prefix", "key", "registration_output", "malformed", "header", "tx_proof", "chain",
	"modifier_proof", "work", "mismatch", "params", "other",
}

func (r AdapterReason) String() string {
	if r < numAdapterReasons {
		return adapterReasonNames[r]
	}
	return "reason_" + strconv.Itoa(int(r))
}

// AdapterReasons lists every refusal reason, for metrics.
func AdapterReasons() []AdapterReason {
	out := make([]AdapterReason, numAdapterReasons)
	for i := range out {
		out[i] = AdapterReason(i)
	}
	return out
}

// errReasons maps the CertChecker's refusals to reasons, in errors.Is order.
var errReasons = []struct {
	err error
	r   AdapterReason
}{
	{ErrRateLimited, RefusedRateLimited},
	{ErrCollisionCount, RefusedCollisionCount},
	{ErrPrefix, RefusedPrefix},
	{ErrKey, RefusedKey},
	{ErrRegistration, RefusedRegistrationOutput},
	{ErrMalformed, RefusedMalformed},
	{ErrHeader, RefusedHeader},
	{ErrTxProof, RefusedTxProof},
	{ErrChain, RefusedChain},
	{ErrModifierProof, RefusedModifierProof},
	{ErrWork, RefusedWork},
	{ErrMismatch, RefusedMismatch},
	{ErrParams, RefusedParams},
}

func reasonOf(err error) AdapterReason {
	for _, e := range errReasons {
		if errors.Is(err, e.err) {
			return e.r
		}
	}
	return RefusedOther
}

// adapterKey names one descriptor address: the publisher, the registering
// tree, and the address up to the bits Verify ignores (sec, u and g).
type adapterKey struct {
	publisher [PublicKeySize]byte
	tree      chainhash.Hash
	masked    [16]byte
}

// Adapter is the router policy's certification check (policy.CertChecker,
// design section 4) on top of a CertChecker, with the publishers' BCA
// parameters taken from their flow descriptors.
//
// Certified(publisher, tree, reg, src) looks up the descriptor address that
// the publisher certifies under the batch's own funding tree and that
// matches src (ignoring the sec, u and g bits), then asks the CertChecker.
// The registering tree must be the batch's funding tree: that is the tree
// whose registration output the router verified with the batch (reg), and
// the one design section 4 means by "a router holds the tree, its BUMP and
// the header already". An address a publisher certifies under another of its
// trees, or that another publisher's descriptor names, is refused with no
// hashing: a spoofed source costs one map lookup, and only the first packet
// from each genuine address costs a cold check (which the CertChecker rate
// limits per publisher).
//
// The index is built once from a Store and not changed; build a new Adapter
// (and keep the CertChecker, whose caches stay valid) to take new
// descriptors. It is safe for concurrent use.
type Adapter struct {
	checker *CertChecker
	certs   map[adapterKey]*Cert

	certified atomic.Uint64
	cached    atomic.Uint64
	refused   [numAdapterReasons]atomic.Uint64
}

// NewAdapter indexes every certified address in store for checker. It
// refuses a descriptor address its own parameters do not generate (so a
// descriptor typo fails at load, not as silent drops).
func NewAdapter(store *flowdesc.Store, checker *CertChecker) (*Adapter, error) {
	if store == nil || checker == nil {
		return nil, fmt.Errorf("%w: nil store or checker", ErrParams)
	}
	a := &Adapter{checker: checker, certs: map[adapterKey]*Cert{}}
	for _, d := range store.Descriptors() {
		for i := range d.Addresses {
			ad := &d.Addresses[i]
			reg, ok := d.Registration(ad.Registration)
			if !ok {
				return nil, fmt.Errorf("%w: descriptor %x %q: address %s names no carried registration", ErrParams, d.Publisher, d.Topic, ad.Addr)
			}
			c := certFrom(d, reg, ad)
			gen, err := Generate(c)
			if err != nil {
				return nil, fmt.Errorf("descriptor %x %q: address %s: %w", d.Publisher, d.Topic, ad.Addr, err)
			}
			if maskAddr(gen.As16()) != maskAddr(ad.Addr.As16()) {
				return nil, fmt.Errorf("%w: descriptor %x %q: address %s is not the address its parameters generate (%s)", ErrMismatch, d.Publisher, d.Topic, ad.Addr, gen)
			}
			k := adapterKey{publisher: d.Publisher, tree: reg.Txid, masked: maskAddr(ad.Addr.As16())}
			// A second entry under the key (the same address in another
			// topic's descriptor) must carry the same material. Hash1, and
			// so the key, does not cover the BUMP or the modifier proof,
			// and a wrong copy held first would refuse the address on every
			// packet with no load-time error.
			if held, dup := a.certs[k]; dup {
				if !sameCert(held, c) {
					return nil, fmt.Errorf("%w: descriptor %x %q: address %s is certified under tree %s by another of the publisher's descriptors with different material (BUMP, header or modifier proof)", ErrMismatch, d.Publisher, d.Topic, ad.Addr, reg.Txid)
				}
				continue
			}
			a.certs[k] = c
		}
	}
	return a, nil
}

// sameCert reports whether x and y carry identical certification material:
// every field Verify reads, the BUMP compared by its encoding.
func sameCert(x, y *Cert) bool {
	if x.Modifier != y.Modifier || x.Prefix != y.Prefix || x.CollisionCount != y.CollisionCount ||
		!bytes.Equal(x.PublicKey, y.PublicKey) || !bytes.Equal(x.Tx, y.Tx) || !bytes.Equal(x.Header, y.Header) ||
		x.ModifierProof.Index != y.ModifierProof.Index || x.ModifierProof.Size != y.ModifierProof.Size ||
		len(x.ModifierProof.Path) != len(y.ModifierProof.Path) {
		return false
	}
	for i := range x.ModifierProof.Path {
		if x.ModifierProof.Path[i] != y.ModifierProof.Path[i] {
			return false
		}
	}
	if (x.TxProof == nil) != (y.TxProof == nil) {
		return false
	}
	return x.TxProof == nil || bytes.Equal(x.TxProof.Bytes(), y.TxProof.Bytes())
}

// certFrom is the Cert a descriptor address carries. It shares the
// descriptor's byte slices, which nothing modifies.
func certFrom(d *flowdesc.Descriptor, reg *flowdesc.Registration, ad *flowdesc.Address) *Cert {
	return &Cert{
		Modifier:       Modifier(ad.Modifier),
		PublicKey:      d.Publisher[:],
		Tx:             reg.Tx,
		Header:         reg.Header,
		Prefix:         ad.PrefixBytes(),
		CollisionCount: ad.CollisionCount,
		TxProof:        reg.BUMP,
		ModifierProof: ModifierProof{
			Index: ad.ModifierProof.Index,
			Size:  ad.ModifierProof.Size,
			Path:  ad.ModifierProof.Path,
		},
	}
}

// Certified answers the policy's question: is src an address publisher
// certifies under the BCA registration of tree, its batch's funding tree
// (reg is that tree's registration output, which the verifier checked).
func (a *Adapter) Certified(publisher [33]byte, tree chainhash.Hash, reg carrier.Registration, src netip.Addr) bool {
	if !src.Is6() || src.Is4In6() {
		a.refused[RefusedNotIPv6].Add(1)
		return false
	}
	c, ok := a.certs[adapterKey{publisher: publisher, tree: tree, masked: maskAddr(src.As16())}]
	if !ok {
		a.refused[RefusedUnregistered].Add(1)
		return false
	}
	if reg.SubnetPrefix != c.Prefix {
		a.refused[RefusedRegistration].Add(1)
		return false
	}
	v := a.checker.Check(context.Background(), publisher, src, c)
	if !v.Certified {
		a.refused[reasonOf(v.Reason)].Add(1)
		return false
	}
	a.certified.Add(1)
	if v.Cached {
		a.cached.Add(1)
	}
	return true
}

// Len is the number of indexed descriptor addresses.
func (a *Adapter) Len() int { return len(a.certs) }

// Checker returns the underlying CertChecker (for its Stats and Reset).
func (a *Adapter) Checker() *CertChecker { return a.checker }

// CertifiedCount is the number of addresses certified, and how many of those
// the CertChecker answered from its cache.
func (a *Adapter) CertifiedCount() (certified, cached uint64) {
	return a.certified.Load(), a.cached.Load()
}

// Refused is the refusal count for a reason.
func (a *Adapter) Refused(r AdapterReason) uint64 {
	if r >= numAdapterReasons {
		return 0
	}
	return a.refused[r].Load()
}

// Describe returns the flow descriptor entries for c certifying addr: the
// registering tree's material and the address entry. It is the publisher's
// side of NewAdapter, for writing a descriptor. It does not verify c.
func Describe(c *Cert, addr netip.Addr) (flowdesc.Registration, flowdesc.Address, error) {
	if c == nil || c.TxProof == nil || len(c.Header) != HeaderSize || len(c.PublicKey) != PublicKeySize {
		return flowdesc.Registration{}, flowdesc.Address{}, fmt.Errorf("%w: incomplete cert", ErrParams)
	}
	var p [16]byte
	copy(p[:], c.Prefix[:])
	txid := chainhash.DoubleHashH(c.Tx)
	reg := flowdesc.Registration{
		Txid:   txid,
		Tx:     append([]byte(nil), c.Tx...),
		Header: append([]byte(nil), c.Header...),
		BUMP:   c.TxProof.Clone(),
	}
	ad := flowdesc.Address{
		Addr:           addr,
		Prefix:         netip.PrefixFrom(netip.AddrFrom16(p), PrefixSize*8),
		Registration:   txid,
		Modifier:       c.Modifier,
		CollisionCount: c.CollisionCount,
		ModifierProof: flowdesc.ModifierProof{
			Index: c.ModifierProof.Index,
			Size:  c.ModifierProof.Size,
			Path:  append([][32]byte(nil), c.ModifierProof.Path...),
		},
	}
	return reg, ad, nil
}
