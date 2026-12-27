// Package chain is the gateway's own headers: what every proof it checks
// is held to (a topic's ownership, a stamp, a record, a group). There is
// one for the whole gateway, from one of two places: a headers file, read
// once, or the header daemon on this host, which follows the chain.
//
// What the source is trusted for: everything it says. The client (bcommon
// headers.Client) checks that a served header's fields hash to its hash
// under its own target. It does not check that the header links to the one
// before it, is of this chain, or sits at the height asked for. Tracking
// the chain, from several upstreams, is the header daemon's work, and
// every host runs one. So the gateway takes exactly one source and takes
// it only on a loopback address: the operator's own process. It does not
// combine sources and does not ask another host.
package chain

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/bsv-blockchain/go-sdk/block"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	"github.com/lightwebinc/bcommon/bca"
	"github.com/lightwebinc/bcommon/headers"
	"github.com/lightwebinc/bcommon/headerwork"
)

// Headers is a header chain: a chain tracker that also answers the hash of
// the block at a height.
type Headers interface {
	chaintracker.ChainTracker
	HashAt(ctx context.Context, height uint32) (chainhash.Hash, error)
}

// ErrConfig is a header source that cannot be used.
var ErrConfig = errors.New("chain: bad header source")

// file is a headers file, read once.
type file struct{ *headerwork.Store }

// File is the headers of a file that was read: they end where the file
// ended and do not follow the chain.
func File(s *headerwork.Store) Headers { return file{s} }

// HashAt is the hash of the block at height, where the file holds the
// whole header.
func (f file) HashAt(_ context.Context, height uint32) (chainhash.Hash, error) {
	h, ok := f.Header(height)
	if !ok {
		return chainhash.Hash{}, fmt.Errorf("chain: the headers file holds no header at height %d", height)
	}
	return h.Hash(), nil
}

// Source is the header daemon on this host, followed.
type Source struct {
	spec  string
	c     *headers.Client
	every time.Duration
	now   func() time.Time
	tip   atomic.Uint32
	at    atomic.Int64 // when the source last answered its tip, unix nanoseconds; 0 is never
}

var (
	_ Headers = (*Source)(nil)
	// The verifier of stamps asks for a range of tips.
	_ interface {
		TipRange(context.Context) (lo, hi uint32, err error)
	} = (*Source)(nil)
)

// Networks a source may be held to.
const (
	Mainnet = headers.Mainnet
	Testnet = headers.Testnet
	Regtest = headers.Regtest
)

// Timeout bounds one question to the source. The source is on this host
// and answers from memory, so 5 s is already a fault; and a read of a
// group, which has 30 s in all and asks the headers several questions,
// must not lose its time to one of them.
const Timeout = 5 * time.Second

// ErrRemote is a connection the source's client would have made to
// another host.
var ErrRemote = errors.New("chain: the header source is asked on this host only")

func loopback(base string) bool {
	u, err := url.Parse(base)
	if err != nil {
		return false
	}
	a, err := netip.ParseAddr(u.Hostname())
	return err == nil && a.IsLoopback()
}

// client is the HTTP client the source is asked with. It follows no
// redirect, so the source cannot hand a question to another host; it
// connects to loopback addresses only, whatever it is told; and it uses no
// proxy from the environment.
func client() *http.Client {
	d := &net.Dialer{Timeout: Timeout, Control: func(_, address string, _ syscall.RawConn) error {
		if ap, err := netip.ParseAddrPort(address); err != nil || !ap.Addr().Unmap().IsLoopback() {
			return fmt.Errorf("%w: not %s", ErrRemote, address)
		}
		return nil
	}}
	return &http.Client{
		Timeout:       Timeout,
		Transport:     &http.Transport{DialContext: d.DialContext, MaxIdleConnsPerHost: 4, IdleConnTimeout: 30 * time.Second},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// Open makes the chain of the one source named (bcommon headers.Parse),
// held to the work floor of network ("" is mainnet). It asks nothing.
//
// The source must be on this host, named by a loopback IP literal. A bare
// URL names a header daemon's own routes, which carry no header fields: it
// answers roots and the tip, and no block's hash (HashAt).
func Open(spec, network string) (*Source, error) {
	switch network {
	case "":
		network = Mainnet
	case Mainnet, Testnet, Regtest:
	default:
		return nil, fmt.Errorf("%w: network %q is not main, test or regtest", ErrConfig, network)
	}
	if strings.ContainsAny(spec, ", \t\n") {
		return nil, fmt.Errorf("%w: %q names more than one source: the gateway has exactly one", ErrConfig, spec)
	}
	c, err := headers.NewSource(spec)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrConfig, err)
	}
	if !loopback(c.Base) {
		return nil, fmt.Errorf("%w: %q is not on this host. The gateway trusts its header source for every block it names, so the source must be this host's own header daemon, named by a loopback address (for example chaintracks:http://127.0.0.1:8090/chaintracks/v2). Run the header daemon on this host and let it follow the upstreams", ErrConfig, spec)
	}
	if c.Kind == headers.Wallet {
		return nil, fmt.Errorf("%w: %q is a wallet, which follows an upstream of its own choosing: name this host's header daemon", ErrConfig, spec)
	}
	c.Network, c.HTTP = network, client()
	return &Source{spec: spec, c: c, every: headers.DefaultFollowEvery, now: time.Now}, nil
}

// Hashes reports whether the source can answer a block's hash.
func (s *Source) Hashes() bool { return s.c.Kind != headers.Native }

func (s *Source) keep(height uint32) {
	s.tip.Store(height)
	s.at.Store(s.now().UnixNano())
}

// Run follows the source's tip until ctx ends. Following reports a new
// block when the source learns of it, and drops the roots the client kept
// when blocks are reorganised away. It reports changes only, so the source
// is also asked its tip every interval: the kept tip stays fresh for as
// long as the source answers, and only then.
func (s *Source) Run(ctx context.Context) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = s.c.Follow(ctx, s.every, func(t headers.Tip) { s.keep(t.Height) })
	}()
	t := time.NewTicker(s.every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			<-done
			return
		case <-t.C:
			// A slow answer must not put back a tip that following has
			// since passed: it only shows the source still answers.
			if h, err := s.c.CurrentHeight(ctx); err == nil {
				s.keep(max(h, s.tip.Load()))
			}
		}
	}
}

// IsValidRootForHeight implements chaintracker.ChainTracker.
func (s *Source) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	return s.c.IsValidRootForHeight(ctx, root, height)
}

// CurrentHeight is the source's tip: the one it last answered while
// followed, when that was no longer ago than three intervals, or else its
// answer now.
func (s *Source) CurrentHeight(ctx context.Context) (uint32, error) {
	if at := s.at.Load(); at != 0 && s.now().Sub(time.Unix(0, at)) <= 3*s.every {
		return s.tip.Load(), nil
	}
	return s.c.CurrentHeight(ctx)
}

// TipRange is the one source's tip, twice (bcommon postage.TipRange).
func (s *Source) TipRange(ctx context.Context) (lo, hi uint32, err error) {
	h, err := s.CurrentHeight(ctx)
	return h, h, err
}

// HashAt is the hash of the block at height. The client checks the header
// it answers, fields and its own target.
func (s *Source) HashAt(ctx context.Context, height uint32) (chainhash.Hash, error) {
	if !s.Hashes() {
		return chainhash.Hash{}, fmt.Errorf("%w: %q serves no header fields, so no block hash", ErrConfig, s.spec)
	}
	h, err := s.c.HeaderAt(ctx, height)
	if err != nil {
		return chainhash.Hash{}, err
	}
	return h.Hash, nil
}

// CertHeaders is h as a certificate checker's header source (document C):
// a headers file serves its whole headers; the header daemon serves them
// when it carries header fields, and a native source, which carries none,
// is ErrConfig.
func CertHeaders(h Headers) (bca.HeaderSource, error) {
	switch s := h.(type) {
	case file:
		return bca.FromStore(s.Store), nil
	case *Source:
		if !s.Hashes() {
			return nil, fmt.Errorf("%w: %q serves no header fields, so no certificate can be checked", ErrConfig, s.spec)
		}
		return sourceHeaders{s}, nil
	}
	return nil, fmt.Errorf("%w: %T serves no whole headers", ErrConfig, h)
}

type sourceHeaders struct{ s *Source }

func (s sourceHeaders) Header(ctx context.Context, height uint32) (*block.Header, error) {
	h, err := s.s.c.HeaderAt(ctx, height)
	if err != nil {
		return nil, err
	}
	b := &block.Header{Version: int32(h.Version), PrevHash: h.Prev, MerkleRoot: h.MerkleRoot, //nolint:gosec // the header's own field
		Timestamp: h.Time, Bits: h.Bits, Nonce: h.Nonce}
	if b.Hash() != h.Hash {
		return nil, fmt.Errorf("chain: the header at height %d does not hash to its hash", height)
	}
	return b, nil
}
