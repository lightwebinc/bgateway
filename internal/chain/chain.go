// Package chain is the gateway's own headers: what every proof it checks
// is held to (a topic's ownership, a stamp, a record, a group). There is
// one for the whole gateway, from one of two places: a headers file, read
// once, or header sources that follow the chain's tip.
//
// Nothing here checks a header. A source is a bcommon headers.Client,
// which holds every header a source serves to its fields' hash and its
// work; this package names several, asks them in order, and keeps the tip
// each one reports as it follows.
package chain

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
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

// MaxSources bounds the sources named.
const MaxSources = 8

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

// source is one header source and the tip it last reported.
type source struct {
	spec string
	c    *headers.Client
	tip  atomic.Uint32
	at   atomic.Int64 // when tip was reported, unix nanoseconds; 0 is never
}

// Sources are header sources that follow the chain, as one chain. Each is
// asked in the order it was named and the first that answers is used, so a
// source that is down or behind costs its own answer. The tip is the
// highest any source reports.
type Sources struct {
	srcs  []*source
	every time.Duration
	now   func() time.Time
}

var _ Headers = (*Sources)(nil)

// Networks a source may be held to.
const (
	Mainnet = headers.Mainnet
	Testnet = headers.Testnet
	Regtest = headers.Regtest
)

func loopback(base string) bool {
	u, err := url.Parse(base)
	if err != nil {
		return false
	}
	a, err := netip.ParseAddr(u.Hostname())
	return err == nil && a.IsLoopback()
}

// Open makes the chain of the sources named (bcommon headers.Parse), held
// to the work floor of network ("" is mainnet). It asks nothing.
//
// A bare URL names a header daemon's own routes, which carry no header
// fields: nothing it says can be checked, so it must be on this host (a
// loopback IP literal), and it cannot answer a block's hash (HashAt).
func Open(specs []string, network string) (*Sources, error) {
	switch network {
	case "":
		network = Mainnet
	case Mainnet, Testnet, Regtest:
	default:
		return nil, fmt.Errorf("%w: network %q is not main, test or regtest", ErrConfig, network)
	}
	if len(specs) == 0 || len(specs) > MaxSources {
		return nil, fmt.Errorf("%w: %d sources, not 1 to %d", ErrConfig, len(specs), MaxSources)
	}
	s := &Sources{every: headers.DefaultFollowEvery, now: time.Now}
	once := map[string]bool{}
	for _, spec := range specs {
		c, err := headers.NewSource(spec)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrConfig, err)
		}
		switch {
		case once[c.Base]:
			return nil, fmt.Errorf("%w: %q is named twice", ErrConfig, spec)
		case c.Kind == headers.Native && !loopback(c.Base):
			return nil, fmt.Errorf("%w: %q is a header daemon's own routes, which carry nothing to check: it must be on this host (a loopback IP literal); name a source on another host by a kind whose headers are checked (chaintracks:URL, bhs:URL, arcade:URL)", ErrConfig, spec)
		case c.Kind == headers.WhatsOnChain && c.Network != network:
			return nil, fmt.Errorf("%w: %q does not serve network %q", ErrConfig, spec, network)
		}
		once[c.Base] = true
		c.Network = network
		s.srcs = append(s.srcs, &source{spec: spec, c: c})
	}
	return s, nil
}

// Hashes reports whether some source can answer a block's hash.
func (s *Sources) Hashes() bool {
	for _, src := range s.srcs {
		if src.c.Kind != headers.Native {
			return true
		}
	}
	return false
}

// Run follows every source's tip until ctx ends. Following is also what
// drops the roots a source's client kept when blocks are reorganised away.
func (s *Sources) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, src := range s.srcs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = src.c.Follow(ctx, s.every, func(t headers.Tip) {
				src.tip.Store(t.Height)
				src.at.Store(s.now().UnixNano())
			})
		}()
	}
	wg.Wait()
}

// IsValidRootForHeight asks the sources in order. A source that says yes
// is believed: its header was held to its work (or it is this host's own
// daemon). A source that does not hold the height, or fails, is passed
// over. With no yes, the answer is no when some source answered, and the
// errors when none did.
func (s *Sources) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	var errs []error
	answered := false
	for _, src := range s.srcs {
		ok, err := src.c.IsValidRootForHeight(ctx, root, height)
		switch {
		case err != nil:
			errs = append(errs, fmt.Errorf("%s: %w", src.spec, err))
		case ok:
			return true, nil
		default:
			answered = true
		}
	}
	if answered {
		return false, nil
	}
	return false, errors.Join(errs...)
}

// CurrentHeight is the highest tip of the sources. A tip a source reported
// while followed, no older than three of its intervals, is used as it is;
// a source with none is asked.
func (s *Sources) CurrentHeight(ctx context.Context) (uint32, error) {
	var errs []error
	var tip uint32
	answered := false
	now := s.now()
	for _, src := range s.srcs {
		if at := src.at.Load(); at != 0 && now.Sub(time.Unix(0, at)) <= 3*s.every {
			tip, answered = max(tip, src.tip.Load()), true
			continue
		}
		h, err := src.c.CurrentHeight(ctx)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", src.spec, err))
			continue
		}
		tip, answered = max(tip, h), true
	}
	if !answered {
		return 0, errors.Join(errs...)
	}
	return tip, nil
}

// HashAt is the hash of the block at height, from the first source that
// answers its header: checked there, fields and work.
func (s *Sources) HashAt(ctx context.Context, height uint32) (chainhash.Hash, error) {
	errs := []error{}
	for _, src := range s.srcs {
		if src.c.Kind == headers.Native {
			continue
		}
		h, err := src.c.HeaderAt(ctx, height)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", src.spec, err))
			continue
		}
		return h.Hash, nil
	}
	if len(errs) == 0 {
		return chainhash.Hash{}, fmt.Errorf("%w: no source serves header fields, so none answers a block's hash", ErrConfig)
	}
	return chainhash.Hash{}, errors.Join(errs...)
}
