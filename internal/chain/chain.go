// Package chain is the gateway's own headers: what every proof it checks
// is held to (a topic's ownership, a stamp, a record, a group). There is
// one for the whole gateway, from one of two places: a headers file, read
// once, or header sources that follow the chain's tip.
//
// What a source is trusted for. A source is a bcommon headers.Client. For
// a source that serves header fields the client checks that the fields
// hash to the hash claimed and that the hash is under the header's own
// target (on mainnet, under a floor). It does not check that the header
// links to the one before it, that it is of this chain, or that it sits
// at the height the source says. So one source can pass off a real header
// of another height or another chain: a single source is trusted for
// everything it says.
//
// The rule here follows from that. One source is taken only when it is
// this host's own header daemon, on a loopback address: the operator's own
// process, itself fed by several upstreams. Otherwise at least two sources
// are named, and a root or a block hash at a height is accepted only when
// two sources that answered say the same and none that answered says
// otherwise. A disagreement is a refusal, counted and logged; it is never
// settled by a count of votes. The tip is the lowest the sources report,
// and a source far ahead of the others is left out of it.
package chain

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"slices"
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

// Sources are header sources that follow the chain, as one chain.
type Sources struct {
	srcs  []*source
	need  int // sources that must say the same: 1 for this host's own daemon alone, else 2
	every time.Duration
	now   func() time.Time
	logf  func(format string, args ...any)

	disagreed, ahead atomic.Uint64
	logged           atomic.Int64 // when a disagreement was last logged, unix seconds
}

var _ Headers = (*Sources)(nil)

// Networks a source may be held to.
const (
	Mainnet = headers.Mainnet
	Testnet = headers.Testnet
	Regtest = headers.Regtest
)

// MaxAhead is how far one source's tip may be above the next lower one
// and still count. Sources that follow one chain learn a block within
// seconds of each other, and a proof is fresh for 3 blocks (borg's bound
// on an "unspent"), so a source more than 3 blocks ahead of every other is
// not reporting the tip the others will reach in the time anything here
// waits: it is left out of the tip and counted.
const MaxAhead = 3

// ErrAgreement is a question fewer than two sources answered the same.
var ErrAgreement = errors.New("chain: fewer than two header sources agree")

// ErrDisagree is a question two sources answered differently.
var ErrDisagree = errors.New("chain: the header sources disagree")

func loopback(base string) bool {
	u, err := url.Parse(base)
	if err != nil {
		return false
	}
	a, err := netip.ParseAddr(u.Hostname())
	return err == nil && a.IsLoopback()
}

// Open makes the chain of the sources named (bcommon headers.Parse), held
// to the work floor of network ("" is mainnet). It asks nothing. logf, when
// set, is told of a disagreement.
//
// One source is taken only on this host (a loopback IP literal). A bare
// URL names a header daemon's own routes, which carry no header fields: it
// too must be on this host, and it cannot answer a block's hash (HashAt).
func Open(specs []string, network string, logf func(format string, args ...any)) (*Sources, error) {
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
	if logf == nil {
		logf = func(string, ...any) {}
	}
	s := &Sources{every: headers.DefaultFollowEvery, now: time.Now, need: 2, logf: logf}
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
			return nil, fmt.Errorf("%w: %q is a header daemon's own routes, which must be on this host (a loopback IP literal); name a source on another host by its kind (chaintracks:URL, bhs:URL, arcade:URL)", ErrConfig, spec)
		case c.Kind == headers.WhatsOnChain && c.Network != network:
			return nil, fmt.Errorf("%w: %q does not serve network %q", ErrConfig, spec, network)
		}
		once[c.Base] = true
		c.Network = network
		s.srcs = append(s.srcs, &source{spec: spec, c: c})
	}
	if len(s.srcs) == 1 {
		if !loopback(s.srcs[0].c.Base) {
			return nil, fmt.Errorf("%w: %q is the only source and is not on this host: one source is trusted for every block it names, so it must be this host's own header daemon (a loopback IP literal). Name at least two sources otherwise", ErrConfig, specs[0])
		}
		s.need = 1
	}
	return s, nil
}

// Hashes reports whether enough sources can answer a block's hash.
func (s *Sources) Hashes() bool {
	k := 0
	for _, src := range s.srcs {
		if src.c.Kind != headers.Native {
			k++
		}
	}
	return k >= s.need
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

// disagree counts a disagreement and logs it, at most once a minute.
func (s *Sources) disagree(what string, height uint32) {
	s.disagreed.Add(1)
	now := s.now().Unix()
	if last := s.logged.Load(); now-last >= 60 && s.logged.CompareAndSwap(last, now) {
		s.logf("headers: THE HEADER SOURCES DISAGREE on the %s at height %d: nothing at that height is accepted until they agree", what, height)
	}
}

// tipOf is one source's tip: the one it reported while followed, when no
// older than three of its intervals, or else its answer now.
func (s *Sources) tipOf(ctx context.Context, src *source) (uint32, error) {
	if at := src.at.Load(); at != 0 && s.now().Sub(time.Unix(0, at)) <= 3*s.every {
		return src.tip.Load(), nil
	}
	return src.c.CurrentHeight(ctx)
}

// IsValidRootForHeight asks every source. The root is accepted when as
// many sources as are needed say yes and none says no. A source that
// fails, or says no while its own tip is below the height (it does not
// hold the block yet), has not answered. A yes beside a no is a
// disagreement: the answer is no. Too few answers is ErrAgreement, so a
// source that is down is not taken for a forged proof.
func (s *Sources) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	var errs []error
	yes, no := 0, 0
	for _, src := range s.srcs {
		ok, err := src.c.IsValidRootForHeight(ctx, root, height)
		switch {
		case err != nil:
			errs = append(errs, fmt.Errorf("%s: %w", src.spec, err))
		case ok:
			yes++
		default:
			if tip, err := s.tipOf(ctx, src); err != nil || tip < height {
				errs = append(errs, fmt.Errorf("%s: does not hold height %d", src.spec, height))
				continue
			}
			no++
		}
	}
	switch {
	case yes > 0 && no > 0:
		s.disagree("root", height)
		return false, nil
	case no > 0:
		return false, nil
	case yes >= s.need:
		return true, nil
	}
	return false, fmt.Errorf("%w: %d of %d said yes for height %d: %w", ErrAgreement, yes, s.need, height, errors.Join(errs...))
}

// TipRange is the tips the sources agree on: lo the lowest any source
// reports, hi the highest that is within MaxAhead of the next lower one.
// A source further ahead than that is left out and counted. Whoever asks
// measures age from hi and confirmations from lo (bcommon
// postage.TipRange), so a source that misreports its tip can make a proof
// be refused and never be accepted.
func (s *Sources) TipRange(ctx context.Context) (lo, hi uint32, err error) {
	var errs []error
	var tips []uint32
	for _, src := range s.srcs {
		h, err := s.tipOf(ctx, src)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", src.spec, err))
			continue
		}
		tips = append(tips, h)
	}
	if len(tips) < s.need {
		// One source's word for the tip is not taken, as for a block.
		return 0, 0, fmt.Errorf("%w: %d of %d answered their tip: %w", ErrAgreement, len(tips), s.need, errors.Join(errs...))
	}
	slices.Sort(tips)
	lo, hi = tips[0], tips[0]
	for i, t := range tips[1:] {
		if t-hi > MaxAhead {
			s.ahead.Add(uint64(len(tips) - 1 - i))
			break
		}
		hi = t
	}
	return lo, hi, nil
}

// CurrentHeight is the lowest tip the sources report: nothing is taken to
// be mined, old or forgotten on the word of the source that says most.
func (s *Sources) CurrentHeight(ctx context.Context) (uint32, error) {
	lo, _, err := s.TipRange(ctx)
	return lo, err
}

// HashAt is the hash of the block at height: the one as many sources as
// are needed give, when none that answers gives another. Each source
// checks the header it answers, fields and its own target.
func (s *Sources) HashAt(ctx context.Context, height uint32) (chainhash.Hash, error) {
	var errs []error
	var got chainhash.Hash
	same := 0
	for _, src := range s.srcs {
		if src.c.Kind == headers.Native {
			continue
		}
		h, err := src.c.HeaderAt(ctx, height)
		switch {
		case err != nil:
			errs = append(errs, fmt.Errorf("%s: %w", src.spec, err))
		case same > 0 && h.Hash != got:
			s.disagree("block hash", height)
			return chainhash.Hash{}, fmt.Errorf("%w on the block at height %d", ErrDisagree, height)
		default:
			got = h.Hash
			same++
		}
	}
	if same >= s.need {
		return got, nil
	}
	return chainhash.Hash{}, fmt.Errorf("%w: %d of %d answered the block at height %d: %w", ErrAgreement, same, s.need, height, errors.Join(errs...))
}

// Snapshot is the chain's counters by name: questions the sources
// answered differently, and tips left out for being ahead of the others.
func (s *Sources) Snapshot() map[string]uint64 {
	return map[string]uint64{"headers_disagreements": s.disagreed.Load(), "headers_sources_ahead": s.ahead.Load()}
}
