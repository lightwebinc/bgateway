package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"sync"
	"time"

	"github.com/lightwebinc/bgateway/internal/flowtap"
	"github.com/lightwebinc/bgateway/internal/policy"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/transit"
)

// Transit paid (program 39 S7 item 4): a station's link meter, served on a
// loopback tap for its bflow station, and its door, which reads that bflow
// station's funded-state feed for each neighbor's channel
// (internal/transit/door.go).

// bucketMTU sizes a slowed neighbor's bucket: one whole hop carrier.
const bucketMTU = record.MaxHopObject + record.HopHeader

// feedTimeout bounds one read of the feed.
const feedTimeout = 5 * time.Second

// feedSource is the feed's place: a plain http URL to a loopback IP
// literal, or a file.
type feedSource struct {
	path   string
	u      *url.URL
	client *http.Client
}

func newFeedSource(spec string) (*feedSource, error) {
	if spec == "" {
		return nil, errors.New("empty")
	}
	fs := &feedSource{path: spec}
	if u, err := url.Parse(spec); err == nil && u.Scheme != "" {
		if u.Scheme != "http" || u.User != nil || u.Host == "" {
			return nil, fmt.Errorf("%q is not a plain http URL", spec)
		}
		if err := flowtap.CheckLoopback(u.Host); err != nil {
			return nil, err
		}
		fs.u = u
		fs.client = &http.Client{Timeout: feedTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("redirect refused") }}
	}
	return fs, nil
}

// read fetches the document, bounded before it is held.
func (fs *feedSource) read(ctx context.Context) ([]byte, error) {
	var r io.Reader
	if fs.u == nil {
		fh, err := os.Open(fs.path)
		if err != nil {
			return nil, err
		}
		defer func() { _ = fh.Close() }()
		r = fh
	} else {
		ctx, cancel := context.WithTimeout(ctx, feedTimeout)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, fs.u.String(), nil)
		if err != nil {
			return nil, err
		}
		resp, err := fs.client.Do(req)
		if err != nil {
			return nil, err
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("status %d", resp.StatusCode)
		}
		r = resp.Body
	}
	b, err := io.ReadAll(io.LimitReader(r, policy.MaxFeedBytes+1))
	if err != nil {
		return nil, err
	}
	if len(b) > policy.MaxFeedBytes {
		return nil, fmt.Errorf("more than %d bytes", policy.MaxFeedBytes)
	}
	return b, nil
}

// payTransit is a station's meter and door; both nil when unpaid.
type payTransit struct {
	cfg  *stationConfig
	tap  *flowtap.Tap
	door *transit.Door
	f    *policy.Funded
	src  *feedSource
	logf func(string, ...any)

	mu      sync.Mutex
	polls   map[string]uint64 // ok, error, refused
	lastErr string
}

// pay makes the station's meter and door from its configuration.
func (s *stationConfig) pay(logf func(string, ...any)) (*payTransit, error) {
	p := &payTransit{cfg: s, logf: logf, polls: map[string]uint64{}}
	if m := s.Meter; m != nil {
		tap, err := flowtap.New(flowtap.Config{Period: time.Duration(m.Period), Ring: m.Ring})
		if err != nil {
			return nil, fmt.Errorf(`"transit": "meter": %w`, err)
		}
		p.tap = tap
	}
	if fc := s.Funded; fc != nil {
		chans, err := s.channels()
		if err != nil {
			return nil, err
		}
		if p.f, err = policy.NewFunded(policy.FundedRule{CreditWindowMs: fc.CreditWindowMs, Throttle: fc.Throttle}, bucketMTU); err != nil {
			return nil, err
		}
		if p.src, err = newFeedSource(fc.Feed); err != nil {
			return nil, err
		}
		if p.door, err = transit.NewDoor(p.f, chans, nil); err != nil {
			return nil, err
		}
	}
	return p, nil
}

// poll reads and applies the feed once.
func (p *payTransit) poll(ctx context.Context) {
	result, why := "ok", ""
	raw, err := p.src.read(ctx)
	switch {
	case err != nil:
		result, why = "error", err.Error()
	default:
		f, err := policy.ParseFeed(raw)
		if err == nil {
			err = p.f.Apply(f, time.Now())
		}
		if err != nil {
			result, why = "refused", err.Error()
		}
	}
	p.mu.Lock()
	p.polls[result]++
	changed := why != p.lastErr
	p.lastErr = why
	p.mu.Unlock()
	if changed {
		if why == "" {
			p.logf("funded-state feed %s: reading again", p.src.path)
		} else {
			p.logf("funded-state feed %s: %s (holding the last known state for the credit window)", p.src.path, why)
		}
	}
}

// run serves the meter's tap and polls the feed until ctx ends; stop ends
// both and flushes the meter's open period.
func (p *payTransit) run(ctx context.Context, stderr io.Writer) (stop func(), err error) {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	var srv *http.Server
	if p.tap != nil {
		ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", p.cfg.Meter.Listen)
		if err != nil {
			cancel()
			return nil, fmt.Errorf(`"transit": "meter.listen": %w`, err)
		}
		srv = &http.Server{Handler: p.tap.Handler(), ReadHeaderTimeout: 5 * time.Second}
		go func() { _ = srv.Serve(ln) }()
		_, _ = fmt.Fprintf(stderr, "bgw-site: transit meter at http://%s%s, period %v, epoch %d\n", ln.Addr(), flowtap.TapPath, p.tap.Period(), p.tap.Epoch())
		wg.Add(1)
		go func() {
			defer wg.Done()
			t := time.NewTicker(p.tap.Period() / 4)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					p.tap.Roll()
				}
			}
		}()
	}
	if p.door != nil {
		every := time.Duration(p.cfg.Funded.Poll)
		if every == 0 {
			every = time.Second
		}
		p.poll(ctx)
		wg.Add(1)
		go func() {
			defer wg.Done()
			t := time.NewTicker(every)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					p.poll(ctx)
				}
			}
		}()
	}
	return func() {
		cancel()
		wg.Wait()
		if srv != nil {
			_ = srv.Close()
		}
		if p.tap != nil {
			p.tap.Flush()
		}
	}, nil
}

// report adds the door's and the meter's counters to a stats line: the
// door's verdicts, the feed's polls and age, and the bytes and batches the
// meter's leaves hold in and out (which equal the station's own
// transit_metered_* counters).
func (p *payTransit) report(line map[string]any) {
	if p.door != nil {
		line["door_funded"] = p.door.Counters.Funded.Load()
		line["door_slow"] = p.door.Counters.Slow.Load()
		line["door_stopped"] = p.door.Counters.Stopped.Load()
		st := p.f.Status(time.Now())
		line["feed_stale"] = st.Stale
		if st.Have {
			line["feed_age_ms"] = st.Age.Milliseconds()
		}
		p.mu.Lock()
		for k, v := range p.polls {
			line["feed_polls_"+k] = v
		}
		p.mu.Unlock()
	}
	if p.tap != nil {
		var inB, outB, inN, outN uint64
		self := p.cfg.selfKey
		for _, l := range p.tap.Links() {
			tot := p.tap.Totals(&l)
			if l.To == self {
				inB, inN = inB+tot.Bytes, inN+tot.Packets
			} else {
				outB, outN = outB+tot.Bytes, outN+tot.Packets
			}
		}
		line["leaves_in_bytes"], line["leaves_in"] = inB, inN
		line["leaves_out_bytes"], line["leaves_out"] = outB, outN
		line["meter_links"] = len(p.tap.Links())
	}
}
