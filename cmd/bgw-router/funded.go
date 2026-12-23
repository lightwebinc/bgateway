package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lightwebinc/bgateway/internal/policy"
)

// The funded-state feed input (docs/bflow-seam.md): -funded-feed names
// bflow's feed, an HTTP URL on a loopback IP literal (a bflow payee or
// bflow-agent, GET /v1/funded) or a file the same process writes
// atomically. The router polls it every -funded-poll and applies each good
// document to the policy's funded rule. A poll that fails, or a document
// that does not parse, is generated in the future, is older than the one
// held, or was generated longer than the credit window ago, changes
// nothing: the rule keeps the last known state for the credit window
// (measured from the held feed's generated_at), then throttles every
// publisher.

// DefaultFundedPoll is the feed poll interval.
const DefaultFundedPoll = time.Second

// feedTimeout bounds one poll.
const feedTimeout = 5 * time.Second

// Poll outcomes.
const (
	pollOK = iota
	pollError
	pollRefused
	pollStale
	numPollResults
)

var pollNames = [numPollResults]string{"ok", "error", "refused", "stale"}

type fundedFeed struct {
	src    string
	u      *url.URL
	client *http.Client
	f      *policy.Funded
	now    func() time.Time
	polls  [numPollResults]atomic.Uint64
	last   atomic.Value // string: the last poll error, for the log
	// channels judges the publishers the rule registers a channel for
	// (channel.go); nil when it registers none.
	channels *channelDoor
}

// newFundedFeed checks spec: http://<loopback IP literal>:<port>/<path> or
// a file path.
func newFundedFeed(spec string, f *policy.Funded) (*fundedFeed, error) {
	if f == nil {
		return nil, errors.New("-funded-feed needs a policy with a \"funded\" rule")
	}
	ff := &fundedFeed{src: spec, f: f, now: time.Now}
	if strings.Contains(spec, "://") {
		u, err := url.Parse(spec)
		if err != nil {
			return nil, fmt.Errorf("-funded-feed: %w", err)
		}
		if u.Scheme != "http" || u.User != nil || u.Host == "" {
			return nil, fmt.Errorf("-funded-feed %q is not a plain http URL", spec)
		}
		if err := checkLoopback(u.Host); err != nil {
			return nil, fmt.Errorf("-funded-feed: %w", err)
		}
		ff.u = u
		ff.client = &http.Client{
			Timeout:       feedTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("redirect refused") },
		}
	} else if spec == "" {
		return nil, errors.New("-funded-feed is empty")
	}
	return ff, nil
}

// read fetches the document, bounded before it is held.
func (ff *fundedFeed) read(ctx context.Context) ([]byte, error) {
	if ff.u == nil {
		fh, err := os.Open(ff.src)
		if err != nil {
			return nil, err
		}
		defer fh.Close()
		if st, err := fh.Stat(); err == nil && st.Size() > policy.MaxFeedBytes {
			return nil, fmt.Errorf("%s: %d bytes, at most %d", ff.src, st.Size(), policy.MaxFeedBytes)
		}
		return readBounded(fh, policy.MaxFeedBytes)
	}
	ctx, cancel := context.WithTimeout(ctx, feedTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ff.u.String(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := ff.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}
	if resp.ContentLength > policy.MaxFeedBytes {
		return nil, fmt.Errorf("%d bytes, at most %d", resp.ContentLength, policy.MaxFeedBytes)
	}
	return readBounded(resp.Body, policy.MaxFeedBytes)
}

func readBounded(r io.Reader, max int64) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, max+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > max {
		return nil, fmt.Errorf("more than %d bytes", max)
	}
	return b, nil
}

// poll reads and applies the feed once.
func (ff *fundedFeed) poll(ctx context.Context) error {
	raw, err := ff.read(ctx)
	if err != nil {
		ff.polls[pollError].Add(1)
		ff.last.Store(err.Error())
		return err
	}
	feed, err := policy.ParseFeed(raw)
	if err != nil {
		ff.polls[pollRefused].Add(1)
		ff.last.Store(err.Error())
		return err
	}
	if err := ff.f.Apply(feed, ff.now()); err != nil {
		if errors.Is(err, policy.ErrFeedFuture) {
			ff.polls[pollRefused].Add(1)
		} else {
			ff.polls[pollStale].Add(1)
		}
		ff.last.Store(err.Error())
		return err
	}
	ff.polls[pollOK].Add(1)
	return nil
}

// run polls every interval until ctx ends, logging a change between a good
// and a failing feed once, not every poll.
func (ff *fundedFeed) run(ctx context.Context, interval time.Duration, logw io.Writer) {
	if interval <= 0 {
		interval = DefaultFundedPoll
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	failing := false
	for {
		err := ff.poll(ctx)
		switch {
		case err != nil && !failing:
			fmt.Fprintf(logw, "bgw-router: funded-state feed %s: %v (holding the last known state for the credit window)\n", ff.src, err)
			failing = true
		case err == nil && failing:
			fmt.Fprintf(logw, "bgw-router: funded-state feed %s: reading again\n", ff.src)
			failing = false
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// writeMetrics writes the feed's counters and state.
func (ff *fundedFeed) writeMetrics(w func(format string, args ...any)) {
	st := ff.f.Status(ff.now())
	w("# HELP bgw_router_funded_feed_polls_total Funded-state feed polls, per result (error: unreadable; refused: did not parse or generated in the future; stale: older than the credit window or than the feed held).\n# TYPE bgw_router_funded_feed_polls_total counter\n")
	for i, n := range pollNames {
		w("bgw_router_funded_feed_polls_total{result=%q} %d\n", n, ff.polls[i].Load())
	}
	stale := 0
	if st.Stale {
		stale = 1
	}
	w("# HELP bgw_router_funded_feed_stale 1 while no feed generated within the credit window is held (every publisher is throttled).\n# TYPE bgw_router_funded_feed_stale gauge\nbgw_router_funded_feed_stale %d\n", stale)
	if st.Have {
		w("# HELP bgw_router_funded_feed_age_seconds Seconds since the held feed's generated_at.\n# TYPE bgw_router_funded_feed_age_seconds gauge\nbgw_router_funded_feed_age_seconds %.3f\n", st.Age.Seconds())
	}
	w("# HELP bgw_router_funded_credit_window_seconds The credit window in force.\n# TYPE bgw_router_funded_credit_window_seconds gauge\nbgw_router_funded_credit_window_seconds %.3f\n", st.Window.Seconds())
	w("# HELP bgw_router_funded_publishers Publishers the feed held lists, per state.\n# TYPE bgw_router_funded_publishers gauge\n")
	for s := policy.FeedFunded; s <= policy.FeedDropped; s++ {
		w("bgw_router_funded_publishers{state=%q} %d\n", s.String(), st.Counts[s])
	}
	if ff.channels != nil {
		ff.channels.writeMetrics(w)
	}
}
