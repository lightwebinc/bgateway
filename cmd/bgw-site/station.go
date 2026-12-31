package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/flowtap"
	"github.com/lightwebinc/bgateway/internal/fwd"
	"github.com/lightwebinc/bgateway/internal/link"
	"github.com/lightwebinc/bgateway/internal/linksock"
	"github.com/lightwebinc/bgateway/internal/policy"
	"github.com/lightwebinc/bgateway/internal/realtree"
	"github.com/lightwebinc/bgateway/internal/site"
	"github.com/lightwebinc/bgateway/internal/stamp"
	"github.com/lightwebinc/bgateway/internal/stampslog"
	"github.com/lightwebinc/bgateway/internal/transit"
)

// maxNeighbors bounds a station's neighbors, and maxTransit the stations
// one network names.
const (
	maxNeighbors = 64
	maxTransit   = 16
)

// transitUse names a transit station a network may reach gateways through:
// its key, and its transit topic, on which the hop link to it runs.
type transitUse struct {
	Station string `json:"station"`
	Topic   string `json:"topic"`
}

// stationConfig runs this host as a transit station ("transit" at the top
// of the configuration): it takes hop carriers from its neighbors on its
// transit topic, checks them and the origin's carrier inside, and sends
// them on. A host runs a station or gateways, not both.
type stationConfig struct {
	Topic      string            `json:"topic"`
	TopicProof string            `json:"topic_proof"`
	Home       string            `json:"home"`
	State      string            `json:"state"`
	Listen     string            `json:"listen"`
	Neighbors  []stationNeighbor `json:"neighbors"`
	Period     dur               `json:"period"`
	Retry      dur               `json:"retry"`
	Probe      dur               `json:"probe"`
	MSS        *int              `json:"mss"`
	// Meter meters each directed link the station carries on, per network
	// (flow5-v1 leaves on a loopback tap, read by the bflow station).
	Meter *stationMeter `json:"meter"`
	// Funded gates each neighbor on its channel with the station, from the
	// bflow station's funded-state feed: transit paid.
	Funded *stationFunded `json:"funded"`
	// selfKey is the station's identity, once its home is open.
	selfKey [33]byte
}

// stationMeter is a station's link meter.
type stationMeter struct {
	Listen string `json:"listen"`
	Period dur    `json:"period"`
	Ring   int    `json:"ring"`
}

// stationFunded is a station's door: the feed, how often it is read, and
// the rule's credit window and throttle before the first feed.
type stationFunded struct {
	Feed           string               `json:"feed"`
	Poll           dur                  `json:"poll"`
	CreditWindowMs uint64               `json:"credit_window_ms"`
	Throttle       *policy.FeedThrottle `json:"throttle"`
}

// stationNeighbor is a gateway or another station the station has a hop
// link with. With an address the station opens the link; without one the
// neighbor does. Reach names the gateways beyond a neighbor station that
// batches for go to it.
type stationNeighbor struct {
	Key     string   `json:"key"`
	Address string   `json:"address"`
	Reach   []string `json:"reach"`
	// Channel is the channel id (64 lowercase hex) the neighbor pays the
	// station on; with "funded", every neighbor names one.
	Channel string `json:"channel"`
	// Networks names the networks (their topics) the station carries for
	// the neighbor, from it or to it; with "meter", every neighbor names
	// one at least, and a carrier on a network not named for both its
	// neighbors is refused before it is metered.
	Networks []string `json:"networks"`
	// SendCap is the most the station sends the neighbor in a meter
	// period, in bytes, or "unlimited"; with "funded" every neighbor has
	// one. SenderShare is the most any one other neighbor may use of it, in
	// percent (0 is defaultSenderShare).
	SendCap     *sendCap `json:"send_cap"`
	SenderShare uint64   `json:"sender_share"`
}

// defaultSenderShare is "sender_share" when it is not set.
const defaultSenderShare = 50

// sendCap is a "send_cap": a number of bytes, or "unlimited".
type sendCap struct {
	bytes     uint64
	unlimited bool
}

func (c *sendCap) UnmarshalJSON(b []byte) error {
	if string(b) == `"unlimited"` {
		*c = sendCap{unlimited: true}
		return nil
	}
	n, err := strconv.ParseUint(string(b), 10, 64)
	if err != nil || n == 0 || n > transit.MaxCapBytes {
		return fmt.Errorf(`"send_cap" is 1 to %d bytes a meter period, or "unlimited"`, uint64(transit.MaxCapBytes))
	}
	*c = sendCap{bytes: n}
	return nil
}

// capOf sets a neighbor's send cap from its configuration.
func (s *stationConfig) capOf(nb *stationNeighbor, sn *transit.StationNeighbor) error {
	c := nb.SendCap
	switch {
	case c != nil && s.Meter == nil:
		return errors.New(`"send_cap" needs "meter": it counts what the meter bills`)
	case c == nil && s.Funded != nil:
		return errors.New(`"funded" needs each neighbor's "send_cap" (bytes a meter period, or "unlimited"): its channel is billed for what the station sends it`)
	case (c == nil || c.unlimited) && nb.SenderShare != 0:
		return errors.New(`"sender_share" without a "send_cap" in bytes`)
	case c == nil:
		return nil
	case c.unlimited:
		sn.Uncapped = true
		return nil
	}
	sn.Cap = &transit.Cap{Bytes: c.bytes, Share: nb.SenderShare}
	if sn.Cap.Share == 0 {
		sn.Cap.Share = defaultSenderShare
	}
	if err := sn.Cap.Check(); err != nil {
		return fmt.Errorf(`"send_cap": %w`, err)
	}
	return nil
}

func parseKey(s string) ([33]byte, error) {
	var k [33]byte
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != 33 || (b[0] != 2 && b[0] != 3) {
		return k, fmt.Errorf("%q is not a compressed public key in hex", s)
	}
	copy(k[:], b)
	return k, nil
}

// checkTransitUse checks a network's "transit" and "hop_limit".
func checkTransitUse(n *network, who string) error {
	if len(n.Transit) > maxTransit {
		return fmt.Errorf(`%s: at most %d "transit" stations`, who, maxTransit)
	}
	if n.HopLimit != 0 && len(n.Transit) == 0 {
		return fmt.Errorf(`%s: "hop_limit" is set without "transit"`, who)
	}
	once := map[string]bool{}
	for _, t := range n.Transit {
		if _, err := parseKey(t.Station); err != nil {
			return fmt.Errorf(`%s: "transit": "station": %w`, who, err)
		}
		if _, _, err := postage.ParseTopicName(t.Topic); err != nil {
			return fmt.Errorf(`%s: "transit": %q is not a provable topic: the station's transit topic is`, who, t.Topic)
		}
		if once[t.Station] {
			return fmt.Errorf(`%s: "transit" names station %s twice`, who, t.Station)
		}
		once[t.Station] = true
	}
	return nil
}

// transitOf is a network's transit stations, checked.
func transitOf(n *network) []site.TransitStation {
	out := make([]site.TransitStation, 0, len(n.Transit))
	for _, t := range n.Transit {
		k, _ := parseKey(t.Station)
		out = append(out, site.TransitStation{Key: k, Network: objfmt.TopicID(t.Topic)})
	}
	return out
}

// check checks a station's configuration; paths are made absolute by abs.
func (s *stationConfig) check(abs func(*string)) error {
	for _, p := range []*string{&s.TopicProof, &s.Home, &s.State} {
		abs(p)
	}
	// The feed is a file or a URL: a URL is left as it is written.
	if f := s.Funded; f != nil && f.Feed != "" {
		if u, err := url.Parse(f.Feed); err != nil || u.Scheme == "" {
			abs(&f.Feed)
		}
	}
	switch {
	case s.Topic == "" || s.TopicProof == "" || s.Home == "" || s.State == "" || s.Listen == "":
		return errors.New(`"transit": "topic", "topic_proof", "home", "state" and "listen" are required`)
	case !strings.HasPrefix(s.Topic, postage.TopicPrefix):
		return fmt.Errorf(`"transit": %q is not a provable topic: the transit topic names the station's owner`, s.Topic)
	case len(s.Neighbors) == 0 || len(s.Neighbors) > maxNeighbors:
		return fmt.Errorf(`"transit": %d "neighbors": 1 to %d`, len(s.Neighbors), maxNeighbors)
	case time.Duration(s.Period) != 0 && time.Duration(s.Period) < 2*link.Skew:
		return fmt.Errorf(`"transit": "period" must be at least %s`, 2*link.Skew)
	case time.Duration(s.Period) > site.MaxPeriod:
		return fmt.Errorf(`"transit": "period" is at most %s`, site.MaxPeriod)
	case time.Duration(s.Retry) != 0 && time.Duration(s.Retry) < time.Second:
		return errors.New(`"transit": "retry" must be at least 1s: every stream costs a stamp`)
	case time.Duration(s.Probe) != 0 && (time.Duration(s.Probe) < link.MinProbe || time.Duration(s.Probe) > link.MaxProbe):
		return fmt.Errorf(`"transit": "probe" must be %s to %s`, link.MinProbe, link.MaxProbe)
	case !mssOK(s.MSS):
		return fmt.Errorf(`"transit": "mss" is 0 (none) or %d to %d`, linksock.MinMSS, linksock.MaxMSS)
	}
	if _, err := netip.ParseAddrPort(s.Listen); err != nil {
		return fmt.Errorf(`"transit": "listen": %w`, err)
	}
	if m := s.Meter; m != nil {
		if err := flowtap.CheckLoopback(m.Listen); err != nil {
			return fmt.Errorf(`"transit": "meter.listen": %w: the meter carries billing evidence and never leaves the host`, err)
		}
		if _, err := flowtap.New(flowtap.Config{Period: time.Duration(m.Period), Ring: m.Ring}); err != nil {
			return fmt.Errorf(`"transit": "meter": %w`, err)
		}
	}
	if f := s.Funded; f != nil {
		if s.Meter == nil {
			return errors.New(`"transit": "funded" needs "meter": a paid station bills what it meters`)
		}
		if _, err := newFeedSource(f.Feed); err != nil {
			return fmt.Errorf(`"transit": "funded.feed": %w`, err)
		}
		if time.Duration(f.Poll) < 0 || time.Duration(f.Poll) > time.Minute {
			return errors.New(`"transit": "funded.poll" is 0 (1s) to 1m`)
		}
		if _, err := policy.NewFunded(policy.FundedRule{CreditWindowMs: f.CreditWindowMs, Throttle: f.Throttle}, bucketMTU); err != nil {
			return fmt.Errorf(`"transit": "funded": %w`, err)
		}
	}
	_, err := s.neighbors()
	if err == nil {
		_, err = s.channels()
	}
	return err
}

// channels is each neighbor's channel, checked: with "funded" every
// neighbor names one, and no two the same; without it none does.
func (s *stationConfig) channels() (map[[33]byte][32]byte, error) {
	out := map[[33]byte][32]byte{}
	used := map[[32]byte]bool{}
	for _, nb := range s.Neighbors {
		k, _ := parseKey(nb.Key)
		switch {
		case s.Funded == nil && nb.Channel != "":
			return nil, fmt.Errorf(`"transit": "neighbors": %s: "channel" without "funded"`, nb.Key)
		case s.Funded == nil:
			continue
		case nb.Channel == "":
			return nil, fmt.Errorf(`"transit": "neighbors": %s: "funded" needs each neighbor's "channel"`, nb.Key)
		}
		id, err := policy.ParseChannelID(nb.Channel)
		if err != nil {
			return nil, fmt.Errorf(`"transit": "neighbors": %s: "channel": %w`, nb.Key, err)
		}
		if used[id] {
			return nil, fmt.Errorf(`"transit": "neighbors": channel %s is named twice`, nb.Channel)
		}
		used[id] = true
		out[k] = id
	}
	return out, nil
}

// neighbors is the station's neighbors, checked.
func (s *stationConfig) neighbors() ([]transit.StationNeighbor, error) {
	id := objfmt.TopicID(s.Topic)
	once := map[[33]byte]bool{}
	links := 0
	out := make([]transit.StationNeighbor, 0, len(s.Neighbors))
	for _, nb := range s.Neighbors {
		k, err := parseKey(nb.Key)
		if err != nil {
			return nil, fmt.Errorf(`"transit": "neighbors": %w`, err)
		}
		if once[k] {
			return nil, fmt.Errorf(`"transit": "neighbors" names %s twice`, nb.Key)
		}
		once[k] = true
		sn := transit.StationNeighbor{Neighbor: transit.Neighbor{Key: k, Network: id}}
		if nb.Address != "" {
			a, err := netip.ParseAddrPort(nb.Address)
			if err != nil {
				return nil, fmt.Errorf(`"transit": "neighbors": %s: "address": %w`, nb.Key, err)
			}
			sn.Locators = []fwd.Locator{{Addr: a, Priority: 1, Weight: 1}}
		}
		for _, r := range nb.Reach {
			rk, err := parseKey(r)
			if err != nil {
				return nil, fmt.Errorf(`"transit": "neighbors": %s: "reach": %w`, nb.Key, err)
			}
			sn.Reach = append(sn.Reach, rk)
		}
		if s.Meter != nil && len(nb.Networks) == 0 {
			return nil, fmt.Errorf(`"transit": "neighbors": %s: "meter" needs each neighbor's "networks"`, nb.Key)
		}
		seen := map[string]bool{}
		for _, n := range nb.Networks {
			if n == "" || seen[n] {
				return nil, fmt.Errorf(`"transit": "neighbors": %s: "networks": %q is empty or named twice`, nb.Key, n)
			}
			seen[n] = true
			sn.Networks = append(sn.Networks, objfmt.TopicID(n))
		}
		if err := s.capOf(&nb, &sn); err != nil {
			return nil, fmt.Errorf(`"transit": "neighbors": %s: %w`, nb.Key, err)
		}
		links += 2 * len(nb.Networks)
		out = append(out, sn)
	}
	if s.Meter != nil && links > flowtap.MaxLinks {
		return nil, fmt.Errorf(`"transit": "neighbors": the networks named need %d meter links, more than %d (two per neighbor and network)`, links, flowtap.MaxLinks)
	}
	return out, nil
}

// serveStation runs this host as a transit station until ctx ends. Its
// counters are written as one JSON line on stderr every stats, and on
// stdout at the end.
func serveStation(ctx context.Context, c *config, check bool, stats time.Duration, stdout, stderr io.Writer) error {
	s := c.Transit
	tracker, follow, err := openHeaders(ctx, c)
	if err != nil {
		return fmt.Errorf("headers: %w", err)
	}
	topic, err := proveTopic(ctx, tracker, s.Topic, s.TopicProof)
	if err != nil {
		return err
	}
	h, err := realtree.Open(s.Home)
	if err != nil {
		return err
	}
	defer h.Close()
	var id [33]byte
	copy(id[:], h.Signer().Identity.Compressed())
	if id != topic.Owner {
		// The transit topic is the station's own: its proof names the key
		// its hop links are opened under.
		return fmt.Errorf(`"transit": the home's identity %x is not the owner of %s`, id, s.Topic)
	}
	s.selfKey = id
	ns, err := s.neighbors()
	if err != nil {
		return err
	}
	stamps := h.Stamps()
	if stamps.Left() == 0 {
		return fmt.Errorf("%w in %s: no sheet with stamps left", realtree.ErrNoTree, s.Home)
	}
	if check {
		_, _ = fmt.Fprintf(stdout, "transit station %x on %s: %d neighbors, %d stamps\n", id, s.Topic, len(ns), stamps.Left())
		return nil
	}
	if err := os.MkdirAll(s.State, 0o700); err != nil {
		return err
	}
	// Two records of stamps used: the hop links' (the neighbors' hop
	// carriers) and the origins' (the carriers inside), each its own.
	hopSeen, err := openRecord(stderr, "transit", filepath.Join(s.State, "stamps-used.log"))
	if err != nil {
		return err
	}
	defer func() { _ = hopSeen.Close() }()
	originSeen, err := openRecord(stderr, "transit", filepath.Join(s.State, "origin-stamps-used.log"))
	if err != nil {
		return err
	}
	defer func() { _ = originSeen.Close() }()
	// Both records' prunes are counted in the station's line
	// (stamps_pruned, stamps_prune_errors); only a failure is said.
	var pruned, pruneErrs atomic.Uint64
	for _, l := range []*stampslog.Record{hopSeen, originSeen} {
		n, err := forget(ctx, l, tracker, maxAge(c))
		if err != nil {
			return fmt.Errorf("the record of stamps used: %w", err)
		}
		pruned.Add(uint64(n)) //nolint:gosec // a count
		stop := stampslog.Start(ctx, l, tracker, maxAge(c), 0, func(n int, err error) {
			if err != nil {
				pruneErrs.Add(1)
				_, _ = fmt.Fprintf(stderr, "bgw-site: transit: the record of stamps used: %v\n", err)
				return
			}
			pruned.Add(uint64(n)) //nolint:gosec // a count
		})
		defer stop() // before the log closes
	}
	verifier := func(seen postage.Seen) *postage.Verifier {
		return &postage.Verifier{Headers: tracker, MaxBytes: stamp.MaxProof,
			Policy: postage.Policy{MinValue: minValue(c), MaxAge: maxAge(c), MinConf: 1, Seen: seen}}
	}
	logf := func(format string, args ...any) {
		_, _ = fmt.Fprintf(stderr, "bgw-site: transit: "+format+"\n", args...)
	}
	pay, err := s.pay(logf)
	if err != nil {
		return err
	}
	st, err := transit.NewStation(transit.StationConfig{
		Links: transit.Config{Wallet: h.Wallet(), Originator: realtree.Originator, Identity: id, Verifier: verifier(hopSeen), Stamps: stamps,
			Period: time.Duration(s.Period), Retry: time.Duration(s.Retry), Probe: time.Duration(s.Probe), MSS: mssOf(s.MSS), Logf: logf},
		Origin: verifier(originSeen), Neighbors: ns, Door: pay.door, Meter: pay.tap})
	if err != nil {
		return err
	}
	ln, err := (&net.ListenConfig{Control: linksock.Control(linksock.Size(mssOf(s.MSS)))}).Listen(ctx, "tcp", s.Listen)
	if err != nil {
		return fmt.Errorf(`"transit": "listen": %w`, err)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if follow != nil {
		go follow(ctx)
	}
	_, _ = fmt.Fprintf(stderr, "bgw-site: transit station %x on %s (%x) at %s: %d neighbors, %d stamps\n",
		id, s.Topic, topic.ID, ln.Addr(), len(ns), stamps.Left())
	stopPay, err := pay.run(ctx, stderr)
	if err != nil {
		return err
	}
	defer stopPay()
	report := func(w io.Writer) {
		line := map[string]any{"transit": s.Topic, "stamps_pruned": pruned.Load(), "stamps_prune_errors": pruneErrs.Load()}
		for k, v := range st.Snapshot() {
			line[k] = v
		}
		pay.report(line)
		_ = json.NewEncoder(w).Encode(line)
	}
	if stats > 0 {
		go func() {
			t := time.NewTicker(stats)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					report(stderr)
				}
			}
		}()
	}
	st.Run(ctx, ln)
	st.Close()
	if err := stamps.Release(); err != nil {
		_, _ = fmt.Fprintf(stderr, "bgw-site: transit: %v\n", err)
	}
	stamps.Settle()
	report(stdout)
	return nil
}
