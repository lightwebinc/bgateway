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
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/fwd"
	"github.com/lightwebinc/bgateway/internal/link"
	"github.com/lightwebinc/bgateway/internal/realtree"
	"github.com/lightwebinc/bgateway/internal/site"
	"github.com/lightwebinc/bgateway/internal/stamp"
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
}

// stationNeighbor is a gateway or another station the station has a hop
// link with. With an address the station opens the link; without one the
// neighbor does. Reach names the gateways beyond a neighbor station that
// batches for go to it.
type stationNeighbor struct {
	Key     string   `json:"key"`
	Address string   `json:"address"`
	Reach   []string `json:"reach"`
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
	}
	if _, err := netip.ParseAddrPort(s.Listen); err != nil {
		return fmt.Errorf(`"transit": "listen": %w`, err)
	}
	_, err := s.neighbors()
	return err
}

// neighbors is the station's neighbors, checked.
func (s *stationConfig) neighbors() ([]transit.StationNeighbor, error) {
	id := objfmt.TopicID(s.Topic)
	once := map[[33]byte]bool{}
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
		out = append(out, sn)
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
	hopSeen, err := postage.OpenLog(filepath.Join(s.State, "stamps-used.log"))
	if err != nil {
		return err
	}
	defer func() { _ = hopSeen.Close() }()
	originSeen, err := postage.OpenLog(filepath.Join(s.State, "origin-stamps-used.log"))
	if err != nil {
		return err
	}
	defer func() { _ = originSeen.Close() }()
	for _, l := range []*postage.Log{hopSeen, originSeen} {
		if _, err := forget(ctx, l, tracker, maxAge(c)); err != nil {
			return fmt.Errorf("the record of stamps used: %w", err)
		}
	}
	policy := func(seen postage.Seen) *postage.Verifier {
		return &postage.Verifier{Headers: tracker, MaxBytes: stamp.MaxProof,
			Policy: postage.Policy{MinValue: minValue(c), MaxAge: maxAge(c), MinConf: 1, Seen: seen}}
	}
	logf := func(format string, args ...any) {
		_, _ = fmt.Fprintf(stderr, "bgw-site: transit: "+format+"\n", args...)
	}
	st, err := transit.NewStation(transit.StationConfig{
		Links: transit.Config{Wallet: h.Wallet(), Originator: realtree.Originator, Identity: id, Verifier: policy(hopSeen), Stamps: stamps,
			Period: time.Duration(s.Period), Retry: time.Duration(s.Retry), Probe: time.Duration(s.Probe), Logf: logf},
		Origin: policy(originSeen), Neighbors: ns})
	if err != nil {
		return err
	}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", s.Listen)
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
	report := func(w io.Writer) {
		line := map[string]any{"transit": s.Topic}
		for k, v := range st.Snapshot() {
			line[k] = v
		}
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
