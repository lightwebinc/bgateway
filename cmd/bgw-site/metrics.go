package main

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/lightwebinc/bgateway/internal/flowtap"
	"github.com/lightwebinc/bgateway/internal/members"
	"github.com/lightwebinc/bgateway/internal/records"
	"github.com/lightwebinc/bgateway/internal/site"
)

// Metrics: every counter of every network, in the Prometheus text format.
// The one label is the network's name, of which a gateway has at most
// maxNetworks; nothing a peer sends names a series.

// gauges are the snapshot's values that go up and down.
var gauges = func() map[string]bool {
	out := map[string]bool{"links": true, "links_up": true,
		// What a network's bounds hold now (site.Bounds).
		"out_queued": true, "out_queued_max": true, "in_queued": true, "checks_busy": true, "openings_busy": true,
		"topic_conns": true, "deliver_conns": true,
		// The peerings in force that the table acts on.
		"peerings": true,
		// Levels, not counts of events: the period keys held, the gateways
		// the table sets aside, and the hop links.
		"topic_keys": true, "site_unbound": true, "routes_two_sites": true, "hop_links": true, "hop_links_up": true}
	for _, g := range records.Gauges {
		out[g] = true
	}
	for _, g := range members.Gauges {
		out[g] = true
	}
	return out
}()

// metricsAddr is where -metrics listens: a bare port, or ":port", is that
// port on the loopback address; anything else is taken as written.
func metricsAddr(s string) string {
	if !strings.Contains(s, ":") {
		return net.JoinHostPort("127.0.0.1", s)
	}
	if strings.HasPrefix(s, ":") {
		return "127.0.0.1" + s
	}
	return s
}

func label(s string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(s)
}

// writeMetrics writes the networks' counters, one family at a time.
// bgw_site_network_up is 1 for a network that runs and 0 for one that was
// skipped at the start or has stopped since.
func writeMetrics(w io.Writer, up []*running, skipped []string, lane *site.Lane, tap *flowtap.Tap, now time.Time) {
	type sample struct {
		network string
		value   float64
	}
	families := map[string][]sample{}
	kind := map[string]string{}
	add := func(name, typ, network string, v float64) {
		families[name] = append(families[name], sample{network, v})
		kind[name] = typ
	}
	for _, name := range skipped {
		add("bgw_site_network_up", "gauge", name, 0)
	}
	for _, r := range up {
		name := r.cfg.Name
		r.mu.Lock()
		if r.closed || r.net == nil || r.net.Dead() {
			r.mu.Unlock()
			add("bgw_site_network_up", "gauge", name, 0)
			continue
		}
		add("bgw_site_network_up", "gauge", name, 1)
		snap := r.net.Snapshot()
		if r.src != nil {
			// A network on records: what was taken and refused, by where it
			// came from and why, the table's generation, when a host last
			// answered, and the records in force by kind.
			for k, v := range r.src.Snapshot() {
				snap[k] = v
			}
			for k, v := range r.peerRecords() {
				snap[k] = v
			}
		}
		if r.grp != nil {
			for k, v := range r.grp.Snapshot() {
				snap[k] = v
			}
		}
		for k, v := range snap {
			if gauges[k] {
				add("bgw_site_"+k, "gauge", name, float64(v))
			} else {
				add("bgw_site_"+k+"_total", "counter", name, float64(v))
			}
		}
		// The bounds the network runs by, so that what is used can be
		// read against them. 0 stamps a second is no bound.
		b := r.net.Bounds()
		add("bgw_site_bound_queue", "gauge", name, float64(b.Queue))
		add("bgw_site_bound_checks", "gauge", name, float64(b.Checks))
		add("bgw_site_bound_openings", "gauge", name, site.MaxChecks)
		add("bgw_site_bound_deliver_queue", "gauge", name, float64(b.Inbox))
		add("bgw_site_bound_stamps_per_second", "gauge", name, b.StampsPerSecond)
		add("bgw_site_stamps_left", "gauge", name, float64(r.stamps.Left()))
		add("bgw_site_stamps_pruned_total", "counter", name, float64(r.pruned.Load()))
		add("bgw_site_stamps_prune_errors_total", "counter", name, float64(r.pruneErrs.Load()))
		add("bgw_site_table_expiry_seconds", "gauge", name, r.net.Expires().Sub(now).Seconds())
		if r.table != nil {
			add("bgw_site_table_sequence", "gauge", name, float64(r.table.Sequence))
		}
		r.mu.Unlock()
	}
	// The shared delivery listener belongs to no network: its counters
	// carry no label.
	if lane != nil {
		for k, v := range lane.Snapshot() {
			if gauges[k] {
				add("bgw_site_"+k, "gauge", "", float64(v))
			} else {
				add("bgw_site_"+k+"_total", "counter", "", float64(v))
			}
		}
	}
	// So do the link meter's.
	if tap != nil {
		st := tap.Stats()
		add("bgw_site_meter_links", "gauge", "", float64(st.Links))
		add("bgw_site_meter_ring_records", "gauge", "", float64(st.RingRecords))
		add("bgw_site_meter_records_total", "counter", "", float64(st.Records))
		add("bgw_site_meter_records_dropped_total", "counter", "", float64(st.RingDropped))
	}
	names := make([]string, 0, len(families))
	for n := range families {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		fmt.Fprintf(w, "# TYPE %s %s\n", n, kind[n])
		for _, s := range families[n] {
			if s.network == "" {
				fmt.Fprintf(w, "%s %g\n", n, s.value)
				continue
			}
			fmt.Fprintf(w, "%s{network=\"%s\"} %g\n", n, label(s.network), s.value)
		}
	}
}

// metricsServer serves the counters at /metrics.
func metricsServer(up []*running, skipped []string, lane *site.Lane, tap *flowtap.Tap) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		writeMetrics(w, up, skipped, lane, tap, time.Now())
	})
	return &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
}
