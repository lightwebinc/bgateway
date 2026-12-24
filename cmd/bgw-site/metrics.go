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
	out := map[string]bool{"links": true, "links_up": true}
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
func writeMetrics(w io.Writer, up []*running, skipped []string, lane *site.Lane, tap *flowtap.Tap, hdr map[string]uint64, now time.Time) {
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
		if r.closed || r.net == nil {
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
		add("bgw_site_stamps_left", "gauge", name, float64(r.stamps.Left()))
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
			add("bgw_site_"+k+"_total", "counter", "", float64(v))
		}
	}
	// Nor do the header sources.
	for k, v := range hdr {
		add("bgw_site_"+k+"_total", "counter", "", float64(v))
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
func metricsServer(up []*running, skipped []string, lane *site.Lane, tap *flowtap.Tap, hdr func() map[string]uint64) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		var h map[string]uint64
		if hdr != nil {
			h = hdr()
		}
		writeMetrics(w, up, skipped, lane, tap, h, time.Now())
	})
	return &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
}
