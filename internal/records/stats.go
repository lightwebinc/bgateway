package records

import (
	"sync/atomic"

	"github.com/lightwebinc/bvpc/vrec"
)

// Reasons a record is refused by that are this package's own, beside
// vrec.Reasons.
const (
	reasonError = "error" // the check itself failed: no verdict
	reasonFull  = "full"  // a new name past MaxNames
	reasonOther = "other" // a reason vrec has that this build does not know
)

// Reasons are every reason a refusal is counted under.
var Reasons = append(append([]string{}, vrec.Reasons...), reasonError, reasonFull, reasonOther)

// Gauges are the names of Snapshot that go up and down.
var Gauges = []string{"records_generation", "records_last_answer", "records_names", "records_grants", "records_routes",
	"records_routes_waiting", "records_routes_by_peering", "records_network", "records_peerings", "records_floors", "records_unwritten",
	"records_peerings_in_force", "records_peerings_clash", "records_grants_unchecked"}

// gauges are the records held, by kind, as the last table was built.
type gauges struct {
	names, grants, routes, waiting, peeringRoutes, network, peerings uint64
	floors                                                           uint64 // names held with no record in force: a floor alone
	pairs, clashes                                                   uint64 // peerings in force both ways and acted on; and not acted on: the prefixes clash
	unchecked                                                        uint64 // grants by evidence kind 2 or 3 whose evidence the checker refused
}

type stats struct {
	refused     map[string]map[string]*atomic.Uint64 // by source, then reason
	taken, same map[string]*atomic.Uint64            // by source
	withdrawn   atomic.Uint64                        // names a record withdrew
	expired     atomic.Uint64                        // records dropped at their own expiry
	conflicts   atomic.Uint64                        // two records under one name and sequence
	hostErrors  atomic.Uint64                        // a host that did not answer, or not to the end
	diskErrors  atomic.Uint64                        // a floor or a record that could not be written
	unwritten   atomic.Uint64                        // names whose last write failed: not yet on disk
	polls       atomic.Uint64                        // rounds of asking the hosts again
	skipped     atomic.Uint64                        // records of a network that is only peered with, not the one record kept
	generation  atomic.Uint64                        // tables built
	lastAnswer  atomic.Int64                         // when a host last answered, unix seconds
	g           atomic.Pointer[gauges]
}

func (s *stats) init() {
	s.refused, s.taken, s.same = map[string]map[string]*atomic.Uint64{}, map[string]*atomic.Uint64{}, map[string]*atomic.Uint64{}
	for _, from := range Sources {
		s.refused[from] = map[string]*atomic.Uint64{}
		for _, r := range Reasons {
			s.refused[from][r] = &atomic.Uint64{}
		}
		s.taken[from], s.same[from] = &atomic.Uint64{}, &atomic.Uint64{}
	}
	s.g.Store(&gauges{})
}

func (s *stats) refuse(from, reason string) { s.refuseN(from, reason, 1) }

func (s *stats) refuseN(from, reason string, k uint64) {
	c := s.refused[from][reason]
	if c == nil {
		c = s.refused[from][reasonOther]
	}
	c.Add(k)
}

func (s *stats) set(g gauges)   { s.g.Store(&g) }
func (s *stats) gauges() gauges { return *s.g.Load() }

// Snapshot is every counter of the records by name. A refusal is counted
// under where the record came from and why: "records_refused_host_...",
// "records_refused_topic_...", "records_refused_disk_...".
func (s *Source) Snapshot() map[string]uint64 {
	st := &s.stats
	out := map[string]uint64{}
	for from, m := range st.refused {
		for reason, c := range m {
			out["records_refused_"+from+"_"+reason] = c.Load()
		}
		out["records_taken_"+from] = st.taken[from].Load()
		out["records_same_"+from] = st.same[from].Load()
	}
	out["records_withdrawn"] = st.withdrawn.Load()
	out["records_expired"] = st.expired.Load()
	out["records_conflicts"] = st.conflicts.Load()
	out["records_host_errors"] = st.hostErrors.Load()
	out["records_disk_errors"] = st.diskErrors.Load()
	out["records_polls"] = st.polls.Load()
	out["records_generation"] = st.generation.Load()
	out["records_last_answer"] = uint64(max(st.lastAnswer.Load(), 0)) //nolint:gosec // not negative
	g := st.gauges()
	out["records_names"], out["records_grants"], out["records_routes"] = g.names, g.grants, g.routes
	out["records_routes_waiting"], out["records_routes_by_peering"] = g.waiting, g.peeringRoutes
	out["records_network"], out["records_peerings"] = g.network, g.peerings
	out["records_floors"], out["records_unwritten"] = g.floors, st.unwritten.Load()
	out["records_peerings_in_force"], out["records_peerings_clash"] = g.pairs, g.clashes
	out["records_grants_unchecked"] = g.unchecked
	out["records_skipped"] = st.skipped.Load()
	return out
}
