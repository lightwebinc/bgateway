// Package records is a network's grants and routes read as signed records
// (bvpc vrec) while a gateway runs: from the overlay hosts the gateway
// names, at start and again on a timer, and from the network's control
// topic. It builds the forwarding table (package fwd) from the records in
// force and hands over a new one whenever they change.
//
// Nothing here checks a record: every carrier, from a host, from the topic
// or from this gateway's own disk, goes through vrec.CheckCarrier, the one
// check an overlay host runs too. This package keeps what that check needs
// (the sequence and hash held for each name, the grants and peering
// records in force) and acts on its decision.
//
// For each record name the highest sequence taken and the hash of that
// record are kept on disk, so a lower sequence, and a different record
// under the same one, are refused across restarts. The carriers of the
// records in force are kept beside them: a gateway that finds no host at
// start runs on those that have not expired. A name that could not be
// written is remembered and written again until it is.
//
// The hosts are not trusted to answer. Each is asked on its own, under its
// own time limit, so one that stalls costs only its own answer; the answers
// are taken in the order the hosts are named. Expiry runs on its own timer
// and never waits for a host.
//
// A peering with another network is acted on only while both owners'
// records are in force (peering.go). This network's own record comes with
// its other records. The other owner's comes from Config.Theirs: the
// records of that network at the same gateway, or a Source that follows
// that network for this one record (Config.PeerOf).
package records

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bvpc/vlook"
	"github.com/lightwebinc/bvpc/vrec"

	"github.com/lightwebinc/bgateway/internal/fwd"
)

// Defaults and bounds.
const (
	// DefaultEvery is how often the hosts are asked again.
	DefaultEvery = 30 * time.Second
	// MinEvery is the least Every.
	MinEvery = time.Second
	// DefaultTimeout bounds the asking of one host in one round.
	DefaultTimeout = 30 * time.Second
	// DefaultCoalesce is the least time between two tables when the newer
	// one only adds records.
	DefaultCoalesce = 5 * time.Second
	// MinHosts is how many hosts a gateway names, unless one is allowed.
	MinHosts = 2
	// MaxHosts bounds the hosts a gateway names.
	MaxHosts = 16
	// MaxNames bounds the record names kept for one network. Only the
	// owner's records and the routes of gateways the owner granted make a
	// name, so a network within this bound never meets it.
	MaxNames = 8192
)

// Where a record came from, as the counters name it.
const (
	FromHost  = "host"
	FromTopic = "topic"
	FromDisk  = "disk"
)

// Sources are the places a record comes from.
var Sources = []string{FromHost, FromTopic, FromDisk}

// Errors.
var (
	// ErrConfig is a configuration that cannot run.
	ErrConfig = errors.New("records: bad configuration")
	// ErrNoRecords is a start with no host answering and nothing kept that
	// is still in force.
	ErrNoRecords = errors.New("records: no host answered and no record kept on disk is still in force")
	// ErrFloorsGone is a start that finds no floor where floors were kept.
	ErrFloorsGone = errors.New("records: the floors kept on disk are gone")
	// ErrNotMember is a start on records that grant this gateway nothing.
	ErrNotMember = errors.New("records: no grant to this gateway is in force")
	// ErrNoNetwork is a start with no network record in force: nothing
	// says what the network's gateways agree on.
	ErrNoNetwork = errors.New("records: no network record is in force")
)

// Config configures the records of one network at one gateway.
type Config struct {
	// Network is the network's TopicID and OwnerProof its data topic's
	// ownership proof.
	Network    [32]byte
	OwnerProof []byte
	// Hosts are the base URLs of the overlay hosts to ask: at least
	// MinHosts, unless AllowOneHost.
	Hosts        []string
	AllowOneHost bool
	// Headers is this gateway's own header source.
	Headers chaintracker.ChainTracker
	// MinValue is the least face value of a record's stamp.
	MinValue uint64
	// Dir is where the floors and the records in force are kept. ReadOnly
	// reads it and writes nothing (a check of the configuration).
	Dir      string
	ReadOnly bool
	// Marker is a file outside Dir that is written the first time a floor
	// is kept. A start that finds it and no floor in Dir fails with
	// ErrFloorsGone, unless ResetFloors: the operator's word, for one
	// start, that the gateway may begin again with no floor.
	Marker      string
	ResetFloors bool
	// Self is this gateway's identity key and Seed keys its flow hash: the
	// same for every table, so a flow keeps its gateway across a change.
	Self [33]byte
	Seed uint64
	// Every is how often the hosts are asked again; zero is DefaultEvery.
	Every time.Duration
	// Timeout bounds the asking of one host in one round, each host on
	// its own; zero is DefaultTimeout.
	Timeout time.Duration
	// Coalesce is the least time between two tables when the newer one
	// only adds records: additions that come sooner are gathered into one
	// table. A table that takes anything away, and a new network record,
	// never wait. Zero is DefaultCoalesce; below zero nothing waits.
	Coalesce time.Duration
	// Now is the clock; nil is time.Now.
	Now func() time.Time
	// Logf, when set, is told what an operator would want to read. It is
	// never given key material: a key is named by its first 8 bytes.
	Logf func(format string, args ...any)
	// Client asks the hosts; nil is one made from Headers and MinValue.
	Client *vlook.Client
	// Theirs, when set, gives the peering record that another network's
	// owner signed about this network, or nil: one that passed the same
	// check under that network and its owner, and is held now. Without it
	// no peering is in force here, and every route by peering waits. It is
	// called with the records locked and must not wait.
	Theirs func(peer [32]byte) *vrec.Peering
	// Evidence checks a grant by evidence kind 2 or 3 (bvpc evidence). nil,
	// or a checker with no validator, refuses every such grant: its
	// routes wait and it gives its member nothing in the table.
	Evidence vrec.GrantVerifier
	// EvidenceTTL is how long the checker's acceptance of a grant's
	// evidence is used before the checker is asked again: a revoked
	// certificate takes the grant out of the table within it. Zero is
	// DefaultEvidenceTTL.
	EvidenceTTL time.Duration
	// EvidenceGrace is how long an acceptance stands past EvidenceTTL
	// while the validators do not answer; past it the grant is refused.
	// Zero is DefaultEvidenceGrace.
	EvidenceGrace time.Duration
	// PeerOf, when set, makes this the records of a network this gateway
	// only peers with: Network is that network, and the one record kept is
	// its owner's peering record about *PeerOf. Nothing else is checked or
	// kept, no table is built, and a start with nothing held is no error:
	// the record may still come.
	PeerOf *[32]byte
}

// kept is what is held for one name: the floor, and the record while it is
// in force.
type kept struct {
	vrec.Held
	rec   vrec.Record // nil for a name that was withdrawn or has expired
	proof []byte
}

// host is one overlay host and where its last whole answer ended.
type host struct {
	base string
	mark uint64
	id   string
}

// Source is the records of one network.
type Source struct {
	cfg   Config
	owner [33]byte
	ver   *postage.Verifier
	cl    *vlook.Client

	// mu orders everything that changes what is held, and the hand-over
	// of a table, so tables are handed over in the order they were made.
	mu       sync.Mutex
	names    map[vrec.Name]*kept
	grants   map[vrec.Name]*vrec.Grant
	peerings map[vrec.Name]*vrec.Peering
	hosts    []host
	epoch    uint64   // goes up when every host's mark is set back to the start
	built    [32]byte // what the table in force was built from
	// What the table in force was built from, record by record, and when:
	// a table that only adds to it may wait (Config.Coalesce) until due.
	builtFrom [][32]byte
	builtNet  [32]byte
	builtAt   time.Time
	due       time.Time
	network   atomic.Pointer[vrec.Network]
	onTable   func(*fwd.Table)
	next      uint64        // the next expiry of a record in force, unix seconds; 0 is none
	wake      chan struct{} // tells Run that next or due changed
	table     atomic.Pointer[fwd.Table]
	// unwritten are the names whose last write to disk failed. Each is
	// written again at every round of asking and every tick of Run.
	unwritten map[vrec.Name]struct{}
	marked    bool // the marker is on disk
	// check is vrec.CheckCarrier; a test counts its calls.
	check func(context.Context, *postage.Verifier, []byte, *vrec.State) (*vrec.Carried, error)
	// own are this network's peering records in force, by peer, as they
	// are held this moment: what a border reads for every packet, with
	// nothing locked. onPeerings is told when they change, stale says
	// another network's did (Kick), and saidClash is what was last logged
	// of peerings that clash (peering.go).
	own        atomic.Pointer[map[[32]byte]ownPeering]
	onPeerings func()
	stale      atomic.Bool
	saidClash  string
	// verdicts are the checker's answers on the evidence of the grants by
	// kind 2 or 3 held, evDue when the soonest is to be asked again, and
	// evMiss that a check met a grant with no answer yet (evidence.go).
	verdicts map[[32]byte]verdict
	evDue    time.Time
	evMiss   atomic.Bool
	unasked  bool       // the last check met a grant with no verdict (mu)
	settling sync.Mutex // one settle at a time

	stats stats
}

// New makes the records of a network. It reads and asks nothing: Start does.
func New(cfg Config) (*Source, error) {
	switch {
	case cfg.Headers == nil:
		return nil, fmt.Errorf("%w: no header source", ErrConfig)
	case len(cfg.OwnerProof) == 0:
		return nil, fmt.Errorf("%w: no ownership proof", ErrConfig)
	case len(cfg.Hosts) == 0 || len(cfg.Hosts) > MaxHosts:
		return nil, fmt.Errorf("%w: %d hosts, not 1 to %d", ErrConfig, len(cfg.Hosts), MaxHosts)
	case len(cfg.Hosts) < MinHosts && !cfg.AllowOneHost:
		return nil, fmt.Errorf("%w: one host is named: name at least %d, from operators that are independent, or allow one", ErrConfig, MinHosts)
	case cfg.Every != 0 && cfg.Every < MinEvery:
		return nil, fmt.Errorf("%w: the hosts are asked no more often than every %s", ErrConfig, MinEvery)
	}
	once := map[string]bool{}
	for _, h := range cfg.Hosts {
		if h == "" || once[h] {
			return nil, fmt.Errorf("%w: a host is empty or named twice", ErrConfig)
		}
		once[h] = true
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Every == 0 {
		cfg.Every = DefaultEvery
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultTimeout
	}
	if cfg.Coalesce == 0 {
		cfg.Coalesce = DefaultCoalesce
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	s := &Source{cfg: cfg, names: map[vrec.Name]*kept{}, grants: map[vrec.Name]*vrec.Grant{}, peerings: map[vrec.Name]*vrec.Peering{},
		wake: make(chan struct{}, 1), cl: cfg.Client, verdicts: map[[32]byte]verdict{}, unwritten: map[vrec.Name]struct{}{}, check: vrec.CheckCarrier,
		ver: &postage.Verifier{Headers: cfg.Headers, Policy: postage.Policy{MinValue: cfg.MinValue}, MaxBytes: vrec.MaxProof}}
	if s.cl == nil {
		s.cl = &vlook.Client{Headers: cfg.Headers, MinValue: cfg.MinValue, Now: cfg.Now}
	}
	for _, h := range cfg.Hosts {
		s.hosts = append(s.hosts, host{base: h})
	}
	s.own.Store(&map[[32]byte]ownPeering{})
	s.stats.init()
	return s, nil
}

// Table is the table in force. Nil before Start.
func (s *Source) Table() *fwd.Table { return s.table.Load() }

// Network is the network record in force, or nil when none is: the size
// limit, the period and the owner's word on the topic. A table handed to
// OnTable was built with the record Network returns then.
func (s *Source) Network() *vrec.Network { return s.network.Load() }

// Owner is the network's owner, as its ownership proof names it.
func (s *Source) Owner() [33]byte { return s.owner }

// OnTable sets who is handed each new table, in the order they are made.
func (s *Source) OnTable(f func(*fwd.Table)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onTable = f
}

func (s *Source) held(n vrec.Name) *vrec.Held {
	if k := s.names[n]; k != nil {
		h := k.Held
		return &h
	}
	return nil
}

// state is what vrec's check is given. The caller holds mu.
func (s *Source) state(now time.Time) *vrec.State {
	return &vrec.State{Network: s.cfg.Network, Owner: s.owner, Now: now, Held: s.held, Grants: s.grants, Peerings: s.bothSides(),
		Evidence: s.verifier()}
}

// isRoute reports whether a proof carries a route record, unchecked: the
// owner's records are read first, so that a route finds its grant.
func isRoute(proof []byte) bool {
	e, err := vrec.Peek(proof)
	return err == nil && e.Kind == vrec.KindRoute
}

func routesLast(proofs [][]byte) {
	sort.SliceStable(proofs, func(i, j int) bool { return !isRoute(proofs[i]) && isRoute(proofs[j]) })
}

// set files a record under its name, or only its floor when rec is nil.
// The caller holds mu.
func (s *Source) set(n vrec.Name, h vrec.Held, rec vrec.Record, proof []byte) {
	if rec == nil {
		proof = nil
	}
	s.names[n] = &kept{Held: h, rec: rec, proof: proof}
	delete(s.grants, n)
	delete(s.peerings, n)
	switch r := rec.(type) {
	case *vrec.Grant:
		s.grants[n] = r
	case *vrec.Peering:
		s.peerings[n] = r
	}
	if n.Kind == vrec.KindPeering {
		s.publish()
	}
}

// take checks one carrier with vrec.CheckCarrier and acts on the decision.
// It reports whether what is held changed, and for a refusal its reason and
// whether the verdict could change with time or with what else arrives.
// The caller holds mu.
func (s *Source) take(ctx context.Context, proof []byte, from string) (changed bool, reason string, notYet bool) {
	now := s.cfg.Now()
	if s.cfg.PeerOf != nil && !s.wanted(proof) {
		s.stats.skipped.Add(1)
		return false, "", false
	}
	if s.known(proof, now) {
		// A replay costs a parse and a comparison, and no check.
		s.stats.same[from].Add(1)
		return false, "", false
	}
	s.unasked = false
	c, err := s.check(ctx, s.ver, proof, s.state(now))
	if err != nil {
		var ref *vrec.Refusal
		if !errors.As(err, &ref) {
			s.stats.refuse(from, reasonError)
			return false, reasonError, false
		}
		if ref.Reason != vrec.ReasonEvidence || !s.unasked {
			// A grant whose evidence was not asked about yet is not
			// counted: the round asks, then tries the route again.
			s.stats.refuse(from, ref.Reason)
		}
		if ref.Reason == vrec.ReasonDifferent {
			s.conflict(proof, from)
		}
		return false, ref.Reason, ref.NotYet
	}
	had := s.names[c.Name]
	switch c.Decision {
	case vrec.Take:
		if had == nil && len(s.names) >= MaxNames {
			s.stats.refuse(from, reasonFull)
			return false, reasonFull, false
		}
		s.set(c.Name, c.Held, c.Record, proof)
	case vrec.Withdraw:
		if had == nil && len(s.names) >= MaxNames {
			s.stats.refuse(from, reasonFull)
			return false, reasonFull, false
		}
		s.set(c.Name, c.Held, nil, nil)
		s.stats.withdrawn.Add(1)
	case vrec.Same:
		// The record the floor names. It is put back in force when it is
		// not held and has not expired: a start from the floors alone.
		if had == nil || had.rec != nil || !vrec.Live(c.Record, now) {
			s.stats.same[from].Add(1)
			return false, "", false
		}
		s.set(c.Name, c.Held, c.Record, proof)
	default:
		return false, "", false
	}
	s.stats.taken[from].Add(1)
	s.write(c.Name)
	return true, "", false
}

// known reports whether a carrier can change nothing, with nothing
// checked: it is, byte for byte, the carrier kept for its name, or it holds
// the very record a floor names (the same sequence and hash) and that
// record is not in force and has expired. Either way the check could only
// say "the same" or refuse, so it is not run. A record that a floor names
// and that has not expired is checked: it may be put back in force. The
// caller holds mu.
func (s *Source) known(proof []byte, now time.Time) bool {
	e, err := vrec.Peek(proof)
	if err != nil {
		return false
	}
	rec, err := e.Record()
	if err != nil {
		return false
	}
	n, err := vrec.NameOf(rec)
	if err != nil {
		return false
	}
	k := s.names[n]
	switch {
	case k == nil:
		return false
	case k.rec != nil:
		return bytes.Equal(k.proof, proof)
	}
	return k.Sequence == vrec.SequenceOf(rec) && k.Hash == vrec.Hash(e.Body) && !vrec.Live(rec, now)
}

// write keeps a name on disk. A write that fails is counted, and the name
// is remembered: what is not written is not forgotten while the gateway
// runs, but a restart would fall back to what the disk holds, so the write
// is tried again (flush) until it is done. The caller holds mu.
func (s *Source) write(n vrec.Name) {
	_, was := s.unwritten[n]
	if err := s.keep(n); err != nil {
		s.stats.diskErrors.Add(1)
		if !was {
			s.cfg.Logf("records: NOT WRITTEN, AND TRIED AGAIN UNTIL IT IS: %s: %v: a restart before then, with no host answering, runs on what the disk holds", describe(n), err)
		}
		s.unwritten[n] = struct{}{}
	} else if was {
		delete(s.unwritten, n)
		if len(s.unwritten) == 0 {
			s.cfg.Logf("records: every name is written again")
		}
	}
	s.stats.unwritten.Store(uint64(len(s.unwritten)))
}

// flush writes again every name whose last write failed. The caller holds
// mu.
func (s *Source) flush() {
	for n := range s.unwritten {
		s.write(n)
		if _, still := s.unwritten[n]; still {
			return // the disk still fails: try again at the next tick
		}
	}
}

// conflict reports a second record under a sequence already held: only its
// signer can have made both. The one held, seen first, stays.
func (s *Source) conflict(proof []byte, from string) {
	s.stats.conflicts.Add(1)
	e, err := vrec.Peek(proof)
	if err != nil {
		return
	}
	rec, err := e.Record()
	if err != nil {
		return
	}
	n, err := vrec.NameOf(rec)
	if err != nil {
		return
	}
	other := vrec.Hash(e.Body)
	var keptHash [32]byte
	if k := s.names[n]; k != nil {
		keptHash = k.Hash
	}
	s.cfg.Logf("records: CONFLICT from %s: %s sequence %d has two records; %x is kept (seen first), %x is refused",
		from, describe(n), vrec.SequenceOf(rec), keptHash[:8], other[:8])
}

// describe names a record name for a log line, with no whole key.
func describe(n vrec.Name) string {
	switch n.Kind {
	case vrec.KindGrant:
		return fmt.Sprintf("the grant to %x", n.Subject[:8])
	case vrec.KindRoute:
		if n.Authority == vrec.EvidencePeering {
			return fmt.Sprintf("the route of %x by peering with %x", n.Subject[:8], n.Peer[:8])
		}
		return fmt.Sprintf("the route of %x", n.Subject[:8])
	case vrec.KindNetwork:
		return "the network record"
	case vrec.KindPeering:
		return fmt.Sprintf("the peering record for %x", n.Peer[:8])
	}
	return fmt.Sprintf("a record of kind %d", n.Kind)
}

// rebuild drops what has expired, and builds and hands over a new table
// when the records it is built from are not the ones the table in force
// was built from. The caller holds mu.
func (s *Source) rebuild() {
	now := s.cfg.Now()
	var next uint64
	expired := false
	for n, k := range s.names {
		if k.rec == nil {
			continue
		}
		if !vrec.Live(k.rec, now) {
			// Used no longer than its own expiry. The floor stays.
			s.set(n, k.Held, nil, nil)
			s.stats.expired.Add(1)
			s.cfg.Logf("records: %s expired", describe(n))
			s.write(n)
			expired = true
			continue
		}
		if e := vrec.ExpiryOf(k.rec); next == 0 || e < next {
			next = e
		}
	}
	if expired {
		// An expiry is this gateway's clock speaking, and a clock can be
		// wrong: one that ran ahead dropped records that are still good,
		// and a host asked from its mark would never give them again. So
		// every host is asked from the start next time. What is held comes
		// back at the cost of a parse (known).
		for i := range s.hosts {
			s.hosts[i].mark, s.hosts[i].id = 0, ""
		}
		s.epoch++
	}
	if next != s.next {
		s.next = next
		s.nudge()
	}
	s.pruneVerdicts()
	st := s.state(now)
	pairs, usable, pairHashes, clashes := s.pairs(st, now)
	var netRec *vrec.Network
	var netHash [32]byte
	var gs []*vrec.Grant
	var rs []*vrec.Route
	var hashes [][32]byte
	var g gauges
	for n, k := range s.names {
		switch r := k.rec.(type) {
		case *vrec.Grant:
			g.grants++
			if r.Evidence != vrec.EvidenceGrant && (st.Evidence == nil || st.Evidence.VerifyGrant(r, now) != nil) { // the memo: no validator is asked here
				// Evidence kind 2 or 3 that does not check: the grant
				// gives nothing, and its routes wait (vrec.Authorized).
				g.unchecked++
				continue
			}
			gs = append(gs, r)
			hashes = append(hashes, k.Hash)
		case *vrec.Route:
			switch {
			case vrec.Authorized(r, st) != nil:
				g.waiting++
			case n.Authority == vrec.EvidencePeering && !usable[n.Peer]:
				// Both records are in force and the pair is not acted on:
				// the prefixes clash.
				g.waiting++
			case n.Authority == vrec.EvidencePeering:
				g.peeringRoutes++
				rs = append(rs, r)
				hashes = append(hashes, k.Hash)
			default:
				g.routes++
				rs = append(rs, r)
				hashes = append(hashes, k.Hash)
			}
		case *vrec.Network:
			g.network++
			netRec, netHash = r, k.Hash
		case *vrec.Peering:
			g.peerings++
		case nil:
			g.floors++
		}
	}
	g.names = uint64(len(s.names))
	g.pairs, g.clashes = uint64(len(pairs))-clashes, clashes
	s.stats.set(g)
	if s.cfg.PeerOf != nil {
		return // a network that is only peered with: one record, no table
	}
	hashes = append(hashes, pairHashes...)
	if netRec == nil {
		// The network record says what every gateway agrees on. With none
		// in force nothing is carried: the table names no one.
		gs, rs, hashes, pairs = nil, nil, nil, nil
		if s.network.Load() != nil || s.table.Load() == nil {
			s.cfg.Logf("records: NO NETWORK RECORD IN FORCE: nothing is carried until the owner's next one arrives")
		}
	}
	s.network.Store(netRec)
	sort.Slice(hashes, func(i, j int) bool { return bytes.Compare(hashes[i][:], hashes[j][:]) < 0 })
	sum := sha256.New()
	// The network record is part of what a table is built by: a new one is
	// handed on even when the grants and routes are the same.
	sum.Write(netHash[:])
	for _, h := range hashes {
		sum.Write(h[:])
	}
	var built [32]byte
	sum.Sum(built[:0])
	if s.table.Load() != nil {
		if built == s.built {
			s.wait(time.Time{})
			return
		}
		// A table that only adds to the one in force waits until that one
		// is Coalesce old, and takes with it whatever else was added by
		// then: a member that withdraws and announces its route over and
		// over makes at most one new link in that time. Nothing that was
		// taken away waits: a table without a record that was withdrawn,
		// replaced or expired, or under another network record, is built
		// now.
		if at := s.builtAt.Add(s.cfg.Coalesce); s.cfg.Coalesce > 0 && netHash == s.builtNet && !now.Before(s.builtAt) && now.Before(at) && adds(s.builtFrom, hashes) {
			s.wait(at)
			return
		}
	}
	s.wait(time.Time{})
	// The table is built in one order whatever order the records came in.
	sort.Slice(gs, func(i, j int) bool { return bytes.Compare(gs[i].Member[:], gs[j].Member[:]) < 0 })
	sort.Slice(rs, func(i, j int) bool { return bytes.Compare(rs[i].Gateway[:], rs[j].Gateway[:]) < 0 })
	var space []vrec.Prefix
	if netRec != nil {
		space = netRec.Space
	}
	t := fwd.FromRecords(gs, rs, pairs, space, s.cfg.Self, s.cfg.Seed)
	s.built, s.builtFrom, s.builtNet, s.builtAt = built, hashes, netHash, now
	s.table.Store(t)
	gen := s.stats.generation.Add(1)
	s.cfg.Logf("records: table %d: %d grants, %d routes, %d links, %d peerings in force", gen, len(gs), len(rs), len(t.Peers()), t.Peerings())
	if s.onTable != nil {
		s.onTable(t)
	}
}

// adds reports whether every record of was is among now: nothing was taken
// away.
func adds(was, now [][32]byte) bool {
	if len(now) < len(was) {
		return false
	}
	have := make(map[[32]byte]struct{}, len(now))
	for _, h := range now {
		have[h] = struct{}{}
	}
	for _, h := range was {
		if _, ok := have[h]; !ok {
			return false
		}
	}
	return true
}

// wait sets when a table that was put off is due, or that none is. The
// caller holds mu.
func (s *Source) wait(at time.Time) {
	if !at.Equal(s.due) {
		s.due = at
		s.nudge()
	}
}

// nudge tells Run that what it waits for has changed.
func (s *Source) nudge() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Start proves the owner, reads what is kept on disk, asks every host for
// all the network's records, each host on its own and every record through
// vrec's check, and builds the first table. With no host answering it
// starts on the kept records that are still in force, and fails when none
// is. It fails when the records grant this gateway nothing.
func (s *Source) Start(ctx context.Context) error {
	s.mu.Lock()
	topic, err := vrec.ProveOwner(ctx, s.cfg.Headers, s.cfg.OwnerProof, s.cfg.Network)
	if err != nil {
		s.mu.Unlock()
		return err
	}
	s.owner = topic.Owner
	proofs, err := s.load()
	if err != nil {
		s.mu.Unlock()
		return err
	}
	routesLast(proofs)
	for _, p := range proofs {
		s.take(ctx, p, FromDisk)
	}
	s.mu.Unlock()
	// The evidence of the grants kept is checked with nothing locked, and
	// the routes it held back are taken again.
	if s.settle(ctx) {
		s.mu.Lock()
		for _, p := range proofs {
			s.take(ctx, p, FromDisk)
		}
		s.mu.Unlock()
	}
	// Nothing is locked while the hosts are asked. The first table is
	// built once, from all of them.
	answered, errs := s.round(ctx, false)
	s.mu.Lock()
	defer s.mu.Unlock()
	if !answered {
		err = errors.Join(errs...)
		s.cfg.Logf("records: NO HOST ANSWERED: %v: starting on the records kept on disk that are still in force", err)
	}
	s.rebuild()
	if s.cfg.PeerOf != nil {
		return nil // the one record this is for may still come
	}
	g := s.stats.gauges()
	if err != nil && g.grants+g.routes+g.network+g.peerings == 0 {
		return fmt.Errorf("%w (%w)", ErrNoRecords, err)
	}
	if s.network.Load() == nil {
		return ErrNoNetwork
	}
	if !s.table.Load().Member(s.cfg.Self, s.cfg.Now()) {
		return ErrNotMember
	}
	return nil
}

// Take takes one carrier of the control topic.
func (s *Source) Take(ctx context.Context, proof []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if changed, _, _ := s.take(ctx, proof, FromTopic); changed {
		s.rebuild()
	}
}

// maxWaiting bounds the route records one round keeps to try again once
// every host has answered. A variable for the tests.
var maxWaiting = vlook.MaxLimit

// answer is one host's answer to one round: its pages as they come, and
// how it ended, which is set before pages is closed.
type answer struct {
	pages chan []vlook.Item
	last  vlook.Context
	err   error
}

// ask asks one host for what changed after its mark, on a goroutine of its
// own and under a time limit of its own (Config.Timeout): a host that
// stalls costs its own answer and no other host's. Each page is handed over
// before the next is asked for, so one page a host is held. The time a
// page waits for its turn to be taken is not the host's: its clock stops
// for it.
func (s *Source) ask(ctx context.Context, h host) *answer {
	a := &answer{pages: make(chan []vlook.Item)}
	hctx, cancel := context.WithCancel(ctx)
	end := time.Now().Add(s.cfg.Timeout)
	limit := time.AfterFunc(s.cfg.Timeout, cancel)
	go func() {
		defer close(a.pages)
		defer cancel()
		defer limit.Stop()
		if s.cfg.PeerOf != nil {
			// A peer network's records: only its owner's peering record
			// about this gateway's network, asked for by name. The answer is
			// handed on unchecked, as a page is, and checked once, in take:
			// a refusal is counted there, and a record held already costs a
			// comparison. The host's mark stays.
			a.last = vlook.Context{Mark: h.mark, Host: h.id}
			items, err := s.cl.Ask(hctx, h.base, vlook.Question{Q: vlook.QPeering, Network: hex.EncodeToString(s.cfg.Network[:]),
				Peer: hex.EncodeToString(s.cfg.PeerOf[:]), Limit: 1})
			if a.err = err; err != nil || len(items) == 0 {
				return
			}
			select {
			case a.pages <- items:
			case <-hctx.Done():
				a.err = hctx.Err()
			}
			return
		}
		q := vlook.Question{Q: vlook.QChanges, Network: hex.EncodeToString(s.cfg.Network[:]), After: h.mark, Host: h.id, Limit: vlook.MaxLimit}
		a.last, a.err = s.cl.Pages(hctx, h.base, q, func(items []vlook.Item) error {
			limit.Stop()
			left := time.Until(end)
			select {
			case a.pages <- items:
			case <-hctx.Done():
				return hctx.Err()
			}
			end = time.Now().Add(left)
			limit.Reset(left)
			return nil
		})
	}()
	return a
}

// round asks every host at once for what changed since its last whole
// answer, and takes the answers in the order the hosts are named, whatever
// order they arrive in: what is held after a round does not depend on which
// host was quicker. It reports whether any host answered, and the errors
// of those that did not. With build set a new table is handed over as soon
// as a host's answer changed what is held.
//
// A route that came before its grant is tried once more when every host
// has answered. While one still waits, or more waited than a round keeps,
// its host's mark stays where it was, so the route is asked for again.
func (s *Source) round(ctx context.Context, build bool) (answered bool, errs []error) {
	// The hosts are asked with nothing locked: a slow host holds no record
	// of the topic back.
	settled := s.settle(ctx)
	s.mu.Lock()
	if settled {
		s.rebuild() // a verdict changed: a grant comes into or out of force
	}
	s.flush()
	hosts := slices.Clone(s.hosts)
	epoch := s.epoch
	s.mu.Unlock()
	answers := make([]*answer, len(hosts))
	for i, h := range hosts {
		answers[i] = s.ask(ctx, h)
	}
	type late struct {
		proof []byte
		host  int
	}
	var waiting []late
	stay := make([]bool, len(hosts)) // the host's mark stays where it was
	gave := make([]bool, len(hosts))
	for i, a := range answers {
		changed := false
		for items := range a.pages {
			gave[i] = true
			proofs := make([][]byte, len(items))
			for j, it := range items {
				proofs[j] = it.Proof
			}
			routesLast(proofs)
			s.mu.Lock()
			for _, p := range proofs {
				ch, reason, notYet := s.take(ctx, p, FromHost)
				changed = changed || ch
				if !notYet || (reason != vrec.ReasonAuthority && reason != vrec.ReasonPeering && reason != vrec.ReasonEvidence) {
					continue
				}
				if len(waiting) < maxWaiting {
					waiting = append(waiting, late{p, i})
				} else {
					stay[i] = true
				}
			}
			s.mu.Unlock()
		}
		if changed && build {
			s.mu.Lock()
			s.rebuild()
			s.mu.Unlock()
		}
	}
	// Evidence first met in this round is checked with nothing locked,
	// before the routes that waited for it are tried again.
	s.settle(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	changed := false
	for _, w := range waiting {
		ch, reason, notYet := s.take(ctx, w.proof, FromHost)
		changed = changed || ch
		if notYet && reason != "" {
			stay[w.host] = true
		}
	}
	for i, a := range answers {
		switch {
		case a.err == nil:
			answered = true
			// A mark set back to the start since this round began (an
			// expiry) stays there.
			if !stay[i] && s.epoch == epoch {
				s.hosts[i].mark, s.hosts[i].id = a.last.Mark, a.last.Host
			}
		case errors.Is(a.err, vlook.ErrIncomplete) && gave[i]:
			// Its mark is not used: it is asked from where it was.
			answered = true
			s.stats.hostErrors.Add(1)
			s.cfg.Logf("records: host %d gave part of its answer: %v", i+1, a.err)
		default:
			s.stats.hostErrors.Add(1)
			errs = append(errs, a.err)
			if ctx.Err() == nil {
				s.cfg.Logf("records: host %d did not answer: %v", i+1, a.err)
			}
		}
	}
	if changed && build {
		s.rebuild()
	}
	if answered {
		s.stats.lastAnswer.Store(s.cfg.Now().Unix())
	}
	return answered, errs
}

// Poll asks every host for what changed since its last whole answer, to
// mend a record the topic did not bring.
func (s *Source) Poll(ctx context.Context) {
	s.round(ctx, true)
	s.stats.polls.Add(1)
}

// Expire drops the records that have expired and hands over a new table
// when that changed it.
func (s *Source) Expire() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rebuild()
}

// tickEvery is how often Run writes again what was not written.
const tickEvery = time.Second

// tick is Run's housekeeping, once a tickEvery: names that were not written
// are written again, and what is due (an expiry, a table that was put off)
// is done even when the clock was set since Run last looked.
func (s *Source) tick() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.flush()
	now := s.cfg.Now()
	if s.stale.Swap(false) || (s.next != 0 && vrec.Expired(s.next, now)) || (!s.due.IsZero() && !now.Before(s.due)) {
		s.rebuild()
	}
}

// Run asks the hosts again every Every, and drops each record at its own
// expiry, until ctx ends. The two do not wait for each other: the hosts are
// asked on a goroutine of their own, so a host that is slow to answer
// delays no expiry.
func (s *Source) Run(ctx context.Context) {
	polled := make(chan struct{})
	go func() {
		defer close(polled)
		poll := time.NewTicker(s.cfg.Every)
		defer poll.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-poll.C:
				s.Poll(ctx)
			}
		}
	}()
	defer func() { <-polled }()
	kick := make(chan struct{}, 1)
	settled := make(chan struct{})
	go func() { defer close(settled); s.settler(ctx, kick) }()
	defer func() { <-settled }()
	tick := time.NewTicker(tickEvery)
	defer tick.Stop()
	expiry := time.NewTimer(time.Hour)
	defer expiry.Stop()
	for {
		// Another network's peering record changed: what is in force here
		// may have, with no record of this network's own changing.
		if s.stale.Swap(false) {
			s.Expire()
		}
		s.recheck(kick)
		// The next thing due: a record's expiry, or a table that was put
		// off.
		s.mu.Lock()
		var at time.Time
		if s.next != 0 {
			// Unix seconds: a record is used up to, and not at, its expiry.
			at = time.Unix(int64(min(s.next, 1<<62)), 0) //nolint:gosec // bounded
		}
		if !s.due.IsZero() && (at.IsZero() || s.due.Before(at)) {
			at = s.due
		}
		if !s.evDue.IsZero() && (at.IsZero() || s.evDue.Before(at)) {
			at = s.evDue
		}
		s.mu.Unlock()
		if !expiry.Stop() {
			select {
			case <-expiry.C:
			default:
			}
		}
		if !at.IsZero() {
			expiry.Reset(max(at.Sub(s.cfg.Now()), 0))
		}
		select {
		case <-ctx.Done():
			return
		case <-s.wake:
		case <-expiry.C:
			s.recheck(kick)
			s.Expire()
		case <-tick.C:
			s.tick()
		}
	}
}
