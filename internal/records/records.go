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
// start runs on those that have not expired.
package records

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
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
	// DefaultTimeout bounds one round of asking the hosts.
	DefaultTimeout = 30 * time.Second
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
	// Self is this gateway's identity key and Seed keys its flow hash: the
	// same for every table, so a flow keeps its gateway across a change.
	Self [33]byte
	Seed uint64
	// Every is how often the hosts are asked again; zero is DefaultEvery.
	Every time.Duration
	// Timeout bounds one round of asking; zero is DefaultTimeout.
	Timeout time.Duration
	// Now is the clock; nil is time.Now.
	Now func() time.Time
	// Logf, when set, is told what an operator would want to read. It is
	// never given key material: a key is named by its first 8 bytes.
	Logf func(format string, args ...any)
	// Client asks the hosts; nil is one made from Headers and MinValue.
	Client *vlook.Client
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
	built    [32]byte // what the table in force was built from
	network  atomic.Pointer[vrec.Network]
	onTable  func(*fwd.Table)
	next     uint64        // the next expiry of a record in force, unix seconds; 0 is none
	wake     chan struct{} // tells Run that next changed
	table    atomic.Pointer[fwd.Table]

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
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	s := &Source{cfg: cfg, names: map[vrec.Name]*kept{}, grants: map[vrec.Name]*vrec.Grant{}, peerings: map[vrec.Name]*vrec.Peering{},
		wake: make(chan struct{}, 1), cl: cfg.Client,
		ver: &postage.Verifier{Headers: cfg.Headers, Policy: postage.Policy{MinValue: cfg.MinValue}, MaxBytes: vrec.MaxProof}}
	if s.cl == nil {
		s.cl = &vlook.Client{Headers: cfg.Headers, MinValue: cfg.MinValue, Now: cfg.Now}
	}
	for _, h := range cfg.Hosts {
		s.hosts = append(s.hosts, host{base: h})
	}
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
	return &vrec.State{Network: s.cfg.Network, Owner: s.owner, Now: now, Held: s.held, Grants: s.grants, Peerings: s.peerings}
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
}

// take checks one carrier with vrec.CheckCarrier and acts on the decision.
// It reports whether what is held changed, and for a refusal its reason and
// whether the verdict could change with time or with what else arrives.
// The caller holds mu.
func (s *Source) take(ctx context.Context, proof []byte, from string) (changed bool, reason string, notYet bool) {
	now := s.cfg.Now()
	c, err := vrec.CheckCarrier(ctx, s.ver, proof, s.state(now))
	if err != nil {
		var ref *vrec.Refusal
		if !errors.As(err, &ref) {
			s.stats.refuse(from, reasonError)
			return false, reasonError, false
		}
		s.stats.refuse(from, ref.Reason)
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
	if err := s.keep(c.Name); err != nil {
		// What is not written is not forgotten while the gateway runs; a
		// restart falls back to the floor last written.
		s.stats.diskErrors.Add(1)
		s.cfg.Logf("records: %v", err)
	}
	return true, "", false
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
	for n, k := range s.names {
		if k.rec == nil {
			continue
		}
		if !vrec.Live(k.rec, now) {
			// Used no longer than its own expiry. The floor stays.
			s.set(n, k.Held, nil, nil)
			s.stats.expired.Add(1)
			s.cfg.Logf("records: %s expired", describe(n))
			if err := s.keep(n); err != nil {
				s.stats.diskErrors.Add(1)
				s.cfg.Logf("records: %v", err)
			}
			continue
		}
		if e := vrec.ExpiryOf(k.rec); next == 0 || e < next {
			next = e
		}
	}
	if next != s.next {
		s.next = next
		select {
		case s.wake <- struct{}{}:
		default:
		}
	}
	st := s.state(now)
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
			gs = append(gs, r)
			hashes = append(hashes, k.Hash)
		case *vrec.Route:
			switch {
			case n.Authority == vrec.EvidencePeering:
				// A route by peering is kept and not installed: a border
				// gateway's routes are not carried yet.
				g.peeringRoutes++
			case vrec.Authorized(r, st) != nil:
				g.waiting++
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
		}
	}
	g.names = uint64(len(s.names))
	s.stats.set(g)
	if netRec == nil {
		// The network record says what every gateway agrees on. With none
		// in force nothing is carried: the table names no one.
		gs, rs, hashes = nil, nil, nil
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
	if s.table.Load() != nil && built == s.built {
		return
	}
	// The table is built in one order whatever order the records came in.
	sort.Slice(gs, func(i, j int) bool { return bytes.Compare(gs[i].Member[:], gs[j].Member[:]) < 0 })
	sort.Slice(rs, func(i, j int) bool { return bytes.Compare(rs[i].Gateway[:], rs[j].Gateway[:]) < 0 })
	t := fwd.FromRecords(gs, rs, s.cfg.Self, s.cfg.Seed)
	s.built = built
	s.table.Store(t)
	gen := s.stats.generation.Add(1)
	s.cfg.Logf("records: table %d: %d grants, %d routes, %d links", gen, len(gs), len(rs), len(t.Peers()))
	if s.onTable != nil {
		s.onTable(t)
	}
}

// Start proves the owner, reads what is kept on disk, asks every host for
// all the network's records (vlook.Collect, which checks each with vrec's
// check), and builds the first table. With no host answering it starts on
// the kept records that are still in force, and fails when none is. It
// fails when the records grant this gateway nothing.
func (s *Source) Start(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	topic, err := vrec.ProveOwner(ctx, s.cfg.Headers, s.cfg.OwnerProof, s.cfg.Network)
	if err != nil {
		return err
	}
	s.owner = topic.Owner
	proofs, err := s.load()
	if err != nil {
		return err
	}
	routesLast(proofs)
	for _, p := range proofs {
		s.take(ctx, p, FromDisk)
	}
	actx, cancel := context.WithTimeout(ctx, s.cfg.Timeout)
	view, err := s.cl.Collect(actx, vlook.Request{Network: s.cfg.Network, OwnerProof: s.cfg.OwnerProof, Hosts: s.cfg.Hosts, Held: s.held})
	cancel()
	if err != nil {
		s.stats.hostErrors.Add(uint64(len(s.cfg.Hosts)))
		s.cfg.Logf("records: NO HOST ANSWERED: %v: starting on the records kept on disk that are still in force", err)
	} else {
		s.merge(ctx, view)
	}
	s.rebuild()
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

// merge takes a view of the hosts into what is held. Every record of the
// view passed vrec's check in vlook; each goes through take, so one path
// files every record.
func (s *Source) merge(ctx context.Context, v *vlook.View) {
	answered := false
	for i, r := range v.Hosts {
		for reason, k := range r.Refused {
			s.stats.refuseN(FromHost, reason, uint64(k))
		}
		switch {
		case r.Err == nil:
			answered = true
			s.hosts[i].mark, s.hosts[i].id = r.Mark, r.Host
		case r.Incomplete:
			// Its mark is not used: it is asked from the beginning.
			answered = true
			s.stats.hostErrors.Add(1)
			s.cfg.Logf("records: host %d gave part of its answer: %v", i+1, r.Err)
		default:
			s.stats.hostErrors.Add(1)
			s.cfg.Logf("records: host %d did not answer: %v", i+1, r.Err)
		}
	}
	if answered {
		s.stats.lastAnswer.Store(s.cfg.Now().Unix())
	}
	for _, c := range v.Conflicts {
		s.stats.conflicts.Add(1)
		s.cfg.Logf("records: CONFLICT from host %s: %s sequence %d has two records; %x is kept (seen first), %x is refused",
			hostLabel(s.cfg.Hosts, c.Host), describe(c.Name), c.Sequence, c.Kept[:8], c.Other[:8])
	}
	proofs := make([][]byte, 0, len(v.Names))
	for _, k := range v.Names {
		proofs = append(proofs, k.Proof)
	}
	// One order whatever the map gives: the owner's records, then routes.
	sort.Slice(proofs, func(i, j int) bool { return bytes.Compare(proofs[i], proofs[j]) < 0 })
	routesLast(proofs)
	for _, p := range proofs {
		s.take(ctx, p, FromHost)
	}
}

func hostLabel(hosts []string, base string) string {
	for i, h := range hosts {
		if h == base {
			return fmt.Sprintf("%d", i+1)
		}
	}
	return "?"
}

// Take takes one carrier of the control topic.
func (s *Source) Take(ctx context.Context, proof []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if changed, _, _ := s.take(ctx, proof, FromTopic); changed {
		s.rebuild()
	}
}

// Poll asks every host for what changed since its last whole answer, to
// mend a record the topic did not bring.
func (s *Source) Poll(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, s.cfg.Timeout)
	defer cancel()
	answered := false
	for i := range s.hosts {
		// The host is asked with nothing locked: a slow host holds no
		// record of the topic back.
		s.mu.Lock()
		h := s.hosts[i]
		s.mu.Unlock()
		q := vlook.Question{Q: vlook.QChanges, Network: hex.EncodeToString(s.cfg.Network[:]), After: h.mark, Host: h.id, Limit: vlook.MaxLimit}
		var waiting [][]byte
		changed := false
		last, err := s.cl.Pages(ctx, h.base, q, func(items []vlook.Item) error {
			proofs := make([][]byte, len(items))
			for j, it := range items {
				proofs[j] = it.Proof
			}
			routesLast(proofs)
			s.mu.Lock()
			defer s.mu.Unlock()
			for _, p := range proofs {
				ch, reason, notYet := s.take(ctx, p, FromHost)
				changed = changed || ch
				if notYet && (reason == vrec.ReasonAuthority || reason == vrec.ReasonPeering) && len(waiting) < vlook.MaxLimit {
					waiting = append(waiting, p)
				}
			}
			return nil
		})
		s.mu.Lock()
		// A route that came before its grant is tried once more, now that
		// the whole answer is in. While one still waits the host's mark
		// stays where it was, so the route is asked for again.
		still := 0
		for _, p := range waiting {
			ch, reason, _ := s.take(ctx, p, FromHost)
			changed = changed || ch
			if reason != "" {
				still++
			}
		}
		switch {
		case err != nil:
			s.stats.hostErrors.Add(1)
			if ctx.Err() == nil {
				s.cfg.Logf("records: host %d: %v", i+1, err)
			}
		case still == 0:
			answered = true
			s.hosts[i].mark, s.hosts[i].id = last.Mark, last.Host
		default:
			answered = true
		}
		if changed {
			s.rebuild()
		}
		s.mu.Unlock()
	}
	if answered {
		s.stats.lastAnswer.Store(s.cfg.Now().Unix())
	}
	s.stats.polls.Add(1)
}

// Expire drops the records that have expired and hands over a new table
// when that changed it.
func (s *Source) Expire() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rebuild()
}

// Run asks the hosts again every Every and drops each record at its own
// expiry, waiting for nothing else, until ctx ends.
func (s *Source) Run(ctx context.Context) {
	poll := time.NewTicker(s.cfg.Every)
	defer poll.Stop()
	expiry := time.NewTimer(time.Hour)
	defer expiry.Stop()
	for {
		s.mu.Lock()
		next := s.next
		s.mu.Unlock()
		if !expiry.Stop() {
			select {
			case <-expiry.C:
			default:
			}
		}
		if next != 0 {
			// Unix seconds: a record is used up to, and not at, its expiry.
			expiry.Reset(max(time.Unix(int64(min(next, 1<<62)), 0).Sub(s.cfg.Now()), 0)) //nolint:gosec // bounded
		}
		select {
		case <-ctx.Done():
			return
		case <-s.wake:
		case <-expiry.C:
			s.Expire()
		case <-poll.C:
			s.Poll(ctx)
		}
	}
}
