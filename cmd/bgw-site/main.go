// bgw-site is a site gateway: a router for a site's prefixes on one or
// more networks, each with a routing table of its own. LAB ONLY for now:
// its homes are lab homes (bgw-pub chain init), and its formats may change
// before anything is published under them.
//
//	bgw-site -config FILE            run the gateway
//	bgw-site -config FILE -check     check the configuration and every file it names, open nothing
//	bgw-site grants sign   -home DIR -topic NAME -in table.json -out FILE
//	bgw-site grants show   -in FILE
//	bgw-site grants verify -in FILE -topic NAME -topic-proof FILE -headers FILE
//
// A network is a provable topic. Its member grants and route records come
// from one of two sources. The owner signs a static file of them (grants
// sign) that every gateway of the network reads at start; or they are
// single signed records that overlay hosts hold, which a gateway reads at
// start and follows while it runs, from those hosts and from the network's
// control topic ("records" in the configuration). Packets for a destination a route names go straight
// to that route's gateway on a sealed link; every other packet goes to the
// network's topic, sealed under a key only the members hold, or in the
// clear where the owner and "allow_clear_topic" both say so
// (docs/topic-sealing.md). The plane names a topic in at most 64 bytes and
// a provable name is longer, so a network on the topic is carried under a
// short carry name of its own ("plane.topic"); the network a batch belongs
// to is the one its signed record names.
// docs/site.md describes the configuration, the static file and every
// counter.
//
// On exit one JSON line per network on stdout gives every counter.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	"github.com/lightwebinc/bcommon/bca"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bcommon/verify"
	"github.com/lightwebinc/borg/hostclient"
	"github.com/lightwebinc/borg/nodespend"
	"github.com/lightwebinc/borg/reader"
	"github.com/lightwebinc/bvpc/evidence"
	"github.com/lightwebinc/bvpc/vrec"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/announce"
	"github.com/lightwebinc/bgateway/internal/attach"
	"github.com/lightwebinc/bgateway/internal/certspend"
	"github.com/lightwebinc/bgateway/internal/chain"
	"github.com/lightwebinc/bgateway/internal/emit"
	"github.com/lightwebinc/bgateway/internal/flowtap"
	"github.com/lightwebinc/bgateway/internal/fwd"
	"github.com/lightwebinc/bgateway/internal/grants"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/link"
	"github.com/lightwebinc/bgateway/internal/linksock"
	"github.com/lightwebinc/bgateway/internal/members"
	"github.com/lightwebinc/bgateway/internal/realtree"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/records"
	"github.com/lightwebinc/bgateway/internal/site"
	"github.com/lightwebinc/bgateway/internal/stamp"
	"github.com/lightwebinc/bgateway/internal/stampslog"
	"github.com/lightwebinc/bgateway/internal/version"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr, system()))
}

// env is what the gateway reaches the host through.
type env struct {
	device func(name string) (site.Device, error)
	kernel attach.Runner
}

func system() env {
	return env{kernel: attach.IP{}, device: func(name string) (site.Device, error) { return emit.OpenTUN(name) }}
}

// Bounds on what is read.
const (
	maxConfig   = 1 << 20
	maxNetworks = 64
)

// dur is a duration written as text ("1h").
type dur time.Duration

func (d *dur) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return errors.New(`a duration is text, like "1h"`)
	}
	v, err := time.ParseDuration(s)
	*d = dur(v)
	return err
}

type attachment struct {
	Kind      string         `json:"kind"`
	Interface string         `json:"interface"`
	Parent    string         `json:"parent"`
	VLAN      int            `json:"vlan"`
	Addresses []netip.Prefix `json:"addresses"`
}

type network struct {
	Name       string `json:"name"`
	Topic      string `json:"topic"`
	TopicProof string `json:"topic_proof"`
	Grants     string `json:"grants"`
	// Records names the overlay hosts the network's grants and routes are
	// read from, as signed records, while the gateway runs: the other
	// source, in place of "grants".
	Records struct {
		Hosts        []string `json:"hosts"`
		AllowOneHost bool     `json:"allow_one_host"`
		Every        dur      `json:"every"`
		// ResetFloors lets the network start once with the floors it kept
		// gone: the operator's word, to be taken out again.
		ResetFloors bool `json:"reset_floors"`
		// Peers are the networks this one peers with that are not networks
		// of this gateway: for each, the gateway reads that owner's
		// peering record about this network from the same hosts, and
		// checks it under that network's own ownership proof.
		Peers []peerNetwork `json:"peers"`
	} `json:"records"`
	// Members says how the network's group (the borg group its network
	// record names) is read. Without it the group is not read, and every
	// key with a live grant is a member.
	Members struct {
		// Hosts are the borg hosts asked for the group's records.
		Hosts        []string `json:"hosts"`
		AllowOneHost bool     `json:"allow_one_host"`
		// Chain are the chain views asked which transaction spent an
		// output: each one node's asset API ("asset:http://node:8090").
		// An "unspent" is taken when two of them answer, or one with
		// AllowOneChain.
		Chain         []string `json:"chain"`
		AllowOneChain bool     `json:"allow_one_chain"`
		Every         dur      `json:"every"`
		// ResetFloor lets the network start once with what it had seen
		// of the group gone: the operator's word, to be taken out again.
		ResetFloor bool `json:"reset_floor"`
	} `json:"members"`
	Home          string       `json:"home"`
	State         string       `json:"state"`
	VRF           string       `json:"vrf"`
	Table         uint32       `json:"table"`
	Device        string       `json:"device"`
	MTU           int          `json:"mtu"`
	DeviceMTU     int          `json:"device_mtu"`
	Address       netip.Addr   `json:"address"`
	RouteProtocol int          `json:"route_protocol"`
	Attachments   []attachment `json:"attachments"`
	// mtuSet and deviceSet say the configuration gave "mtu" and
	// "device_mtu": a network on records reads its size limit from its
	// network record, and sizes its device by it when not told.
	mtuSet, deviceSet bool
	Link              struct {
		Listen string `json:"listen"`
		// MSS is the links' TCP segment size: nil is
		// linksock.DefaultMSS, 0 none (mssOf).
		MSS    *int `json:"mss"`
		Period dur  `json:"period"`
		Retry  dur  `json:"retry"`
		Probe  dur  `json:"probe"`
		// Beat is the beat interval (link.DefaultBeat when not given, a
		// negative value none) and BeatMult the detect multiplier.
		Beat     dur `json:"beat"`
		BeatMult int `json:"beat_mult"`
	} `json:"link"`
	Plane struct {
		Submit         string   `json:"submit"`
		Deliver        string   `json:"deliver"`
		Copies         []string `json:"copies"`
		Topic          string   `json:"topic"`
		MaxConnections int      `json:"max_connections"`
	} `json:"plane"`
	AllowClearTopic bool `json:"allow_clear_topic"`
	// Transit names the transit stations the network may reach gateways
	// through, and HopLimit the hop limit of its hop carriers (0 is 4).
	Transit  []transitUse `json:"transit"`
	HopLimit uint8        `json:"hop_limit"`
	// Certified, an option off by default, makes the gateway take the
	// certificates its members show on their links and refuse a packet from
	// a source a member signs for under its own grant and has shown no
	// certificate for (BRC-285; counted as in_not_certified). Certs are
	// this gateway's own certificates, shown to every peer; LabBits checks
	// certificates under the lab work rule (lab only; 0 is the real rule).
	Certified    bool     `json:"certified"`
	Certs        []string `json:"certs"`
	LabBits      int      `json:"lab_bits"`
	BatchPackets int      `json:"batch_packets"`
	BatchWait    dur      `json:"batch_wait"`
	SheetEvery   int      `json:"sheet_every"`
	// Bounds are what this network may use of a gateway it shares with
	// others (site.Bounds). A zero, or nothing, is the default.
	Bounds struct {
		Queue           int     `json:"queue"`
		Checks          int     `json:"checks"`
		DeliverQueue    int     `json:"deliver_queue"`
		StampsPerSecond float64 `json:"stamps_per_second"`
	} `json:"bounds"`
}

// peerNetwork is a network that one of this gateway's networks peers with,
// and that the gateway is no member of.
type peerNetwork struct {
	Topic      string `json:"topic"`
	TopicProof string `json:"topic_proof"`
	// Hosts are the overlay hosts asked for the peer's record; none is
	// the network's own "records.hosts", which then carry both networks.
	Hosts []string `json:"hosts"`
	// ResetFloors lets the network start once with the floor it kept for
	// this peer's record gone.
	ResetFloors bool `json:"reset_floors"`
}

// maxPeers bounds "records.peers".
const maxPeers = 16

// peerBook is where the networks of one gateway find each other's peering
// records: a network that peers with another network of the same gateway
// reads that owner's record from the records the other network holds. It
// never holds its lock while it waits for a network's records.
type peerBook struct {
	mu   sync.RWMutex
	srcs map[[32]byte]*records.Source
}

// add enters a network's records, and has every other network told when
// its peering records change.
func (b *peerBook) add(id [32]byte, s *records.Source) {
	b.mu.Lock()
	if b.srcs == nil {
		b.srcs = map[[32]byte]*records.Source{}
	}
	b.srcs[id] = s
	b.mu.Unlock()
	s.OnPeerings(func() { b.kick(id) })
	// The networks entered before it may now find a record they waited for.
	b.kick(id)
}

// remove takes out a network that has stopped: its records answer for no
// peering any longer.
func (b *peerBook) remove(id [32]byte) {
	b.mu.Lock()
	delete(b.srcs, id)
	b.mu.Unlock()
	b.kick(id)
}

// kick tells every network but one to work out again what is in force.
func (b *peerBook) kick(but [32]byte) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	for id, s := range b.srcs {
		if id != but {
			s.Kick()
		}
	}
}

// theirs is the peering record the network peer holds about another, or nil.
func (b *peerBook) theirs(peer, about [32]byte) *vrec.Peering {
	b.mu.RLock()
	s := b.srcs[peer]
	b.mu.RUnlock()
	if s == nil {
		return nil
	}
	return s.Peering(about)
}

// bounds is the network's bounds as the site package takes them.
func (n *network) bounds() site.Bounds {
	return site.Bounds{Queue: n.Bounds.Queue, Checks: n.Bounds.Checks, Inbox: n.Bounds.DeliverQueue, StampsPerSecond: n.Bounds.StampsPerSecond}
}

// provable reports whether the network's topic is a provable name, whole:
// the prefix alone says nothing.
func (n *network) provable() bool {
	_, _, err := postage.ParseTopicName(n.Topic)
	return err == nil
}

// carry is the name the plane carries the network's data topic under, or
// "" when it has none: the network does not use its topic then. A provable
// name is longer than the plane carries, so the carry name is always
// "plane.topic"; a network whose topic is not a provable name has none,
// whatever is set, since nothing would say whose batches its checker took.
func (n *network) carry() string {
	if !n.provable() {
		return ""
	}
	return n.Plane.Topic
}

// topicWarnings says, for each network whose topic is not a provable name,
// that its topic is not used.
func topicWarnings(c *config) (out []string) {
	for i := range c.Networks {
		if n := &c.Networks[i]; !n.provable() {
			out = append(out, fmt.Sprintf("%s: %q is not a provable topic name (%s<sheet txid>_<n>): the network's topic is not used", n.Name, n.Topic, postage.TopicPrefix))
		}
	}
	return out
}

// fromRecords reports whether the network reads records, not a static file.
func (n *network) fromRecords() bool { return len(n.Records.Hosts) > 0 }

// readsGroup says whether the network's group is read.
func (n *network) readsGroup() bool { return len(n.Members.Hosts) > 0 }

type config struct {
	Headers string `json:"headers"`
	// HeaderSource is the header daemon on this host, which follows the
	// chain, in place of the headers file; HeaderNetwork is the network
	// whose work floor its headers are held to ("main", "test" or
	// "regtest"; empty is main).
	HeaderSource  string    `json:"header_source"`
	HeaderNetwork string    `json:"header_network"`
	MinValue      *uint64   `json:"min_value"`
	MaxAge        *uint32   `json:"max_age"`
	Networks      []network `json:"networks"`
	// Transit, when set, runs this host as a transit station, and no
	// network.
	Transit *stationConfig `json:"transit"`
	// Plane is what the gateway's networks share: one delivery listener
	// for every network that takes batches from its topic.
	Plane struct {
		Deliver        string `json:"deliver"`
		MaxConnections int    `json:"max_connections"`
	} `json:"plane"`
	// Interest is the gateway's own topic interest (BRC-223, signed
	// mode): with Upstreams set it tells the hop above which topics its
	// networks want. Without it nothing is announced.
	Interest struct {
		Upstreams []string `json:"upstreams"`
		Bind      string   `json:"bind"`
		KeyFile   string   `json:"key_file"`
		DeliverTo string   `json:"deliver_to"`
		Lifetime  dur      `json:"lifetime"`
	} `json:"interest"`
	// Meter is the link meter: what each link carried, both ways, as
	// bflow flow5-v1 leaves on a loopback listener (docs/bflow-seam.md).
	Meter struct {
		Listen string `json:"listen"`
		Period dur    `json:"period"`
		Ring   int    `json:"ring"`
	} `json:"meter"`
	// Evidence names the RPKI validators that check a grant by evidence
	// kind 2 or 3 (bvpc evidence), for every network on records. With
	// none, every such grant is refused: its routes wait.
	Evidence struct {
		evidence.Settings
		Timeout dur `json:"timeout"`
		// Grace is how long an acceptance stands past its TTL (5 minutes by
		// default) while the validators do not answer
		// (records.DefaultEvidenceGrace).
		Grace dur `json:"grace"`
		// TTL is how long an acceptance is used before the validators are
		// asked again (records.DefaultEvidenceTTL): a revoked certificate
		// takes a grant out within it.
		TTL dur `json:"ttl"`
	} `json:"evidence"`
	// book is where the gateway's networks find each other's peering
	// records.
	book peerBook
	// checker is the one evidence checker of every network, and its
	// verdict cache.
	checker *evidence.Checker
}

// evidenceChecker is the checker of every network: one made from the
// settings when loadConfig did not make one (a configuration built in a
// test), never nil, so a network on records never runs without one.
func (c *config) evidenceChecker() *evidence.Checker {
	if c.checker == nil {
		c.checker = c.Evidence.Checker()
	}
	return c.checker
}

// evidenceWarnings says what an operator should know of the validators
// when a network reads records: none (every grant by kind 2 or 3 refused)
// or one (two independent validators must agree in production).
func evidenceWarnings(c *config) []string {
	for i := range c.Networks {
		if c.Networks[i].fromRecords() {
			if w := c.Evidence.Warning(); w != "" {
				return []string{"evidence: warning: " + w + " (validators: " + c.Evidence.Names() + ")"}
			}
			return nil
		}
	}
	return nil
}

func readBounded(path string, limit int64) ([]byte, error) {
	f, err := os.Open(path) //nolint:gosec // the operator's file
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > limit {
		return nil, fmt.Errorf("%s is larger than %d bytes", path, limit)
	}
	return b, nil
}

// loadConfig reads the configuration and checks what can be checked
// without opening anything. Paths in it are taken from its own directory.
func loadConfig(path string) (*config, error) {
	b, err := readBounded(path, maxConfig)
	if err != nil {
		return nil, err
	}
	var c config
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if dec.More() {
		return nil, fmt.Errorf("%s: more than one JSON value", path)
	}
	dir := filepath.Dir(path)
	abs := func(p *string) {
		if *p != "" && !filepath.IsAbs(*p) {
			*p = filepath.Join(dir, *p)
		}
	}
	if c.Headers != "" {
		abs(&c.Headers)
	}
	ev := &c.Evidence.Settings
	for _, p := range []*string{&ev.Routinator, &ev.RoutinatorTALs, &ev.RoutinatorCache, &ev.RPKIClient, &ev.RPKIClientCache, &ev.WorkDir} {
		abs(p)
	}
	for i := range ev.RPKIClientTALs {
		abs(&ev.RPKIClientTALs[i])
	}
	if ev.Timeout = time.Duration(c.Evidence.Timeout); ev.Timeout < 0 {
		return nil, errors.New(`"evidence.timeout" is negative`)
	}
	if c.Evidence.Grace < 0 {
		return nil, errors.New(`"evidence.grace" is negative`)
	}
	if c.Evidence.TTL < 0 {
		return nil, errors.New(`"evidence.ttl" is negative`)
	}
	if err := ev.Check(); err != nil {
		return nil, fmt.Errorf(`"evidence": %w`, err)
	}
	c.checker = ev.Checker()
	c.checker.TTL = time.Duration(c.Evidence.TTL)
	if len(c.Interest.Upstreams) > 0 {
		if c.Interest.KeyFile == "" {
			return nil, errors.New(`"interest.key_file" is required with "interest.upstreams": the interest is signed`)
		}
		abs(&c.Interest.KeyFile)
		if _, err := interestConfig(&c, nil); err != nil {
			return nil, err
		}
	} else if c.Interest.Bind != "" || c.Interest.KeyFile != "" || c.Interest.DeliverTo != "" || c.Interest.Lifetime != 0 {
		return nil, errors.New(`"interest" is set without "interest.upstreams"`)
	}
	if c.HeaderSource != "" {
		if _, err := chain.Open(c.HeaderSource, c.HeaderNetwork); err != nil {
			return nil, fmt.Errorf(`"header_source": %w`, err)
		}
	}
	switch {
	case (c.Headers == "") == (c.HeaderSource == ""):
		return nil, errors.New(`one of "headers" (a headers file, read once) and "header_source" (the header daemon on this host, which follows the chain) is required, and not both`)
	case c.HeaderSource == "" && c.HeaderNetwork != "":
		return nil, errors.New(`"header_network" is set without "header_source"`)
	case c.Transit != nil && len(c.Networks) > 0:
		return nil, errors.New(`"transit" runs this host as a transit station: a host runs a station or "networks", not both`)
	case c.Transit == nil && (len(c.Networks) == 0 || len(c.Networks) > maxNetworks):
		return nil, fmt.Errorf("%d networks: 1 to %d", len(c.Networks), maxNetworks)
	case c.MaxAge != nil && *c.MaxAge > 1<<31:
		return nil, errors.New(`"max_age" is out of range`)
	case c.Plane.MaxConnections < 0 || c.Plane.MaxConnections > maxDeliverConns:
		return nil, fmt.Errorf(`"plane.max_connections" is 1 to %d (0 is %d)`, maxDeliverConns, site.DefaultDeliverConns)
	case c.Plane.Deliver == "" && c.Plane.MaxConnections != 0:
		return nil, errors.New(`"plane.max_connections" is set without "plane.deliver"`)
	case c.Meter.Listen == "" && (c.Meter.Period != 0 || c.Meter.Ring != 0):
		return nil, errors.New(`"meter.period" or "meter.ring" is set without "meter.listen"`)
	}
	if c.Meter.Listen != "" {
		if err := flowtap.CheckLoopback(c.Meter.Listen); err != nil {
			return nil, fmt.Errorf(`"meter.listen": %w: the meter carries billing evidence and never leaves the host`, err)
		}
		if _, err := flowtap.New(flowtap.Config{Period: time.Duration(c.Meter.Period), Ring: c.Meter.Ring}); err != nil {
			return nil, fmt.Errorf(`"meter": %w`, err)
		}
	}
	shared := 0
	once := map[string]string{}
	var kernel []attach.Network
	for i := range c.Networks {
		n := &c.Networks[i]
		for _, p := range []*string{&n.TopicProof, &n.Grants, &n.Home, &n.State} {
			abs(p)
		}
		for j := range n.Certs {
			abs(&n.Certs[j])
		}
		who := fmt.Sprintf("network %q", n.Name)
		n.mtuSet, n.deviceSet = n.MTU != 0, n.DeviceMTU != 0
		if n.MTU == 0 {
			n.MTU = fwd.MinMTU
		}
		if n.DeviceMTU == 0 {
			n.DeviceMTU = n.MTU
		}
		switch {
		case n.LabBits != 0 && (c.HeaderSource == "" || c.HeaderNetwork != "regtest"):
			// The lab work rule takes a header far below the real rule's
			// work, so it is only for a lab's own chain: refused unless the
			// headers come from a header daemon held to "regtest".
			return nil, fmt.Errorf(`%s: "lab_bits" lowers the work a certificate needs and is for a lab chain only: it needs "header_source" with "header_network": "regtest"`, who)
		case n.Name == "" || n.Topic == "" || n.TopicProof == "" || n.Home == "" || n.State == "":
			return nil, fmt.Errorf(`%s: "name", "topic", "topic_proof", "home" and "state" are required`, who)
		case (n.Grants == "") == !n.fromRecords():
			return nil, fmt.Errorf(`%s: one of "grants" (a static file) and "records.hosts" (overlay hosts) is required, and not both: one network uses one source`, who)
		case !n.fromRecords() && (n.Records.AllowOneHost || n.Records.Every != 0 || n.Records.ResetFloors || len(n.Records.Peers) > 0):
			return nil, fmt.Errorf(`%s: "records" is set without "records.hosts"`, who)
		case len(n.Records.Hosts) > records.MaxHosts:
			return nil, fmt.Errorf(`%s: at most %d "records.hosts"`, who, records.MaxHosts)
		case len(n.Records.Hosts) == 1 && !n.Records.AllowOneHost:
			return nil, fmt.Errorf(`%s: "records.hosts" names one host: name at least %d, from operators that are independent where there are any, or set "records.allow_one_host"`, who, records.MinHosts)
		case time.Duration(n.Records.Every) != 0 && time.Duration(n.Records.Every) < records.MinEvery:
			return nil, fmt.Errorf(`%s: "records.every" must be at least %s`, who, records.MinEvery)
		case !n.readsGroup() && (n.Members.AllowOneHost || n.Members.Every != 0 || n.Members.ResetFloor):
			return nil, fmt.Errorf(`%s: "members" is set without "members.hosts"`, who)
		case !n.readsGroup() && !n.Certified && (n.Members.AllowOneChain || len(n.Members.Chain) > 0):
			return nil, fmt.Errorf(`%s: "members.chain" is set without "members.hosts" or "certified"`, who)
		case n.Certified && len(n.Members.Chain) == 0:
			return nil, fmt.Errorf(`%s: "certified" needs "members.chain": a certificate counts only while its registration is unspent, which a node answers`, who)
		case n.readsGroup() && !n.fromRecords():
			return nil, fmt.Errorf(`%s: "members" is set on a network with a static file: the group is named by the network record, which only a network on records has`, who)
		case n.readsGroup() && len(n.Members.Chain) == 0:
			return nil, fmt.Errorf(`%s: "members.chain" is required: the group is read by following spends, which a node answers`, who)
		case (n.readsGroup() || n.Certified) && len(n.Members.Chain) < members.MinChain && !n.Members.AllowOneChain:
			return nil, fmt.Errorf(`%s: "members.chain" names one node: name at least %d, from operators that are independent where there are any, or set "members.allow_one_chain"`, who, members.MinChain)
		case len(n.Members.Hosts) > members.MaxHosts || len(n.Members.Chain) > members.MaxHosts:
			return nil, fmt.Errorf(`%s: at most %d "members.hosts" and "members.chain"`, who, members.MaxHosts)
		case time.Duration(n.Members.Every) != 0 && time.Duration(n.Members.Every) < members.MinEvery:
			return nil, fmt.Errorf(`%s: "members.every" must be at least %s`, who, members.MinEvery)
		case !strings.HasPrefix(n.Topic, postage.TopicPrefix):
			return nil, fmt.Errorf("%s: %q is not a provable topic (%s...): nothing would say whose network it is", who, n.Topic, postage.TopicPrefix)
		case n.MTU < fwd.MinMTU || n.MTU > record.MaxPacketSize:
			return nil, fmt.Errorf(`%s: "mtu" %d is outside %d to %d`, who, n.MTU, fwd.MinMTU, record.MaxPacketSize)
		case n.DeviceMTU < n.MTU:
			return nil, fmt.Errorf(`%s: "device_mtu" %d is below "mtu" %d`, who, n.DeviceMTU, n.MTU)
		case time.Duration(n.Link.Period) != 0 && time.Duration(n.Link.Period) < 2*link.Skew:
			return nil, fmt.Errorf(`%s: "link.period" must be at least %s`, who, 2*link.Skew)
		case time.Duration(n.Link.Period) > site.MaxPeriod:
			return nil, fmt.Errorf(`%s: "link.period" is at most %s: a topic key would live too long`, who, site.MaxPeriod)
		case time.Duration(n.Link.Retry) != 0 && time.Duration(n.Link.Retry) < time.Second:
			return nil, fmt.Errorf(`%s: "link.retry" must be at least 1s: every stream costs a stamp`, who)
		case time.Duration(n.Link.Probe) != 0 && (time.Duration(n.Link.Probe) < link.MinProbe || time.Duration(n.Link.Probe) > link.MaxProbe):
			return nil, fmt.Errorf(`%s: "link.probe" must be %s to %s: a quiet link costs a stamp each interval`, who, link.MinProbe, link.MaxProbe)
		case time.Duration(n.Link.Beat) > 0 && (time.Duration(n.Link.Beat) < link.MinBeat || time.Duration(n.Link.Beat) > link.MaxBeat):
			return nil, fmt.Errorf(`%s: "link.beat" must be %s to %s, or below zero for none`, who, link.MinBeat, link.MaxBeat)
		case n.Link.BeatMult < 0 || n.Link.BeatMult > link.MaxBeatMult:
			return nil, fmt.Errorf(`%s: "link.beat_mult" must be 1 to %d`, who, link.MaxBeatMult)
		case !mssOK(n.Link.MSS):
			return nil, fmt.Errorf(`%s: "link.mss" is 0 (none) or %d to %d`, who, linksock.MinMSS, linksock.MaxMSS)
		case n.BatchPackets < 0 || n.BatchPackets > site.MaxBatch || n.SheetEvery < 0 || n.BatchWait < 0:
			return nil, fmt.Errorf(`%s: "batch_packets" is 1 to %d; "sheet_every" and "batch_wait" are not negative`, who, site.MaxBatch)
		case n.bounds().Check() != nil:
			return nil, fmt.Errorf(`%s: "bounds": "queue" is 1 to %d, "checks" 1 to %d, "deliver_queue" 1 to %d, and "stamps_per_second" is not negative (0, or nothing, is the default)`,
				who, site.MaxQueue, site.MaxBatchChecks, site.MaxInbox)
		case len(n.Plane.Copies) > 64:
			return nil, fmt.Errorf(`%s: at most 64 "plane.copies"`, who)
		case n.Plane.MaxConnections < 0 || n.Plane.MaxConnections > maxDeliverConns:
			return nil, fmt.Errorf(`%s: "plane.max_connections" is 1 to %d (0 is %d)`, who, maxDeliverConns, site.DefaultDeliverConns)
		case len(n.Plane.Topic) > 64:
			return nil, fmt.Errorf(`%s: "plane.topic" is longer than 64 bytes`, who)
		case !n.provable() && (n.AllowClearTopic || n.Plane.Topic != "" || n.Plane.Submit != "" || len(n.Plane.Copies) > 0):
			return nil, fmt.Errorf(`%s: %q is not a provable topic name, so the network's topic is not used, and "plane" or "allow_clear_topic" ask for it`, who, n.Topic)
		case n.carry() == "" && (n.AllowClearTopic || n.Plane.Submit != "" || len(n.Plane.Copies) > 0 || (n.Plane.Deliver != "" && !n.fromRecords())):
			return nil, fmt.Errorf(`%s: "plane.topic" is required: the plane names a topic in at most 64 bytes, and the network's provable name is longer (a network on records may set "plane.deliver" alone, for its control topic)`, who)
		}
		if err := checkTransitUse(n, who); err != nil {
			return nil, err
		}
		if len(n.Records.Peers) > maxPeers {
			return nil, fmt.Errorf(`%s: at most %d "records.peers"`, who, maxPeers)
		}
		for j := range n.Records.Peers {
			pn := &n.Records.Peers[j]
			abs(&pn.TopicProof)
			if _, _, err := postage.ParseTopicName(pn.Topic); err != nil || pn.TopicProof == "" || pn.Topic == n.Topic {
				return nil, fmt.Errorf(`%s: "records.peers": each names another network by its provable "topic" and its "topic_proof"`, who)
			}
			for k := range j {
				if n.Records.Peers[k].Topic == pn.Topic {
					return nil, fmt.Errorf(`%s: "records.peers" names %q twice`, who, pn.Topic)
				}
			}
			if len(pn.Hosts) > records.MaxHosts || (len(pn.Hosts) == 1 && !n.Records.AllowOneHost) {
				return nil, fmt.Errorf(`%s: "records.peers": %q names one host, or more than %d: the rule of "records.hosts" holds`, who, pn.Topic, records.MaxHosts)
			}
			peerOnce := map[string]bool{}
			for _, h := range pn.Hosts {
				u, err := url.Parse(h)
				if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || peerOnce[h] {
					return nil, fmt.Errorf(`%s: "records.peers": %q is not an http or https base URL, or is named twice`, who, h)
				}
				peerOnce[h] = true
			}
		}
		hostOnce := map[string]bool{}
		for _, h := range n.Records.Hosts {
			u, err := url.Parse(h)
			if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || hostOnce[h] {
				return nil, fmt.Errorf(`%s: "records.hosts": %q is not an http or https base URL, or is named twice`, who, h)
			}
			hostOnce[h] = true
		}
		if n.readsGroup() {
			if _, err := borgHosts(n); err != nil {
				return nil, fmt.Errorf(`%s: "members.hosts": %w`, who, err)
			}
			// Two nodes must agree that a state is unspent: one node named
			// twice would be believed alone.
			nodeOnce := map[string]bool{}
			for _, spec := range n.Members.Chain {
				node := strings.ToLower(strings.TrimRight(spec, "/"))
				if !strings.HasPrefix(spec, "asset:") || strings.Contains(spec, ",") || nodeOnce[node] {
					return nil, fmt.Errorf(`%s: "members.chain": %q is not one node's asset API ("asset:http://node:8090"), or is named twice`, who, spec)
				}
				nodeOnce[node] = true
			}
		}
		keys := []string{"name " + n.Name, "topic " + n.Topic, "home " + n.Home, "state " + n.State}
		if carry := n.carry(); carry != "" {
			// The plane tells networks apart by the name it carries each
			// under: two under one name would each be shown the other's.
			keys = append(keys, `the plane's name `+carry)
		}
		if n.fromRecords() {
			keys = append(keys, `the plane's name `+vrec.CarryName(objfmt.TopicID(n.Topic)))
		}
		for _, k := range keys {
			if was, ok := once[k]; ok {
				return nil, fmt.Errorf("%s and %s share %s", was, who, k)
			}
			once[k] = who
		}
		if n.carry() != "" || n.fromRecords() {
			shared++
		}
		kernel = append(kernel, kernelOf(n))
	}
	for i := range c.Networks {
		for _, pn := range c.Networks[i].Records.Peers {
			if was, ok := once["topic "+pn.Topic]; ok {
				return nil, fmt.Errorf(`network %q: "records.peers" names %q, which is %s of this gateway: its peering records are read from that network's own records`, c.Networks[i].Name, pn.Topic, was)
			}
		}
	}
	if c.Transit != nil {
		if err := c.Transit.check(abs); err != nil {
			return nil, err
		}
		if c.Plane.Deliver != "" || c.Meter.Listen != "" || len(c.Interest.Upstreams) > 0 {
			return nil, errors.New(`"transit": a station has no "plane", "meter" or "interest"`)
		}
		return &c, nil
	}
	if c.Plane.Deliver != "" && shared == 0 {
		return nil, errors.New(`"plane.deliver" is set and no network has a carry name ("plane.topic") or "records": nothing would take what it brings`)
	}
	if err := attach.Validate(kernel); err != nil {
		return nil, err
	}
	return &c, nil
}

// kernelOf is the binding of a checked network.
func kernelOf(n *network) attach.Network {
	an := attach.Network{VRF: n.VRF, Table: n.Table, Device: n.Device, MTU: n.DeviceMTU, Address: n.Address, Proto: n.RouteProtocol}
	for _, a := range n.Attachments {
		an.Attachments = append(an.Attachments, attach.Attachment{Kind: a.Kind, Interface: a.Interface, Parent: a.Parent, VLAN: a.VLAN, Addresses: a.Addresses})
	}
	return an
}

// seqFile is where the highest sequence of a static file taken is kept, with
// the hash of that file's table: "SEQUENCE HASH".
const seqFile = "grants.seq"

// lastSequence reads the floor: the highest sequence taken and the hash of
// the table taken under it (nil when the file holds none).
func lastSequence(state string) (uint64, []byte, error) {
	b, err := os.ReadFile(filepath.Join(state, seqFile)) //nolint:gosec // the gateway's own file
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil, nil
	}
	if err != nil {
		return 0, nil, err
	}
	// A file that does not read fails closed: nothing is taken until an
	// operator has looked.
	f := strings.Fields(string(b))
	if len(f) < 1 || len(f) > 2 {
		return 0, nil, errors.New("not a sequence and a hash")
	}
	seq, err := strconv.ParseUint(f[0], 10, 64)
	if err != nil {
		return 0, nil, err
	}
	var sum []byte
	if len(f) == 2 {
		if sum, err = hex.DecodeString(f[1]); err != nil || len(sum) != sha256.Size {
			return 0, nil, errors.New("not a sequence and a hash")
		}
	}
	return seq, sum, nil
}

// keepSequence writes the floor so that it survives a crash: the file is
// synced, renamed into place, and the directory synced.
func keepSequence(state string, seq uint64, sum []byte) error {
	tmp := filepath.Join(state, seqFile+".tmp")
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600) //nolint:gosec // the gateway's own file
	if err != nil {
		return err
	}
	if _, err = fmt.Fprintf(f, "%d %x\n", seq, sum); err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(state, seqFile)); err != nil {
		return err
	}
	d, err := os.Open(state) //nolint:gosec // the gateway's own directory
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// tableHash is the hash of a table's one encoding.
func tableHash(t *grants.Table) ([]byte, error) {
	body, err := t.Encode()
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(body)
	return sum[:], nil
}

// overlaps lists the prefixes two different members both hold a grant for.
func overlaps(t *grants.Table) []string {
	var out []string
	for i := range t.Grants {
		for j := i + 1; j < len(t.Grants); j++ {
			a, b := &t.Grants[i], &t.Grants[j]
			if a.Member == b.Member {
				continue
			}
			for _, pa := range a.Prefixes {
				for _, pb := range b.Prefixes {
					if pa.Overlaps(pb.Prefix) {
						out = append(out, fmt.Sprintf("%v of %x overlaps %v of %x", pa.Prefix, a.Member[:8], pb.Prefix, b.Member[:8]))
					}
				}
			}
		}
	}
	return out
}

// maxDeliverConns is the most "plane.max_connections" may ask for.
const maxDeliverConns = 4096

// ready is a network whose files all checked.
type ready struct {
	cfg   *network
	topic *postage.Topic
	table *grants.Table   // the static file's; nil on records
	src   *records.Source // the records; nil on a static file
	// watch are the records of the networks this one peers with and the
	// gateway is no member of: one peering record each.
	watch   []*records.Source
	grp     *members.Group // the network's group; nil when it is not read
	fwd     *fwd.Table
	home    *realtree.Home
	stamps  *realtree.Stamps
	id      [33]byte
	network [32]byte
	sum     []byte // the hash of the table taken
	// settings is what the network record in force at start says; on
	// records only.
	settings site.Settings
	netSeq   uint64 // that record's sequence
}

// settingsOf is what a network record says every gateway agrees on.
func settingsOf(n *vrec.Network) site.Settings {
	return site.Settings{SizeLimit: int(n.SizeLimit), Period: time.Duration(n.Period) * time.Second, ClearTopic: n.ClearTopic}
}

// groupOf is the group a network record names.
func groupOf(n *vrec.Network) members.Name {
	return members.Name{Hall: n.Group.Hall, Origin: n.Group.Origin, ID: n.Group.ID}
}

// borgHosts are the borg hosts a network names, one client each.
func borgHosts(n *network) ([]*hostclient.Client, error) {
	least := members.MinHosts
	if n.Members.AllowOneHost {
		least = 1
	}
	return hostclient.Clients(n.Members.Hosts, hostclient.Options{Min: least})
}

// openGroup makes the reader of a network's group: borg's reader over the
// borg hosts and the chain views the network names, and this gateway's
// own headers. It asks nothing.
func openGroup(n *network, tracker chain.Headers, check bool, logf func(string, ...any)) (*members.Group, error) {
	return openGroupWith(n, tracker, check, logf, spendLimit)
}

// openGroupWith is openGroup with the time one node has for one question.
func openGroupWith(n *network, tracker chain.Headers, check bool, logf func(string, ...any), limit time.Duration) (*members.Group, error) {
	if h, ok := tracker.(*chain.Source); ok && !h.Hashes() {
		return nil, errors.New(`"members" is set and "header_source" serves no header fields: a group is read against block hashes, which a header daemon's bare routes do not give (name its chaintracks: routes)`)
	}
	clients, err := borgHosts(n)
	if err != nil {
		return nil, err
	}
	var spends []reader.Spends
	for _, spec := range n.Members.Chain {
		view, err := nodeapi.ParseChain(spec, nodeapi.ChainOptions{Headers: tracker})
		if err != nil {
			return nil, err
		}
		node, ok := view.Spends.(*nodeapi.Asset)
		if !ok {
			return nil, fmt.Errorf(`"members.chain": %q is not a node's asset API`, spec)
		}
		// "Unspent" is as of the tip the same node names.
		// The node's transaction and proof go with a "spent", so that it
		// can be checked here and outweighs another node's "unspent".
		src := &nodespend.Source{Spends: view, Tip: nodespend.AssetTip(node), Tx: view, Proofs: view}
		spends = append(spends, members.Bounded(src, limit, members.DefaultEvery))
	}
	// An "unspent" is one node's word, so two must answer for it to be
	// taken, unless the operator says one node is all there is.
	need := members.MinChain
	if n.Members.AllowOneChain {
		need = 1
	}
	return members.New(members.Config{
		Hosts: func(hall string) []reader.Host {
			out := make([]reader.Host, len(clients))
			for i, c := range clients {
				out[i] = c.ForHall(hall)
			}
			return out
		},
		Spends: members.Agreed(need, spends...), Headers: tracker, File: filepath.Join(n.State, membersFile), ReadOnly: check,
		Marker: filepath.Join(n.State, membersMarker), Reset: n.Members.ResetFloor,
		Every: time.Duration(n.Members.Every), Logf: logf})
}

// spendLimit bounds one node's answer to one question of a group read: a
// third of the read's own time, so one node that stalls leaves the others
// time to answer.
const spendLimit = members.DefaultTimeout / 3

// membersFile is where a network that reads its group keeps, under its
// "state", what it has seen of the group: the floor an older state of the
// group is refused by.
const membersFile = "members.seen"

// checkInterest is what -check says of the interest key file: it is read
// as the start would read it, and not made.
func checkInterest(c *config, stderr io.Writer) error {
	if len(c.Interest.Upstreams) == 0 {
		return nil
	}
	found, err := announce.CheckKey(c.Interest.KeyFile)
	switch {
	case err != nil:
		return fmt.Errorf("interest.key_file: %w", err)
	case !found:
		_, _ = fmt.Fprintf(stderr, "bgw-site: interest: there is no key file at %s yet: the first start makes it, and the hops must then list its public key\n", c.Interest.KeyFile)
	}
	return nil
}

// deliverWarning says, when "interest.deliver_to" is set, whether it names
// a place this gateway listens for delivery records ("plane.deliver", the
// shared one or a network's): the same port, and the same address unless
// the listener takes every address. It is a warning and not a refusal,
// since an address may be mapped on the way here.
func deliverWarning(c *config) string {
	if c.Interest.DeliverTo == "" {
		return ""
	}
	to, err := netip.ParseAddrPort(c.Interest.DeliverTo)
	if err != nil {
		return ""
	}
	listens := []string{c.Plane.Deliver}
	for i := range c.Networks {
		listens = append(listens, c.Networks[i].Plane.Deliver)
	}
	var named []string
	for _, l := range listens {
		if l == "" {
			continue
		}
		named = append(named, l)
		host, port, err := net.SplitHostPort(l)
		if err != nil || port != strconv.Itoa(int(to.Port())) {
			continue
		}
		if a, err := netip.ParseAddr(host); host == "" || (err == nil && (a.IsUnspecified() || a == to.Addr())) {
			return ""
		}
	}
	if len(named) == 0 {
		return fmt.Sprintf(`"interest.deliver_to" is %s and no "plane.deliver" is set: the hop would deliver to a place where this gateway does not listen`, to)
	}
	return fmt.Sprintf(`"interest.deliver_to" is %s, which is not where this gateway listens for delivery records ("plane.deliver": %s): unless the address is mapped on the way, what the hop delivers arrives nowhere`, to, strings.Join(named, ", "))
}

// interestConfig reads the "interest" block.
func interestConfig(c *config, logf func(string, ...any)) (announce.Config, error) {
	out := announce.Config{KeyFile: c.Interest.KeyFile, Lifetime: time.Duration(c.Interest.Lifetime), Label: c.Interest.Bind, Logf: logf}
	for _, u := range c.Interest.Upstreams {
		ap, err := netip.ParseAddrPort(u)
		if err != nil {
			return out, fmt.Errorf(`"interest.upstreams": %q is not an IP address and a port`, u)
		}
		out.Upstreams = append(out.Upstreams, ap)
	}
	if len(out.Upstreams) > announce.MaxUpstreams {
		return out, fmt.Errorf(`at most %d "interest.upstreams"`, announce.MaxUpstreams)
	}
	for _, f := range []struct {
		name string
		s    string
		dst  *netip.AddrPort
	}{{"bind", c.Interest.Bind, &out.Bind}, {"deliver_to", c.Interest.DeliverTo, &out.DeliverTo}} {
		if f.s == "" {
			continue
		}
		ap, err := netip.ParseAddrPort(f.s)
		if err != nil {
			return out, fmt.Errorf(`"interest.%s": %q is not an IP address and a port`, f.name, f.s)
		}
		*f.dst = ap
	}
	if out.Lifetime < 0 || out.Lifetime > 24*time.Hour {
		return out, errors.New(`"interest.lifetime" is 0 to 24h`)
	}
	return out, nil
}

// wanted are the topics a network wants from the multicast network, by the
// names the plane carries them under: its data topic when it takes packets
// from the topic, and its control topic when it is on records.
func wanted(r *ready) []string {
	var out []string
	if carry := r.cfg.carry(); carry != "" {
		out = append(out, carry)
	}
	if r.src != nil {
		out = append(out, vrec.CarryName(r.network))
	}
	return out
}

// membersMarker is the file, beside membersFile, that says it was kept: a
// start that finds the marker and no file does not go on.
const membersMarker = "members.kept"

// yesNo is how a permission reads in a log line.
func yesNo(b bool) string {
	if b {
		return "allowed"
	}
	return "not allowed"
}

// proveTopic checks a topic's ownership proof against the headers.
func proveTopic(ctx context.Context, tracker chaintracker.ChainTracker, name, proofPath string) (*postage.Topic, error) {
	proof, err := readBounded(proofPath, stamp.MaxProof)
	if err != nil {
		return nil, err
	}
	id := objfmt.TopicID(name)
	topic, code, why := (&postage.Verifier{Headers: tracker, MaxBytes: stamp.MaxProof}).ProveTopic(ctx, proof, &id)
	if code != verify.Verified {
		return nil, fmt.Errorf("%s does not prove %s: %s (%s)", proofPath, name, code, why)
	}
	return topic, nil
}

// prepare checks everything a network names: the topic's proof, the home,
// and the network's grants and routes, from the static file under the
// owner the proof names or from the records its overlay hosts hold. With
// check set nothing is written. The caller closes the home.
func prepare(ctx context.Context, c *config, n *network, tracker chain.Headers, now time.Time, check bool, stderr io.Writer) (r *ready, err error) {
	topic, err := proveTopic(ctx, tracker, n.Topic, n.TopicProof)
	if err != nil {
		return nil, err
	}
	h, err := realtree.Open(n.Home)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			h.Close()
			c.book.remove(topic.ID)
		}
	}()
	r = &ready{cfg: n, topic: topic, home: h, network: topic.ID}
	copy(r.id[:], h.Signer().Identity.Compressed())
	var seed [8]byte
	if _, err := rand.Read(seed[:]); err != nil {
		return nil, err
	}
	source := n.Grants
	if n.fromRecords() {
		source = "the records"
		proof, err := readBounded(n.TopicProof, stamp.MaxProof)
		if err != nil {
			return nil, err
		}
		name := n.Name
		logf := func(format string, args ...any) {
			_, _ = fmt.Fprintf(stderr, "bgw-site: "+name+": "+format+"\n", args...)
		}
		// The other owner's record of a peering: from the records kept for
		// a peer this gateway is no member of, or from the records of
		// another network of this gateway.
		watched := map[[32]byte]*records.Source{}
		self := topic.ID
		r.src, err = records.New(records.Config{Network: topic.ID, OwnerProof: proof, Hosts: n.Records.Hosts, AllowOneHost: n.Records.AllowOneHost,
			Headers: tracker, MinValue: minValue(c), Dir: filepath.Join(n.State, recordsDir), ReadOnly: check, Self: r.id,
			Marker: filepath.Join(n.State, recordsMarker), ResetFloors: n.Records.ResetFloors,
			Seed: binary.BigEndian.Uint64(seed[:]), Every: time.Duration(n.Records.Every), Evidence: c.evidenceChecker(), EvidenceGrace: time.Duration(c.Evidence.Grace), EvidenceTTL: time.Duration(c.Evidence.TTL),
			Theirs: func(peer [32]byte) *vrec.Peering {
				if w := watched[peer]; w != nil {
					return w.Peering(self)
				}
				return c.book.theirs(peer, self)
			},
			Logf: func(format string, args ...any) {
				_, _ = fmt.Fprintf(stderr, "bgw-site: "+name+": "+format+"\n", args...)
			}})
		if err != nil {
			return nil, err
		}
		for _, pn := range n.Records.Peers {
			pt, err := proveTopic(ctx, tracker, pn.Topic, pn.TopicProof)
			if err != nil {
				return nil, fmt.Errorf(`"records.peers": %s: %w`, pn.Topic, err)
			}
			pproof, err := readBounded(pn.TopicProof, stamp.MaxProof)
			if err != nil {
				return nil, err
			}
			dir := filepath.Join(n.State, peersDir, hex.EncodeToString(pt.ID[:]))
			short := hex.EncodeToString(pt.ID[:8])
			hosts := pn.Hosts
			if len(hosts) == 0 {
				hosts = n.Records.Hosts
			}
			w, err := records.New(records.Config{Network: pt.ID, OwnerProof: pproof, PeerOf: &self, Hosts: hosts, AllowOneHost: n.Records.AllowOneHost,
				Headers: tracker, MinValue: minValue(c), Dir: filepath.Join(dir, recordsDir), ReadOnly: check, Self: r.id,
				Marker: filepath.Join(dir, recordsMarker), ResetFloors: pn.ResetFloors, Every: time.Duration(n.Records.Every),
				Logf: func(format string, args ...any) {
					_, _ = fmt.Fprintf(stderr, "bgw-site: "+name+": peer "+short+": "+format+"\n", args...)
				}})
			if err != nil {
				return nil, err
			}
			w.OnPeerings(r.src.Kick)
			if err := w.Start(ctx); err != nil {
				return nil, fmt.Errorf(`"records.peers": %s: %w`, pn.Topic, err)
			}
			watched[pt.ID] = w
			r.watch = append(r.watch, w)
		}
		if err := r.src.Start(ctx); err != nil {
			return nil, err
		}
		c.book.add(topic.ID, r.src)
		if r.src.Owner() != topic.Owner {
			return nil, errors.New("the records' owner is not the owner the topic's proof names")
		}
		r.fwd = r.src.Table()
		// What every gateway agrees on comes from the network record, and
		// replaces what this gateway's configuration says of it.
		nr := r.src.Network()
		r.settings, r.netSeq = settingsOf(nr), nr.Sequence
		if !n.deviceSet {
			n.DeviceMTU = r.settings.SizeLimit
		}
		if err := r.settings.Check(n.DeviceMTU); err != nil {
			return nil, fmt.Errorf(`the network record (sequence %d) cannot be run by here (the device's MTU is "device_mtu"): %w`, nr.Sequence, err)
		}
		if n.mtuSet && n.MTU != r.settings.SizeLimit {
			_, _ = fmt.Fprintf(stderr, "bgw-site: %s: \"mtu\" %d is not the network record's size limit %d: the record's is used\n", n.Name, n.MTU, r.settings.SizeLimit)
		}
		if p := time.Duration(n.Link.Period); p != 0 && p != r.settings.Period {
			_, _ = fmt.Fprintf(stderr, "bgw-site: %s: \"link.period\" %s is not the network record's period %s: the record's is used\n", n.Name, p, r.settings.Period)
		}
		n.MTU, n.Link.Period = r.settings.SizeLimit, dur(r.settings.Period)
		if n.readsGroup() {
			if r.grp, err = openGroup(n, tracker, check, logf); err != nil {
				return nil, err
			}
			// A state of the group is used for one period at most: the
			// time within which a key that was removed must be cut off.
			if err := members.Fits(time.Duration(n.Members.Every), 0, r.settings.Period); err != nil {
				return nil, fmt.Errorf(`"members.every": %w`, err)
			}
			r.grp.Set(groupOf(nr), r.settings.Period)
			// A first read that fails stops nothing but the topic: no key
			// is a member until the group is proven.
			_ = r.grp.Poll(ctx)
		} else {
			logf("the network record names a group and \"members\" is not set: the group is not read, and every key with a live grant is a member")
		}
	} else {
		file, err := readBounded(n.Grants, grants.MaxFile)
		if err != nil {
			return nil, err
		}
		last, lastSum, err := lastSequence(n.State)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", filepath.Join(n.State, seqFile), err)
		}
		if r.table, err = grants.Verify(file, topic.Owner, topic.ID, now, last); err != nil {
			return nil, fmt.Errorf("%s: %w", n.Grants, err)
		}
		if r.sum, err = tableHash(r.table); err != nil {
			return nil, fmt.Errorf("%s: %w", n.Grants, err)
		}
		// One sequence is one table: a second table under the sequence already
		// taken is the owner's mistake or someone's old key at work.
		if r.table.Sequence == last && lastSum != nil && !bytes.Equal(r.sum, lastSum) {
			return nil, fmt.Errorf("%s: %w: sequence %d was taken before with another table", n.Grants, grants.ErrSequence, last)
		}
		if r.fwd, err = fwd.New(r.table, r.id, binary.BigEndian.Uint64(seed[:]), now); err != nil {
			return nil, fmt.Errorf("%s: gateway %x: %w", n.Grants, r.id, err)
		}
	}
	if !r.fwd.Granted(r.id, n.Address, now) {
		return nil, fmt.Errorf(`"address" %v is outside every prefix %s gives this gateway`, n.Address, source)
	}
	r.stamps = h.Stamps()
	if age := maxAge(c); age > 0 {
		var oldest uint32
		if tip, _ := tracker.CurrentHeight(ctx); tip > age {
			oldest = tip - age
		}
		if k := r.stamps.Since(oldest); k > 0 {
			fmt.Fprintf(stderr, "bgw-site: %s: %d stamps are in sheets mined below height %d, older than max_age: not used\n", n.Name, k, oldest)
		}
	}
	if r.stamps.Left() == 0 {
		return nil, fmt.Errorf("%w in %s: no sheet with stamps left that is young enough", realtree.ErrNoTree, n.Home)
	}
	return r, nil
}

// recordsDir is where a network on records keeps, under its "state", the
// floor of every record name and the records in force.
const recordsDir = "records"

// peersDir is where a network keeps, under its "state", what it holds of
// each network it peers with: a directory for each, named by its TopicID.
const peersDir = "peers"

// recordsMarker is the file, beside that directory, that says floors were
// kept in it: a start that finds the file and no floor does not go on.
const recordsMarker = "records.kept"

// sourceLine says where a network's grants and routes come from.
func sourceLine(r *ready) string {
	if r.src != nil {
		s := r.src.Snapshot()
		return fmt.Sprintf("records from %d hosts, %d grants and %d routes in force; network record %d: period %s, packets in the clear on the topic %s by the owner and %s here",
			len(r.cfg.Records.Hosts), s["records_grants"], s["records_routes"], r.netSeq, r.settings.Period, yesNo(r.settings.ClearTopic), yesNo(r.cfg.AllowClearTopic))
	}
	return fmt.Sprintf("static file sequence %d", r.table.Sequence)
}

// openHeaders is the gateway's own headers: the file, or the header daemon
// on this host, with what follows it while the gateway runs. The daemon
// must answer now: one that is down or misnamed fails the start, not the
// first proof.
func openHeaders(ctx context.Context, c *config) (chain.Headers, func(context.Context), error) {
	if c.HeaderSource == "" {
		store, err := lab.LoadHeaders(c.Headers)
		if err != nil {
			return nil, nil, err
		}
		return chain.File(store), nil, nil
	}
	s, err := chain.Open(c.HeaderSource, c.HeaderNetwork)
	if err != nil {
		return nil, nil, err
	}
	actx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	tip, err := s.CurrentHeight(actx)
	switch {
	case err != nil:
		return nil, nil, fmt.Errorf("the header source does not answer: %w", err)
	case tip == 0:
		return nil, nil, errors.New("the header source reports height 0: it has not started")
	}
	return s, s.Run, nil
}

// openRecord opens the record of stamps used at path for who. What the
// record has to say goes to stderr: its loss of a file, and once, that it
// failed and so takes no more batches.
func openRecord(stderr io.Writer, who, path string) (*stampslog.Record, error) {
	return stampslog.Open(path, func(m string) {
		_, _ = fmt.Fprintf(stderr, "bgw-site: %s: %s: %s\n", who, filepath.Base(path), m)
	})
}

// forget drops from the record of stamps used every stamp on a sheet older
// than age blocks below the tip (stampslog.Forget). It is done at start, and
// stampslog.Start repeats it while the network runs.
func forget(ctx context.Context, l stampslog.Log, headers stampslog.Headers, age uint32) (int, error) {
	return stampslog.Forget(ctx, l, headers, age)
}

func maxAge(c *config) uint32 {
	if c.MaxAge == nil {
		return 144
	}
	return *c.MaxAge
}

func minValue(c *config) uint64 {
	if c.MinValue == nil {
		return 1
	}
	return *c.MinValue
}

// describe writes what a gateway would do for a network. With the meter on,
// each link's two ids are named: the subjects a contract for it names.
func describe(w io.Writer, r *ready, now time.Time, meter bool) {
	derived, _ := bca.PrefixV1.Network(r.network)
	fmt.Fprintf(w, "network %s: topic %s, owner %x (sheet %s at height %d), derived prefix %s\n",
		r.cfg.Name, r.cfg.Topic, r.topic.Owner, r.topic.Sheet, r.topic.Height, derived)
	// A static file ends as a whole; on records what ends is this
	// gateway's own grant, unless a newer one comes first.
	until := r.fwd.Expiry()
	if r.src != nil {
		until = r.fwd.End()
	}
	_, _ = fmt.Fprintf(w, "  gateway %x, %d stamps; %s, good until %s\n",
		r.id, r.stamps.Left(), sourceLine(r), until.UTC().Format(time.RFC3339))
	fmt.Fprintf(w, "  table %d (vrf %s), device %s, inner size limit %d, address %s\n", r.cfg.Table, r.cfg.VRF, r.cfg.Device, r.cfg.MTU, r.cfg.Address)
	for _, a := range r.cfg.Attachments {
		switch a.Kind {
		case attach.KindVLAN:
			fmt.Fprintf(w, "  attachment vlan %d of %s %v\n", a.VLAN, a.Parent, a.Addresses)
		default:
			fmt.Fprintf(w, "  attachment %s %v\n", a.Kind, a.Addresses)
		}
	}
	for _, p := range r.fwd.Prefixes(now) {
		fmt.Fprintf(w, "  route %s\n", p)
	}
	for _, p := range r.fwd.Peers() {
		at := make([]string, len(p.Locators))
		for i, l := range p.Locators {
			at[i] = l.Addr.String()
			if l.HasVia() {
				at[i] = fmt.Sprintf("%s through transit station %x", l.Addr, l.Via)
			}
		}
		fmt.Fprintf(w, "  link with %x at %s\n", p.Key, strings.Join(at, ", "))
		if meter {
			fmt.Fprintf(w, "    meter: out %s, in %s\n", flowtap.LinkID(r.network, r.id, p.Key), flowtap.LinkID(r.network, p.Key, r.id))
		}
	}
	if meter {
		for _, t := range r.cfg.Transit {
			k, _ := parseKey(t.Station)
			_, _ = fmt.Fprintf(w, "  hop link with station %s\n    meter: out %s, in %s\n", t.Station, flowtap.LinkID(r.network, r.id, k), flowtap.LinkID(r.network, k, r.id))
		}
	}
	// The site: every gateway of it delivers the site's topic traffic.
	if site := r.fwd.Site(); len(site) > 0 {
		_, _ = fmt.Fprintf(w, "  site %q\n", site)
	}
	for _, k := range r.fwd.Unbound() {
		_, _ = fmt.Fprintf(w, "  %x names this site and holds no grant that overlaps this gateway's\n", k)
	}
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer, e env) int {
	if len(args) > 0 && args[0] == "grants" {
		if err := grantsCmd(ctx, args[1:], stdout, stderr); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return 0
			}
			fmt.Fprintf(stderr, "bgw-site grants: %v\n", err)
			return 1
		}
		return 0
	}
	fs := flag.NewFlagSet("bgw-site", flag.ContinueOnError)
	fs.SetOutput(stderr)
	path := fs.String("config", "", "the gateway's configuration, a JSON file (required; docs/site.md)")
	check := fs.Bool("check", false, "check the configuration and every file it names, print what the gateway would do, and open nothing")
	stats := fs.Duration("stats", 0, "write the counters to stderr this often (0 = only on exit)")
	metrics := fs.String("metrics", "", "serve the counters as Prometheus text at /metrics on this address; a bare port is that port on 127.0.0.1 (empty = off)")
	prof := fs.String("pprof", "", "serve Go's runtime profiles at /debug/pprof/ on this loopback address; a bare port is that port on 127.0.0.1 (empty = off; for measurement)")
	showVersion := fs.Bool("version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if *showVersion {
		fmt.Fprintln(stdout, version.String("bgw-site"))
		return 0
	}
	if fs.NArg() > 0 || *path == "" {
		fmt.Fprintln(stderr, "bgw-site: -config FILE is required, and takes no other argument")
		return 2
	}
	if *prof != "" && !*check {
		at, stop, err := profiles(ctx, *prof)
		if err != nil {
			fmt.Fprintf(stderr, "bgw-site: %v\n", err)
			return 2
		}
		defer stop()
		fmt.Fprintf(stderr, "bgw-site: profiles at http://%s/debug/pprof/\n", at)
	}
	if err := serve(ctx, *path, *check, *stats, *metrics, stdout, stderr, e); err != nil {
		fmt.Fprintf(stderr, "bgw-site: %v\n", err)
		return 1
	}
	return 0
}

// meterLines is one line per link the meter holds: its id, its network,
// its two ends and what it carried in this epoch.
func meterLines(tap *flowtap.Tap, up []*running) []map[string]any {
	names := map[[32]byte]string{}
	for _, r := range up {
		names[r.network] = r.cfg.Name
	}
	var out []map[string]any
	for _, l := range tap.Links() {
		name := ""
		for id, n := range names {
			if flowtap.LinkID(id, l.From, l.To) == l.ID {
				name = n
			}
		}
		t := tap.Totals(&l)
		out = append(out, map[string]any{"meter_link": l.ID, "on": name, "from": hex.EncodeToString(l.From[:]),
			"to": hex.EncodeToString(l.To[:]), "bytes": t.Bytes, "packets": t.Packets, "epoch": tap.Epoch()})
	}
	return out
}

// forwarding reports whether the host forwards IPv6. The gateway does not
// turn it on: it is the host's setting, and other interfaces depend on it.
func forwarding() bool {
	b, err := os.ReadFile("/proc/sys/net/ipv6/conf/all/forwarding")
	return err != nil || strings.TrimSpace(string(b)) == "1"
}

// running is a network that is up.
type running struct {
	*ready
	seen  *stampslog.Record
	prune func() // stops the periodic prune of seen; nil when none
	// pruned and pruneErrs count the records of stamps used dropped as
	// older than max_age, and the prunes that failed.
	pruned, pruneErrs atomic.Uint64
	dev               site.Device
	binding           *attach.Binding
	net               *site.Network
	err               error // how its run ended; read once it has

	// A network can stop while the others run on, so what reads it while it
	// runs holds mu.
	mu     sync.Mutex
	closed bool
	last   map[string]any // its counters as it stopped
}

// line is the network's counters. The caller holds mu.
func (r *running) line() map[string]any {
	if r.closed || r.net == nil || r.net.Dead() {
		if r.last != nil {
			return r.last
		}
		// A network that a fault stopped may hold a lock for ever: none
		// of its counters is read.
		return map[string]any{"network": r.cfg.Name, "gateway": hex.EncodeToString(r.id[:]), "up": false}
	}
	line := map[string]any{"network": r.cfg.Name, "gateway": hex.EncodeToString(r.id[:]), "stamps_left": r.stamps.Left(), "up": true,
		"stamps_pruned": r.pruned.Load(), "stamps_prune_errors": r.pruneErrs.Load()}
	for k, v := range r.net.Snapshot() {
		line[k] = v
	}
	if r.src != nil {
		for k, v := range r.src.Snapshot() {
			line[k] = v
		}
		for k, v := range r.peerRecords() {
			line[k] = v
		}
	}
	if r.grp != nil {
		for k, v := range r.grp.Snapshot() {
			line[k] = v
		}
	}
	return line
}

// peerRecords is what the records of the networks this one peers with came
// to ("records.peers"), all of them together: what was refused and why, as
// the network's own are counted, with "peer_" before the name. Nothing for
// a network with no peers.
func (r *running) peerRecords() map[string]uint64 {
	out := map[string]uint64{}
	for _, w := range r.watch {
		for k, v := range w.Snapshot() {
			if strings.HasPrefix(k, "records_refused_") || k == "records_skipped" || k == "records_conflicts" || k == "records_host_errors" || k == "records_disk_errors" {
				out["peer_"+k] += v
			}
		}
	}
	return out
}

// close stops one network and takes everything it opened away, in the
// reverse of the order it was opened in: its links and listeners, its
// attachments and routes, its device, its files. Stamps reserved and not
// used go back when release is set. A second call does nothing.
func (r *running) close(stderr io.Writer, release bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return
	}
	if r.net != nil {
		r.last = r.line()
		r.last["up"] = false
		r.net.Close()
	}
	r.closed = true
	if r.binding != nil {
		bg, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := r.binding.Close(bg); err != nil {
			fmt.Fprintf(stderr, "bgw-site: %s: %v\n", r.cfg.Name, err)
		}
		cancel()
	}
	if cl, ok := r.dev.(io.Closer); ok && r.dev != nil {
		_ = cl.Close()
	}
	if release {
		if err := r.stamps.Release(); err != nil {
			fmt.Fprintf(stderr, "bgw-site: %s: %v\n", r.cfg.Name, err)
		}
	}
	if r.prune != nil {
		r.prune()
	}
	if r.seen != nil {
		_ = r.seen.Close()
	}
	r.stamps.Settle()
	r.home.Close()
}

func serve(ctx context.Context, path string, check bool, stats time.Duration, metrics string, stdout, stderr io.Writer, e env) error {
	c, err := loadConfig(path)
	if err != nil {
		return err
	}
	if c.Transit != nil {
		return serveStation(ctx, c, check, stats, stdout, stderr)
	}
	for _, w := range append(topicWarnings(c), evidenceWarnings(c)...) {
		_, _ = fmt.Fprintln(stderr, "bgw-site:", w)
	}
	tracker, follow, err := openHeaders(ctx, c)
	if err != nil {
		return fmt.Errorf("headers: %w", err)
	}
	now := time.Now()
	var up []*running
	var skipped []string
	// Everything is checked before anything is opened; whatever was opened
	// is closed in the reverse order, whichever way this ends.
	defer func() {
		for i := len(up) - 1; i >= 0; i-- {
			up[i].close(stderr, false)
		}
	}()
	// A network whose files do not check (an expired static file, a proof
	// or a signature that does not verify, a home with nothing to spend)
	// does not start, and does not keep the others from starting.
	for i := range c.Networks {
		n := &c.Networks[i]
		r, err := prepare(ctx, c, n, tracker, now, check, stderr)
		if err != nil {
			fmt.Fprintf(stderr, "bgw-site: NETWORK %s IS SKIPPED AND DOES NOT START: %v\n", n.Name, err)
			skipped = append(skipped, n.Name)
			continue
		}
		up = append(up, &running{ready: r})
		if check {
			describe(stdout, r, now, c.Meter.Listen != "")
		}
	}
	if c.Meter.Listen != "" {
		// Each link is two directed links at the meter, and the meter holds
		// at most flowtap.MaxLinks.
		links := 0
		for _, r := range up {
			links += 2 * (len(r.fwd.Peers()) + len(r.cfg.Transit))
		}
		if links > flowtap.MaxLinks {
			return fmt.Errorf("meter: the networks have %d directed links and the meter holds at most %d", links, flowtap.MaxLinks)
		}
	}
	if w := deliverWarning(c); w != "" {
		_, _ = fmt.Fprintf(stderr, "bgw-site: interest: %s\n", w)
	}
	if check {
		if err := checkInterest(c, stderr); err != nil {
			return err
		}
		if len(skipped) > 0 {
			return fmt.Errorf("%d of %d networks do not check: %s", len(skipped), len(c.Networks), strings.Join(skipped, ", "))
		}
		return nil
	}
	if len(up) == 0 {
		return fmt.Errorf("no network can start: %s", strings.Join(skipped, ", "))
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	if follow != nil {
		wg.Add(1)
		go func() { defer wg.Done(); follow(ctx) }()
	}
	var tap *flowtap.Tap
	if c.Meter.Listen != "" {
		if tap, err = flowtap.New(flowtap.Config{Period: time.Duration(c.Meter.Period), Ring: c.Meter.Ring}); err != nil {
			return fmt.Errorf("meter: %w", err)
		}
	}
	// A network that cannot be opened (its state directory, its record of
	// stamps used, its device, its attachments) does not start, and does
	// not keep the others from starting: what it had opened is closed.
	started := make([]*running, 0, len(up))
	for _, r := range up {
		if err := func() error {
			var err error
			n := r.cfg
			for _, a := range n.Attachments {
				if a.Kind == attach.KindVLAN && !forwarding() {
					_, _ = fmt.Fprintf(stderr, "bgw-site: network %s has a VLAN attachment and this host does not forward IPv6 (net.ipv6.conf.all.forwarding): nothing will cross between the VLAN and the network\n", n.Name)
					break
				}
			}
			if err := os.MkdirAll(n.State, 0o700); err != nil {
				return err
			}
			if r.table != nil {
				if err := keepSequence(n.State, r.table.Sequence, r.sum); err != nil {
					return fmt.Errorf("network %s: %w", n.Name, err)
				}
			}
			if r.seen, err = openRecord(stderr, "network "+n.Name, filepath.Join(n.State, "stamps-used.log")); err != nil {
				return fmt.Errorf("network %s: %w", n.Name, err)
			}
			if k, err := forget(ctx, r.seen, tracker, maxAge(c)); err != nil {
				return fmt.Errorf("network %s: the record of stamps used: %w", n.Name, err)
			} else if k > 0 {
				r.pruned.Add(uint64(k)) //nolint:gosec // a count
				_, _ = fmt.Fprintf(stderr, "bgw-site: network %s: forgot %d stamps used on sheets older than max_age; %d kept\n", n.Name, k, r.seen.Len())
			}
			// The periodic prune is counted (stamps_pruned, stamps_prune_errors)
			// and says nothing unless it fails.
			name := n.Name
			r.prune = stampslog.Start(ctx, r.seen, tracker, maxAge(c), 0, func(k int, err error) {
				if err != nil {
					r.pruneErrs.Add(1)
					_, _ = fmt.Fprintf(stderr, "bgw-site: network %s: the record of stamps used: %v\n", name, err)
					return
				}
				r.pruned.Add(uint64(k)) //nolint:gosec // a count
			})
			if r.dev, err = e.device(n.Device); err != nil {
				return fmt.Errorf("network %s: %w", n.Name, err)
			}
			if r.binding, err = attach.Bind(ctx, e.kernel, kernelOf(n)); err != nil {
				return fmt.Errorf("network %s: %w", n.Name, err)
			}
			binding, name := r.binding, n.Name
			var control site.Control
			if r.src != nil {
				// The control topic is carried under a name both a gateway and
				// a host compute from the network alone.
				control = site.Control{Carry: vrec.CarryName(r.network), Take: r.src.Take, MaxObject: vrec.MaxProof}
			}
			maxMTU := 0
			if r.src != nil {
				maxMTU = n.DeviceMTU
			}
			var group site.Group
			if r.grp != nil {
				group = r.grp
			}
			var agreement func([32]byte) *fwd.Peering
			if r.src != nil {
				agreement = r.src.Agreement
			}
			certs, err := readCerts(n, r.id)
			if err != nil {
				return fmt.Errorf("network %s: %w", n.Name, err)
			}
			var certParams bca.Params
			if n.Certified {
				if certParams, err = certParamsFor(ctx, n, tracker); err != nil {
					return fmt.Errorf("network %s: certified: %w", n.Name, err)
				}
			}
			r.net, err = site.New(site.Config{
				Certified: n.Certified, CertParams: certParams, Certs: certs,
				Group: group, Agreement: agreement,
				Live: r.src != nil, Control: control, OwnerBarsClearTopic: r.src != nil && !r.settings.ClearTopic, MaxMTU: maxMTU,
				Topic: n.Topic, Wallet: r.home.Wallet(), Originator: realtree.Originator, Identity: r.id, Table: r.fwd,
				Verifier: &postage.Verifier{Headers: tracker, MaxBytes: stamp.MaxProof,
					Policy: postage.Policy{MinValue: minValue(c), MaxAge: maxAge(c), MinConf: 1, Seen: r.seen}},
				Stamps: r.stamps, Device: r.dev, MTU: n.MTU, Address: n.Address, Listen: n.Link.Listen, MSS: mssOf(n.Link.MSS),
				Plane: site.Plane{Topic: n.Plane.Topic, Submit: n.Plane.Submit, Deliver: n.Plane.Deliver, Copies: n.Plane.Copies,
					MaxConnections: n.Plane.MaxConnections, Shared: c.Plane.Deliver != "" && (n.carry() != "" || n.fromRecords())},
				ClearTopic: n.AllowClearTopic, Period: time.Duration(n.Link.Period), Retry: time.Duration(n.Link.Retry), Probe: time.Duration(n.Link.Probe),
				Beat: time.Duration(n.Link.Beat), BeatMult: n.Link.BeatMult,
				Batch: n.BatchPackets, BatchWait: time.Duration(n.BatchWait), SheetEvery: n.SheetEvery,
				Routes: binding.Sync, Meter: tap, Bounds: n.bounds(),
				Transit: transitOf(n), HopLimit: n.HopLimit,
				Logf: func(format string, args ...any) {
					_, _ = fmt.Fprintf(stderr, "bgw-site: "+name+": "+format+"\n", args...)
				},
			})
			if err != nil {
				return fmt.Errorf("network %s: %w", n.Name, err)
			}
			if r.src != nil {
				// From here on every change of the records swaps the table in,
				// after what a newer network record says is put in force. With
				// no network record in force the table names no one.
				src, nw, seq, grp, period, logf := r.src, r.net, r.netSeq, r.grp, r.settings.Period, func(format string, args ...any) {
					_, _ = fmt.Fprintf(stderr, "bgw-site: "+name+": "+format+"\n", args...)
				}
				have := true
				src.OnTable(func(t *fwd.Table) {
					nr := src.Network()
					if nr == nil && have {
						// No network record is in force: the table names no
						// one, so every packet would go to the topic. Nothing
						// says the owner still allows that.
						have = false
						nw.BarTopic()
						logf("NO NETWORK RECORD IS IN FORCE: packets in the clear on the topic stop until one is")
					}
					if nr != nil && (!have || nr.Sequence != seq) {
						have = true
						seq = nr.Sequence
						st := settingsOf(nr)
						if err := nw.Apply(st); err != nil {
							// What cannot be run by is refused whole, but for
							// the owner's bar on the topic, which Apply takes.
							topic := "the topic stays as it was"
							if !st.ClearTopic {
								topic = "packets in the clear on the topic are not allowed by the owner from now on"
							}
							logf("THE NETWORK RECORD OF SEQUENCE %d CANNOT BE RUN BY HERE, AND THE EARLIER ONE'S SIZE LIMIT AND PERIOD STAY; %s: %v", nr.Sequence, topic, err)
						} else {
							period = st.Period
							logf("network record %d: size limit %d, period %s, packets in the clear on the topic %s by the owner", nr.Sequence, st.SizeLimit, st.Period, yesNo(st.ClearTopic))
						}
						if grp != nil {
							// The group the record names now, under the period
							// in force. Another group is read at the next read.
							grp.Set(groupOf(nr), period)
						}
					}
					nw.Swap(t)
				})
			}
			_, _ = fmt.Fprintf(stderr, "bgw-site: network %s: gateway %x, %d stamps, %d links, %s\n",
				n.Name, r.id, r.stamps.Left(), len(r.fwd.Peers()), sourceLine(r.ready))
			if tap != nil {
				for _, p := range r.fwd.Peers() {
					_, _ = fmt.Fprintf(stderr, "bgw-site: network %s: meter: link with %x: out %s, in %s\n",
						n.Name, p.Key, flowtap.LinkID(r.network, r.id, p.Key), flowtap.LinkID(r.network, p.Key, r.id))
				}
			}
			return nil
		}(); err != nil {
			_, _ = fmt.Fprintf(stderr, "bgw-site: NETWORK %s IS SKIPPED AND DOES NOT START: %v\n", r.cfg.Name, err)
			skipped = append(skipped, r.cfg.Name)
			r.close(stderr, false)
			c.book.remove(r.network)
			continue
		}
		started = append(started, r)
	}
	if up = started; len(up) == 0 {
		return fmt.Errorf("no network can start: %s", strings.Join(skipped, ", "))
	}
	// A gateway that runs two networks whose owners peer carries between
	// them: each network on records is told of the others.
	joined := make([]*site.Network, 0, len(up))
	for _, r := range up {
		joined = append(joined, r.net)
	}
	site.Join(joined...)
	if tap != nil {
		ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", c.Meter.Listen)
		if err != nil {
			return fmt.Errorf("meter: %w", err)
		}
		srv := &http.Server{Handler: tap.Handler(), ReadHeaderTimeout: 5 * time.Second}
		go func() { _ = srv.Serve(ln) }()
		defer srv.Close()
		fmt.Fprintf(stderr, "bgw-site: meter at http://%s%s, period %v, epoch %d\n", ln.Addr(), flowtap.TapPath, tap.Period(), tap.Epoch())
		// A period closes on this timer, off the packet path, when no
		// packet or read comes after its end.
		wg.Add(1)
		go func() {
			defer wg.Done()
			t := time.NewTicker(tap.Period() / 4)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					tap.Roll()
				}
			}
		}()
	}
	// The shared delivery listener serves every network that takes batches
	// from its topic.
	var lane *site.Lane
	var laneMSS int
	if c.Plane.Deliver != "" {
		var nets []*site.Network
		var mss []*int
		for _, r := range up {
			if r.cfg.carry() != "" || r.src != nil {
				nets = append(nets, r.net)
				mss = append(mss, r.cfg.Link.MSS)
			}
		}
		laneMSS = sharedMSS(mss)
		if len(nets) == 0 {
			fmt.Fprintln(stderr, `bgw-site: "plane.deliver" is not opened: no network that takes batches from its topic has started`)
		} else if lane, err = site.NewLane(c.Plane.MaxConnections, nets...); err != nil {
			return fmt.Errorf("plane.deliver: %w", err)
		}
	}
	if metrics != "" {
		ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", metricsAddr(metrics))
		if err != nil {
			return fmt.Errorf("metrics: %w", err)
		}
		srv := metricsServer(up, skipped, lane, tap)
		go func() { _ = srv.Serve(ln) }()
		defer srv.Close()
		fmt.Fprintf(stderr, "bgw-site: metrics at http://%s/metrics\n", ln.Addr())
	}
	if lane != nil {
		ln, err := (&net.ListenConfig{Control: linksock.Control(laneMSS)}).Listen(ctx, "tcp", c.Plane.Deliver)
		if err != nil {
			return fmt.Errorf("plane.deliver: %w", err)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			lane.Serve(ctx, ln)
		}()
	}
	// A network that cannot go on (its static file or its grant has ended,
	// its stamps are spent, its device failed) stops alone: the others run
	// on, and the gateway ends when none is left.
	left := int64(len(up))
	var leftMu sync.Mutex
	var ann *announce.Announcer
	if len(c.Interest.Upstreams) > 0 {
		ic, err := interestConfig(c, func(format string, args ...any) { _, _ = fmt.Fprintf(stderr, "bgw-site: "+format+"\n", args...) })
		if err != nil {
			return err
		}
		if ann, err = announce.New(ic); err != nil {
			return err
		}
		for _, r := range up {
			ann.Add(wanted(r.ready)...)
		}
		// The public half is what the hop's operator lists for this gateway.
		_, _ = fmt.Fprintf(stderr, "bgw-site: interest: %d topics announced to %d hops, signed by the interest key %s\n", ann.Wanted(), len(ic.Upstreams), ann.Key())
		wg.Add(1)
		// It ends with the gateway, and then withdraws everything.
		go func() { defer wg.Done(); ann.Run(ctx) }()
	}
	for _, r := range up {
		wg.Add(1)
		go func() {
			defer wg.Done()
			unfollow := func() {}
			if r.src != nil {
				// The records are followed for as long as the network runs,
				// and no longer: nothing is swapped into a network that
				// has ended.
				sctx, stop := context.WithCancel(ctx)
				followed := make(chan struct{})
				// A fault while the network's records, a peer's records or its
				// group are read stops the network, not the gateway.
				go func() {
					defer close(followed)
					defer r.net.Guard()
					var peers sync.WaitGroup
					for _, w := range r.watch {
						peers.Add(1)
						go func() { defer peers.Done(); defer r.net.Guard(); w.Run(sctx) }()
					}
					r.src.Run(sctx)
					peers.Wait()
				}()
				read := make(chan struct{})
				go func() {
					defer close(read)
					defer r.net.Guard()
					if r.grp != nil {
						r.grp.Run(sctx)
					}
				}()
				unfollow = func() {
					stop()
					if !r.net.Dead() {
						<-followed
						<-read
						return
					}
					// A fault may have left a lock held that they wait
					// for: they get a moment, and are then left.
					late := time.After(5 * time.Second)
					for _, c := range []chan struct{}{followed, read} {
						select {
						case <-c:
						case <-late:
						}
					}
				}
			}
			r.err = r.net.Run(ctx)
			unfollow()
			if r.err == nil {
				return // the gateway is stopping
			}
			if ann != nil {
				// A network that stopped wants nothing more.
				ann.Remove(wanted(r.ready)...)
			}
			if r.src != nil {
				// And answers for no peering: nothing crosses to it.
				c.book.remove(r.network)
			}
			r.close(stderr, errors.Is(r.err, site.ErrExpired))
			leftMu.Lock()
			left--
			rest := left
			leftMu.Unlock()
			fmt.Fprintf(stderr, "bgw-site: NETWORK %s HAS STOPPED: %v: its attachments and routes are removed and its links closed; %d of %d networks run on\n",
				r.cfg.Name, r.err, rest, len(up))
			if rest == 0 {
				cancel()
			}
		}()
	}
	report := func(w io.Writer) {
		for _, r := range up {
			r.mu.Lock()
			line := r.line()
			r.mu.Unlock()
			_ = json.NewEncoder(w).Encode(line)
		}
		if lane != nil {
			line := map[string]any{"plane": c.Plane.Deliver}
			for k, v := range lane.Snapshot() {
				line[k] = v
			}
			_ = json.NewEncoder(w).Encode(line)
		}
		if tap != nil {
			for _, line := range meterLines(tap, up) {
				_ = json.NewEncoder(w).Encode(line)
			}
		}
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
	<-ctx.Done()
	wg.Wait()
	var first error
	stopped := 0
	for i := len(up) - 1; i >= 0; i-- {
		r := up[i]
		if r.err != nil {
			stopped++
			first = fmt.Errorf("network %s: %w", r.cfg.Name, r.err)
			continue
		}
		// A clean end: stamps reserved and not used go back.
		r.close(stderr, true)
	}
	if tap != nil {
		// The open period closes before the end; a crash loses it.
		tap.Flush()
	}
	report(stdout)
	if stopped == len(up) {
		// No network was left. The error makes a supervisor start the
		// gateway again, which the end of a static file wants: on a newer
		// file.
		return first
	}
	return nil
}

func grantsCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return errors.New("one of sign, show, verify")
	}
	fs := flag.NewFlagSet("bgw-site grants "+args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	in := fs.String("in", "", "the file to read (required)")
	switch args[0] {
	case "sign":
		home := fs.String("home", "", "the owner's home: its identity signs (required)")
		topic := fs.String("topic", "", "the network's topic name, a provable topic of the owner's (required)")
		out := fs.String("out", "", "where the static file is written (required)")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if *in == "" || *home == "" || *topic == "" || *out == "" || fs.NArg() > 0 {
			return errors.New("sign takes -home, -topic, -in and -out")
		}
		if _, _, err := postage.ParseTopicName(*topic); err != nil {
			return err
		}
		b, err := readBounded(*in, 4*grants.MaxFile)
		if err != nil {
			return err
		}
		t, err := grants.ParseJSON(b, objfmt.TopicID(*topic))
		if err != nil {
			return err
		}
		h, err := realtree.Open(*home)
		if err != nil {
			return err
		}
		defer h.Close()
		file, err := grants.Sign(ctx, h.Wallet(), realtree.Originator, t)
		if err != nil {
			return err
		}
		if err := os.WriteFile(*out, file, 0o644); err != nil { //nolint:gosec // a public file
			return err
		}
		fmt.Fprintf(stdout, "signed by %x: sequence %d, %d grants, %d routes, %d bytes\n",
			h.Signer().Identity.Compressed(), t.Sequence, len(t.Grants), len(t.Routes), len(file))
		return nil
	case "show":
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if *in == "" || fs.NArg() > 0 {
			return errors.New("show takes -in")
		}
		file, err := readBounded(*in, grants.MaxFile)
		if err != nil {
			return err
		}
		env, err := grants.Open(file)
		if err != nil {
			return err
		}
		if env.Kind != grants.KindTable {
			return fmt.Errorf("%w: envelope kind %d", grants.ErrKind, env.Kind)
		}
		t, err := grants.DecodeTable(env.Body)
		if err != nil {
			return err
		}
		// The file's form and the signer's signature have been checked;
		// whether the signer owns the network, the times, the sequence
		// and the routes against the grants are what verify says.
		fmt.Fprintf(stderr, "signed by %x (not checked against the topic's owner: use verify)\n", env.Signer)
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(t.JSON())
	case "verify":
		topic := fs.String("topic", "", "the network's topic name (required)")
		proof := fs.String("topic-proof", "", "the topic's ownership proof (bgw-pub chain topic) (required)")
		headers := fs.String("headers", "", "the headers file the proof is checked against (required)")
		minSeq := fs.Uint64("min-sequence", 0, "refuse a file below this sequence")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if *in == "" || *topic == "" || *proof == "" || *headers == "" || fs.NArg() > 0 {
			return errors.New("verify takes -in, -topic, -topic-proof and -headers")
		}
		tracker, err := lab.LoadHeaders(*headers)
		if err != nil {
			return err
		}
		tp, err := proveTopic(ctx, tracker, *topic, *proof)
		if err != nil {
			return err
		}
		file, err := readBounded(*in, grants.MaxFile)
		if err != nil {
			return err
		}
		t, err := grants.Verify(file, tp.Owner, tp.ID, time.Now(), *minSeq)
		if err != nil {
			return err
		}
		fmt.Fprintf(stdout, "good: signed by the owner %x of %s; sequence %d, %d grants, %d routes, until %s\n",
			tp.Owner, tp.Name, t.Sequence, len(t.Grants), len(t.Routes), time.Unix(int64(min(t.Expiry, 1<<62)), 0).UTC().Format(time.RFC3339)) //nolint:gosec // bounded
		// Two members that hold one prefix are two gateways of one site, or
		// a mistake: the file is good either way, and the owner is told.
		ov := overlaps(t)
		for i, o := range ov {
			if i == 32 {
				fmt.Fprintf(stdout, "note: and %d more overlaps\n", len(ov)-i)
				break
			}
			fmt.Fprintf(stdout, "note: %s\n", o)
		}
		return nil
	}
	return fmt.Errorf("unknown command %q: one of sign, show, verify", args[0])
}

// readCerts reads the network's own certificates, each one checked to
// certify an address to this gateway's key.
func readCerts(n *network, id [33]byte) ([][]byte, error) {
	if n.LabBits < 0 || n.LabBits > 256 {
		return nil, errors.New(`"lab_bits" must be 0 to 256`)
	}
	var shown [][]byte
	for _, f := range n.Certs {
		b, err := os.ReadFile(f)
		if err != nil {
			return nil, fmt.Errorf("certs: %w", err)
		}
		cert, err := bca.ParseCert(b, link.MaxCert)
		if err != nil {
			return nil, fmt.Errorf("certs %s: %w", f, err)
		}
		addr, err := bca.Generate(cert)
		if err != nil {
			return nil, fmt.Errorf("certs %s: %w", f, err)
		}
		if cert.PublicKey != id {
			return nil, fmt.Errorf("certs %s certifies %s to another key than this gateway's", f, addr)
		}
		shown = append(shown, b)
	}
	return shown, nil
}

// certParamsFor is how a certified network checks certificates: against the
// header source, under the lab work rule only on a chain whose tip shows
// regtest's bits, and against the view of spends the group is read from,
// by the same rule: two nodes must say "unspent" unless one is allowed.
func certParamsFor(ctx context.Context, n *network, tracker chain.Headers) (bca.Params, error) {
	hs, err := chain.CertHeaders(tracker)
	if err != nil {
		return bca.Params{}, err
	}
	p := bca.Mainnet(hs)
	if n.LabBits > 0 {
		// "header_network": "regtest" is a label; the chain's own tip
		// must show it too.
		cctx, cancel := context.WithTimeout(ctx, chain.Timeout)
		defer cancel()
		tip, err := tracker.CurrentHeight(cctx)
		if err != nil {
			return bca.Params{}, fmt.Errorf(`"lab_bits": the header source's tip: %w`, err)
		}
		h, err := hs.Header(cctx, tip)
		if err != nil {
			return bca.Params{}, fmt.Errorf(`"lab_bits": the header source's tip header: %w`, err)
		}
		if h.Bits != lab.RegtestBits {
			return bca.Params{}, fmt.Errorf(`"lab_bits" is for a lab chain only: the tip header at height %d has bits %08x, not regtest's %08x`, tip, h.Bits, lab.RegtestBits)
		}
		p = bca.Lab(hs, n.LabBits)
	}
	if p.Spends, err = certspend.Parse(n.Members.Chain, n.Members.AllowOneChain); err != nil {
		return bca.Params{}, err
	}
	return p, nil
}

// mssOf is a configured "mss" as site.Config.MSS takes it: none given is
// the default (0 there), 0 is no clamp (negative there).
func mssOf(v *int) int {
	switch {
	case v == nil:
		return 0
	case *v == 0:
		return -1
	}
	return *v
}

// sharedMSS is the segment size of the shared delivery listener, 0 for
// none, given the "link.mss" of the networks it serves: the smallest
// clamp among them, and none only when none of them clamps.
func sharedMSS(settings []*int) int {
	out := 0
	for _, v := range settings {
		if m := linksock.Size(mssOf(v)); m > 0 && (out == 0 || m < out) {
			out = m
		}
	}
	return out
}

// mssOK reports whether a configured "mss" is one a gateway runs with.
func mssOK(v *int) bool {
	return v == nil || *v == 0 || (*v >= linksock.MinMSS && *v <= linksock.MaxMSS)
}
