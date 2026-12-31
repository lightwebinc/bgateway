// Package site is one network at a site gateway: packets from the
// network's device go out in batches, to the gateway that holds a route for
// their destination over a sealed unicast link (package link), or to the
// network's topic for every other destination (package fabric and the
// publisher of package pubsink); batches that arrive on either path are
// checked on one record of stamps used, held to the signer's grant, and
// written to the device.
//
// The kernel side (the routing table, the device, the attachments) is
// package attach's; the table of routes and grants is package fwd's. This
// package holds no check of a stamp, a signature or a seal of its own.
package site

import (
	"bufio"
	"bytes"
	"context"
	crand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/netip"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/bcommon/bca"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bcommon/verify"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/fabric"
	"github.com/lightwebinc/bgateway/internal/flowtap"
	"github.com/lightwebinc/bgateway/internal/fwd"
	"github.com/lightwebinc/bgateway/internal/link"
	"github.com/lightwebinc/bgateway/internal/linksock"
	"github.com/lightwebinc/bgateway/internal/policy/packet"
	"github.com/lightwebinc/bgateway/internal/pubsink"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/stamp"
	"github.com/lightwebinc/bgateway/internal/transit"
)

// Defaults and bounds.
const (
	DefaultBatch     = 8
	MaxBatch         = 64
	DefaultBatchWait = 5 * time.Millisecond
	DefaultRetry     = 5 * time.Second
	// DefaultSheetEvery is how often a batch to the topic carries its
	// sheet again, for a gateway that missed the first.
	DefaultSheetEvery = 16
	DefaultSyncEvery  = 10 * time.Second
	// MaxStreams bounds the streams at the link listener whose opening
	// frames are still awaited.
	MaxStreams = 16
	// MaxPerSource bounds those of them that come from one source: one
	// IPv4 address, or one IPv6 /64.
	MaxPerSource = 2
	// DefaultDeliverConns bounds the connections at the delivery listener.
	DefaultDeliverConns = 256
	// MaxChecks bounds the openings being verified at once, and
	// MaxChecksWaiting those waiting for their turn.
	MaxChecks        = 4
	MaxChecksWaiting = 64
	// DefaultQueue bounds the packets waiting for one destination: each
	// gateway the network has a link with, and the topic.
	DefaultQueue = 1024
	// MaxQueue, MaxBatchChecks and MaxInbox are the most a network's
	// bounds may be set to.
	MaxQueue       = 1 << 16
	MaxBatchChecks = 1024
	MaxInbox       = 4096
	// tooBigPerSecond bounds the "packet too big" answers (RFC 4443
	// section 2.4 (f)).
	tooBigPerSecond = 100
	// recordTimeout bounds the read of one delivery record once its header
	// has come.
	recordTimeout = 30 * time.Second
	writeTimeout  = 5 * time.Second
	// expiryWarn1 and expiryWarn2 are how long before the static file ends
	// the gateway says so.
	expiryWarn1 = time.Hour
	expiryWarn2 = 5 * time.Minute
)

// deliverIdle is how long a connection that brings delivery records may stay
// silent before it is closed. A sender that has been silent for half of it
// opens a new connection before it writes. A variable for the tests.
var deliverIdle = 10 * time.Minute

// deadWait is how long Run waits for the goroutines of a network that a
// fault stopped.
var deadWait = 5 * time.Second

// displaceEvery is the least time between two streams taking a link from a
// stream that runs, and checkWait how long a verified-to-be opening waits
// for its turn to be checked. Variables for the tests.
var (
	displaceEvery = 5 * time.Second
	checkWait     = 2 * time.Second
)

// probeFloor is the least probe interval a network takes, and
// soundIntervals how many probe intervals a stream must live for its end
// not to count against its locator. Variables for the tests.
var (
	probeFloor     = link.MinProbe
	soundIntervals = time.Duration(2)
)

// ErrExpired is a network at a gateway whose part in it has ended: the
// static file has, or the gateway's own grant in it. The network stops,
// cleanly, and a newer file starts it again.
var ErrExpired = errors.New("site: the static file, or this gateway's grant in it, has expired")

// ErrConfig is a configuration that cannot run.
var ErrConfig = errors.New("site: bad configuration")

// ErrPanic is a fault in the gateway's own code while it worked for this
// network: the network has stopped, and the others run on.
var ErrPanic = errors.New("site: a fault in the gateway while it worked for this network")

// Device is the network's data device: a TUN.
type Device interface {
	// Read reads one packet the kernel routed into the device.
	Read(buf []byte) (int, error)
	// Emit writes one packet into the kernel.
	Emit(pkt []byte) error
}

// Plane is where the network's topic is carried.
type Plane struct {
	// Submit is the multicast network's ingress: a TCP address submission
	// records are written to. Empty is none.
	Submit string
	// Deliver is the TCP address this gateway accepts delivery records on,
	// from a consumer of the multicast network or from gateways that send
	// copies. Empty is none.
	Deliver string
	// Copies are the Deliver addresses of other gateways: each batch for
	// the topic is also written to each, as a delivery record.
	Copies []string
	// Shared says a Lane brings this network's delivery records: the
	// network checks them with no listener of its own.
	Shared bool
	// MaxConnections bounds the connections accepted on Deliver; one more
	// closes the one that has been silent longest. Zero is
	// DefaultDeliverConns.
	MaxConnections int
	// Topic is the name the plane carries the network under, 1 to 64
	// bytes. Empty is the network's topic name, which fits only when it is
	// that short: a provable name is longer. The network a batch belongs
	// to is the one its signed record names, never this name.
	Topic string
}

// Bounds are what one network may use of a gateway that several share:
// the packets it queues, the checks it has in flight, and the stamps it
// spends a second. A zero is the default. What a bound refuses or delays
// is counted in the network's own counters.
type Bounds struct {
	// Queue bounds the packets waiting for one destination: each gateway
	// the network has a link with, and the topic. One more is dropped
	// (out_queue_full). Zero is DefaultQueue.
	Queue int
	// Checks bounds the batches and records being checked at once: topic
	// batches, control records, and the carriers that arrive on the
	// network's links. One more waits its turn (check_waits). The openings
	// of new streams are bounded apart, by MaxChecks and MaxChecksWaiting,
	// so that a flood of batches cannot keep a link from opening. Zero is
	// MaxChecks.
	Checks int
	// Inbox bounds the delivery records a shared listener (Lane) has
	// handed the network and that wait to be checked: batches of the topic
	// and records of the control topic each have that many places. One
	// more is dropped (in_queue_full). Zero is MaxChecksWaiting.
	Inbox int
	// StampsPerSecond bounds the stamps the network spends, on batches,
	// offers, probes and handovers together. A second's worth may be spent
	// at once (at least one stamp). A batch waits for its stamp
	// (stamp_waits) while packets queue behind it and are dropped at Queue.
	// An offer, a probe or a handover never waits: it may spend up to a
	// second's worth ahead, so the batches wait for it, and past that it
	// is not sent (stamp_refused). Zero is no bound.
	StampsPerSecond float64
}

// Config configures one network at a gateway.
type Config struct {
	// Topic is the network's topic name; the network is its TopicID.
	Topic string
	// Certified, an option and off by default, asks more of a source a
	// gateway signs for under its own grant: it must be an address that
	// gateway has shown a certificate for (BRC-285) on its link with
	// this one, checked under CertParams (its Chain is then required) by
	// the link's own check. A packet whose source is not is refused and
	// counted (in_not_certified). Sources a border carries for others are
	// judged by the table as before. Off, nothing changes.
	Certified  bool
	CertParams bca.Params
	// Certs are this gateway's own certificates, shown to each peer on
	// every stream (link.Config.Certs).
	Certs [][]byte
	// Wallet signs this gateway's carriers; Identity is its identity key.
	Wallet     wallet.Interface
	Originator string
	Identity   [33]byte
	// Table is the network's forwarding table at the start. Swap replaces
	// it while the network runs.
	Table *fwd.Table
	// Live says the table comes from records and is replaced while the
	// network runs (Swap): the end of this gateway's own grant then stops
	// nothing, for a newer grant may come. Without it the table is a static
	// file's, and its end stops the network.
	Live bool
	// Control, when its Take is set, is the network's control topic: each
	// delivery record under the name Carry is handed to Take, whole and
	// unchecked, as the object the plane carried. MaxObject bounds one.
	Control Control
	// Verifier checks everything that arrives for the network, on every
	// path: one verifier, so one record of stamps used and one lock around
	// it. Its Policy.To is nil and its MaxBytes stamp.MaxProof.
	Verifier *postage.Verifier
	// Stamps is this gateway's postage for the network.
	Stamps link.Stamps
	// Device is the network's data device.
	Device Device
	// MTU is the network's inner size limit: a larger packet from the site
	// is answered with "packet too big", a larger one from the network is
	// dropped.
	MTU int
	// Address is the gateway's own address in the network: the source of
	// its ICMPv6 answers. It must be inside a prefix the gateway holds a
	// grant for.
	Address netip.Addr
	// Listen is the TCP address other gateways open links to. Empty is
	// none: this gateway then only dials.
	Listen string
	// MSS is the segment size the TCP of the links this gateway opens and
	// accepts, of its hop links, and of the plane (Plane.Deliver and the
	// connections to Plane.Submit and Plane.Copies) is held to: zero is
	// linksock.DefaultMSS, a negative value none (the kernel's path MTU
	// discovery alone). It keeps a link up on a path that drops ICMP
	// "packet too big". A LinkListener or DeliverListener given is used as
	// it is.
	MSS   int
	Plane Plane
	// ClearTopic lets packets travel on the topic, where nothing is
	// sealed. Without it a packet with no route is dropped and nothing is
	// taken from the topic.
	ClearTopic bool
	// OwnerBarsClearTopic starts the network with the topic closed by its
	// owner (Settings.ClearTopic false): ClearTopic is the operator's
	// permission, and packets travel on the topic only with both.
	OwnerBarsClearTopic bool
	// MaxMTU, when set, is the largest inner size limit Apply takes: what
	// the network's device carries.
	MaxMTU int
	// Period is how often link keys are offered; the same at every
	// gateway of the network. Zero is link.DefaultPeriod.
	Period time.Duration
	// Batch and BatchWait shape a batch: at most Batch packets, none
	// waiting longer than BatchWait.
	Batch     int
	BatchWait time.Duration
	// SheetEvery: every SheetEvery-th batch to the topic carries its sheet.
	SheetEvery int
	// Retry is the least wait between two tries to open a link; every
	// stream costs a stamp.
	Retry time.Duration
	// Probe is this gateway's probe interval for the network:
	// link.MinProbe to link.MaxProbe, and zero is link.DefaultProbe. Each
	// link runs on the longer of its two ends' intervals. A link that is quiet one way costs the quiet end
	// one stamp an interval, and a link with nothing from the peer for two
	// intervals is ended and opened again at another locator.
	Probe time.Duration
	// Beat is how often each end of a link writes a beat, a sign of life
	// that costs no stamp: zero is link.DefaultBeat, below zero none.
	// BeatMult is the detect multiplier: a link the peer beats on is dead
	// once nothing has been read on it for BeatMult intervals (never less
	// than BeatMult retransmission timeouts and one interval), and the
	// end that opened it moves at once to another locator. Zero is
	// link.DefaultBeatMult.
	Beat     time.Duration
	BeatMult int
	// Draw, when set, gives a number below n, each with the same chance: it
	// picks the locator a link's next stream goes to, by weight. Nil draws
	// from a generator seeded from the system's random source when the
	// network is made, so that no peer and no third party can tell or steer
	// which locator comes next. A test sets it.
	Draw func(n uint64) uint64
	// Routes, when set, is told the prefixes to hold in the network's
	// routing table, at start and every RoutesEvery after.
	Routes      func(ctx context.Context, want []netip.Prefix) error
	RoutesEvery time.Duration
	// Meter, when set, counts what each link carries, both ways
	// (package flowtap): the inner packets of every batch a link took to
	// the peer, and those of every checked batch from the peer that pass
	// the shape, source and destination checks. With Transit it also counts
	// each hop link, both ways, as the station bills it: the carriers of
	// the end-to-end links that cross it (hopMeter).
	// Several networks of a gateway share one.
	Meter *flowtap.Tap
	// Group, when set, is the network's group as this gateway reads it
	// (package members): a key is a member only when it also holds a live
	// grant. Nil is a network whose group is not read: every key with a
	// live grant is then a member.
	Group Group
	// Bounds are what the network may use of the gateway.
	Bounds Bounds
	// Agreement, when set, gives this network's own peering record about
	// another network as it is held this moment, or nil. It is asked for
	// every packet that would cross to a network this one was joined with
	// (Join), and must not wait. Without it nothing crosses.
	Agreement func(peer [32]byte) *fwd.Peering
	// Now is the clock; nil is time.Now.
	Now func() time.Time
	// Logf, when set, is told what an operator would want to read.
	Logf func(format string, args ...any)

	// Transit are the transit stations the network may reach gateways
	// through (transit.go): a route's via locator naming one of them is
	// used, through a hop link to it; one naming any other station is not.
	Transit []TransitStation
	// HopLimit is the hop limit of this gateway's hop carriers: the links
	// a frame may cross, the first included. Zero is DefaultHopLimit.
	HopLimit uint8

	// LinkListener and DeliverListener, when set, are used in place of
	// listening on Listen and Plane.Deliver.
	LinkListener, DeliverListener net.Listener
}

// Group answers who is in the network's group now.
type Group interface {
	// View is the group as it stands at now: one reading, which answers
	// for any number of keys and does not change afterwards. It answers no
	// for every key when it cannot tell.
	View(now time.Time) func(key [33]byte) bool
}

// Control is where the records of a network's control topic go.
type Control struct {
	// Carry is the name the plane carries the control topic under.
	Carry string
	// Take is handed each object. It checks everything itself.
	Take func(ctx context.Context, obj []byte)
	// MaxObject bounds one object, in bytes.
	MaxObject int
}

// Counters count what a network did. Each is one cause.
type Counters struct {
	// From the site, toward the network.
	OutPackets      atomic.Uint64 // packets read from the device
	OutUnicast      atomic.Uint64 // packets sent to a known gateway
	OutTopic        atomic.Uint64 // packets sent to the topic
	OutMalformed    atomic.Uint64 // not a whole IP packet
	OutNotIPv6      atomic.Uint64 // not IPv6
	OutSource       atomic.Uint64 // source outside this gateway's grant
	OutInternet     atomic.Uint64 // at the Internet border: packets from addresses outside the network, signed for members
	OutScope        atomic.Uint64 // link-local or narrower: never carried
	OutSourceRouted atomic.Uint64 // names a later destination than its header's
	OutTooBig       atomic.Uint64 // larger than the inner size limit: answered
	OutTooBigQuiet  atomic.Uint64 // larger, and no answer was due or allowed
	OutLocal        atomic.Uint64 // destination inside this site's own routes
	OutNoRoute      atomic.Uint64 // no route, and the topic is not allowed
	OutNotMember    atomic.Uint64 // for the topic while this gateway is not a member: not sent
	OutNoPath       atomic.Uint64 // routes, and no gateway of theirs is up
	OutQueueFull    atomic.Uint64 // the path is slower than the traffic
	OutRouteEnded   atomic.Uint64 // queued for a gateway that a new table no longer routes them to
	OutNoOffer      atomic.Uint64 // the link went down under a batch
	OutSendErrors   atomic.Uint64 // a batch was not sent
	TopicWriteErrs  atomic.Uint64 // a batch was let go before it was written to a carrier of the topic: its queue was full, or it waited past the bound
	TopicResent     atomic.Uint64 // batches written again to a carrier of the topic on a new connection: the last one ended before the peer acknowledged them
	TopicRelinks    atomic.Uint64 // connections to a carrier of the topic opened again after one failed

	// From the network, toward the site.
	InPackets      atomic.Uint64 // packets of checked batches
	InDelivered    atomic.Uint64 // packets written to the device
	InMalformed    atomic.Uint64
	InNotIPv6      atomic.Uint64
	InSource       atomic.Uint64 // source outside the signing gateway's grant
	InNotCertified atomic.Uint64 // with Certified: a source the signer holds by its own grant and has shown no certificate for
	InInternet     atomic.Uint64 // at the Internet border: a member's packets for addresses outside the network, out through the site
	InNotOurs      atomic.Uint64 // destination outside this gateway's grant
	InOversize     atomic.Uint64 // larger than the inner size limit
	InSourceRouted atomic.Uint64
	InEmitErrors   atomic.Uint64

	// Streams.
	LinkStrangers  atomic.Uint64 // streams that did not open with a good offer of a gateway this one answers
	LinkDisplaced  atomic.Uint64 // streams ended because the peer opened a newer one that verified
	LinkEvicted    atomic.Uint64 // streams still awaited that were ended to make room for a newer one
	LinkTooSoon    atomic.Uint64 // verified streams refused: the link was taken from a running stream a moment ago
	LinkCheckBusy  atomic.Uint64 // streams ended unchecked: too many openings were being verified
	TopicEvicted   atomic.Uint64 // delivery connections closed to make room: the one silent longest
	LinkScreened   atomic.Uint64 // carriers not handed to a link: another network's, or packets in the clear
	LinkStreams    atomic.Uint64 // streams served
	TopicRecords   atomic.Uint64 // delivery records read
	TopicFraming   atomic.Uint64 // delivery records that did not parse
	TopicWrongNet  atomic.Uint64 // delivery records under another topic
	TopicClosed    atomic.Uint64 // batches on the topic while the network's owner does not allow it
	TopicNotMember atomic.Uint64 // checked batches on the topic signed by a key that is not a member
	TopicOwnSite   atomic.Uint64 // batches on the topic that name a gateway of this gateway's own site as their signer: dropped unchecked, and also counted in topic_refused_not_allowed
	RouteErrors    atomic.Uint64 // the routing table could not be set

	// The table, when it comes from records.
	ControlRecords atomic.Uint64 // delivery records of the control topic handed on
	TableSwaps     atomic.Uint64 // tables swapped in while running
	LinksAdded     atomic.Uint64 // links made for a gateway a new table named
	LinksRemoved   atomic.Uint64 // links ended for a gateway a new table no longer named
	LinkErrors     atomic.Uint64 // links a new table named that could not be made
	LinksHeld      atomic.Uint64 // links a new table named that wait: the gateway's last link ended less than Retry ago

	// Locators.
	// Sealing to the topic.
	HandoversSent    atomic.Uint64 // period secrets handed to members, one a member and stream
	HandoverErrors   atomic.Uint64 // handovers that could not be signed or written: tried again an interval later
	TopicKeysDropped atomic.Uint64 // period keys of other senders destroyed: ended, their sender gone, or one too many
	RunsStarted      atomic.Uint64 // runs of this gateway's own period keys started

	LinksDead atomic.Uint64 // streams ended: no sign of life from the peer for two probe intervals (three at the end that answers), or nothing read for the beats' detection time
	// LinksStalled is streams ended because a write to the peer took
	// longer than the write timeout: a busy link whose path was cut ends
	// this way before any want of a sign of life is noticed.
	LinksStalled atomic.Uint64
	Failovers    atomic.Uint64 // links opened again at another locator than the one whose stream ended dead
	// LinkOpeningStalled is streams this gateway opened that went
	// unanswered with their opening sent and not acknowledged after
	// retransmission: what a path that drops large segments, or the ICMP
	// that would explain them, does.
	LinkOpeningStalled atomic.Uint64

	// The network's bounds (Bounds).
	StampsSpent     atomic.Uint64 // stamps taken from the home, for anything sent
	StampWaits      atomic.Uint64 // batches that waited for a stamp: the network's stamps a second were spent
	StampWaitMillis atomic.Uint64 // how long they waited, in all
	StampRefused    atomic.Uint64 // offers, probes and handovers not sent: more than a second's worth of stamps was spent ahead
	CheckWaits      atomic.Uint64 // batches and records that waited to be checked: the network's checks at once were all in use
	CheckWaitMillis atomic.Uint64 // how long they waited, in all
	InQueueFull     atomic.Uint64 // delivery records from the shared listener dropped: the network's line stayed full for a wait, or the network was stuck
	InQueueWaits    atomic.Uint64 // delivery records from the shared listener that waited for room in the network's line, their connection held back meanwhile
	Panics          atomic.Uint64 // faults in the gateway's own code while it worked for this network: the network stopped

	// Peering (border.go). Each is counted in the network the packet came
	// from, but for CrossIn and CrossDelivered.
	CrossOut         atomic.Uint64 // packets handed to a peer network's table at this gateway
	CrossIn          atomic.Uint64 // packets taken from a peer network's table: queued for a gateway of this network, or written to its device
	CrossDelivered   atomic.Uint64 // those of CrossIn written to this network's device
	CrossNoPeering   atomic.Uint64 // not crossed: the two peering records are not both in force naming this gateway, or it holds no live grant as a border in both networks
	CrossClash       atomic.Uint64 // not crossed: the peering's prefixes clash
	CrossSource      atomic.Uint64 // not crossed: the source is not its signer's own in this network, or is outside what the peer imports
	CrossNotExported atomic.Uint64 // not crossed: the destination is not in the export list of the peer's record about this network
	CrossTransit     atomic.Uint64 // not crossed: the destination is not the peer's own, but a prefix the peer imports from a third network
	CrossNoPath      atomic.Uint64 // not crossed: the peer network has no gateway that is up for the destination
	CrossHopLimit    atomic.Uint64 // not crossed: the hop limit ran out here
	CrossTooBig      atomic.Uint64 // not crossed: larger than the peer network's inner size limit

	// Transit (transit.go): hop carriers a station brought this gateway,
	// and the end-to-end streams they carry.
	TransitHops       atomic.Uint64 // hop carriers taken from a station that passed the hop link's checks
	TransitMalformed  atomic.Uint64 // their body does not parse
	TransitNotOurs    atomic.Uint64 // for another gateway: a gateway is never a transit station
	TransitLoop       atomic.Uint64 // this gateway's own, or one it passed on (transit_loop)
	TransitOrigin     atomic.Uint64 // a carrier inside that is not the origin's (transit_origin)
	TransitStranger   atomic.Uint64 // from an origin the table names no route of
	TransitStream     atomic.Uint64 // for a stream this gateway does not hold and does not take: one it would open itself, past MaxStreamsVia or MaxPendingVia, or not an opening
	TransitUnverified atomic.Uint64 // a stream through transit whose opening did not verify: it held no slot of the origin's
	TransitQueueFull  atomic.Uint64 // frames dropped: the stream reads more slowly than they come
	TransitKind       atomic.Uint64 // frames of the link's that do not cross transit (certificates): not sent
	TransitStreams    atomic.Uint64 // end-to-end streams through transit, opened here or taken
}

type peer struct {
	key [33]byte
	// locs are where the peer is reached. A new table may change them
	// under a link that runs: they are read at the next try to open it.
	locs    atomic.Pointer[[]fwd.Locator]
	g       *link.Gateway
	out, in *flowtap.Link // the link's two directions at the meter; nil without one
	answer  bool          // this gateway waits for the peer to open the link
	q       chan []byte
	take    sync.Mutex              // held while a stream takes the link from another
	cur     atomic.Pointer[session] // the stream the link runs on
	taken   time.Time               // when a running stream last lost the link to another; under take

	// A table that no longer names the peer ends its link: gone is set,
	// stop ends its loops, and done is closed when they have ended.
	gone atomic.Bool
	stop context.CancelFunc
	done chan struct{}
	// stallSaid is set when a stalled opening was logged, and cleared
	// when a stream is answered.
	stallSaid atomic.Bool
}

// view is what a network forwards by at one moment: a table and the links
// to the gateways it names. It does not change once made: a new table makes
// a new view, and a peer both name is the same peer in both.
type view struct {
	table *fwd.Table
	peers map[[33]byte]*peer
}

// session is one stream a link runs on.
type session struct {
	conn net.Conn
	done chan struct{} // closed when the link has left the stream
}

// up reports whether a batch can be sealed to the peer now: its link runs
// and the peer has proven, on that stream, that it holds its key and reads
// the stream (link.Gateway.Proven). An offer of the peer's taken proves
// nothing: anyone who read one can show it.
func (p *peer) up() bool {
	return p.cur.Load() != nil && p.g.Proven()
}

// outlet is one place a topic batch is written to, by a goroutine of its
// own (outletLoop) from a queue of its own: one slow or cut carrier holds
// up neither the topic nor the others.
type outlet struct {
	addr string
	wrap bool // write a delivery record, not a submission record
	mss  int  // the TCP segment size, 0 for none (Config.MSS)
	q    chan []byte
	// mu guards held, bytes and the marks of a held record.
	mu sync.Mutex
	// held are the records the loop took from q and keeps until they are
	// acknowledged, oldest first.
	held []*pending
	// bytes is what q and held hold together, bounded by outletMaxBytes.
	bytes atomic.Int64
}

// pending is a record an outlet's loop holds: end is the stream offset
// after it on the connection that runs, 0 when it is still to be written
// there.
type pending struct {
	b   []byte
	end uint64
	// writing is set while the loop writes it; gone once it is held no more.
	writing, gone bool
}

// offer queues b on o. Past outletMaxBytes the oldest records are let go to
// make room, those held first; a queue full of records refuses b, and so
// does the bound when b alone is over it. It returns how many records were
// lost to make room (one already written is not) and whether b was queued.
func (o *outlet) offer(b []byte) (dropped int, ok bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for o.bytes.Load()+int64(len(b)) > outletMaxBytes {
		if len(o.held) > 0 {
			if o.releaseLocked() {
				dropped++
			}
			continue
		}
		select {
		case old := <-o.q:
			o.bytes.Add(-int64(len(old)))
			dropped++
			continue
		default:
		}
		return dropped, false
	}
	select {
	case o.q <- b:
		o.bytes.Add(int64(len(b)))
		return dropped, true
	default:
		return dropped, false
	}
}

// releaseLocked lets the oldest held record go, and reports whether that
// loses it: it was not written to the connection that runs. The caller
// holds mu.
func (o *outlet) releaseLocked() (lost bool) {
	p := o.held[0]
	o.held[0], o.held = nil, o.held[1:]
	o.bytes.Add(-int64(len(p.b)))
	p.gone = true
	return p.end == 0 && !p.writing
}

// hold keeps b, which the loop took from q, letting the oldest go past
// limit records. It returns how many of those were lost.
func (o *outlet) hold(b []byte, limit int) (p *pending, lost int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for len(o.held) > 0 && len(o.held) >= limit {
		if o.releaseLocked() {
			lost++
		}
	}
	p = &pending{b: b}
	o.held = append(o.held, p)
	return p, lost
}

// next is the oldest held record not written to the connection that runs.
func (o *outlet) next() *pending {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, p := range o.held {
		if p.end == 0 {
			return p
		}
	}
	return nil
}

// begin marks p as being written, and reports whether it still is to be: a
// record let go before that is lost and counted, and is not written.
func (o *outlet) begin(p *pending) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	p.writing = !p.gone
	return p.writing
}

// trim lets go of the held records written up to acked (all of the written
// ones with known unset) and returns how many are left.
func (o *outlet) trim(acked uint64, known bool) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	for len(o.held) > 0 && o.held[0].end > 0 && (!known || o.held[0].end <= acked) {
		o.releaseLocked()
	}
	return len(o.held)
}

// unwrite marks every held record as still to be written, on the next
// connection, and returns how many there are.
func (o *outlet) unwrite() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, p := range o.held {
		p.end = 0
	}
	return len(o.held)
}

// Network is one network at a gateway.
type Network struct {
	// uncertified holds the signers warned of under Config.Certified.
	uncertified sync.Map
	cfg         Config
	network     [32]byte
	carry       [32]byte // the TopicID the plane carries the network under
	control     [32]byte // the TopicID the plane carries its control topic under
	profile     postage.Profile
	view        atomic.Pointer[view]
	chk         *fabric.Checker
	pub         *pubsink.Publisher
	topicQ      chan []byte
	outlets     []*outlet
	// stuck is until when, in unix nanoseconds, records of the shared
	// listener's for this network are dropped at once when its line is
	// full (Lane.take).
	stuck atomic.Int64
	seq   atomic.Uint64
	// send is this gateway's own run of period keys on the topic, which
	// draws from seq and lives exactly as long; keys are the period keys
	// other senders handed it (sealed.go).
	send sending
	keys keyStore
	// What the network agrees on, which Apply changes while it runs: the
	// inner size limit, the period (nanoseconds), and whether the network's
	// owner lets packets travel on the topic.
	mtu    atomic.Int64
	period atomic.Int64
	clear  atomic.Bool

	Counters Counters

	icmpMu     sync.Mutex
	icmpTokens float64
	icmpAt     time.Time

	// fatal is why the network cannot go on, and halt ends Run when it is
	// set: a network with no stamp to be had stops at once, whichever of
	// its loops found out.
	fatal atomic.Pointer[error]
	halt  atomic.Pointer[context.CancelFunc]
	// dead says a fault (a panic) stopped the network, and deadCh is
	// closed when it does.
	dead     atomic.Bool
	deadCh   chan struct{}
	deadOnce sync.Once

	// The streams at the link listener whose opening frames are still
	// awaited. The delivery listener's connections are counted apart, so
	// neither listener's load can close or refuse the other's.
	pendMu  sync.Mutex
	pending []waiter
	feeds   feeds // the delivery connections
	// life is held shared by a delivery handed in from outside Run (a
	// shared listener's), so that Run does not return under it.
	life  sync.RWMutex
	ended bool

	routeMu  sync.Mutex
	unrouted bool // the routes were taken back: none is installed again

	checks chan struct{} // one token for each opening being verified
	queued atomic.Int64  // openings waiting for a token

	// The network's bounds (bounds.go): what is spent goes through stamps,
	// slots holds one token for each batch or record being checked, and
	// inbox and inboxCtl hold what a shared listener handed over.
	// others are the other networks of this gateway a packet may cross
	// to (Join); nil is none.
	others atomic.Pointer[[]*Network]

	bounds          Bounds
	stamps          link.Stamps
	budget          *budget
	slots           chan struct{}
	inbox, inboxCtl chan []byte

	// runMu orders Swap against Run's start and end. While Run runs, spawn
	// starts a goroutine Run waits for and runCtx is Run's context.
	runMu  sync.Mutex
	spawn  func(func())
	runCtx context.Context //nolint:containedctx // Run's, for links made while it runs
	// endedAt is when the link to a gateway last ended because a table no
	// longer named it, for Retry after: no link to the same gateway is made
	// sooner. again makes the links that waited. Both under runMu.
	endedAt map[[33]byte]time.Time
	again   *time.Timer
	// saidSite is what the operator was last told of the site. Under runMu
	// once the network is made.
	saidSite string

	// The counters of links that have ended, so that a sum over links
	// never falls; leaving are the peers whose links are ending.
	statMu  sync.Mutex
	retired map[string]uint64
	leaving map[*peer]struct{}

	// Transit (transit.go): the hop links, the stations' transit topics,
	// and the end-to-end streams through them; hopRun, under vmu, is set
	// while Run runs.
	hops      *transit.Links
	stations  map[[33]byte][32]byte
	hopMeters map[[33]byte]hopMeter // by station, with a meter; read only after newHops
	vmu       sync.Mutex
	vconns    map[streamKey]*vconn
	vpend     map[streamKey]*waiting
	hopRun    *hopRun
}

// waiter is one stream still awaited, and where it came from.
type waiter struct {
	c   net.Conn
	src netip.Prefix
}

// sourceOf is what a connection's source is counted under: its IPv4
// address, or its IPv6 /64.
func sourceOf(c net.Conn) netip.Prefix {
	ap, err := netip.ParseAddrPort(c.RemoteAddr().String())
	if err != nil {
		return netip.Prefix{}
	}
	a := ap.Addr().Unmap().WithZone("")
	if a.Is4() {
		return netip.PrefixFrom(a, 32)
	}
	p, _ := a.Prefix(64)
	return p
}

// New makes a network. It opens nothing.
func New(cfg Config) (*Network, error) {
	switch {
	case cfg.Wallet == nil, cfg.Table == nil, cfg.Verifier == nil, cfg.Stamps == nil, cfg.Device == nil:
		return nil, fmt.Errorf("%w: a wallet, a table, a verifier, stamps and a device are required", ErrConfig)
	case cfg.MTU < fwd.MinMTU || cfg.MTU > record.MaxPacketSize:
		return nil, fmt.Errorf("%w: inner size limit %d, outside %d to %d", ErrConfig, cfg.MTU, fwd.MinMTU, record.MaxPacketSize)
	case cfg.Batch < 0 || cfg.Batch > MaxBatch:
		return nil, fmt.Errorf("%w: %d packets a batch, at most %d", ErrConfig, cfg.Batch, MaxBatch)
	case cfg.Retry != 0 && cfg.Retry < time.Second:
		return nil, fmt.Errorf("%w: a retry under 1s: every stream costs a stamp", ErrConfig)
	case cfg.Period > MaxPeriod:
		return nil, fmt.Errorf("%w: a period of %s, over %s", ErrConfig, cfg.Period, MaxPeriod)
	case cfg.Certified && cfg.CertParams.Chain == nil:
		return nil, fmt.Errorf("%w: certified sources need a header source to check certificates against", ErrConfig)
	case cfg.Certified && cfg.CertParams.Spends == nil:
		return nil, fmt.Errorf("%w: certified sources need a view of spends: a certificate whose registration is spent certifies nothing", ErrConfig)
	case len(cfg.Certs) > link.MaxCerts:
		return nil, fmt.Errorf("%w: %d certificates, at most %d", ErrConfig, len(cfg.Certs), link.MaxCerts)
	case cfg.Probe != 0 && (cfg.Probe < probeFloor || cfg.Probe > link.MaxProbe):
		return nil, fmt.Errorf("%w: a probe interval of %s, outside %s to %s", ErrConfig, cfg.Probe, probeFloor, link.MaxProbe)
	case cfg.Beat > 0 && (cfg.Beat < link.MinBeat || cfg.Beat > link.MaxBeat):
		return nil, fmt.Errorf("%w: a beat interval of %s, outside %s to %s", ErrConfig, cfg.Beat, link.MinBeat, link.MaxBeat)
	case cfg.BeatMult < 0 || cfg.BeatMult > link.MaxBeatMult:
		return nil, fmt.Errorf("%w: a beat multiplier of %d, outside 1 to %d", ErrConfig, cfg.BeatMult, link.MaxBeatMult)
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Batch == 0 {
		cfg.Batch = DefaultBatch
	}
	if cfg.BatchWait <= 0 {
		cfg.BatchWait = DefaultBatchWait
	}
	if cfg.Retry == 0 {
		cfg.Retry = DefaultRetry
	}
	if cfg.Probe == 0 {
		cfg.Probe = link.DefaultProbe
	}
	if cfg.Draw == nil {
		var seed [32]byte
		_, _ = crand.Read(seed[:]) // never fails
		var mu sync.Mutex
		r := rand.New(rand.NewChaCha8(seed)) //nolint:gosec // seeded from crypto/rand
		cfg.Draw = func(k uint64) uint64 {
			mu.Lock()
			defer mu.Unlock()
			return r.Uint64N(k)
		}
	}
	if cfg.SheetEvery <= 0 {
		cfg.SheetEvery = DefaultSheetEvery
	}
	if cfg.RoutesEvery <= 0 {
		cfg.RoutesEvery = DefaultSyncEvery
	}
	if cfg.Period <= 0 {
		cfg.Period = link.DefaultPeriod
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	b, err := cfg.Bounds.filled()
	if err != nil {
		return nil, err
	}
	now := cfg.Now()
	if !cfg.Table.Granted(cfg.Identity, cfg.Address, now) {
		return nil, fmt.Errorf("%w: the gateway's address %v is outside every prefix it holds a grant for", ErrConfig, cfg.Address)
	}
	n := &Network{cfg: cfg, network: objfmt.TopicID(cfg.Topic), profile: stamp.Profile(),
		icmpTokens: tooBigPerSecond, icmpAt: now, checks: make(chan struct{}, MaxChecks),
		retired: map[string]uint64{}, leaving: map[*peer]struct{}{}, endedAt: map[[33]byte]time.Time{}, deadCh: make(chan struct{}),
		bounds: b, budget: newBudget(b.StampsPerSecond), slots: make(chan struct{}, b.Checks)}
	n.stamps = spender{n: n, from: cfg.Stamps}
	n.keys = keyStore{m: map[keyID]*heldKey{}, dropped: &n.Counters.TopicKeysDropped}
	if cfg.Control.Take != nil {
		if len(cfg.Control.Carry) < 1 || len(cfg.Control.Carry) > objfmt.BEEFMaxTopicLen || cfg.Control.MaxObject <= 0 {
			return nil, fmt.Errorf("%w: the control topic needs a name of 1 to %d bytes and a bound", ErrConfig, objfmt.BEEFMaxTopicLen)
		}
		n.control = objfmt.TopicID(cfg.Control.Carry)
		n.inboxCtl = make(chan []byte, b.Inbox)
	}
	if n.cfg.Plane.MaxConnections <= 0 {
		n.cfg.Plane.MaxConnections = DefaultDeliverConns
	}
	n.feeds = feeds{m: map[net.Conn]*feed{}, max: n.cfg.Plane.MaxConnections, evicted: &n.Counters.TopicEvicted}
	n.mtu.Store(int64(cfg.MTU))
	n.period.Store(int64(cfg.Period))
	n.clear.Store(!cfg.OwnerBarsClearTopic)
	v := &view{table: cfg.Table, peers: map[[33]byte]*peer{}}
	for _, tp := range cfg.Table.Peers() {
		p, err := n.newPeer(tp)
		if err != nil {
			return nil, err
		}
		v.peers[p.key] = p
	}
	n.view.Store(v)
	if err := n.newHops(); err != nil {
		return nil, err
	}
	n.saySite(cfg.Table)
	// A link made later, for a gateway a new table names, must not write
	// to the verifier while the network runs: its record is guarded here,
	// after everything that wraps it.
	defer link.Guard(cfg.Verifier)
	carry := cfg.Plane.Topic
	if carry == "" {
		carry = cfg.Topic
	}
	if len(carry) > objfmt.BEEFMaxTopicLen && !cfg.ClearTopic {
		// No name the plane could carry the network under: its topic is
		// not used. Its control topic has a name of its own.
		return n, nil
	}
	if len(carry) > objfmt.BEEFMaxTopicLen {
		return nil, fmt.Errorf("site: the plane's topic name %q is longer than %d bytes: set a shorter one", carry, objfmt.BEEFMaxTopicLen)
	}
	n.carry = objfmt.TopicID(carry)
	if cfg.Plane.Deliver != "" || cfg.DeliverListener != nil || cfg.Plane.Shared {
		chk, err := fabric.New(fabric.Config{Verifier: cfg.Verifier, Now: cfg.Now,
			// A batch on the topic is taken from a member only, and never
			// from this gateway: its own batches come back from the fabric.
			// Nor from a gateway of this gateway's own site: a site carries
			// its own traffic. That is decided here, on the signer the
			// batch names, before its signature and its stamp are looked
			// at: it costs one lookup, and the stamp is not recorded.
			Admit: func(pub [33]byte, _ [32]byte) bool {
				now, t := cfg.Now(), n.table()
				if pub != cfg.Identity && t.SameSite(pub, now) {
					n.Counters.TopicOwnSite.Add(1)
					return false
				}
				return pub != cfg.Identity && t.Member(pub, now)
			},
			// The topic is sealed unless owner and operator both allow
			// clear traffic; a sealed batch opens under the period key its
			// sender handed this gateway.
			Clear: n.clearMode,
			Key: func(pub [33]byte, ref [record.KeyRefSuite2]byte) fabric.Opener {
				return n.keys.find(pub, ref, cfg.Now())
			}})
		if err != nil {
			return nil, err
		}
		n.chk = chk
		n.inbox = make(chan []byte, b.Inbox)
	}
	if cfg.Plane.Submit != "" {
		n.outlets = append(n.outlets, &outlet{addr: cfg.Plane.Submit, mss: n.mss(), q: make(chan []byte, b.Queue)})
	}
	for _, c := range cfg.Plane.Copies {
		n.outlets = append(n.outlets, &outlet{addr: c, wrap: true, mss: n.mss(), q: make(chan []byte, b.Queue)})
	}
	if len(n.outlets) > 0 {
		pub, err := pubsink.NewPublisher(pubsink.PublisherConfig{Wallet: cfg.Wallet, Originator: cfg.Originator, Identity: cfg.Identity,
			Topic: carry, Network: n.network, Stamps: n.stamps, SheetEvery: cfg.SheetEvery, Seq: &n.seq, Now: cfg.Now})
		if err != nil {
			return nil, err
		}
		n.pub = pub
		n.topicQ = make(chan []byte, b.Queue)
	}
	return n, nil
}

// newPeer makes the link to a gateway a table names. It opens nothing.
func (n *Network) newPeer(tp fwd.Peer) (*peer, error) {
	cfg := &n.cfg
	p := &peer{key: tp.Key, q: make(chan []byte, n.bounds.Queue),
		// One end opens the link and the other answers: the lower key
		// opens. Both ends compute it alone.
		answer: bytes.Compare(cfg.Identity[:], tp.Key[:]) > 0}
	locs := tp.Locators
	p.locs.Store(&locs)
	if cfg.Meter != nil {
		var err error
		if p.out, err = cfg.Meter.Link(n.network, cfg.Identity, tp.Key); err != nil {
			return nil, err
		}
		if p.in, err = cfg.Meter.Link(n.network, tp.Key, cfg.Identity); err != nil {
			return nil, err
		}
	}
	// The peer's period secrets for its topic traffic. The key is derived
	// with the peer as its sender: a link takes its peer's carriers only.
	// A network that does not use its topic has no checker to open with
	// and nothing that destroys keys on schedule: it takes no handover,
	// and the link skips and counts one that comes (link_skipped).
	take := func(h *record.Handover) link.Verdict {
		if n.chk == nil {
			return link.HandoverSkipped
		}
		return n.keys.take(tp.Key, n.network, h, cfg.Now())
	}
	deliver := func(pkts [][]byte) { n.deliverFrom(tp.Key, pkts, p.in, true) }
	g, err := link.New(link.Config{
		Wallet: cfg.Wallet, Originator: cfg.Originator, Identity: cfg.Identity, Peer: tp.Key, Network: n.network,
		Verifier: cfg.Verifier, Stamps: n.stamps, Turn: n.turn, Took: n.tookVia, Guard: n.guard, Answer: p.answer, Period: time.Duration(n.period.Load()), Seq: &n.seq, Now: cfg.Now,
		// The end that opens offers once more when the peer's offer is
		// taken, so both ends hold proof; a write the peer does not
		// take in time ends the stream, and the link is then down.
		Confirm: !p.answer, WriteTimeout: writeTimeout, Probe: cfg.Probe, ProbeFloor: probeFloor, Beat: cfg.Beat, BeatMult: cfg.BeatMult,
		Logf: func(format string, args ...any) {
			cfg.Logf("the link with %x: "+format, append([]any{tp.Key[:8]}, args...)...)
		},
		CheckCerts: cfg.Certified, CertParams: cfg.CertParams, Certs: cfg.Certs,
		Deliver:  deliver,
		Handover: take,
	})
	if err != nil {
		return nil, err
	}
	p.g = g
	return p, nil
}

// Settings is what every gateway of a network agrees on, as the network's
// owner signed it.
type Settings struct {
	// SizeLimit is the inner size limit, in bytes.
	SizeLimit int
	// Period is how often link keys are offered.
	Period time.Duration
	// ClearTopic is the owner's permission for packets to travel on the
	// topic, where nothing is sealed. The operator's is Config.ClearTopic,
	// and nothing travels on the topic without both.
	ClearTopic bool
}

// Check reports why a gateway cannot run by the settings, or nil. max is
// the largest size limit its device carries, or zero.
func (s Settings) Check(max int) error {
	switch {
	case s.SizeLimit < fwd.MinMTU || s.SizeLimit > record.MaxPacketSize:
		return fmt.Errorf("%w: inner size limit %d, outside %d to %d", ErrConfig, s.SizeLimit, fwd.MinMTU, record.MaxPacketSize)
	case max > 0 && s.SizeLimit > max:
		return fmt.Errorf("%w: inner size limit %d is above the device's MTU %d", ErrConfig, s.SizeLimit, max)
	case s.Period < 2*link.Skew:
		// The gateway's floor, above the record format's: vrec takes a
		// period from 1 s, but a key handed over must reach every member
		// within the clock skew either side, so the gateway runs no
		// network whose record says less than twice that.
		return fmt.Errorf("%w: the network record's period is %s; this gateway runs networks with a period of %s or more (a record may say less, the gateway does not run by it)", ErrConfig, s.Period, 2*link.Skew)
	case s.Period > MaxPeriod:
		return fmt.Errorf("%w: a period of %s, over %s: a period key would live too long", ErrConfig, s.Period, MaxPeriod)
	}
	return nil
}

// Apply puts the network's settings in force while it runs, and ends no
// link. The size limit and the topic's permission hold from the next
// packet. The period holds on each link from that link's next offer: a key
// already offered keeps its end, so no link is cut inside a period.
//
// Settings the gateway cannot run by are the error, and the size limit and
// the period stay as they were. The owner's bar on the topic is taken all
// the same: a record that closes the topic closes it here, whatever else in
// it this gateway cannot run by. A refused record never opens the topic.
func (n *Network) Apply(s Settings) error {
	if err := s.Check(n.cfg.MaxMTU); err != nil {
		if !s.ClearTopic {
			n.clear.Store(false)
		}
		return err
	}
	n.runMu.Lock()
	defer n.runMu.Unlock()
	n.mtu.Store(int64(s.SizeLimit))
	n.clear.Store(s.ClearTopic)
	if n.period.Swap(int64(s.Period)) != int64(s.Period) {
		for _, p := range n.view.Load().peers {
			p.g.SetPeriod(s.Period)
		}
	}
	return nil
}

// BarTopic stops packets on the topic until Apply allows them again. It is
// for the time no network record is in force.
func (n *Network) BarTopic() { n.clear.Store(false) }

// membership is who is a member at one moment: one table and one reading of
// the group. A decision that asks about more than one key asks one
// membership, so that a change between two questions cannot give it an
// answer that was true at no moment.
type membership struct {
	table *fwd.Table
	group func(key [33]byte) bool // nil when the network's group is not read
	now   time.Time
}

// holds reports whether key is a member: it holds a live grant and, when
// the network's group is read, is in the group. This is the one place that
// says who a member is.
func (m membership) holds(key [33]byte) bool {
	return m.table.Member(key, m.now) && (m.group == nil || m.group(key))
}

// membersOf is the membership at now by the table given.
func (n *Network) membersOf(t *fwd.Table, now time.Time) membership {
	m := membership{table: t, now: now}
	if n.cfg.Group != nil {
		m.group = n.cfg.Group.View(now)
	}
	return m
}

// Member reports whether key is a member of the network now: it holds a
// live grant and, when the network's group is read, is in the group.
func (n *Network) Member(key [33]byte, now time.Time) bool {
	return n.membersOf(n.table(), now).holds(key)
}

// Members lists the members of the network now, in key order.
func (n *Network) Members(now time.Time) [][33]byte {
	m := n.membersOf(n.table(), now)
	var out [][33]byte
	for _, k := range m.table.Holders(now) {
		if m.holds(k) {
			out = append(out, k)
		}
	}
	return out
}

// table is the table the network forwards by now.
func (n *Network) table() *fwd.Table { return n.view.Load().table }

// Table is the table the network forwards by now.
func (n *Network) Table() *fwd.Table { return n.table() }

// launch starts a peer's loops. The caller holds runMu, and Run runs.
func (n *Network) launch(p *peer) {
	ctx, stop := context.WithCancel(n.runCtx)
	p.stop, p.done = stop, make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	n.spawn(func() { defer wg.Done(); n.sendLoop(ctx, p) })
	if !p.answer {
		wg.Add(1)
		n.spawn(func() { defer wg.Done(); n.dial(ctx, p) })
	}
	n.spawn(func() { wg.Wait(); stop(); close(p.done) })
}

// retire ends the link to a gateway the table no longer names: its loops
// stop, the stream it runs on is closed, and when both have ended its keys
// are destroyed and its counters kept. The caller holds runMu.
func (n *Network) retire(p *peer) {
	n.statMu.Lock()
	n.leaving[p] = struct{}{}
	n.statMu.Unlock()
	p.gone.Store(true)
	if p.stop != nil {
		p.stop()
	}
	if s := p.cur.Load(); s != nil {
		_ = s.conn.Close()
	}
	later := n.spawn != nil
	end := func() {
		if p.done != nil {
			<-p.done
		}
		for s := p.cur.Load(); s != nil; s = p.cur.Load() {
			<-s.done
		}
		p.g.Close()
		// The gateway may have a new link by now, of the other kind, and
		// have handed a key on it: that key is not this link's to destroy.
		// Swap makes links under runMu, which the caller holds when this
		// runs at once.
		if later {
			n.runMu.Lock()
			defer n.runMu.Unlock()
		}
		if n.view.Load().peers[p.key] == nil {
			n.keys.forget(p.key)
		}
		n.statMu.Lock()
		add(n.retired, "link_", &p.g.Counters)
		delete(n.leaving, p)
		n.statMu.Unlock()
	}
	if n.spawn != nil {
		n.spawn(end)
	} else {
		end()
	}
}

// Swap puts a new table in force, whole: every packet after it is judged
// by the new table and by no part of the old one. A gateway both tables
// name keeps its link as it is: the same stream, the same keys, the same
// counters, and no packet of it is touched; when its locators changed, the
// new ones are used the next time the link is opened. A gateway only the
// new table names gets a link. One only the old table named loses its
// link, and its keys are destroyed.
//
// A gateway whose link ended that way gets no new link for Retry after: a
// link costs the end that opens it a stamp, and a member that withdraws its
// route and announces it again, over and over, would otherwise make every
// other gateway pay one each time. Until then the table names the gateway
// and no link to it is up, and a stream it opens is a stranger's.
func (n *Network) Swap(t *fwd.Table) {
	n.runMu.Lock()
	defer n.runMu.Unlock()
	n.Counters.TableSwaps.Add(1)
	n.swap(t, true)
}

// swap is Swap, and what makes the links that waited (first not set): the
// table in force put in force again. The caller holds runMu.
func (n *Network) swap(t *fwd.Table, first bool) {
	old := n.view.Load()
	now := n.cfg.Now()
	for k, at := range n.endedAt {
		if d := now.Sub(at); d < 0 || d >= n.cfg.Retry {
			delete(n.endedAt, k)
		}
	}
	var wait time.Duration
	nv := &view{table: t, peers: make(map[[33]byte]*peer, len(old.peers))}
	var added []*peer
	for _, tp := range t.Peers() {
		if p := old.peers[tp.Key]; p != nil {
			if !slices.Equal(*p.locs.Load(), tp.Locators) {
				locs := tp.Locators
				p.locs.Store(&locs)
			}
			nv.peers[tp.Key] = p
			continue
		}
		if at, held := n.endedAt[tp.Key]; held {
			if left := n.cfg.Retry - now.Sub(at); wait == 0 || left < wait {
				wait = left
			}
			if first {
				n.Counters.LinksHeld.Add(1)
				n.cfg.Logf("a link with %x waits: its last one ended less than %s ago", tp.Key[:8], n.cfg.Retry)
			}
			continue
		}
		p, err := n.newPeer(tp)
		if err != nil {
			n.Counters.LinkErrors.Add(1)
			n.cfg.Logf("no link with %x: %v", tp.Key[:8], err)
			continue
		}
		nv.peers[tp.Key] = p
		added = append(added, p)
	}
	n.view.Store(nv)
	if err := n.setStations(t); err != nil {
		n.cfg.Logf("hop links: %v", err)
	}
	if first {
		n.saySite(t)
	}
	for k, p := range old.peers {
		if nv.peers[k] == nil {
			n.Counters.LinksRemoved.Add(1)
			n.cfg.Logf("the link with %x ends: the table no longer names it", k[:8])
			n.endedAt[k] = now
			n.retire(p)
		}
	}
	if n.again != nil {
		n.again.Stop()
		n.again = nil
	}
	if wait > 0 {
		n.again = time.AfterFunc(wait, func() {
			defer n.guard()
			n.runMu.Lock()
			defer n.runMu.Unlock()
			n.swap(n.table(), false)
		})
	}
	for _, p := range added {
		n.Counters.LinksAdded.Add(1)
		n.cfg.Logf("a link with %x: the table names it", p.key[:8])
		if n.spawn != nil {
			n.launch(p)
		}
	}
	if n.spawn != nil && n.runCtx.Err() == nil {
		n.routes(n.runCtx)
	}
}

// Close destroys every key the network holds for its links.
func (n *Network) Close() {
	if n.dead.Load() {
		// A fault may have left a lock held: nothing here waits for it.
		go n.closeNow()
		return
	}
	n.closeNow()
}

func (n *Network) closeNow() {
	for _, p := range n.view.Load().peers {
		p.g.Close()
	}
	if n.hops != nil {
		n.hops.Close()
	}
	n.forgetKeys()
}

// guard, deferred in a goroutine the network runs, keeps a panic there from
// ending the process: the network stops as one that cannot go on, and says
// where the fault was. A lock the fault left held stays held.
func (n *Network) guard() {
	if r := recover(); r != nil {
		n.panicked(r)
	}
}

// Guard is guard, for whoever runs code for this network in a goroutine
// of its own: deferred there, it keeps a panic from ending the process.
func (n *Network) Guard() {
	if r := recover(); r != nil {
		n.panicked(r)
	}
}

// Dead reports whether a fault stopped the network. A lock the fault left
// held may never be given back: Snapshot and Close then touch none, and
// whoever reads several networks leaves this one out.
func (n *Network) Dead() bool { return n.dead.Load() }

// panicked takes in a panic recovered in the network's code.
func (n *Network) panicked(r any) {
	n.dead.Store(true)
	n.deadOnce.Do(func() { close(n.deadCh) })
	n.Counters.Panics.Add(1)
	n.cfg.Logf("PANIC, THE NETWORK STOPS: %v\n%s", r, debug.Stack())
	n.fail(fmt.Errorf("%w: %v", ErrPanic, r))
}

func (n *Network) fail(err error) {
	n.fatal.CompareAndSwap(nil, &err)
	if halt := n.halt.Load(); halt != nil {
		(*halt)()
	}
}

// Run carries the network's traffic until ctx ends or the gateway can no
// longer send (no stamp to be had). It returns after every stream has
// ended.
func (n *Network) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	n.halt.Store(&cancel)
	if n.fatal.Load() != nil {
		cancel()
	}
	var wg sync.WaitGroup
	start := func(f func()) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				if n.fatal.Load() != nil {
					cancel()
				}
			}()
			defer n.guard()
			f()
		}()
	}
	lns := []net.Listener{}
	listen := func(given net.Listener, addr string, mss int) (net.Listener, error) {
		if given != nil || addr == "" {
			return given, nil
		}
		return (&net.ListenConfig{Control: linksock.Control(mss)}).Listen(ctx, "tcp", addr)
	}
	ll, err := listen(n.cfg.LinkListener, n.cfg.Listen, n.mss())
	if err != nil {
		return err
	}
	if ll != nil {
		lns = append(lns, ll)
	}
	var dl net.Listener
	if n.chk != nil || n.cfg.Control.Take != nil {
		if dl, err = listen(n.cfg.DeliverListener, n.cfg.Plane.Deliver, n.mss()); err != nil {
			for _, l := range lns {
				_ = l.Close()
			}
			return err
		}
		if dl != nil { // none of its own: a shared listener brings its records
			lns = append(lns, dl)
		}
	}
	context.AfterFunc(ctx, func() {
		defer n.guard()
		for _, l := range lns {
			_ = l.Close()
		}
	})
	n.routes(ctx)
	start(func() { n.keep(ctx) })
	if ll != nil {
		start(func() {
			accept(ctx, ll, n.guard, n.admitLink, func(c net.Conn, settled func()) { defer n.guard(); linksock.Keep(c); n.answer(ctx, c, settled) })
		})
	}
	if dl != nil {
		start(func() {
			accept(ctx, dl, n.guard, n.feeds.admit, func(c net.Conn, _ func()) { defer n.guard(); n.deliveries(ctx, c) })
		})
	}
	n.runMu.Lock()
	n.spawn, n.runCtx = start, ctx
	for _, p := range n.view.Load().peers {
		n.launch(p)
	}
	n.runMu.Unlock()
	if n.inbox != nil || n.inboxCtl != nil {
		start(func() { n.handed(ctx) })
	}
	if n.pub != nil {
		start(func() { n.topicLoop(ctx) })
		for _, o := range n.outlets {
			start(func() { n.outletLoop(ctx, o) })
		}
	}
	if n.pub != nil || n.chk != nil {
		start(func() { n.sealLoop(ctx) })
	}
	if n.chk != nil {
		start(func() { n.sheetsLoop(ctx) })
	}
	start(func() { n.egress(ctx) })
	if n.hops != nil {
		n.vmu.Lock()
		n.hopRun = &hopRun{ctx: ctx, spawn: start}
		n.vmu.Unlock()
		start(func() { n.hops.Run(ctx, nil) })
	}
	<-ctx.Done()
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		// A shared listener hands this network nothing more from here on; a
		// record it is handing over now is waited for.
		n.life.Lock()
		n.ended = true
		n.life.Unlock()
		// No link is made from here on: a table swapped in now changes the
		// view and starts nothing.
		n.vmu.Lock()
		n.hopRun = nil
		n.vmu.Unlock()
		n.runMu.Lock()
		n.spawn = nil
		if n.again != nil {
			n.again.Stop()
			n.again = nil
		}
		n.runMu.Unlock()
		wg.Wait()
		n.unroute()
		if n.chk != nil {
			_ = n.chk.Sync() // as in keep
		}
	}()
	select {
	case <-ended:
	case <-n.deadCh:
		// A fault may have left a lock held that the end of the run, or
		// one of the network's goroutines, now waits for, for ever: they
		// get a moment, and then the network is left as it is.
		select {
		case <-ended:
		case <-time.After(deadWait):
		}
	}
	if e := n.fatal.Load(); e != nil {
		return *e
	}
	return nil
}

// unroute takes the network's routes back, once, for good.
func (n *Network) unroute() {
	if n.cfg.Routes == nil {
		return
	}
	n.routeMu.Lock()
	defer n.routeMu.Unlock()
	if n.unrouted {
		return
	}
	n.unrouted = true
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := n.cfg.Routes(ctx, nil); err != nil {
		n.Counters.RouteErrors.Add(1)
		n.cfg.Logf("routes: %v", err)
	}
}

// routes tells the kernel side which prefixes to hold.
func (n *Network) routes(ctx context.Context) {
	if n.cfg.Routes == nil {
		return
	}
	n.routeMu.Lock()
	defer n.routeMu.Unlock()
	if n.unrouted {
		return
	}
	if err := n.cfg.Routes(ctx, n.table().Prefixes(n.cfg.Now())); err != nil {
		n.Counters.RouteErrors.Add(1)
		n.cfg.Logf("routes: %v", err)
	}
}

// recheckEvery is fabric.RecheckEvery; a test makes it shorter.
var recheckEvery = fabric.RecheckEvery

// sheetsLoop asks the headers again about the topic's sheets held near the
// tip, and drops one whose block left the chain.
func (n *Network) sheetsLoop(ctx context.Context) {
	t := time.NewTicker(recheckEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_, _ = n.chk.Recheck(ctx) // counted by the checker
		}
	}
}

// keep is the housekeeping: routes that have ended leave the table, the
// record of stamps used by the topic's batches is made durable, and the end
// of the static file is said ahead of time and then ends the gateway.
func (n *Network) keep(ctx context.Context) {
	routes := time.NewTicker(n.cfg.RoutesEvery)
	flush := time.NewTicker(link.DefaultSyncEvery)
	expiry := time.NewTicker(time.Second)
	defer routes.Stop()
	defer flush.Stop()
	defer expiry.Stop()
	// The gateway's part ends with the last of its own grants, which is no
	// later than the static file's end.
	end, what := n.table().End(), "this gateway's grant in the static file"
	if !end.Before(n.table().Expiry()) {
		what = "the static file"
	}
	warned := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-routes.C:
			n.routes(ctx)
		case <-flush.C:
			if n.chk != nil {
				// A record that failed says so itself, once, and
				// refuses every stamp from then on (stampslog.Record).
				_ = n.chk.Sync()
			}
		case <-expiry.C:
			if n.cfg.Live {
				// Records end one by one, each at its own expiry, and a
				// newer one may come: nothing here stops the network.
				continue
			}
			left := end.Sub(n.cfg.Now())
			switch {
			case left <= 0:
				n.cfg.Logf("EXPIRED: %s ended at %s: this network stops; start it again with a newer file", what, end.UTC().Format(time.RFC3339))
				n.fail(ErrExpired)
				return
			case left <= expiryWarn2 && warned < 2:
				warned = 2
				n.cfg.Logf("WARNING: %s expires in %s (%s): this network stops then", what, left.Round(time.Second), end.UTC().Format(time.RFC3339))
			case left <= expiryWarn1 && warned < 1:
				warned = 1
				n.cfg.Logf("WARNING: %s expires in %s (%s): this network stops then", what, left.Round(time.Second), end.UTC().Format(time.RFC3339))
			}
		}
	}
}

// Expires is when the network stops at this gateway: the end of the static
// file, or of the gateway's own grant in it if that is earlier.
func (n *Network) Expires() time.Time { return n.table().End() }

// accept hands each connection of ln that admit lets in to serve. admit
// returns what to call when the connection is no longer counted (serve is
// handed it too, to call early), or nil to refuse the connection. guard is
// deferred wherever a connection is closed, when it has been served and
// when ctx ends: each runs in a goroutine of its own, and a panic there
// must not end the process.
func accept(ctx context.Context, ln net.Listener, guard func(), admit func(net.Conn) func(), serve func(c net.Conn, settled func())) {
	var wg sync.WaitGroup
	defer wg.Wait()
	backoff := 5 * time.Millisecond
	for {
		c, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			select { // a shortage of descriptors must not end the gateway
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(2*backoff, time.Second)
			continue
		}
		backoff = 5 * time.Millisecond
		settled := admit(c)
		if settled == nil {
			_ = c.Close()
			continue
		}
		stop := context.AfterFunc(ctx, func() { defer guard(); _ = c.Close() })
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer guard()
			defer settled()
			defer stop()
			defer c.Close()
			serve(c, settled)
		}()
	}
}

// admitLink counts a stream at the link listener among those whose opening
// frames are awaited: at most MaxPerSource from one source and MaxStreams
// in all. One more ends one of them, chosen at random (of its own source's
// when that is what is full): a peer's opening arrives with its connection,
// so it is seldom among them and a flood cannot aim at it. The stream calls
// what is returned when its first carrier has been read: it is judged then
// without waiting for anything more from it.
func (n *Network) admitLink(c net.Conn) func() {
	src := sourceOf(c)
	n.pendMu.Lock()
	var same []int
	for i, w := range n.pending {
		if w.src == src {
			same = append(same, i)
		}
	}
	out := -1
	switch {
	case len(same) >= MaxPerSource:
		out = same[rand.IntN(len(same))] //nolint:gosec // a fair choice, not a secret
	case len(n.pending) >= MaxStreams:
		out = rand.IntN(len(n.pending)) //nolint:gosec // a fair choice, not a secret
	}
	if out >= 0 {
		_ = n.pending[out].c.Close() // its reader ends
		n.pending = append(n.pending[:out:out], n.pending[out+1:]...)
		n.Counters.LinkEvicted.Add(1)
	}
	n.pending = append(n.pending, waiter{c, src})
	n.pendMu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			n.pendMu.Lock()
			for i, w := range n.pending {
				if w.c == c {
					n.pending = append(n.pending[:i:i], n.pending[i+1:]...)
					break
				}
			}
			n.pendMu.Unlock()
		})
	}
}

// stream is what a link runs over: frames that passed the screen, and the
// connection for everything else.
type stream struct {
	io.Reader
	net.Conn
}

func (s *stream) Read(b []byte) (int, error) { return s.Reader.Read(b) }

// SyscallConn is the connection's, so the link can read its TCP state.
func (s *stream) SyscallConn() (syscall.RawConn, error) {
	if sc, ok := s.Conn.(syscall.Conn); ok {
		return sc.SyscallConn()
	}
	return nil, errors.ErrUnsupported
}

// pass reports whether a frame goes on to the link. A carrier whose record
// is for another network, or is packets under any suite but the link's own
// (in the clear, or sealed for the topic), is dropped here,
// before the link's verifier would record its stamp as used: a copy of a
// batch from the topic, shown on a link, must not use up the stamp the
// topic's own copy needs.
func (n *Network) pass(kind byte, obj []byte) bool {
	if kind != link.KindCarrier {
		return true
	}
	pk, err := postage.PeekCarrier(obj, stamp.MaxProof, n.profile)
	if err != nil {
		return true // the link refuses and counts it
	}
	r, err := record.DecodeBatch(pk.Payload)
	if err != nil {
		return true
	}
	return r.Network == n.network && (r.Type != record.TypeIPPackets || r.Suite == record.SuiteOneTime)
}

// serve runs p's link over conn. held are frames already read from it, and
// first, when not nil, the record of its first carrier, which the verifier
// has checked. A stream that gets here has either been opened by this
// gateway or opened with a good, fresh offer of the peer's made out to this
// gateway: it takes the link, and a stream the link ran on before is ended.
func (n *Network) serve(ctx context.Context, p *peer, conn net.Conn, held [][2][]byte, first []byte, opening *link.Opening) error {
	s := &session{conn: conn, done: make(chan struct{})}
	p.take.Lock()
	if old := p.cur.Load(); old != nil {
		// A link is taken from a running stream at most once in a while:
		// whoever holds fresh offers of the peer's cannot make it flap.
		// The moment is no longer than Retry, so that a peer's own next
		// try is never refused for its last.
		if now := time.Now(); now.Sub(p.taken) < min(displaceEvery, n.cfg.Retry) {
			p.take.Unlock()
			n.Counters.LinkTooSoon.Add(1)
			return errors.New("site: the link changed streams a moment ago")
		} else {
			p.taken = now
		}
		n.Counters.LinkDisplaced.Add(1)
		_ = old.conn.Close()
		select {
		case <-old.done:
		case <-ctx.Done():
			p.take.Unlock()
			return ctx.Err()
		}
	}
	p.cur.Store(s)
	p.take.Unlock()
	defer func() {
		p.cur.CompareAndSwap(s, nil)
		close(s.done)
	}()
	if p.gone.Load() {
		_ = conn.Close()
		return errors.New("site: the table no longer names this gateway")
	}
	n.Counters.LinkStreams.Add(1)
	if v, ok := conn.(*vconn); ok {
		ctx = context.WithValue(ctx, viaKey{}, v.k.station)
	}
	pr, pw := io.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer n.guard()
		for _, f := range held {
			if n.pass(f[0][0], f[1]) {
				if err := link.WriteFrame(pw, f[0][0], f[1]); err != nil {
					return
				}
			} else {
				n.Counters.LinkScreened.Add(1)
			}
		}
		for {
			kind, obj, err := link.ReadFrame(conn)
			if err != nil {
				_ = pw.CloseWithError(err)
				return
			}
			if !n.pass(kind, obj) {
				n.Counters.LinkScreened.Add(1)
				continue
			}
			if err := link.WriteFrame(pw, kind, obj); err != nil {
				return
			}
		}
	}()
	var err error
	stalled := p.g.Counters.Stalled.Load()
	if opening != nil {
		err = p.g.RunOpening(ctx, &stream{Reader: pr, Conn: conn}, opening)
	} else {
		err = p.g.RunFirst(ctx, &stream{Reader: pr, Conn: conn}, first)
	}
	_ = conn.Close()
	_ = pr.Close()
	<-done
	if errors.Is(err, link.ErrStamps) {
		n.fail(err)
	}
	if errors.Is(err, link.ErrDead) {
		n.Counters.LinksDead.Add(1)
	}
	if p.g.Counters.Stalled.Load() != stalled {
		n.Counters.LinksStalled.Add(1)
	}
	return err
}

// answer serves a stream another gateway opened. The stream is a stranger's
// until it has shown a sheet the verifier takes and, on it, a carrier that
// verifies (the publisher's signature, a stamp not used before) and holds an
// offer of a gateway this one answers, made out to this gateway, just now
// (link.Gateway.FirstOffer). Until then it touches no link: a stranger can
// neither hold a peer's link nor keep the peer from it, and what it costs
// is bounded: four frames, link.DefaultFirstFrame, and MaxStreams at once
// being waited on (settled is called when the first carrier has been read:
// the stream is then judged without waiting for anything more from it).
func (n *Network) answer(ctx context.Context, conn net.Conn, settled func()) {
	_ = conn.SetReadDeadline(time.Now().Add(link.DefaultFirstFrame))
	// Everything is read before anything is checked: a stream that stops
	// short of its first carrier has cost no check at all.
	var held [][2][]byte
	var car []byte
	for range 4 {
		kind, obj, err := link.ReadFrame(conn)
		if err != nil || (kind != link.KindSheet && kind != link.KindCarrier) {
			break
		}
		if kind == link.KindCarrier {
			car = obj
			break
		}
		held = append(held, [2][]byte{{kind}, obj})
	}
	settled()
	if p, first := n.opening(ctx, held, car); p != nil {
		_ = conn.SetReadDeadline(time.Time{})
		if err := n.serve(ctx, p, conn, held, first, nil); err != nil && ctx.Err() == nil {
			n.cfg.Logf("link from %x ended: %v", p.key[:8], err)
		}
		return
	}
	n.Counters.LinkStrangers.Add(1)
}

// opening judges the frames a stream opened with: sheets, then a carrier. It
// returns the peer whose link the stream may take and the carrier's checked
// record, or nil.
func (n *Network) opening(ctx context.Context, held [][2][]byte, car []byte) (*peer, []byte) {
	if car == nil || !n.pass(link.KindCarrier, car) {
		return nil, nil
	}
	pk, err := postage.PeekCarrier(car, stamp.MaxProof, n.profile)
	if err != nil {
		return nil, nil
	}
	pub, _, err := record.Peek(pk.Payload)
	if err != nil {
		return nil, nil
	}
	// Nothing is checked for a stream that names no gateway this one answers.
	p := n.view.Load().peers[pub]
	if p == nil || !p.answer {
		return nil, nil
	}
	// Checking costs a signature: MaxChecks at once, MaxChecksWaiting more
	// in line for at most checkWait, and the rest are not checked at all.
	if n.queued.Add(1) > MaxChecksWaiting {
		n.queued.Add(-1)
		n.Counters.LinkCheckBusy.Add(1)
		return nil, nil
	}
	turn := time.NewTimer(checkWait)
	defer turn.Stop()
	select {
	case n.checks <- struct{}{}:
		n.queued.Add(-1)
		defer func() { <-n.checks }()
	case <-turn.C:
		n.queued.Add(-1)
		n.Counters.LinkCheckBusy.Add(1)
		return nil, nil
	case <-ctx.Done():
		n.queued.Add(-1)
		return nil, nil
	}
	var sheet *postage.Sheet
	for _, f := range held {
		s, code, _ := n.cfg.Verifier.AddSheet(ctx, f[1], n.profile)
		if code != verify.Verified {
			return nil, nil
		}
		if s.ID() == pk.Sheet {
			sheet = s
		}
	}
	if sheet == nil {
		return nil, nil
	}
	st, code, _ := n.cfg.Verifier.CheckOn(ctx, sheet, car, n.profile)
	if code != verify.Verified || !p.g.FirstOffer(st.Payload) {
		return nil, nil
	}
	return p, st.Payload
}

// openingLife is how long an opening made before a connection is kept for
// the next try: well inside the time its receiver still answers it. A
// variable for the tests.
var openingLife = 30 * time.Second

// flatTries is how many streams in a row may go unanswered before the wait
// between tries grows, and unansweredWait the longest it grows to.
const (
	flatTries      = 3
	unansweredWait = 5 * time.Minute
)

// firstAnswer is how long the end that opens waits for an offer of the
// peer's: as long as the end that answers waits for the opening. A variable
// for the tests.
var firstAnswer = link.DefaultFirstFrame

// retryWait is the wait before the next try after unanswered streams in a
// row: streams that opened, were written to, and ended or timed out with no
// offer of the peer's taken. The first flatTries wait only the base retry
// (a stream lost to a flood is tried again after it); after them the wait
// doubles, up to unansweredWait, since each such stream costs a stamp.
func retryWait(retry time.Duration, unanswered int) time.Duration {
	w := retry
	for i := flatTries; i < unanswered && w < unansweredWait; i++ {
		w *= 2
	}
	return min(w, max(unansweredWait, retry))
}

// tries is what the end that opens a link remembers of its tries.
type tries struct {
	retry time.Duration
	// failed counts the streams in a row that ended unanswered or dead: it
	// sets the wait before the next try, whatever the locator.
	failed int
	at     map[fwd.Place]*tried
}

// tried is one locator's part: its own failed streams in a row, and until
// when it is passed over for a locator that is not waiting.
type tried struct {
	fails int
	until time.Time
}

// usable reports whether loc is not in its wait.
func (t *tries) usable(loc fwd.Place, now time.Time) bool {
	st := t.at[loc]
	return st == nil || !now.Before(st.until)
}

// ended takes in how a stream at loc ended: whether an offer of the peer's
// was taken on it, whether it ended dead (link.ErrDead), and how long it
// lived. A stream that was answered, did not end dead and lived sound (two
// probe intervals), or one that lived unansweredWait, sets the counts back,
// and so does one that ended dead after it lived sound before its silence:
// its own failure then counts as the first.
// One that was not answered, ended dead, or ended sooner than sound puts
// its locator in a wait that doubles each time, from twice the retry up to
// unansweredWait: longer than the wait before the next try, so that the
// next try goes to another locator. A stream that is answered and then
// closed costs two stamps, so a peer, or whoever can reset the connection,
// must not be able to have one every retry for ever.
func (t *tries) ended(loc fwd.Place, now time.Time, answered, dead bool, lived, sound, silent time.Duration) {
	st := t.at[loc]
	if st == nil {
		st = &tried{}
		t.at[loc] = st
	}
	failed := !answered || dead || lived < sound
	// A stream that ended dead after a silence (beats, probes, the
	// kernel's watch) had been sound until then if it lived sound before
	// that silence, and its death is the first since. One ended with no
	// silence (a reset, an unreachable) does not start the count again:
	// a reset anyone can send must not buy a move at once every time.
	wasSound := dead && silent > 0 && lived-silent >= sound
	if answered && (!failed || lived >= unansweredWait || wasSound) {
		t.failed, st.fails = 0, 0
	}
	if failed {
		t.failed++
		st.fails++
		st.until = now.Add(retryWait(t.retry, flatTries+st.fails))
	}
}

// soonest is the locator whose wait ends first, of those not in skip.
func (t *tries) soonest(ls []fwd.Locator, skip map[fwd.Place]bool) (int, bool) {
	best, found := 0, false
	for i, l := range ls {
		if skip[l.Place()] {
			continue
		}
		if !found || t.at[l.Place()].until.Before(t.at[ls[best].Place()].until) {
			best, found = i, true
		}
	}
	return best, found
}

// dial keeps p's link open. Each try goes to one locator: of those not in
// a wait, the lowest priority, and within it one drawn by weight
// (fwd.Choose); when every locator is in its wait, the one whose wait ends
// first. A locator that does not connect is passed over and the next one
// tried in the same turn. Between tries it waits, and up to a quarter
// more, at random.
//
// A stream costs this gateway a stamp for the offer it opens with: the end
// that answers spends nothing until that offer has verified, so the one
// that opens pays first. The offer is made before the connection is, so
// that it leaves with it: a stream of this gateway's is never one that has
// connected and not yet spoken. An offer whose connection did not open is
// kept for the next try while it is fresh; after a try that did not
// connect none is made ahead, so a peer that is away costs one stamp, not
// one a try, and is tried every second (unreachedWait, or Retry if shorter). A stream that opened and brought no
// offer of the peer's back, closed or silent for firstAnswer alike, has
// cost its stamp: see retryWait, and tries.ended for its locator.
//
// A stream that ended dead is opened again at once at another locator
// that is not waiting: the first such stream since the link was last
// sound (tries.ended), and never sooner than Retry after the dead stream
// opened. The next stream that opens at another locator than the dead
// one, at once or after a wait, counts as a failover. So a
// link that loses its path moves without a wait, and a peer that goes
// silent over and over costs this gateway no more stamps than streams it
// leaves unanswered do. Nothing here is a link that a table ended (retire):
// the wait after that is swap's, and is not touched.
func (n *Network) dial(ctx context.Context, p *peer) {
	var op *link.Opening
	defer func() { p.g.Discard(op) }()
	reached, fast := true, false
	t := &tries{retry: n.cfg.Retry, at: map[fwd.Place]*tried{}}
	// deadAt is the locator whose stream last ended dead, until the next
	// stream opens: one that opens elsewhere is a failover.
	var deadAt *fwd.Place
	var opened time.Time // when the last stream ended
	for ctx.Err() == nil {
		if op != nil && n.cfg.Now().Sub(op.Made()) > openingLife {
			p.g.Discard(op)
			op = nil
		}
		if op == nil && reached {
			var err error
			if op, err = p.g.Prepare(ctx); err != nil {
				if errors.Is(err, link.ErrStamps) {
					n.fail(err)
					return
				}
				op = nil
			}
		}
		reached = false
		locators := *p.locs.Load()
		for a := range t.at {
			if !slices.ContainsFunc(locators, func(l fwd.Locator) bool { return l.Place() == a }) {
				delete(t.at, a) // the table no longer names it
			}
		}
		skip := map[fwd.Place]bool{}
		usable := func(a fwd.Place) bool { return !skip[a] && t.usable(a, n.cfg.Now()) }
		again := false
		pick := func() (int, bool) {
			i, ok := fwd.Choose(locators, usable, n.cfg.Draw)
			// A locator in its wait is tried only when every one is, and
			// never sooner than Retry after the last stream ended: the
			// quicker turns after one that reached nowhere are for
			// locators that are not waiting.
			if !ok && !fast && n.cfg.Now().Sub(opened) >= n.cfg.Retry {
				i, ok = t.soonest(locators, skip)
			}
			if ok {
				skip[locators[i].Place()] = true
			}
			return i, ok
		}
		for {
			i, conn, ok := n.race(ctx, p, locators, pick)
			if !ok {
				break
			}
			loc := locators[i].Place()
			reached = true
			if deadAt != nil && *deadAt != loc {
				n.Counters.Failovers.Add(1)
			}
			deadAt = nil
			began := n.cfg.Now()
			stop := context.AfterFunc(ctx, func() { defer n.guard(); _ = conn.Close() })
			taken := p.g.Counters.Offers.Load()
			// A stuck opening is told before the end that answers gives
			// up on its first frame (also firstAnswer) and closes, which
			// would leave nothing to read the stall from.
			tell := time.AfterFunc(firstAnswer*4/5, func() {
				defer n.guard()
				if p.g.Counters.Offers.Load() == taken {
					n.unanswered(p, locators[i], conn)
				}
			})
			late := time.AfterFunc(firstAnswer, func() {
				defer n.guard()
				if p.g.Counters.Offers.Load() == taken {
					_ = conn.Close() // the peer did not answer
					return
				}
				linksock.Keep(conn) // answered: the kernel's watch tightens to linksock.Watch
			})
			err := n.serve(ctx, p, conn, nil, nil, op)
			tell.Stop()
			late.Stop()
			stop()
			p.g.Discard(op) // if the stream ended before it was written
			op = nil
			if ctx.Err() == nil {
				n.cfg.Logf("link to %x at %v ended: %v", p.key[:8], locators[i].Addr, err)
			}
			sound := soundIntervals * max(p.g.Interval(), n.cfg.Probe)
			now := n.cfg.Now()
			opened = now
			dead, silent := pathEnded(err, sound)
			if ctx.Err() != nil {
				dead = false
			}
			if p.g.Counters.Offers.Load() != taken {
				p.stallSaid.Store(false)
			}
			t.ended(loc, now, p.g.Counters.Offers.Load() != taken, dead, now.Sub(began), sound, silent)
			if dead {
				deadAt = &loc
			}
			if dead && t.failed == 1 {
				// The move to another locator, if one is not waiting.
				if _, other := fwd.Choose(locators, usable, func(uint64) uint64 { return 0 }); other {
					again = true
					select {
					case <-ctx.Done():
					case <-time.After(n.cfg.Retry - now.Sub(began)):
					}
				}
			}
			break // one stream a turn: each costs a stamp
		}
		if n.fatal.Load() != nil {
			return
		}
		if fast = again; fast {
			reached = true
			continue
		}
		// A turn that connected nowhere spent nothing: the next comes
		// sooner, so a link is back within a second or so of its path.
		wait := min(n.cfg.Retry, unreachedWait)
		if reached {
			wait = retryWait(n.cfg.Retry, t.failed)
		}
		wait += time.Duration(rand.Int64N(int64(wait)/4 + 1)) //nolint:gosec // jitter
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
	}
}

// connect opens a stream to one of p's locators. A via locator is never
// dialed as if it were the gateway: its address is a transit station's.
func (n *Network) connect(ctx context.Context, p *peer, l fwd.Locator) (net.Conn, error) {
	if l.HasVia() {
		return n.openVia(p, l.Via)
	}
	c, err := dialTCP(ctx, l.Addr.String(), n.mss())
	if err == nil {
		// Until the peer answers the kernel waits past firstAnswer, so a
		// stuck opening is still there to be told; beats guard the link.
		linksock.KeepFor(c, firstAnswer+2*time.Second)
	}
	return c, err
}

// dialTCP opens a link's TCP connection. A variable for the tests.
var dialTCP = func(ctx context.Context, addr string, mss int) (net.Conn, error) {
	return (&net.Dialer{Timeout: connectTimeout, Control: linksock.Control(mss)}).DialContext(ctx, "tcp", addr)
}

// connectTimeout bounds one locator's connect (its SYN is sent again after
// 1 s), and unreachedWait is the wait after a turn in which no locator
// connected: such a turn costs no stamp. Variables for the tests.
var (
	connectTimeout = 3 * time.Second
	unreachedWait  = time.Second
)

// raceDelay is how long a link's try waits for one locator to connect
// before it starts on the next as well (RFC 8305). A variable for the tests.
var raceDelay = 250 * time.Millisecond

// race connects to one of p's locators: those pick gives, in its order,
// the next started raceDelay after the last while none has connected, or
// at once when one fails; a locator reached through a transit station is
// waited for alone. The first to connect is kept and the others closed.
// Connecting costs no stamp: the offer is written only on the one kept.
// It returns the locator's index, or false when none connected.
func (n *Network) race(ctx context.Context, p *peer, locators []fwd.Locator, pick func() (int, bool)) (int, net.Conn, bool) {
	type res struct {
		i int
		c net.Conn
	}
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ch := make(chan res, len(locators))
	running := 0
	alone := false
	start := func() bool {
		i, ok := pick()
		if !ok {
			return false
		}
		running++
		alone = locators[i].HasVia()
		go func() {
			defer n.guard()
			c, err := n.connect(rctx, p, locators[i])
			if err != nil {
				c = nil
			}
			ch <- res{i, c}
		}()
		return true
	}
	if !start() {
		return 0, nil, false
	}
	timer := time.NewTimer(raceDelay)
	defer timer.Stop()
	for running > 0 {
		select {
		case r := <-ch:
			running--
			if r.c != nil {
				cancel()
				go func(k int) { // the slower ones are closed as they come
					for ; k > 0; k-- {
						if o := <-ch; o.c != nil {
							_ = o.c.Close()
						}
					}
				}(running)
				return r.i, r.c, true
			}
			start()
		case <-timer.C:
			if !alone {
				start()
			}
			timer.Reset(raceDelay)
		}
	}
	return 0, nil, false
}

// pathEnded reports whether a stream's end says its path failed (and how
// long it had been silent, as far as is known): beats or probes found it
// dead, the kernel gave up on it (keepalives, an unacknowledged write, an
// unreachable), the peer's end reset it, or a write could not be made. The
// end that opened such a stream moves to another locator at once.
func pathEnded(err error, probeSilence time.Duration) (bool, time.Duration) {
	var de *link.DeadError
	switch {
	case errors.As(err, &de):
		return true, de.Silent
	case errors.Is(err, link.ErrDead):
		return true, probeSilence
	case errors.Is(err, syscall.ETIMEDOUT):
		return true, linksock.Dead
	case errors.Is(err, syscall.ECONNRESET), errors.Is(err, syscall.EPIPE), errors.Is(err, syscall.EHOSTUNREACH),
		errors.Is(err, syscall.ENETUNREACH):
		return true, 0
	}
	return false, 0
}

// mss is the links' segment size, 0 for none.
func (n *Network) mss() int { return linksock.Size(n.cfg.MSS) }

// unanswered notes a stream this gateway opened that brought no answer
// in time. When its opening sits unacknowledged after retransmission the
// path is the likely cause, and that is said once until a stream is
// answered again.
func (n *Network) unanswered(p *peer, at fwd.Locator, conn net.Conn) {
	s, stalled := linksock.Stalled(conn)
	if !stalled {
		return
	}
	n.Counters.LinkOpeningStalled.Add(1)
	if p.stallSaid.Swap(true) {
		return
	}
	hint := linksock.Hint(n.mss(), "link.mss")
	n.cfg.Logf("link to %x at %v: no answer in %v and the opening is stuck on the path: %v. %s (docs/site.md, Path MTU)", p.key[:8], at.Addr, firstAnswer*4/5, s, hint)
}

// errNoTransit is a via locator with no hop link to its station.
var errNoTransit = errors.New("site: no hop link to the transit station")

// batches gathers packets into batches of up to cfg.Batch, none waiting
// longer than cfg.BatchWait.
func (n *Network) batches(ctx context.Context, in <-chan []byte, send func([][]byte)) {
	var cur [][]byte
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case p := <-in:
			if len(cur) == 0 {
				timer.Reset(n.cfg.BatchWait)
			}
			if cur = append(cur, p); len(cur) < n.cfg.Batch {
				continue
			}
			timer.Stop()
		case <-timer.C:
		}
		if len(cur) > 0 {
			send(cur)
			cur = nil
		}
	}
}

// routed keeps the packets of a batch that the table still routes to p:
// those whose destination has a live route of p's, with no longer prefix
// routed to other gateways only. The rest are counted and dropped.
func (n *Network) routed(t *fwd.Table, p *peer, batch [][]byte) [][]byte {
	now := n.cfg.Now()
	only := func(k [33]byte) bool { return k == p.key }
	kept := batch[:0]
	for _, pkt := range batch {
		in, err := packet.Parse(pkt)
		if err == nil {
			if gw, verdict := t.Next(in.Dst, t.FlowHash(in), now, only); verdict == fwd.Unicast && gw == p.key {
				kept = append(kept, pkt)
				continue
			}
		}
		n.Counters.OutRouteEnded.Add(1)
	}
	return kept
}

func (n *Network) sendLoop(ctx context.Context, p *peer) {
	// The packets in p's queue were routed by the table in force when they
	// were queued. When the table changes under a link that stays, as many
	// packets as were queued then are judged again by the new one: a
	// gateway whose routes shrank is not sent what it no longer routes.
	seen, doubt := n.view.Load(), 0
	n.batches(ctx, p.q, func(batch [][]byte) {
		if v := n.view.Load(); v != seen {
			seen, doubt = v, len(p.q)+len(batch)
		}
		if doubt > 0 {
			doubt -= len(batch)
			if batch = n.routed(seen.table, p, batch); len(batch) == 0 {
				return
			}
		}
		sctx, pd, ok := n.stampTurn(ctx)
		if !ok {
			return
		}
		err := p.g.Send(sctx, batch, 0)
		n.stampBack(pd)
		switch {
		case err == nil:
			n.Counters.OutUnicast.Add(uint64(len(batch)))
			n.cfg.Meter.Add(p.out, size(batch), uint64(len(batch)))
		case errors.Is(err, link.ErrNoOffer), errors.Is(err, link.ErrNotRunning):
			n.Counters.OutNoOffer.Add(uint64(len(batch)))
		default:
			n.Counters.OutSendErrors.Add(uint64(len(batch)))
			if errors.Is(err, link.ErrStamps) {
				n.fail(err)
			}
		}
	})
}

func (n *Network) topicLoop(ctx context.Context) {
	n.batches(ctx, n.topicQ, func(batch [][]byte) {
		if !n.Member(n.cfg.Identity, n.cfg.Now()) {
			// No gateway takes a batch on the topic from a key that is not
			// a member, so this one would be dropped everywhere: it is
			// not sent and no stamp is spent on it.
			n.Counters.OutNotMember.Add(uint64(len(batch)))
			return
		}
		// Sealed unless owner and operator both allow clear traffic: the
		// mode is read for each batch, so the owner's closing of the clear
		// topic holds from the next one.
		sctx, pd, ok := n.stampTurn(ctx)
		if !ok {
			return
		}
		var s *pubsink.Sent
		var err error
		if n.clearMode() {
			s, err = n.pub.Build(sctx, &pubsink.Batch{Packets: batch})
		} else {
			s, err = n.pub.BuildSealed(sctx, &pubsink.Batch{Packets: batch}, n.sealBody)
		}
		n.stampBack(pd)
		if err != nil {
			n.Counters.OutSendErrors.Add(uint64(len(batch)))
			if errors.Is(err, link.ErrStamps) {
				n.fail(err)
			}
			return
		}
		wrapped := objfmt.EncodeBEEFDelivery(n.carry, s.Submission)
		for _, o := range n.outlets {
			b := s.Submission
			if o.wrap {
				b = wrapped
			}
			dropped, ok := o.offer(b)
			if !ok {
				dropped++
			}
			n.Counters.TopicWriteErrs.Add(uint64(dropped)) //nolint:gosec // a count
		}
		n.Counters.OutTopic.Add(uint64(len(batch)))
	})
}

// Variables for the tests: the least and most wait between two tries to
// connect to a carrier, and how the bytes a connection's peer
// acknowledged are read.
var (
	// outletMaxBytes bounds the bytes an outlet's queue and its held
	// records keep together; past it the oldest are let go, and those not
	// written counted (topic_write_errs).
	outletMaxBytes = int64(64 << 20)
	outletRetry    = 100 * time.Millisecond
	outletRetryMax = time.Second
	ackedOf        = linksock.Acked
	rtoOf          = linksock.RTO
	dialOutlet     = func(ctx context.Context, addr string, mss int) (net.Conn, error) {
		return (&net.Dialer{Timeout: 2 * time.Second, Control: linksock.Control(mss)}).DialContext(ctx, "tcp", addr)
	}
)

// outletLoop writes o's records, in order, to one connection at a time.
// A record stays held until the peer's kernel has acknowledged its last
// byte (TCP_INFO, where it can be read): when a connection fails (the
// kernel found the path dead, linksock.Keep, or a write failed) the
// records it did not acknowledge are written again, first, on the next: a
// partition costs delay, not records. The failed connection is closed
// gracefully, so what its peer's kernel took is not thrown away, and a
// record the peer took whose acknowledgment was lost arrives twice. Every
// reader refuses the second: a gateway's plane.deliver (where plane.copies
// writes) checks each batch's stamp single-use and counts it
// topic_refused_duplicate, and what plane.submit takes reaches gateways
// through that same check. At most the queue's bound of records, and
// outletMaxBytes of bytes, are held; past either the oldest are let go. One
// not written yet is lost and counted (topic_write_errs); one written is
// not, and is only not written again should its connection fail. Where
// acknowledgment cannot be read a record is held only until it is written.
func (n *Network) outletLoop(ctx context.Context, o *outlet) {
	var conn net.Conn
	var wrote uint64
	var last time.Time
	wait := time.Duration(0)
	limit := cap(o.q)
	failed := false         // the last connection failed: what is held is written again
	var watch time.Duration // the kernel watch last set on conn
	trim := func() {
		if conn == nil {
			return
		}
		acked, ok := ackedOf(conn)
		// All acknowledged: the path is heard well, so its RTO now is the
		// one the kernel's watch follows.
		if o.trim(acked, ok) == 0 {
			if r, ok := rtoOf(conn); ok {
				if w := linksock.WatchFor(r); w != watch {
					linksock.Retime(conn, w)
					watch = w
				}
			}
		}
	}
	drop := func() {
		if conn == nil {
			return
		}
		trim()
		_ = conn.Close() // gracefully: what the peer took stays taken
		conn = nil
		wait, failed = outletRetry, o.unwrite() > 0
	}
	write := func(p *pending) bool {
		if !o.begin(p) {
			return true // let go since the loop took it, and counted then
		}
		_ = conn.SetWriteDeadline(time.Now().Add(recordTimeout))
		_, err := conn.Write(p.b)
		o.mu.Lock()
		p.writing = false
		lost := err != nil && p.gone // let go while it was written, and it was not
		if err == nil {
			wrote += uint64(len(p.b))
			p.end, last = wrote, time.Now()
		}
		o.mu.Unlock()
		if lost {
			n.Counters.TopicWriteErrs.Add(1)
		}
		if err != nil {
			drop()
			return false
		}
		return true
	}
	take := func(b []byte) *pending {
		p, lost := o.hold(b, limit)
		n.Counters.TopicWriteErrs.Add(uint64(lost)) //nolint:gosec // a count
		return p
	}
	defer func() {
		if conn != nil {
			_ = conn.Close()
		}
		o.mu.Lock()
		defer o.mu.Unlock()
		for len(o.held) > 0 {
			o.releaseLocked()
		}
	}()
	for ctx.Err() == nil {
		if conn == nil && o.next() == nil {
			// Nothing to write: connect when there is.
			select {
			case <-ctx.Done():
				return
			case b := <-o.q:
				take(b)
			}
		}
		if conn == nil {
			if wait > 0 {
				select {
				case <-ctx.Done():
					return
				case <-time.After(wait + time.Duration(rand.Int64N(int64(wait)/4+1))): //nolint:gosec // jitter
				}
			}
			c, err := dialOutlet(ctx, o.addr, o.mss)
			if err != nil {
				wait = min(max(2*wait, outletRetry), outletRetryMax)
				continue
			}
			linksock.Keep(c)
			watch = 0
			if failed {
				n.Counters.TopicRelinks.Add(1)
			}
			resend := failed
			conn, wrote, last, wait, failed = c, 0, time.Now(), 0, false
			again := true
			for p := o.next(); p != nil && again; p = o.next() {
				if again = write(p); again && resend && p.end > 0 {
					n.Counters.TopicResent.Add(1)
				}
			}
			if !again {
				continue
			}
		}
		trim()
		idle := time.NewTimer(deliverIdle / 2)
		select {
		case <-ctx.Done():
			idle.Stop()
			return
		case <-idle.C:
			// The other end closes a connection that has been silent: a
			// write into one it has closed would be lost without an error.
			if time.Since(last) >= deliverIdle/2 {
				drop()
				wait = 0
			}
			continue
		case b := <-o.q:
			idle.Stop()
			write(take(b))
		}
	}
}

// deliveries reads back-to-back delivery records from one connection. A
// record's declared length is bounded before anything is read for it, and
// its buffer grows only as its bytes arrive.
func (n *Network) deliveries(ctx context.Context, conn net.Conn) {
	readRecords(ctx, conn, n.feeds.of(conn), &n.Counters.TopicFraming, func(rec []byte) {
		n.Counters.TopicRecords.Add(1)
		n.Delivery(ctx, rec)
	})
}

// readRecords reads delivery records from conn and hands each, whole, to
// take. Nothing is taken from a connection that sends no whole record: a
// record's buffer grows only as its bytes arrive.
func readRecords(ctx context.Context, conn net.Conn, last *feed, framing *atomic.Uint64, take func(rec []byte)) {
	const maxPayload = objfmt.BEEFRecordMaxEnvelope + stamp.MaxProof
	br := bufio.NewReaderSize(conn, 64<<10)
	var hdr [objfmt.BEEFDeliveryHeaderSize]byte
	for ctx.Err() == nil {
		// A connection may wait for its next record, not for ever.
		_ = conn.SetReadDeadline(time.Now().Add(deliverIdle))
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			return
		}
		size := binary.BigEndian.Uint32(hdr[32:36])
		if size == 0 || size > maxPayload {
			framing.Add(1)
			return
		}
		_ = conn.SetReadDeadline(time.Now().Add(recordTimeout))
		var rec bytes.Buffer
		rec.Write(hdr[:])
		if _, err := io.CopyN(&rec, br, int64(size)); err != nil {
			framing.Add(1)
			return
		}
		if last != nil {
			last.last.Store(time.Now().UnixNano())
		}
		take(rec.Bytes())
	}
}

// Delivery takes one whole delivery record of the topic.
func (n *Network) Delivery(ctx context.Context, rec []byte) {
	if n.chk == nil && n.cfg.Control.Take == nil {
		return
	}
	id, payload, k, err := objfmt.DecodeBEEFDelivery(rec)
	if err != nil || k != len(rec) {
		n.Counters.TopicFraming.Add(1)
		return
	}
	obj, _, err := objfmt.SplitBEEFPayload(payload)
	if err != nil {
		n.Counters.TopicFraming.Add(1)
		return
	}
	if n.cfg.Control.Take != nil && id == n.control {
		// A record of the control topic: its taker checks all of it.
		if len(obj) > n.cfg.Control.MaxObject {
			n.Counters.TopicFraming.Add(1)
			return
		}
		n.Counters.ControlRecords.Add(1)
		done := n.turn(ctx)
		n.cfg.Control.Take(ctx, obj)
		done()
		return
	}
	if n.chk == nil || id != n.carry {
		n.Counters.TopicWrongNet.Add(1)
		return
	}
	// The plane's name only brings the object here: the checker holds the
	// signed record to this network.
	done := n.turn(ctx)
	b, rf := n.chk.Check(ctx, obj, n.network)
	done()
	if rf != nil {
		if rf.Reason == fabric.Closed {
			// A batch in the clear while owner and operator do not both
			// allow clear traffic.
			n.Counters.TopicClosed.Add(1)
		}
		return // counted by the checker, by reason
	}
	now := n.cfg.Now()
	if !n.Member(b.Publisher, now) {
		n.Counters.TopicNotMember.Add(1)
		return
	}
	n.deliver(b.Publisher, b.Packets, nil)
}

// saySite tells the operator what the table says of this gateway's site,
// when it differs from what was last said.
func (n *Network) saySite(t *fwd.Table) {
	var b strings.Builder
	if len(t.Site()) == 0 {
		b.WriteString("this gateway's routes name no one site: it delivers all the topic brings")
	} else {
		fmt.Fprintf(&b, "site %q: every gateway of it delivers the site's topic traffic, and none takes a topic batch another of them signed", t.Site())
	}
	if t.TwoSites() > 0 {
		fmt.Fprintf(&b, "; routes left out of %d gateways that name two sites", t.TwoSites())
	}
	for _, k := range t.Unbound() {
		fmt.Fprintf(&b, "; %x names this site and holds no grant that overlaps this gateway's", k[:8])
	}
	if s := b.String(); s != n.saidSite {
		n.saidSite = s
		n.cfg.Logf("%s", s)
	}
}

// size is the bytes of a batch's inner packets.
func size(pkts [][]byte) uint64 {
	var k uint64
	for _, p := range pkts {
		k += uint64(len(p))
	}
	return k
}

// carried reports whether an address is one the network carries: nothing
// of link-local scope or narrower, in either direction.
func carried(a netip.Addr) bool {
	if a.IsMulticast() {
		return a.As16()[1]&0x0f > 2
	}
	return !a.IsUnspecified() && !a.IsLoopback() && !a.IsLinkLocalUnicast()
}

// deliver writes the packets of a checked batch to the device: each that
// is IPv6, within the inner size limit, from a source inside a prefix the
// signing gateway holds a grant for, and for a group or for an address
// inside a prefix this gateway holds a grant for. When from is set, the meter
// counts on it the packets that pass those checks, written or not: a peer
// is never billed by this end for a packet this end refuses.
func (n *Network) deliver(signer [33]byte, pkts [][]byte, from *flowtap.Link) {
	n.deliverFrom(signer, pkts, from, false)
}

// certifiedBy reports whether signer has shown a certificate for src on
// its link with this gateway, by the link's own check. A batch that came
// on the topic is judged by the same link: a signer with no link up here
// has shown nothing.
func (n *Network) certifiedBy(signer [33]byte, src netip.Addr) bool {
	p := n.view.Load().peers[signer]
	return p != nil && p.g.HasCert(src)
}

// warnUncertified logs, once per signer while the network runs, that a
// source it signs for under its grant was refused for want of a
// certificate.
func (n *Network) warnUncertified(signer [33]byte, src netip.Addr) {
	if _, seen := n.uncertified.LoadOrStore(signer, struct{}{}); !seen {
		n.cfg.Logf("certified sources: %x signs for %v under its grant and has shown no certificate for it; its packets from such sources are refused (in_not_certified)", signer[:8], src)
	}
}

// deliverFrom is deliver, and for a batch that came on a link (onLink)
// also the two things peering adds (border.go): a source inside a prefix
// this network imports is taken from a border gateway of that peering, and
// a packet for a prefix this network imports from a network this gateway
// also runs crosses to it. A batch of the topic gets neither: topic
// traffic does not cross a border.
func (n *Network) deliverFrom(signer [33]byte, pkts [][]byte, from *flowtap.Link, onLink bool) {
	now := n.cfg.Now()
	tab := n.table()
	c := &n.Counters
	c.InPackets.Add(uint64(len(pkts)))
	var took, sz uint64
	// signs reports whether the signer may sign for a source: its own
	// grant, or on a link what it carried in as a border.
	// A source outside the network is taken only on a link, and only from
	// the network's Internet border (fwd internet.go).
	signs := func(src netip.Addr) bool {
		return tab.Granted(signer, src, now) || (onLink && (tab.Carries(signer, src, now) || tab.Internet(signer, src, now)))
	}
	for _, p := range pkts {
		in, err := packet.Parse(p)
		switch {
		case err != nil:
			c.InMalformed.Add(1)
		case in.Version != 6:
			c.InNotIPv6.Add(1)
		case len(p) > int(n.mtu.Load()):
			c.InOversize.Add(1)
		case in.SourceRouted:
			c.InSourceRouted.Add(1)
		case in.Src.IsMulticast() || !carried(in.Src) || !signs(in.Src):
			c.InSource.Add(1)
		case n.cfg.Certified && tab.Granted(signer, in.Src, now) && !n.certifiedBy(signer, in.Src):
			c.InNotCertified.Add(1)
			n.warnUncertified(signer, in.Src)
		case onLink && carried(in.Dst) && !in.Dst.IsMulticast() && tab.Internet(n.cfg.Identity, in.Dst, now):
			// At the Internet border: a member's packet for an address
			// outside the network goes out through the site.
			took++
			sz += uint64(len(p))
			c.InInternet.Add(1)
			if err := n.cfg.Device.Emit(p); err != nil {
				c.InEmitErrors.Add(1)
			} else {
				c.InDelivered.Add(1)
			}
		case !carried(in.Dst) || (!in.Dst.IsMulticast() && !tab.Granted(n.cfg.Identity, in.Dst, now)):
			// Only an address the network carries, off a link, may cross.
			if carried(in.Dst) && onLink {
				if o := n.peerFor(in.Dst); o != nil {
					if n.cross(o, signer, p, in, now, false) {
						took++
						sz += uint64(len(p))
					}
					break
				}
			}
			c.InNotOurs.Add(1)
		default:
			took++
			sz += uint64(len(p))
			if err := n.cfg.Device.Emit(p); err != nil {
				c.InEmitErrors.Add(1)
			} else {
				c.InDelivered.Add(1)
			}
		}
	}
	n.cfg.Meter.Add(from, sz, took)
}

// egress reads the device until it closes or ctx ends.
func (n *Network) egress(ctx context.Context) {
	if c, ok := n.cfg.Device.(io.Closer); ok {
		// The routes point at the device: they go first, while it is there.
		stop := context.AfterFunc(ctx, func() { defer n.guard(); n.unroute(); _ = c.Close() })
		defer stop()
	}
	buf := make([]byte, 1<<16)
	for ctx.Err() == nil {
		k, err := n.cfg.Device.Read(buf)
		if err != nil {
			if ctx.Err() == nil {
				n.fail(fmt.Errorf("site: the device: %w", err))
			}
			return
		}
		n.Out(bytes.Clone(buf[:k]))
	}
}

func (n *Network) tooBigAllowed(now time.Time) bool {
	n.icmpMu.Lock()
	defer n.icmpMu.Unlock()
	n.icmpTokens = min(tooBigPerSecond, n.icmpTokens+now.Sub(n.icmpAt).Seconds()*tooBigPerSecond)
	n.icmpAt = now
	if n.icmpTokens < 1 {
		return false
	}
	n.icmpTokens--
	return true
}

// Out takes one packet from the site. pkt is kept.
func (n *Network) Out(pkt []byte) {
	now := n.cfg.Now()
	// One view for the whole packet: the table and the links it names.
	v := n.view.Load()
	c := &n.Counters
	c.OutPackets.Add(1)
	in, err := packet.Parse(pkt)
	switch {
	case err != nil:
		c.OutMalformed.Add(1)
		return
	case in.Version != 6:
		c.OutNotIPv6.Add(1)
		return
	case in.Src.IsMulticast() || !carried(in.Src) || !carried(in.Dst):
		c.OutScope.Add(1)
		return
	case !v.table.Granted(n.cfg.Identity, in.Src, now) && (!v.table.Internet(n.cfg.Identity, in.Src, now) ||
		!v.table.InSpace(in.Dst)):
		// The loop rule's other half: the gateway signs only for sources
		// inside its own grant, whatever the site routed to it. The
		// Internet border also signs for sources outside the network,
		// and only for a destination inside the network's declared space
		// (never a group, which no space holds): the Internet's packets
		// never go to the topic, to a peer, or back out.
		c.OutSource.Add(1)
		return
	case in.SourceRouted:
		c.OutSourceRouted.Add(1)
		return
	case len(pkt) > int(n.mtu.Load()):
		ans, ok := fwd.TooBig(pkt, in, int(n.mtu.Load()), n.cfg.Address)
		if ok && n.tooBigAllowed(now) && n.cfg.Device.Emit(ans) == nil {
			c.OutTooBig.Add(1)
		} else {
			c.OutTooBigQuiet.Add(1)
		}
		return
	}
	if !v.table.Granted(n.cfg.Identity, in.Src, now) {
		// Past every check above: an Internet source the border signs for.
		c.OutInternet.Add(1)
	}
	if o := n.peerFor(in.Dst); o != nil {
		// For a prefix this network imports from a network this gateway
		// also runs: the site's own packet crosses here.
		n.cross(o, n.cfg.Identity, pkt, in, now, true)
		return
	}
	n.forward(v, pkt, in, now)
}

// forward queues a packet that may be sent for the gateway the table
// names, or for the topic. pkt is kept.
func (n *Network) forward(v *view, pkt []byte, in packet.Info, now time.Time) {
	c := &n.Counters
	gw, verdict := v.table.Next(in.Dst, v.table.FlowHash(in), now, func(k [33]byte) bool {
		p := v.peers[k]
		return p != nil && p.up()
	})
	var q chan []byte
	switch verdict {
	case fwd.Unicast:
		q = v.peers[gw].q
	case fwd.Topic:
		if q = n.topicQ; q == nil {
			c.OutNoRoute.Add(1)
			return
		}
	case fwd.Local:
		c.OutLocal.Add(1)
		return
	default:
		c.OutNoPath.Add(1)
		return
	}
	select {
	case q <- pkt:
	default:
		c.OutQueueFull.Add(1)
	}
}
