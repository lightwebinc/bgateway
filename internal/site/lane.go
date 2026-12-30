package site

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"
)

// feed is one delivery connection: where it came from and when it last
// brought a record, in unix nanoseconds.
type feed struct {
	src  netip.Prefix
	last atomic.Int64
}

// feeds are the connections of one delivery listener.
type feeds struct {
	mu      sync.Mutex
	m       map[net.Conn]*feed
	max     int
	evicted *atomic.Uint64
}

// share is how many of the connections one source may hold: a quarter of
// them all, and at least 4.
func (f *feeds) share() int { return max(f.max/4, 4) }

func (f *feeds) len() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.m)
}

func (f *feeds) of(c net.Conn) *feed {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.m[c]
}

// admit counts a connection: at most share from one source and max in all.
// One more closes the one that has been silent longest, of its own
// source's when that is what is full.
func (f *feeds) admit(c net.Conn) func() {
	one := &feed{src: sourceOf(c)}
	one.last.Store(time.Now().UnixNano())
	f.mu.Lock()
	same := 0
	for _, o := range f.m {
		if o.src == one.src {
			same++
		}
	}
	if own := same >= f.share(); own || len(f.m) >= f.max {
		var idle net.Conn
		var since int64
		for k, o := range f.m {
			if own && o.src != one.src {
				continue
			}
			if t := o.last.Load(); idle == nil || t < since {
				idle, since = k, t
			}
		}
		_ = idle.Close()
		delete(f.m, idle)
		f.evicted.Add(1)
	}
	f.m[c] = one
	f.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			f.mu.Lock()
			delete(f.m, c)
			f.mu.Unlock()
		})
	}
}

// LaneCounters count what a shared delivery listener did.
type LaneCounters struct {
	Records      atomic.Uint64 // whole records read
	UnknownTopic atomic.Uint64 // records under a name no network here is carried under
	Stopped      atomic.Uint64 // records for a network that has stopped
	Framing      atomic.Uint64 // connections ended on a record that did not parse
	Evicted      atomic.Uint64 // connections closed to make room: the one silent longest
	Panics       atomic.Uint64 // faults while a connection was closed: recovered, and the listener reads on
}

// Lane is one delivery listener for several networks: a plane that brings
// every topic of a gateway down one connection. Each record goes to the
// network the plane carries under the name the record bears, and is then
// that network's alone: the network's own checker holds the signed record
// to the network, so the name only chooses who looks.
//
// The lane checks nothing itself and waits for no network: a record is put
// in its network's inbox (Bounds.Inbox) and the next one is read. A network
// that checks more slowly than its records come loses records of its own
// (in_queue_full), and holds up no other network's on the same connection.
type Lane struct {
	Counters LaneCounters
	feeds    feeds
	nets     map[[32]byte]*Network
}

// NewLane makes a lane for nets, each of which must take batches from its
// topic, under names no two share. maxConns bounds its connections as
// Plane.MaxConnections bounds a network's own; zero is DefaultDeliverConns.
func NewLane(maxConns int, nets ...*Network) (*Lane, error) {
	if maxConns <= 0 {
		maxConns = DefaultDeliverConns
	}
	l := &Lane{nets: map[[32]byte]*Network{}}
	l.feeds = feeds{m: map[net.Conn]*feed{}, max: maxConns, evicted: &l.Counters.Evicted}
	for _, n := range nets {
		if n.chk == nil && n.cfg.Control.Take == nil {
			return nil, errors.New("site: a network on a shared delivery listener takes nothing from its topic")
		}
		// A network is brought its topic's batches, its control topic's
		// records, or both, each under a name of its own.
		var names [][32]byte
		if n.chk != nil {
			names = append(names, n.carry)
		}
		if n.cfg.Control.Take != nil {
			names = append(names, n.control)
		}
		for _, name := range names {
			if _, ok := l.nets[name]; ok {
				return nil, fmt.Errorf("site: two networks on a shared delivery listener are carried under one name (%x)", name[:8])
			}
			l.nets[name] = n
		}
	}
	if len(l.nets) == 0 {
		return nil, errors.New("site: a shared delivery listener with no network")
	}
	return l, nil
}

// guard, deferred where the lane closes a connection, keeps a
// panic there from ending the process. The lane works for no one network,
// so none is stopped: the fault is counted.
func (l *Lane) guard() {
	if r := recover(); r != nil {
		l.Counters.Panics.Add(1)
	}
}

// Serve takes delivery records from ln until ctx ends, and closes ln.
func (l *Lane) Serve(ctx context.Context, ln net.Listener) {
	stop := context.AfterFunc(ctx, func() { _ = ln.Close() })
	defer stop()
	accept(ctx, ln, l.guard, l.feeds.admit, func(c net.Conn, _ func()) {
		readRecords(ctx, c, l.feeds.of(c), &l.Counters.Framing, func(rec []byte) { l.take(ctx, rec) })
	})
}

// inboxWait is how long a record waits for room in its network's line
// before it is dropped (in_queue_full), and stuckFor how long after such a
// drop the network's records are dropped at once when the line is full.
// While a record waits its connection is not read, so the sender's TCP is
// held back: a carrier that writes at once what a cut held back loses
// nothing to a line that is only busy. A network whose line stays full is
// stuck, and holds a connection it shares with others back for one wait
// in stuckFor at most. Variables for the tests.
var (
	inboxWait = 250 * time.Millisecond
	stuckFor  = 5 * time.Second
)

// take hands one whole record to its network.
func (l *Lane) take(ctx context.Context, rec []byte) {
	l.Counters.Records.Add(1)
	var id [32]byte
	copy(id[:], rec) // a record read whole begins with the name
	n := l.nets[id]
	if n == nil {
		l.Counters.UnknownTopic.Add(1)
		return
	}
	// A fault while a record is handed to one network stops that network
	// and not the listener: the others' records are read on.
	if n.dead.Load() {
		l.Counters.Stopped.Add(1)
		return
	}
	defer n.guard()
	n.life.RLock()
	defer n.life.RUnlock()
	if n.ended {
		l.Counters.Stopped.Add(1)
		return
	}
	n.Counters.TopicRecords.Add(1)
	// A record of the control topic waits in a line of its own, so that
	// the network's batches cannot crowd its records out.
	q := n.inbox
	if n.inboxCtl != nil && id == n.control {
		q = n.inboxCtl
	}
	select {
	case q <- rec:
		return
	default:
	}
	if time.Now().UnixNano() < n.stuck.Load() {
		n.Counters.InQueueFull.Add(1)
		return
	}
	n.Counters.InQueueWaits.Add(1)
	t := time.NewTimer(inboxWait)
	defer t.Stop()
	select {
	case q <- rec:
	case <-t.C:
		n.Counters.InQueueFull.Add(1)
		n.stuck.Store(time.Now().Add(stuckFor).UnixNano())
	case <-ctx.Done():
	}
}

// Snapshot is the lane's counters by name, and the connections it holds
// now (deliver_conns).
func (l *Lane) Snapshot() map[string]uint64 {
	out := map[string]uint64{}
	add(out, "deliver_", &l.Counters)
	out["deliver_conns"] = uint64(l.feeds.len()) //nolint:gosec // a count
	return out
}
