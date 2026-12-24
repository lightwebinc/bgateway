// Package announce tells the multicast network which topics this gateway
// wants: its networks' data topics and control topics, as signed topic
// interest (BRC-223, signed mode).
//
// The protocol is shard-common's interest client and the signature
// bcommon's interestsig; nothing of either is done here. This package
// keeps the interest key, names the topics and runs the client on a UDP
// socket. The interest is withdrawn when the gateway stops, and a
// network's topics are withdrawn when that network stops.
package announce

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/lightwebinc/bcommon/interestsig"
	"github.com/lightwebinc/shard-common/interest"
	"github.com/lightwebinc/shard-common/objfmt"
)

// ErrConfig is a configuration that cannot be used.
var ErrConfig = errors.New("announce: bad configuration")

// MaxUpstreams bounds the hops announced to.
const MaxUpstreams = 8

// Config configures the gateway's interest.
type Config struct {
	// Upstreams are the hops the interest is sent to: an interest relay,
	// or the delivery edge. Every one is told every topic.
	Upstreams []netip.AddrPort
	// Bind is the local address the interest is sent from. The hop
	// answers it there. The zero value is any address and port.
	Bind netip.AddrPort
	// KeyFile holds the interest key: the private key as 64 hex
	// characters, readable by its owner only. A file that is not there is
	// made, with a new key.
	KeyFile string
	// DeliverTo, when set, is where the hop should send each topic's
	// delivery records: the gateway's own delivery listener, as the hop
	// reaches it.
	DeliverTo netip.AddrPort
	// Lifetime is the lifetime asked for; zero asks for the hop's own.
	Lifetime time.Duration
	// Label tells this sender apart from another on the same host.
	Label string
	// Logf, when set, is told what an operator would want to read. It is
	// never given the private key.
	Logf func(format string, args ...any)
}

// Announcer is the gateway's interest.
type Announcer struct {
	cfg    Config
	client *interest.Client
	ext    []byte
	pub    string

	mu     sync.Mutex
	names  map[interest.TopicID]string
	status map[interest.TopicID]interest.Status
}

// loadKey reads the interest key, or makes one when the file is not there.
// The mode is checked on the file opened, before the secret is read.
func loadKey(path string) (*ec.PrivateKey, error) {
	priv, err := readKey(path)
	if errors.Is(err, os.ErrNotExist) {
		return newKey(path)
	}
	return priv, err
}

// CheckKey reads the key file as New would and makes nothing: found is
// false, with no error, when there is no file yet (New makes it). The key
// is not returned.
func CheckKey(path string) (found bool, err error) {
	if _, err := readKey(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// readKey reads a key file: for its owner only, one private key in hex.
func readKey(path string) (*ec.PrivateKey, error) {
	f, err := os.Open(path) //nolint:gosec // the operator's own file
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if fi.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("%s is readable by others (mode %v); chmod 600 it", path, fi.Mode().Perm())
	}
	b, err := io.ReadAll(io.LimitReader(f, 4096))
	if err != nil {
		return nil, err
	}
	raw, err := hex.DecodeString(strings.TrimSpace(string(b)))
	// A private key is a scalar in [1, N-1].
	if k := new(big.Int).SetBytes(raw); err == nil && (k.Sign() == 0 || k.Cmp(ec.S256().N) >= 0) {
		err = errors.New("not a private key")
	}
	if err != nil || len(raw) != 32 {
		return nil, fmt.Errorf("%s: want a 32-byte private key in hex", path)
	}
	priv, _ := ec.PrivateKeyFromBytes(raw)
	return priv, nil
}

// newKey makes a key and writes it at path, for its owner only. It never
// writes over a file.
func newKey(path string) (*ec.PrivateKey, error) {
	var raw [32]byte
	for {
		if _, err := rand.Read(raw[:]); err != nil {
			return nil, err
		}
		if k := new(big.Int).SetBytes(raw[:]); k.Sign() != 0 && k.Cmp(ec.S256().N) < 0 {
			break
		}
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600) //nolint:gosec // the operator's own file
	if err != nil {
		return nil, err
	}
	_, err = f.WriteString(hex.EncodeToString(raw[:]) + "\n")
	if serr := f.Sync(); err == nil {
		err = serr
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return nil, err
	}
	priv, _ := ec.PrivateKeyFromBytes(raw[:])
	return priv, nil
}

// New makes the gateway's interest. It sends nothing: Run does.
func New(cfg Config) (*Announcer, error) {
	switch {
	case len(cfg.Upstreams) == 0 || len(cfg.Upstreams) > MaxUpstreams:
		return nil, fmt.Errorf("%w: %d upstreams, not 1 to %d", ErrConfig, len(cfg.Upstreams), MaxUpstreams)
	case cfg.KeyFile == "":
		return nil, fmt.Errorf("%w: no key file: the interest is signed", ErrConfig)
	case cfg.Lifetime < 0 || cfg.Lifetime > 24*time.Hour:
		return nil, fmt.Errorf("%w: a lifetime outside 0 to 24h", ErrConfig)
	}
	once := map[netip.AddrPort]bool{}
	for _, u := range cfg.Upstreams {
		if !u.IsValid() || u.Port() == 0 || once[u] {
			return nil, fmt.Errorf("%w: an upstream is no address and port, or is named twice", ErrConfig)
		}
		once[u] = true
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	a := &Announcer{cfg: cfg, names: map[interest.TopicID]string{}, status: map[interest.TopicID]interest.Status{}}
	if cfg.DeliverTo.IsValid() {
		if cfg.DeliverTo.Port() == 0 || cfg.DeliverTo.Addr().Zone() != "" || cfg.DeliverTo.Addr().IsUnspecified() {
			return nil, fmt.Errorf("%w: the delivery address needs an address the hop routes to, with no zone, and a port", ErrConfig)
		}
		d := interest.Delivery{Kind: interest.DeliverUnicast, Encoding: interest.EncodeRecords, Addr: cfg.DeliverTo.Addr(), Port: cfg.DeliverTo.Port()}
		v, err := d.AppendValue(nil)
		if err != nil {
			return nil, fmt.Errorf("%w: the delivery address: %w", ErrConfig, err)
		}
		a.ext = interest.AppendTLV(nil, interest.ExtDelivery, v)
	}
	key, err := loadKey(cfg.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("announce: the interest key: %w", err)
	}
	a.pub = hex.EncodeToString(key.PubKey().Compressed())
	a.client = interest.NewClient(interest.ClientConfig{
		SenderID:  interest.NewSenderID("bgw-site " + cfg.Label),
		Upstreams: cfg.Upstreams,
		Lifetime:  uint32(cfg.Lifetime / time.Second), //nolint:gosec // bounded above
		OnStatus:  a.onStatus,
		Sign:      interestsig.Signer(key),
	})
	return a, nil
}

// Key is the interest key's public half in hex: what the hop's operator
// lists for this gateway.
func (a *Announcer) Key() string { return a.pub }

// onStatus logs a topic's outcome when it changes.
func (a *Announcer) onStatus(t interest.TopicID, s interest.Status) {
	a.mu.Lock()
	name, held := a.names[t]
	was := a.status[t]
	if held {
		a.status[t] = s
	}
	a.mu.Unlock()
	if !held || was == s {
		return
	}
	if s == interest.StatusOK {
		a.cfg.Logf("interest: %s is held by the hop above", name)
		return
	}
	a.cfg.Logf("interest: %s IS NOT SERVED: %v", name, s)
}

// Add announces interest in the topics named, as the plane carries them.
func (a *Announcer) Add(names ...string) {
	for _, n := range names {
		id := interest.TopicID(objfmt.TopicID(n))
		a.mu.Lock()
		a.names[id], a.status[id] = n, interest.StatusPending
		a.mu.Unlock()
		a.client.Set(id, a.ext)
	}
}

// Remove withdraws interest in the topics named.
func (a *Announcer) Remove(names ...string) {
	for _, n := range names {
		id := interest.TopicID(objfmt.TopicID(n))
		a.mu.Lock()
		delete(a.names, id)
		delete(a.status, id)
		a.mu.Unlock()
		a.client.Remove(id)
	}
}

// Wanted is how many topics are announced.
func (a *Announcer) Wanted() int { return a.client.Wanted() }

// Run announces until ctx ends, and then withdraws everything with one
// datagram to each hop. A socket that fails is opened again after a wait.
func (a *Announcer) Run(ctx context.Context) {
	wait := time.Second
	for {
		start := time.Now()
		err := a.serve(ctx)
		if ctx.Err() != nil {
			return
		}
		if time.Since(start) > time.Minute {
			wait = time.Second
		}
		a.cfg.Logf("interest: THE SOCKET FAILED, tried again in %s: %v. The hop keeps what was announced until its lifetime runs out", wait, err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		wait = min(2*wait, 30*time.Second)
	}
}

func (a *Announcer) serve(ctx context.Context) error {
	var bind *net.UDPAddr
	if a.cfg.Bind.IsValid() {
		bind = net.UDPAddrFromAddrPort(a.cfg.Bind)
	}
	conn, err := net.ListenUDP("udp", bind)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	return interest.RunClient(ctx, conn, a.client, interest.RunOptions{WithdrawOnExit: true})
}
