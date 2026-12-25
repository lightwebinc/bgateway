package seal

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"sync/atomic"

	bguard "github.com/lightwebinc/bcommon/guard"
)

// Suite 2 seals a network's topic traffic (docs/topic-sealing.md). A sender
// draws a fresh random hand secret for every period and gives it to each
// member over the sealed link with that member. Sender and member derive the
// period's key from it, bound to the sender, the network, the sender's run
// and the period. A member's key opens and cannot seal.

// SuiteTopic is the suite number of topic sealing.
const SuiteTopic byte = 2

// TopicLabel opens the info of the period key's derivation.
const TopicLabel = "ip gateway topic seal v1"

// Sizes of suite 2.
const (
	// RunIDLen is the length of a run id.
	RunIDLen = 16
	// TopicKeyRefLen is the length of a suite 2 key reference: the run id,
	// then the period number.
	TopicKeyRefLen = RunIDLen + 4
	// HandLen is the length of a hand secret.
	HandLen = 32
	// MaxBlocks is the most 16-byte blocks sealed under one period key.
	MaxBlocks = 1 << 48
)

// Errors of suite 2.
var (
	// ErrSeq is a seq count that wrapped: nothing was sealed, and the
	// sender is to be replaced.
	ErrSeq = errors.New("seal: the seq count wrapped")
	// ErrSpent is a period key that has sealed all it may: nothing was
	// sealed, and the sender is to be replaced.
	ErrSpent = errors.New("seal: the period key is spent")
	// ErrPeriod is a run that has no further period.
	ErrPeriod = errors.New("seal: the run has no further period")
	// ErrGone is a sender that was destroyed.
	ErrGone = errors.New("seal: the sender was destroyed")
)

// TopicNames is everything that names the traffic a period key is for.
type TopicNames struct {
	// Publisher is the sender's identity key and Network the network's
	// TopicID, as the batch record carries them.
	Publisher [33]byte
	Network   [32]byte
	// Run is the sender's run id and Period the period, 1 or more.
	Run    [RunIDLen]byte
	Period uint32
}

// KeyRef is the key reference of a record sealed for these names.
func (n TopicNames) KeyRef() []byte {
	return binary.BigEndian.AppendUint32(append(make([]byte, 0, TopicKeyRefLen), n.Run[:]...), n.Period)
}

// topicKey derives a period's key from its hand secret:
// HKDF-Expand(hand, label | suite | publisher | network | run | period).
// It returns the cipher under the key and the key's mark, its SHA-256: two
// keys are told apart by their marks, and the key's own bytes are
// overwritten before it returns.
func topicKey(hand *[HandLen]byte, n TopicNames) (mark [32]byte, aead cipher.AEAD, err error) {
	var key [32]byte
	defer clear(key[:])
	if n.Period == 0 {
		return mark, nil, fmt.Errorf("%w: period zero", ErrKey)
	}
	if _, err := bguard.ParsePubKey(n.Publisher[:]); err != nil {
		return mark, nil, fmt.Errorf("%w: %v", ErrKey, err)
	}
	info := make([]byte, 0, len(TopicLabel)+1+33+32+TopicKeyRefLen)
	info = append(info, TopicLabel...)
	info = append(info, SuiteTopic)
	info = append(info, n.Publisher[:]...)
	info = append(info, n.Network[:]...)
	info = append(info, n.KeyRef()...)
	okm, err := hkdf.Expand(sha256.New, hand[:], string(info), 32)
	if err != nil {
		return mark, nil, fmt.Errorf("seal: expand: %w", err)
	}
	copy(key[:], okm)
	clear(okm)
	block, err := aes.NewCipher(key[:])
	if err == nil {
		aead, err = cipher.NewGCM(block)
	}
	if err != nil {
		return mark, nil, fmt.Errorf("seal: cipher: %w", err)
	}
	return sha256.Sum256(key[:]), aead, nil
}

// TopicKey is a period key as a member holds it: it opens, and has no way
// to seal. It is not safe for use while Forget runs.
type TopicKey struct {
	mark [32]byte // SHA-256 of the key: what Equal compares
	aead cipher.AEAD
}

// OpenOnly derives the key a handover gives: hand is the secret handed, and
// n names the sender as the carrier's signature proved it. The caller
// clears hand.
func OpenOnly(hand *[HandLen]byte, n TopicNames) (*TopicKey, error) {
	mark, aead, err := topicKey(hand, n)
	if err != nil {
		return nil, err
	}
	return &TopicKey{mark: mark, aead: aead}, nil
}

// Open returns the body, or ErrOpen.
func (k *TopicKey) Open(seq uint64, aad, sealed []byte) ([]byte, error) {
	if k == nil || k.aead == nil {
		return nil, fmt.Errorf("%w: the key was forgotten", ErrOpen)
	}
	b, err := k.aead.Open(nil, nonce(seq), sealed, aad)
	if err != nil {
		return nil, ErrOpen
	}
	return b, nil
}

// Equal reports whether two keys are the same key.
func (k *TopicKey) Equal(o *TopicKey) bool {
	return k != nil && o != nil && k.aead != nil && o.aead != nil && subtle.ConstantTimeCompare(k.mark[:], o.mark[:]) == 1
}

// Forget makes the key unusable. The key's bytes live in the cipher alone,
// and that copy is left to the collector: Go gives no way to clear it.
func (k *TopicKey) Forget() {
	if k != nil {
		clear(k.mark[:])
		k.aead = nil
	}
}

// sending is one period at the sender.
type sending struct {
	period uint32
	hand   [HandLen]byte
	mark   [32]byte
	aead   cipher.AEAD
	blocks uint64
}

func (p *sending) destroy() {
	if p != nil {
		clear(p.hand[:])
		clear(p.mark[:])
		p.aead = nil
	}
}

// TopicSender is one run of one sender on one network: the period it seals
// under now and, once prepared, the next. It draws every seq it seals with
// from the count it was made with, so no caller can pass one twice. It is
// safe for concurrent use.
type TopicSender struct {
	mu        sync.Mutex
	seq       *atomic.Uint64
	rnd       io.Reader
	limit     uint64
	publisher [33]byte
	network   [32]byte
	run       [RunIDLen]byte
	cur, next *sending
	gone      bool
}

// NewTopicSender starts a run: a random run id and the secret of period 1.
// seq is the one count that numbers every batch of this gateway on the
// network, links included; a sender is not made without it.
func NewTopicSender(publisher [33]byte, network [32]byte, seq *atomic.Uint64) (*TopicSender, error) {
	return newTopicSender(publisher, network, seq, rand.Reader)
}

func newTopicSender(publisher [33]byte, network [32]byte, seq *atomic.Uint64, rnd io.Reader) (*TopicSender, error) {
	if seq == nil {
		return nil, fmt.Errorf("%w: a topic sender needs the network's one seq count", ErrKey)
	}
	if _, err := bguard.ParsePubKey(publisher[:]); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrKey, err)
	}
	s := &TopicSender{seq: seq, rnd: rnd, limit: MaxBlocks, publisher: publisher, network: network}
	if _, err := io.ReadFull(rnd, s.run[:]); err != nil {
		return nil, fmt.Errorf("seal: run id: %w", err)
	}
	var err error
	if s.cur, err = s.draw(1); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *TopicSender) names(period uint32) TopicNames {
	return TopicNames{Publisher: s.publisher, Network: s.network, Run: s.run, Period: period}
}

// draw makes a period: a fresh hand secret and its key.
func (s *TopicSender) draw(period uint32) (*sending, error) {
	p := &sending{period: period}
	if _, err := io.ReadFull(s.rnd, p.hand[:]); err != nil {
		return nil, fmt.Errorf("seal: hand secret: %w", err)
	}
	var err error
	if p.mark, p.aead, err = topicKey(&p.hand, s.names(period)); err != nil {
		p.destroy()
		return nil, err
	}
	return p, nil
}

// Run is the run id.
func (s *TopicSender) Run() [RunIDLen]byte { return s.run }

// Current is the period sealed under now. Its hand secret, for a handover,
// is written into hand when that is not nil: the one copy made, which the
// caller owns and clears.
func (s *TopicSender) Current(hand *[HandLen]byte) (period uint32, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.gone {
		return 0, false
	}
	if hand != nil {
		*hand = s.cur.hand
	}
	return s.cur.period, true
}

// Next is the prepared next period and its hand secret, if there is one.
func (s *TopicSender) Next(hand *[HandLen]byte) (period uint32, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.gone || s.next == nil {
		return 0, false
	}
	if hand != nil {
		*hand = s.next.hand
	}
	return s.next.period, true
}

// Prepare draws the next period's secret, once.
func (s *TopicSender) Prepare() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.prepare()
}

func (s *TopicSender) prepare() error {
	switch {
	case s.gone:
		return ErrGone
	case s.next != nil:
		return nil
	case s.cur.period == math.MaxUint32:
		return ErrPeriod
	}
	p, err := s.draw(s.cur.period + 1)
	if err != nil {
		return err
	}
	s.next = p
	return nil
}

// Step begins the next period and destroys the one before.
func (s *TopicSender) Step() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.prepare(); err != nil {
		return err
	}
	s.cur.destroy()
	s.cur, s.next = s.next, nil
	return nil
}

// Seal seals plain as the body of a record of payloadType under the current
// period's key. It draws the record's seq from the sender's count and
// returns it with the key reference: that seq is the nonce, and is used up
// whatever becomes of the record. On ErrSeq or ErrSpent nothing was sealed
// and the sender must be replaced.
func (s *TopicSender) Seal(magic string, payloadType byte, plain []byte) (seq uint64, keyRef, sealed []byte, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.gone {
		return 0, nil, nil, ErrGone
	}
	blocks := (uint64(len(plain)) + 15) / 16
	if blocks > s.limit || s.cur.blocks > s.limit-blocks {
		return 0, nil, nil, ErrSpent
	}
	if seq = s.seq.Add(1); seq == 0 {
		return 0, nil, nil, ErrSeq
	}
	s.cur.blocks += blocks
	keyRef = s.names(s.cur.period).KeyRef()
	aad := AAD(magic, s.publisher, s.network, payloadType, SuiteTopic, keyRef)
	return seq, keyRef, s.cur.aead.Seal(nil, nonce(seq), plain, aad), nil
}

// Destroy overwrites every secret the sender holds.
func (s *TopicSender) Destroy() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cur.destroy()
	s.next.destroy()
	s.next, s.gone = nil, true
}
