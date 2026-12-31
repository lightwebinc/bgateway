package transit

import (
	"fmt"
	"sync"
	"time"

	"github.com/lightwebinc/bgateway/internal/link"
)

// The send cap: what a station sends one neighbor in a meter period.
//
// A neighbor's channel is billed for what the station sends it, though it
// did not ask for it. The cap bounds that bill: past it a carrier for the
// neighbor is refused before the origin's stamp is used, so it can come
// again in the next period. No one sender may use more than its share of
// the cap, so one that floods cannot lock the others out.
//
// Bytes are counted as the meter bills them: the origin carrier's, once
// sent. A carrier taken and not sent yet is held against the cap, whatever
// period it goes out in, and given back when it is not sent. So in every
// period what was sent and what is held together stay within the cap.

// Cap bounds what the station sends one neighbor in a period.
type Cap struct {
	// Bytes is the most in a period, over every sender.
	Bytes uint64
	// Share is the most any one sender may use of it, in percent, 1 to 100.
	Share uint64
}

// MaxCapBytes bounds Cap.Bytes: an integer JSON carries exactly.
const MaxCapBytes = 1<<53 - 1

// MinSenderShare is the least a sender's share may come to: room for one
// full batch, 64 packets of 1,500 bytes and more. A carrier larger than the
// share never crosses.
const MinSenderShare = 128 << 10

// Sender is the most one sender may use in a period, in bytes.
func (c Cap) Sender() uint64 { return c.Bytes * c.Share / 100 }

// Check reports whether c is a cap a station takes.
func (c Cap) Check() error {
	switch {
	case c.Bytes == 0 || c.Bytes > MaxCapBytes:
		return fmt.Errorf("%w: a send cap is 1 to %d bytes", link.ErrConfig, uint64(MaxCapBytes))
	case c.Share < 1 || c.Share > 100:
		return fmt.Errorf("%w: a sender's share of a send cap is 1 to 100 percent", link.ErrConfig)
	case c.Sender() < MinSenderShare:
		return fmt.Errorf("%w: a sender's share of the send cap comes to %d bytes, less than %d", link.ErrConfig, c.Sender(), MinSenderShare)
	}
	return nil
}

// use is what counts against a cap: sent in this period, and held.
type use struct{ sent, held uint64 }

func (u use) room(limit, n uint64) bool {
	used := u.sent + u.held
	return used <= limit && n <= limit-used
}

// capUse is one capped neighbor's use, in all and by sender.
type capUse struct {
	cap  Cap
	all  use
	from map[[33]byte]*use
}

// sendCaps are a station's caps by the neighbor sent to. A neighbor without
// one is not capped. The senders are the station's neighbors, so the use
// held is bounded by their number squared.
type sendCaps struct {
	period int64 // seconds
	now    func() time.Time

	mu  sync.Mutex
	cur int64 // the period now, counted from the unix epoch as the meter's
	m   map[[33]byte]*capUse
}

func newSendCaps(period time.Duration, now func() time.Time) *sendCaps {
	if now == nil {
		now = time.Now
	}
	return &sendCaps{period: int64(period / time.Second), now: now, m: map[[33]byte]*capUse{}}
}

func (c *sendCaps) set(to [33]byte, k Cap) {
	c.m[to] = &capUse{cap: k, from: map[[33]byte]*use{}}
}

// roll starts a new period when the clock is in one: what was sent is
// forgotten, what is held is not. Periods only move forward. The caller
// holds mu.
func (c *sendCaps) roll() {
	p := c.now().Unix() / c.period
	if p <= c.cur {
		return
	}
	c.cur = p
	for _, u := range c.m {
		u.all.sent = 0
		for _, f := range u.from {
			f.sent = 0
		}
	}
}

// hold takes n bytes from from against to's cap, when both the cap and
// from's share have room.
func (c *sendCaps) hold(from, to [33]byte, n uint64) bool {
	if c == nil || c.m[to] == nil {
		return true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.roll()
	u := c.m[to]
	f := u.from[from]
	if f == nil {
		f = &use{}
		u.from[from] = f
	}
	if !u.all.room(u.cap.Bytes, n) || !f.room(u.cap.Sender(), n) {
		return false
	}
	u.all.held += n
	f.held += n
	return true
}

// settle ends a hold: the bytes were sent, in the period it is now, or
// they were not and are given back.
func (c *sendCaps) settle(from, to [33]byte, n uint64, sent bool) {
	if c == nil || c.m[to] == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.roll()
	u := c.m[to]
	f := u.from[from]
	u.all.held -= n
	f.held -= n
	if sent {
		u.all.sent += n
		f.sent += n
	}
}
