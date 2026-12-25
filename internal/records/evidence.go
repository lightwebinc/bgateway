package records

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"time"

	"github.com/lightwebinc/bvpc/evidence"
	"github.com/lightwebinc/bvpc/vrec"
)

// How long a verdict on a grant's evidence is used. An acceptance is used
// for EvidenceTTL (Config) from when the validators made it, a refusal for
// evidence.DefaultRefusedTTL. A validator that does not answer is asked
// again every EvidenceRetry; an acceptance it finds in force stands for
// EvidenceGrace past its TTL, and then the grant is refused.
const (
	DefaultEvidenceTTL   = evidence.DefaultTTL
	DefaultEvidenceGrace = time.Minute
	EvidenceRetry        = 5 * time.Second
)

// verdict is what the checker said of one grant's evidence: err, asked
// again at until. accepted is when the validators made the acceptance in
// force (zero: none), which stands up to accepted plus the TTL and grace
// whatever is asked since.
type verdict struct {
	err      error
	until    time.Time
	accepted time.Time
}

// evKey names a grant's evidence: one member, one sequence, one network
// hold one record, so the evidence bytes under them do not change.
func evKey(g *vrec.Grant) [32]byte {
	h := sha256.New()
	h.Write(g.Network[:])
	h.Write(g.Member[:])
	h.Write(binary.BigEndian.AppendUint64(nil, g.Sequence))
	h.Write([]byte{g.Evidence})
	h.Write(g.EvidenceData)
	var k [32]byte
	h.Sum(k[:0])
	return k
}

func (s *Source) evTTL() time.Duration {
	if s.cfg.EvidenceTTL > 0 {
		return s.cfg.EvidenceTTL
	}
	return DefaultEvidenceTTL
}

// EvidenceTTL is how long an acceptance is used before the validators are
// asked again.
func (s *Source) EvidenceTTL() time.Duration { return s.evTTL() }

// EvidenceGrace is how long an acceptance stands past its TTL while the
// validators do not answer.
func (s *Source) EvidenceGrace() time.Duration { return s.evGrace() }

func (s *Source) evGrace() time.Duration {
	if s.cfg.EvidenceGrace > 0 {
		return s.cfg.EvidenceGrace
	}
	return DefaultEvidenceGrace
}

// closes is when an acceptance made at accepted stops standing.
func (s *Source) closes(accepted time.Time) time.Time {
	return accepted.Add(s.evTTL() + s.evGrace())
}

// memo is the verifier vrec's checks are given: it answers from the
// verdicts held and never calls a validator, so nothing waits for one
// while mu is held. A grant with no verdict yet is refused for now
// (temporary), and Run is told to ask. An acceptance past its TTL and
// grace is refused for now, whatever the asking. The caller holds mu.
type memo struct{ s *Source }

var (
	errUnchecked = &evidence.Refusal{Reason: evidence.ReasonValidatorDown, Err: errors.New("not checked yet")}
	errLapsed    = &evidence.Refusal{Reason: evidence.ReasonValidatorDown, Err: errors.New("no fresh acceptance within the TTL and grace")}
)

func (m memo) VerifyGrant(g *vrec.Grant, now time.Time) error {
	v, ok := m.s.verdicts[evKey(g)]
	if !ok {
		m.s.unasked = true
		m.s.evMiss.Store(true)
		m.s.nudge()
		return errUnchecked
	}
	if v.err == nil && !now.Before(m.s.closes(v.accepted)) {
		return errLapsed
	}
	return v.err
}

// verifier is what the state is given: the memo when a checker is
// configured, and none otherwise (every grant by kind 2 or 3 refused).
func (s *Source) verifier() vrec.GrantVerifier {
	if s.cfg.Evidence == nil {
		return nil
	}
	return memo{s}
}

// grantChecker is a checker that says when its verdict was made, and
// takes none older than maxAge from its own cache (bvpc evidence.Checker).
type grantChecker interface {
	CheckGrant(ctx context.Context, g *vrec.Grant, now time.Time, maxAge time.Duration) (time.Time, error)
}

// settle asks the checker about every grant by evidence kind 2 or 3 held
// whose verdict is missing or due, with mu not held, and keeps the
// answers. Each grant is asked once; one settle runs at a time, and a
// caller that finds one under way returns at once. It reports whether a
// verdict changed what is in force.
func (s *Source) settle(ctx context.Context) bool {
	if s.cfg.Evidence == nil || !s.settling.TryLock() {
		return false
	}
	defer s.settling.Unlock()
	s.mu.Lock()
	now := s.cfg.Now()
	todo := map[[32]byte]*vrec.Grant{}
	for _, g := range s.grants {
		if g.Evidence == vrec.EvidenceGrant {
			continue
		}
		k := evKey(g)
		if v, ok := s.verdicts[k]; !ok || !now.Before(v.until) {
			todo[k] = g
		}
	}
	s.mu.Unlock()
	if len(todo) == 0 {
		return false
	}
	ttl := s.evTTL()
	type answer struct {
		err error
		at  time.Time
	}
	got := make(map[[32]byte]answer, len(todo))
	for k, g := range todo {
		at, err := now, error(nil)
		if gc, ok := s.cfg.Evidence.(grantChecker); ok {
			at, err = gc.CheckGrant(ctx, g, now, ttl)
		} else {
			err = s.cfg.Evidence.VerifyGrant(g, now)
		}
		if err != nil && isTemporary(err) {
			s.cfg.Logf("records: evidence of the grant to %x not checked: %v", g.Member[:8], err)
		}
		got[k] = answer{err, at}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now = s.cfg.Now()
	changed := false
	for k, a := range got {
		old, had := s.verdicts[k]
		var v verdict
		switch {
		case a.err == nil:
			// A verdict joined from a check under way may be older than
			// asked for: past its TTL already, it is asked again after
			// EvidenceRetry, never at once.
			v = verdict{until: a.at.Add(ttl), accepted: a.at}
			if !now.Before(v.until) {
				v.until = now.Add(EvidenceRetry)
			}
		case isTemporary(a.err) && had && !old.accepted.IsZero() && now.Before(s.closes(old.accepted)):
			// The validator did not answer: the acceptance in force
			// stands for its grace, asked again every EvidenceRetry.
			v = verdict{until: minTime(now.Add(EvidenceRetry), s.closes(old.accepted)), accepted: old.accepted}
		case isTemporary(a.err):
			v = verdict{err: a.err, until: now.Add(EvidenceRetry)}
		default:
			v = verdict{err: a.err, until: a.at.Add(evidence.DefaultRefusedTTL)}
		}
		if !had || (old.err == nil) != (v.err == nil) || evidence.Reason(old.err) != evidence.Reason(v.err) {
			changed = true
		}
		s.verdicts[k] = v
	}
	if !changed {
		s.dueVerdicts(now)
	}
	return changed
}

func minTime(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

func isTemporary(err error) bool {
	var t interface{ Temporary() bool }
	return errors.As(err, &t) && t.Temporary()
}

// pruneVerdicts drops the verdicts of grants no longer held, and sets
// when evidence is next due. The caller holds mu.
func (s *Source) pruneVerdicts() {
	held := map[[32]byte]bool{}
	for _, g := range s.grants {
		if g.Evidence != vrec.EvidenceGrant {
			held[evKey(g)] = true
		}
	}
	for k := range s.verdicts {
		if !held[k] {
			delete(s.verdicts, k)
		}
	}
	s.dueVerdicts(s.cfg.Now())
}

// dueVerdicts sets evDue: the soonest time a verdict is to be asked again,
// or an acceptance stops standing. A verdict already due while a settle
// is under way counts only by its acceptance's end, so Run does not spin.
// The caller holds mu.
func (s *Source) dueVerdicts(now time.Time) {
	var due time.Time
	soon := func(t time.Time) {
		if due.IsZero() || t.Before(due) {
			due = t
		}
	}
	for _, v := range s.verdicts {
		if now.Before(v.until) {
			soon(v.until)
		}
		if v.err == nil && now.Before(s.closes(v.accepted)) {
			soon(s.closes(v.accepted))
		}
	}
	if !due.Equal(s.evDue) {
		s.evDue = due
		s.nudge()
	}
}

// due reports whether a verdict is missing or due to be asked again. The
// caller holds mu.
func (s *Source) evidenceDue(now time.Time) bool {
	for _, v := range s.verdicts {
		if !now.Before(v.until) {
			return true
		}
	}
	return false
}

// settler is Run's asker: one settle at a time, on its own goroutine, so
// Run's housekeeping (expiry, writes, tables) never waits on a validator.
// A settle that changed a verdict builds a new table.
func (s *Source) settler(ctx context.Context, kick <-chan struct{}) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-kick:
			if s.settle(ctx) {
				s.Expire()
			}
		}
	}
}

// recheck is Run's part in evidence: when a check met a grant with no
// verdict, or a verdict is due, the settler is told; Run does not wait.
func (s *Source) recheck(kick chan<- struct{}) {
	if s.cfg.Evidence == nil {
		return
	}
	s.mu.Lock()
	due := s.evidenceDue(s.cfg.Now())
	s.mu.Unlock()
	if !s.evMiss.Swap(false) && !due {
		return
	}
	select {
	case kick <- struct{}{}:
	default:
	}
}
