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

// How long a verdict on a grant's evidence is used before it is asked
// again: an acceptance for EvidenceTTL (Config), a refusal for
// evidence.DefaultRefusedTTL, a validator that did not answer for
// EvidenceDownTTL.
const (
	DefaultEvidenceTTL = evidence.DefaultTTL
	EvidenceDownTTL    = 5 * time.Second
)

// verdict is what the checker said of one grant's evidence, and until when
// it is used before the checker is asked again. A verdict past its time is
// still used until the new one is in: a grant does not drop out of the
// table while its evidence is asked about again.
type verdict struct {
	err   error
	until time.Time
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

// memo is the verifier vrec's checks are given: it answers from the
// verdicts held and never calls a validator, so nothing waits for one
// while mu is held. A grant with no verdict yet is refused for now
// (temporary), and Run is told to ask (settle). The caller holds mu.
type memo struct{ s *Source }

var errUnchecked = &evidence.Refusal{Reason: evidence.ReasonValidatorDown, Err: errors.New("not checked yet")}

func (m memo) VerifyGrant(g *vrec.Grant, _ time.Time) error {
	if v, ok := m.s.verdicts[evKey(g)]; ok {
		return v.err
	}
	m.s.unasked = true
	m.s.evMiss.Store(true)
	m.s.nudge()
	return errUnchecked
}

// verifier is what the state is given: the memo when a checker is
// configured, and none otherwise (every grant by kind 2 or 3 refused).
func (s *Source) verifier() vrec.GrantVerifier {
	if s.cfg.Evidence == nil {
		return nil
	}
	return memo{s}
}

// settle asks the checker about every grant by evidence kind 2 or 3 held
// whose verdict is missing or past its time, with mu not held, and keeps
// the answers. Each grant is asked once. It reports whether a verdict
// changed. Run, a round and Start call it; a hung validator holds up only
// the caller, never mu.
func (s *Source) settle(ctx context.Context) bool {
	if s.cfg.Evidence == nil {
		return false
	}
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
	got := make(map[[32]byte]verdict, len(todo))
	for k, g := range todo {
		var err error
		if cv, ok := s.cfg.Evidence.(interface {
			VerifyGrantContext(context.Context, *vrec.Grant, time.Time) error
		}); ok {
			err = cv.VerifyGrantContext(ctx, g, now)
		} else {
			err = s.cfg.Evidence.VerifyGrant(g, now)
		}
		life := s.cfg.EvidenceTTL
		if life <= 0 {
			life = DefaultEvidenceTTL
		}
		switch {
		case err == nil:
		case evidence.Reason(err) == evidence.ReasonValidatorDown || isTemporary(err):
			life = EvidenceDownTTL
			s.cfg.Logf("records: evidence of the grant to %x not checked: %v", g.Member[:8], err)
		default:
			life = evidence.DefaultRefusedTTL
		}
		got[k] = verdict{err: err, until: now.Add(life)}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	changed := false
	for k, v := range got {
		old, had := s.verdicts[k]
		if !had || (old.err == nil) != (v.err == nil) || evidence.Reason(old.err) != evidence.Reason(v.err) {
			changed = true
		}
		s.verdicts[k] = v
	}
	return changed
}

func isTemporary(err error) bool {
	var t interface{ Temporary() bool }
	return errors.As(err, &t) && t.Temporary()
}

// pruneVerdicts drops the verdicts of grants no longer held, and returns
// when the soonest verdict still used is due to be asked again (zero:
// none). The caller holds mu.
func (s *Source) pruneVerdicts() time.Time {
	held := map[[32]byte]bool{}
	for _, g := range s.grants {
		if g.Evidence != vrec.EvidenceGrant {
			held[evKey(g)] = true
		}
	}
	var due time.Time
	for k, v := range s.verdicts {
		if !held[k] {
			delete(s.verdicts, k)
			continue
		}
		if due.IsZero() || v.until.Before(due) {
			due = v.until
		}
	}
	return due
}
