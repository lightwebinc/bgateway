package bca

import (
	"crypto/sha256"
	"fmt"
	"math/big"

	"github.com/bsv-blockchain/go-sdk/block"
)

// HeaderSize is a block header's length.
const HeaderSize = 80

// MaxSec is the largest sec value three bits hold.
const MaxSec = 7

// DifficultyOneBits is the compact target of difficulty 1.
const DifficultyOneBits uint32 = 0x1d00ffff

// Rule selects the proof-of-work rule the verifier applies to the header.
type Rule uint8

const (
	// RuleMainnet is the paper's rule: the leftmost 16*(sec+2) bits of the
	// header hash are zero, sec read from the address.
	RuleMainnet Rule = iota
	// RuleLab replaces 16*(sec+2) with Params.LabZeroBits. A lab chain's
	// headers carry regtest bits and a few ground zero bits, so the paper's
	// rule (at least 32 zero bits even at sec 0) would refuse every lab
	// address. The lab rule proves the plumbing, not the cost of spoofing:
	// an address certified under it is only as expensive to forge as
	// grinding LabZeroBits, which is nothing.
	RuleLab
)

// Params is the verifier's policy.
type Params struct {
	Rule Rule
	// LabZeroBits is the minimum leading zero bit count of the header hash
	// under RuleLab (1 to 256). Ignored under RuleMainnet.
	LabZeroBits int
	// Chain, when set, binds the header itself: the certified header must be
	// byte for byte the chain's header at the height the transaction's
	// Merkle proof names (and so its Merkle root is the chain's too). This
	// is not part of the paper, which checks only the header's work; without
	// it the header is free, and anyone who re-grinds a header over the real
	// Merkle root (another timestamp, nonce, version or previous hash) gets a
	// new certified address for the same modifier at the cost of the work
	// rule: 2^(16*(sec+2)) hashes under RuleMainnet, 2^LabZeroBits under
	// RuleLab, which is nothing. A router that holds headers should set it;
	// under RuleLab it is the only thing that makes an address cost a
	// registering transaction.
	Chain HeaderSource
}

// HeaderSource serves the block header the verifier's chain holds at a
// height. internal/lab's HeaderStore satisfies it. A source backed by a
// network service applies its own timeout.
type HeaderSource interface {
	Header(height uint32) (*block.Header, bool)
}

// Mainnet is the paper's rule with no chain check.
var Mainnet = Params{Rule: RuleMainnet}

// Lab is the lab relaxation with a minimum of zeroBits leading zero bits.
func Lab(zeroBits int) Params { return Params{Rule: RuleLab, LabZeroBits: zeroBits} }

// RequiredZeroBits is the number of leading zero bits p demands of a header
// hash for an address carrying sec.
func (p Params) RequiredZeroBits(sec uint8) (int, error) {
	if sec > MaxSec {
		return 0, fmt.Errorf("%w: sec %d", ErrParams, sec)
	}
	switch p.Rule {
	case RuleMainnet:
		return 16 * (int(sec) + 2), nil
	case RuleLab:
		if p.LabZeroBits < 1 || p.LabZeroBits > 256 {
			return 0, fmt.Errorf("%w: lab zero bits %d outside [1, 256]", ErrParams, p.LabZeroBits)
		}
		return p.LabZeroBits, nil
	default:
		return 0, fmt.Errorf("%w: rule %d", ErrParams, p.Rule)
	}
}

// HeaderHash is the double SHA-256 of an 80-byte header in internal (little
// endian) order, as chainhash holds it.
func HeaderHash(header []byte) [32]byte {
	first := sha256.Sum256(header)
	return sha256.Sum256(first[:])
}

// LeadingZeroBits counts the leading zero bits of a header hash read as the
// proof-of-work number, that is from the last byte of the internal order.
func LeadingZeroBits(h [32]byte) int {
	n := 0
	for i := len(h) - 1; i >= 0; i-- {
		b := h[i]
		if b == 0 {
			n += 8
			continue
		}
		for mask := byte(0x80); b&mask == 0; mask >>= 1 {
			n++
		}
		return n
	}
	return n
}

// CheckWork applies p's proof-of-work rule to an 80-byte header for an
// address carrying sec.
func CheckWork(header []byte, sec uint8, p Params) error {
	if len(header) != HeaderSize {
		return fmt.Errorf("%w: %d bytes", ErrHeader, len(header))
	}
	need, err := p.RequiredZeroBits(sec)
	if err != nil {
		return err
	}
	if got := LeadingZeroBits(HeaderHash(header)); got < need {
		return fmt.Errorf("%w: header hash has %d leading zero bits, sec %d needs %d", ErrWork, got, sec, need)
	}
	return nil
}

// CompactTarget expands a header's nBits to its target the Bitcoin way. A
// negative, zero or over-256-bit target is an error.
func CompactTarget(nBits uint32) (*big.Int, error) {
	exp := nBits >> 24
	mant := nBits & 0x007fffff
	if nBits&0x00800000 != 0 {
		return nil, fmt.Errorf("%w: negative compact target %#08x", ErrHeader, nBits)
	}
	t := new(big.Int).SetUint64(uint64(mant))
	if exp <= 3 {
		t.Rsh(t, uint(8*(3-exp)))
	} else {
		t.Lsh(t, uint(8*(exp-3)))
	}
	if t.Sign() == 0 || t.BitLen() > 256 {
		return nil, fmt.Errorf("%w: compact target %#08x out of range", ErrHeader, nBits)
	}
	return t, nil
}

var difficultyOne = func() *big.Int {
	t, err := CompactTarget(DifficultyOneBits)
	if err != nil {
		panic(err)
	}
	return t
}()

// Sec is floor(log2(difficulty) / 16) clamped to [0, 7], difficulty being
// target(0x1d00ffff) / target(nBits). It is computed exactly in integers:
// sec is the largest k with target1 >= target * 2^(16k), so a difficulty of
// exactly 2^16 is sec 1 and anything below difficulty 1 is sec 0.
func Sec(nBits uint32) (uint8, error) {
	t, err := CompactTarget(nBits)
	if err != nil {
		return 0, err
	}
	var sec uint8
	s := new(big.Int)
	for k := uint8(1); k <= MaxSec; k++ {
		s.Lsh(t, uint(16*k))
		if difficultyOne.Cmp(s) < 0 {
			break
		}
		sec = k
	}
	return sec, nil
}
