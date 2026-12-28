package lab

import (
	"context"
	"errors"
	"fmt"
	"math/big"

	"github.com/bsv-blockchain/go-sdk/block"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/lightwebinc/bcommon/headerwork"
)

// The header store and the proof-of-work helpers are bcommon's headerwork;
// these are the names this package has always given them.

// HeaderStore maps heights to Merkle roots (and, when registered, headers).
// It implements go-sdk's chaintracker.ChainTracker.
type HeaderStore = headerwork.Store

// NewHeaderStore returns an empty store.
func NewHeaderStore() *HeaderStore { return headerwork.NewStore() }

// LoadHeaders reads a headers file into a store.
func LoadHeaders(path string) (*HeaderStore, error) { return headerwork.Load(path) }

// LeadingZeroBits counts the leading zero bits of a block hash.
func LeadingZeroBits(h chainhash.Hash) int { return headerwork.LeadingZeroBits(h) }

// Grind searches the header's nonce for a hash with at least minBits
// leading zero bits, and returns the number of tries.
func Grind(h *block.Header, minBits int) (uint64, error) { return headerwork.Grind(h, minBits) }

// MeetsTarget reports whether the hash is at or below target.
func MeetsTarget(h chainhash.Hash, target *big.Int) bool { return headerwork.MeetsTarget(h, target) }

// TargetFromBits expands a header's compact bits into a target.
func TargetFromBits(nBits uint32) (*big.Int, error) { return headerwork.TargetFromBits(nBits) }

// RegtestBits is the compact target of every regtest header. No header of
// the main or test chain carries it.
const RegtestBits = 0x207fffff

// Regtest says whether a headers file is a lab chain's: it holds at least
// one whole header, and every whole header it holds carries RegtestBits.
// The lab work rule is taken only on such a chain.
func Regtest(s *HeaderStore) error {
	tip, err := s.CurrentHeight(context.Background())
	if err != nil {
		return err
	}
	whole := 0
	for h := uint32(0); ; h++ {
		if hd, ok := s.Header(h); ok {
			if hd.Bits != RegtestBits {
				return fmt.Errorf("the header at height %d has bits %08x, not regtest's %08x: not a lab chain", h, hd.Bits, RegtestBits)
			}
			whole++
		}
		if h == tip {
			break
		}
	}
	if whole == 0 {
		return errors.New("the headers hold no whole header to show a lab chain")
	}
	return nil
}
