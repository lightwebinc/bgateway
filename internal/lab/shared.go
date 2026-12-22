package lab

import (
	"context"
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

// GrindResult reports a GrindTarget search.
type GrindResult = headerwork.GrindResult

const (
	GrindChunkBits     = headerwork.GrindChunkBits
	MaxGrindTimestamps = headerwork.MaxGrindTimestamps
	MaxGrindBits       = headerwork.MaxGrindBits
	DifficultyOneBits  = headerwork.DifficultyOneBits
)

// NewHeaderStore returns an empty store.
func NewHeaderStore() *HeaderStore { return headerwork.NewStore() }

// LoadHeaders reads a headers file into a store.
func LoadHeaders(path string) (*HeaderStore, error) { return headerwork.Load(path) }

// LeadingZeroBits counts the leading zero bits of a block hash.
func LeadingZeroBits(h chainhash.Hash) int { return headerwork.LeadingZeroBits(h) }

// Grind searches the header's nonce for a hash with at least minBits
// leading zero bits, and returns the number of tries.
func Grind(h *block.Header, minBits int) (uint64, error) { return headerwork.Grind(h, minBits) }

// GrindTarget searches for a header that meets target, with workers in
// parallel; the result does not depend on the worker count.
func GrindTarget(ctx context.Context, h *block.Header, target *big.Int, workers int) (GrindResult, error) {
	return headerwork.GrindTarget(ctx, h, target, workers)
}

// MeetsTarget reports whether the hash is at or below target.
func MeetsTarget(h chainhash.Hash, target *big.Int) bool { return headerwork.MeetsTarget(h, target) }

// TargetFromBits expands a header's compact bits into a target.
func TargetFromBits(nBits uint32) (*big.Int, error) { return headerwork.TargetFromBits(nBits) }
