package lab

import "github.com/lightwebinc/bcommon/headerwork"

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

var (
	NewHeaderStore  = headerwork.NewStore
	LoadHeaders     = headerwork.Load
	LeadingZeroBits = headerwork.LeadingZeroBits
	Grind           = headerwork.Grind
	GrindTarget     = headerwork.GrindTarget
	MeetsTarget     = headerwork.MeetsTarget
	TargetFromBits  = headerwork.TargetFromBits
)
