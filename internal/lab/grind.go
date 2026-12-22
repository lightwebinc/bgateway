package lab

import (
	"context"

	"github.com/bsv-blockchain/go-sdk/block"
	"github.com/bsv-blockchain/go-sdk/transaction"
)

// MineTarget is Mine with real proof of work: the new block's header carries
// nBits and is ground by GrindTarget, over workers goroutines, until its hash
// meets nBits' target. The header still commits to the block's Merkle root,
// so tx's BUMP verifies against it. It returns the header, its height and
// the grind's report.
func (c *Chain) MineTarget(ctx context.Context, tx *transaction.Transaction, nBits uint32, workers int) (*block.Header, uint32, GrindResult, error) {
	target, err := TargetFromBits(nBits)
	if err != nil {
		return nil, 0, GrindResult{}, err
	}
	var res GrindResult
	h, height, err := c.MineWith(tx, func(h *block.Header) error {
		h.Bits = nBits
		var err error
		res, err = GrindTarget(ctx, h, target, workers)
		return err
	})
	return h, height, res, err
}
