package realtree

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/lightwebinc/bcommon/postage"
)

// ErrNoTopicSheet is a home with no proven topic sheet that has a stamp
// left.
var ErrNoTopicSheet = errors.New("realtree: no topic sheet with a stamp left")

// TopicProof proves topic n of the home's oldest topic sheet with a stamp
// left to this home's identity: the topic's name and its ownership proof
// (postage.MintOwner), which postage.Verifier.ProveTopic checks. It uses
// one stamp of the sheet, reserved on disk before the proof is signed.
func (h *Home) TopicProof(ctx context.Context, n uint32) (string, []byte, error) {
	for i := range h.st.Trees {
		r := &h.st.Trees[i]
		if !r.Interest || !r.Proven() || r.Reserved >= r.Outputs {
			continue
		}
		kb, err := hex.DecodeString(r.SheetKey)
		if err != nil || len(kb) != 16 {
			return "", nil, fmt.Errorf("realtree: sheet %s: bad sheet key", r.Txid)
		}
		sheet, err := r.Transaction()
		if err != nil {
			return "", nil, err
		}
		vout := uint32(r.Reserved) //nolint:gosec // below Outputs
		// The stamp file first, then the state file, as every reservation
		// is written.
		r.Reserved++
		if err := h.saveStamps(); err != nil {
			r.Reserved--
			return "", nil, err
		}
		if err := h.save(); err != nil {
			return "", nil, err
		}
		proof, err := postage.MintOwner(ctx, h.wallet, Originator, [16]byte(kb), nil, sheet, vout, n)
		if err != nil {
			return "", nil, fmt.Errorf("realtree: topic proof: %w", err)
		}
		return postage.TopicName(*sheet.TxID(), n), proof, nil
	}
	return "", nil, ErrNoTopicSheet
}
