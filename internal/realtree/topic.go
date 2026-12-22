package realtree

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bcommon/postage"
)

// ErrNoTopicSheet is a home with no proven topic sheet that has a stamp
// left.
var ErrNoTopicSheet = errors.New("realtree: no topic sheet with a stamp left")

// TopicsDir holds the ownership proofs a home has made, one file a topic,
// named by the topic.
const TopicsDir = "topics"

// TopicProof proves topic n of a topic sheet to this home's identity: the
// topic's name and its ownership proof (postage.MintOwner), which
// postage.Verifier.ProveTopic checks. A proof the home made before is
// returned again. A new one is for the oldest topic sheet with a stamp
// left: it uses one stamp, reserved on disk before the proof is signed,
// and is kept in the home (TopicsDir).
func (h *Home) TopicProof(ctx context.Context, n uint32) (string, []byte, error) {
	for i := range h.st.Trees {
		r := &h.st.Trees[i]
		if !r.Interest || !r.Proven() {
			continue
		}
		id, err := chainhash.NewHashFromHex(r.Txid)
		if err != nil {
			return "", nil, fmt.Errorf("realtree: sheet %s: %w", r.Txid, err)
		}
		name := postage.TopicName(*id, n)
		proof, err := os.ReadFile(filepath.Join(h.dir, TopicsDir, name))
		if err == nil {
			return name, proof, nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return "", nil, err
		}
	}
	if err := os.MkdirAll(filepath.Join(h.dir, TopicsDir), 0o700); err != nil {
		return "", nil, err
	}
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
		name := postage.TopicName(*sheet.TxID(), n)
		if err := writeAtomic(filepath.Join(h.dir, TopicsDir, name), proof, 0o600); err != nil {
			return "", nil, err
		}
		return name, proof, nil
	}
	return "", nil, ErrNoTopicSheet
}
