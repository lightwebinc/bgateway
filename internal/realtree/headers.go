package realtree

import (
	"bufio"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sort"

	"github.com/bsv-blockchain/go-sdk/block"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/lightwebinc/bgateway/internal/lab"
)

// MaxExport bounds one header export: a router's -headers file holds at most
// 64 MiB, about 390,000 whole-header lines.
const MaxExport = 100_000

// ExportSummary describes an export: its heights, and the leading zero bits
// of the headers' hashes, which bound a router's -bca-lab-bits (a
// certificate passes the lab rule of n bits only when its header has at
// least n).
type ExportSummary struct {
	From, To     uint32
	Count        int
	MinZeroBits  int
	MaxZeroBits  int
	ZeroBits     map[int]int // zero bits -> headers
	DistinctBits []uint32    // the nBits values seen
}

// ExportHeaders reads the main chain's headers for heights from to to
// (inclusive) from the node's asset API and writes them to w as a router's
// -headers file: "HEIGHT HEADER_HEX" lines, the whole 80-byte header in wire
// order, lowest height first.
//
// Every header is checked before it is written: the one at to is the block
// the node names at that height, each links to the one above it by its
// previous-block hash, each meets its own nBits target, and the one at from
// is the block the node names at that height too, so a height cannot slip.
// Nothing is written unless every check passes.
func ExportHeaders(ctx context.Context, n Node, from, to uint32, w io.Writer) (*ExportSummary, error) {
	if n.Asset == nil {
		return nil, errors.New("realtree: no asset API configured")
	}
	if from > to {
		return nil, fmt.Errorf("realtree: headers from %d to %d: from is above to", from, to)
	}
	if uint64(to)-uint64(from)+1 > MaxExport {
		return nil, fmt.Errorf("realtree: headers from %d to %d: at most %d at once", from, to, MaxExport)
	}
	top, err := n.Asset.HashAtHeight(ctx, to)
	if err != nil {
		return nil, fmt.Errorf("realtree: block at height %d: %w", to, err)
	}
	cur, err := chainhash.NewHashFromHex(top)
	if err != nil {
		return nil, fmt.Errorf("%w: node named %q at height %d", ErrHeader, top, to)
	}
	want := int(to-from) + 1
	got := make([]*block.Header, 0, want) // height to first
	for len(got) < want {
		hs, err := n.headersBack(ctx, *cur, want-len(got))
		if err != nil {
			return nil, fmt.Errorf("realtree: headers below height %d: %w", int(to)-len(got)+1, err)
		}
		for _, h := range hs {
			if len(got) == want {
				break
			}
			if err := checkWork(h); err != nil {
				return nil, fmt.Errorf("height %d: %w", int(to)-len(got), err)
			}
			got = append(got, h)
		}
		prev := got[len(got)-1].PrevHash
		cur = &prev
	}
	bottom, err := n.Asset.HashAtHeight(ctx, from)
	if err != nil {
		return nil, fmt.Errorf("realtree: block at height %d: %w", from, err)
	}
	if h := got[len(got)-1].Hash(); h.String() != bottom {
		return nil, fmt.Errorf("%w: the chain below height %d reached %s at height %d, where the node names %s", ErrHeader, to, h, from, bottom)
	}

	sum := &ExportSummary{From: from, To: to, Count: len(got), MinZeroBits: 256, ZeroBits: map[int]int{}}
	bitsSeen := map[uint32]bool{}
	bw := bufio.NewWriter(w)
	fmt.Fprintf(bw, "# HEIGHT HEADER: whole 80-byte headers in wire order, heights %d to %d\n", from, to)
	for i := len(got) - 1; i >= 0; i-- {
		h := got[i]
		raw := h.Bytes()
		zb := lab.LeadingZeroBits(h.Hash())
		sum.MinZeroBits = min(sum.MinZeroBits, zb)
		sum.MaxZeroBits = max(sum.MaxZeroBits, zb)
		sum.ZeroBits[zb]++
		if !bitsSeen[h.Bits] {
			bitsSeen[h.Bits] = true
			sum.DistinctBits = append(sum.DistinctBits, h.Bits)
		}
		fmt.Fprintf(bw, "%d %s\n", int(to)-i, hex.EncodeToString(raw))
	}
	sort.Slice(sum.DistinctBits, func(i, j int) bool { return sum.DistinctBits[i] < sum.DistinctBits[j] })
	if err := bw.Flush(); err != nil {
		return nil, err
	}
	return sum, nil
}
