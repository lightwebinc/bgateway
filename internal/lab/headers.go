package lab

import (
	"bufio"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/bsv-blockchain/go-sdk/block"
	"github.com/bsv-blockchain/go-sdk/chainhash"
)

// maxHeadersFile bounds a headers file.
const maxHeadersFile = 64 << 20

// LoadHeaders reads "HEIGHT ROOT" lines (the root in the usual reversed hex
// of chainhash) or "HEIGHT HEADER" lines (the whole 80-byte header in wire
// order, 160 hex characters, which also registers its root) into a header
// store. Blank lines and lines starting with # are skipped. A second line
// for a height is refused: the store would keep the last root but, after a
// root line, the earlier whole header, trusting two blocks at one height.
func LoadHeaders(path string) (*HeaderStore, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st := NewHeaderStore()
	seen := map[uint64]int{}
	sc := bufio.NewScanner(io.LimitReader(f, maxHeadersFile))
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 2 {
			return nil, fmt.Errorf("%s:%d: want HEIGHT ROOT or HEIGHT HEADER", path, n)
		}
		h, err := strconv.ParseUint(fields[0], 10, 32)
		if err != nil {
			return nil, fmt.Errorf("%s:%d: height: %w", path, n, err)
		}
		if first, dup := seen[h]; dup {
			return nil, fmt.Errorf("%s:%d: height %d already given on line %d", path, n, h, first)
		}
		seen[h] = n
		if len(fields[1]) == 2*block.HeaderSize {
			raw, err := hex.DecodeString(fields[1])
			if err != nil {
				return nil, fmt.Errorf("%s:%d: header: %w", path, n, err)
			}
			hdr, err := block.NewHeaderFromBytes(raw)
			if err != nil {
				return nil, fmt.Errorf("%s:%d: header: %w", path, n, err)
			}
			st.RegisterHeader(uint32(h), hdr)
			continue
		}
		root, err := chainhash.NewHashFromHex(fields[1])
		if err != nil || len(fields[1]) != 64 {
			return nil, fmt.Errorf("%s:%d: root is not 64 hex characters (nor a header of %d)", path, n, 2*block.HeaderSize)
		}
		st.Register(uint32(h), *root)
	}
	return st, sc.Err()
}
