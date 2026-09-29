// Command bgw-bca-mainnet shows a Bitcoin-Certified Address passing the
// paper's exact proof-of-work rule (bca.Mainnet: the leftmost 16*(sec+2) bits
// of the header's double SHA-256 are zero, sec from the header's nBits) on a
// synthetic chain whose block carries real Bitcoin difficulty 1.
//
// It builds a lab chain, funds a publisher, builds its registering funding
// tree (with a BCA registration output), and mines the tree into a block
// whose header carries nBits 0x1d00ffff and is ground on every core until its
// hash meets that target (about 2^32 double SHA-256 hashes; the header still
// commits to the block's Merkle root, so the tree's BUMP verifies). It then
// generates the publisher's certified address with bca.Generate, verifies it
// with bca.Verify under bca.Mainnet (and again with the chain check), and
// shows the same address refused under bca.Mainnet when the header is a lab
// header over the same block (regtest bits, a few ground zero bits).
//
// The grind is deterministic: the header is the first match in a fixed
// search order, whatever the worker count, so a seed always yields the same
// header. -from takes the header from a recorded fixture instead of
// grinding (the tests use this); -fixture and -header record a run.
//
// Usage:
//
//	GOWORK=off go run ./cmd/bgw-bca-mainnet
//	GOWORK=off go run ./cmd/bgw-bca-mainnet -fixture cmd/bgw-bca-mainnet/testdata/difficulty1.json
//	GOWORK=off go run ./cmd/bgw-bca-mainnet -from cmd/bgw-bca-mainnet/testdata/difficulty1.json
//
// The last line starts with "RESULT" and is key=value for scripts. The exit
// status is 0 only when the address is VERIFIED under Mainnet and the lab
// header's variant is refused for its work.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/big"
	"os"
	"runtime"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-sdk/block"

	"github.com/lightwebinc/bgateway/internal/bca"
	"github.com/lightwebinc/bgateway/internal/lab"
)

func main() {
	os.Exit(run(context.Background(), os.Args[1:], os.Stdout, os.Stderr))
}

type config struct {
	seed           uint64
	depth, outputs int
	workers        int
	labBits        int
	from           string
	fixture        string
	header         string
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	var cfg config
	fs := flag.NewFlagSet("bgw-bca-mainnet", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Uint64Var(&cfg.seed, "seed", 1, "seed of the lab chain, keys, modifiers and tree")
	fs.IntVar(&cfg.depth, "depth", lab.DefaultDepth, "height of the synthetic block's Merkle tree (2^depth leaves)")
	fs.IntVar(&cfg.outputs, "outputs", 16, "funding tree outputs")
	fs.IntVar(&cfg.workers, "workers", 0, "grind goroutines (0: GOMAXPROCS)")
	fs.IntVar(&cfg.labBits, "lab-bits", 8, "leading zero bits the lab header is ground to")
	fs.StringVar(&cfg.from, "from", "", "take the difficulty-1 header from this recorded fixture instead of grinding")
	fs.StringVar(&cfg.fixture, "fixture", "", "write this run's fixture (JSON) here")
	fs.StringVar(&cfg.header, "header", "", "write the difficulty-1 header's 80 bytes here")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if cfg.from != "" {
		f, err := readFixture(cfg.from)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
		cfg.seed, cfg.depth, cfg.outputs = f.Seed, f.Depth, f.Outputs
	}
	ok, err := demo(ctx, cfg, stdout)
	if err != nil {
		fmt.Fprintln(stderr, "bgw-bca-mainnet:", err)
		return 1
	}
	if !ok {
		return 1
	}
	return 0
}

func loadavg() string {
	b, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return "unknown"
	}
	f := strings.Fields(string(b))
	if len(f) < 3 {
		return "unknown"
	}
	return strings.Join(f[:3], " ")
}

// difficulty is target(0x1d00ffff) / target(nBits).
func difficulty(nBits uint32) (float64, error) {
	one, err := lab.TargetFromBits(lab.DifficultyOneBits)
	if err != nil {
		return 0, err
	}
	t, err := lab.TargetFromBits(nBits)
	if err != nil {
		return 0, err
	}
	d, _ := new(big.Float).Quo(new(big.Float).SetInt(one), new(big.Float).SetInt(t)).Float64()
	return d, nil
}

func verdict(err error) string {
	if err == nil {
		return "VERIFIED"
	}
	return "REFUSED (" + err.Error() + ")"
}

func demo(ctx context.Context, cfg config, w io.Writer) (bool, error) {
	fmt.Fprintln(w, "bgw-bca-mainnet: BCA under the paper's mainnet rule on a synthetic difficulty-1 chain")
	fmt.Fprintf(w, "started        %s\n", time.Now().UTC().Format(time.RFC3339))
	fmt.Fprintf(w, "host           %s %s/%s, GOMAXPROCS %d, load average %s\n", runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.GOMAXPROCS(0), loadavg())

	s, err := newScenario(cfg.seed, cfg.depth, cfg.outputs)
	if err != nil {
		return false, err
	}
	nBits := lab.DifficultyOneBits
	var (
		h   *block.Header
		res lab.GrindResult
		src string
	)
	if cfg.from != "" {
		f, err := readFixture(cfg.from)
		if err != nil {
			return false, err
		}
		if h, err = s.mine(finishFromFixture(f)); err != nil {
			return false, err
		}
		res.Index = f.Index
		src = "recorded in " + cfg.from
	} else {
		if h, _, res, err = s.chain.MineTarget(ctx, s.tree, nBits, cfg.workers); err != nil {
			return false, err
		}
		src = "ground"
	}
	target, err := lab.TargetFromBits(h.Bits)
	if err != nil {
		return false, err
	}
	diff, err := difficulty(h.Bits)
	if err != nil {
		return false, err
	}
	sec, err := bca.Sec(h.Bits)
	if err != nil {
		return false, err
	}
	need, err := bca.Mainnet.RequiredZeroBits(sec)
	if err != nil {
		return false, err
	}
	hash := h.Hash()
	zero := lab.LeadingZeroBits(hash)
	var tb [32]byte
	target.FillBytes(tb[:])

	fmt.Fprintf(w, "seed           %d\n", cfg.seed)
	fmt.Fprintf(w, "tree           txid %s, %d outputs, %d bytes, BCA registration output\n", s.tree.TxID(), cfg.outputs, len(s.tree.Bytes()))
	fmt.Fprintf(w, "block          height %d, 2^%d leaves, Merkle root %s\n", s.tree.MerklePath.BlockHeight, cfg.depth, h.MerkleRoot)
	fmt.Fprintf(w, "nBits          %#08x (header %s)\n", h.Bits, src)
	fmt.Fprintf(w, "target         %x\n", tb)
	fmt.Fprintf(w, "difficulty     %g\n", diff)
	fmt.Fprintf(w, "sec            %d (floor(log2(difficulty)/16)); Mainnet requires 16*(sec+2) = %d leading zero bits\n", sec, need)
	fmt.Fprintf(w, "header         %x\n", h.Bytes())
	fmt.Fprintf(w, "header hash    %s\n", hash)
	fmt.Fprintf(w, "zero bits      %d (meets the nBits target: %t)\n", zero, lab.MeetsTarget(hash, target))
	if cfg.from == "" {
		fmt.Fprintf(w, "grind          %d hashes by %d workers in %.1f s, %.2f Mhash/s; first match at search index %d (timestamp %d, nonce %d)\n",
			res.Hashes, res.Workers, res.Elapsed.Seconds(), res.Rate()/1e6, res.Index, h.Timestamp, h.Nonce)
	} else {
		fmt.Fprintf(w, "grind          skipped; the recorded grind's first match was at search index %d (timestamp %d, nonce %d)\n", res.Index, h.Timestamp, h.Nonce)
	}

	// The certified address, under the difficulty-1 header.
	c, err := s.cert(h.Bytes())
	if err != nil {
		return false, err
	}
	addr, err := bca.Generate(c)
	if err != nil {
		return false, err
	}
	fmt.Fprintf(w, "address        %s (sec %d from the address)\n", addr, bca.AddressSec(addr))
	errMain := bca.Verify(ctx, addr, c, bca.Mainnet)
	chained := bca.Mainnet
	chained.Chain = s.chain.Store
	errChain := bca.Verify(ctx, addr, c, chained)
	fmt.Fprintf(w, "Mainnet        %s\n", verdict(errMain))
	fmt.Fprintf(w, "Mainnet+chain  %s\n", verdict(errChain))

	// The same address and block with a lab header in place of the
	// difficulty-1 one.
	lh, err := labHeader(h, cfg.labBits)
	if err != nil {
		return false, err
	}
	lc, err := s.cert(lh.Bytes())
	if err != nil {
		return false, err
	}
	lsec, err := bca.Sec(lh.Bits)
	if err != nil {
		return false, err
	}
	fmt.Fprintf(w, "lab header     nBits %#08x (sec %d), hash %s, %d leading zero bits, same block root\n", lh.Bits, lsec, lh.Hash(), lab.LeadingZeroBits(lh.Hash()))
	errSameLab := bca.Verify(ctx, addr, lc, bca.Mainnet)
	fmt.Fprintf(w, "same address, lab header, Mainnet  %s\n", verdict(errSameLab))
	laddr, err := bca.Generate(lc)
	if err != nil {
		return false, err
	}
	errLabLab := bca.Verify(ctx, laddr, lc, bca.Lab(cfg.labBits))
	errLabMain := bca.Verify(ctx, laddr, lc, bca.Mainnet)
	fmt.Fprintf(w, "lab address    %s: Lab(%d) %s; Mainnet %s\n", laddr, cfg.labBits, verdict(errLabLab), verdict(errLabMain))
	fmt.Fprintf(w, "finished       %s, load average %s\n", time.Now().UTC().Format(time.RFC3339), loadavg())

	ok := errMain == nil && errChain == nil && errors.Is(errSameLab, bca.ErrWork) && errLabLab == nil && errors.Is(errLabMain, bca.ErrWork)
	fmt.Fprintf(w, "RESULT seed=%d nbits=%#08x difficulty=%g sec=%d required_zero_bits=%d header_hash=%s leading_zero_bits=%d grind_index=%d grind_hashes=%d grind_workers=%d grind_seconds=%.3f hash_rate=%.0f address=%s mainnet=%s lab_header_mainnet=%s ok=%t\n",
		cfg.seed, h.Bits, diff, sec, need, hash, zero, res.Index, res.Hashes, res.Workers, res.Elapsed.Seconds(), res.Rate(), addr,
		short(errMain), short(errSameLab), ok)

	if cfg.header != "" {
		if err := os.WriteFile(cfg.header, h.Bytes(), 0o644); err != nil {
			return false, err
		}
	}
	if cfg.fixture != "" {
		b, err := json.MarshalIndent(newFixture(s, cfg.depth, cfg.outputs, h, res.Index, addr.String()), "", "  ")
		if err != nil {
			return false, err
		}
		if err := os.WriteFile(cfg.fixture, append(b, '\n'), 0o644); err != nil {
			return false, err
		}
	}
	return ok, nil
}

// short is a one-word verdict for the RESULT line.
func short(err error) string {
	switch {
	case err == nil:
		return "verified"
	case errors.Is(err, bca.ErrWork):
		return "refused_work"
	default:
		return "refused_other"
	}
}
