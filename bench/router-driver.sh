#!/usr/bin/env bash
# This driver measured record version 1 code that is no longer in the
# repository, so it does not run here. It is kept as the record of how
# bench/results/router/ was produced.
#
# The driver of the router-change re-run (docs/measurements.md section 9).
# Its recorded output is kept, tracked, in bench/results/router/. It was
# saved beside that output while bench/out/ was the only copy; since moving
# here, only two lines differ from the run: the working directory is found
# from this script's place instead of a fixed path, and OUT can be set from
# the environment (default bench/out/router, gitignored scratch, so a re-run
# never overwrites the recorded files).
echo "$0: this driver measured record version 1 code that is no longer in the repository; it cannot run" >&2
exit 1
set -uo pipefail
cd "$(dirname "$0")/.."
export GOWORK=off GOPROXY=off GOFLAGS=-mod=mod
OUT=${OUT:-bench/out/router}
mkdir -p "$OUT"
busy() {
  local a b
  a=$(head -1 /proc/stat); sleep 1; b=$(head -1 /proc/stat)
  awk -v a="$a" -v b="$b" -v n="$(nproc)" 'BEGIN {
    split(a, x); split(b, y); bt = 0; it = 0
    for (i = 2; i <= 9; i++) { d = y[i] - x[i]; bt += d; if (i == 5 || i == 6) it += d }
    printf "%.1f of %d", (bt - it) / bt * n, n }'
}
stamp() { echo "# $(date -u +%FT%TZ) loadavg $(cut -d' ' -f1-3 /proc/loadavg) busy_cpus $(busy)"; }
# Group 1: cold tree check (new benchmarks) and the tree layout read.
{
  echo "# settings mode=full benchtime=2s count=5 tags=bdk pattern=^(BenchmarkColdTree|BenchmarkReadTree|BenchmarkParseCarrierUnder)$"
  stamp
  go test -tags bdk -run '^$' -bench '^BenchmarkColdTree$' -benchmem -benchtime 2s -count 5 -timeout 0 ./internal/verify/
  go test -tags bdk -run '^$' -bench '^(BenchmarkReadTree|BenchmarkParseCarrierUnder)$' -benchmem -benchtime 2s -count 5 -timeout 0 ./internal/carrier/
  stamp
} > "$OUT/coldtree.txt" 2>&1
echo "coldtree done"
# Remaining groups through bench/run.sh (full settings), one stage per file.
OUT="$OUT" STAGES="host carrier verify planeb batchcpu bca" bench/run.sh
echo "ALL DONE"
