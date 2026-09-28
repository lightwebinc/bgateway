#!/usr/bin/env bash
# Runs every bgateway benchmark and the end-to-end loop, writing raw output
# under bench/out/ (gitignored scratch) and a summary beside it. Loopback
# only. The recorded runs docs/measurements.md cites are copied, tracked,
# into bench/results/.
#
#   bench/run.sh            full mode: -benchtime 2s -count 5, e2e 8 s x 3 runs
#                           (about 2 hours on the reference host), into bench/out
#   bench/run.sh -quick     quick mode: -benchtime 1s -count 3, e2e 4 s x 1 run
#                           at 1 and 8 workers, into bench/out/quick so a full
#                           run's files are never overwritten
#   STAGES="bca planeb" bench/run.sh -quick   only the named stages
#
# Stages: host primitives ecdsa carrier coldtree record policy bca verify
# batchcpu parallel e2e (the default set), plus planeb, the steady direct-path
# BenchmarkBatch rows alone (their obj-B and plane-B metrics, a quick check of
# the plane bytes; the verify stage already records the same rows). coldtree
# is the tree check (BenchmarkColdTree in internal/verify) with the tree
# layout read and the steady carrier parse it is compared with
# (BenchmarkReadTree and BenchmarkParseCarrierUnder in internal/carrier), in
# one file. record is the batch record decode pair (BenchmarkDecode8x1280,
# the strict decode that parses the publisher key, and
# BenchmarkDecodeTrusted8x1280, which compares it with a held key).
# gobdkraw (not in the default set; needs cgo and GoBDK's library) is GoBDK's
# raw secp256k1.VerifySignature against go-sdk's entry point with the bdk
# backend, from the nested module bench/gobdkraw (its own go.mod, so the
# root module never requires GoBDK directly). Every setting below can be overridden from the environment.
#
# Built with -tags bdk so the native backend is measured; without cgo or the
# GoBDK library the bdk rows are simply absent (backends.Available()).
set -euo pipefail
cd "$(dirname "$0")/.."
export GOWORK=off
export GOFLAGS=${GOFLAGS:--mod=mod}
export GOPROXY=${GOPROXY:-off}
MODE=full
case "${1:-}" in
  "" | -full) ;;
  -quick) MODE=quick ;;
  *) echo "usage: bench/run.sh [-full | -quick]" >&2; exit 2 ;;
esac
if [[ $MODE == quick ]]; then
  BENCHTIME=${BENCHTIME:-1s}
  COUNT=${COUNT:-3}
  CPUS=${CPUS:-1,8}
  E2E_DURATION=${E2E_DURATION:-4s}
  E2E_CPUS=${E2E_CPUS:-1,8}
  E2E_RUNS=${E2E_RUNS:-1}
  OUT=${OUT:-bench/out/quick}
fi
BENCHTIME=${BENCHTIME:-2s}
COUNT=${COUNT:-5}
CPUS=${CPUS:-1,2,4,8,16,32}
E2E_DURATION=${E2E_DURATION:-8s}
E2E_CPUS=${E2E_CPUS:-1,2,4,8,16,32}
E2E_RUNS=${E2E_RUNS:-3}
STAGES=${STAGES:-host primitives ecdsa carrier coldtree record policy bca verify batchcpu parallel e2e}
TAGS=${TAGS:-bdk}
OUT=${OUT:-bench/out}
mkdir -p "$OUT"

# busy: logical CPUs in use host-wide over one second (from /proc/stat, busy
# excluding idle and iowait), before a stage starts, so other tenants' use is
# on record.
busy() {
  local a b
  a=$(head -1 /proc/stat); sleep 1; b=$(head -1 /proc/stat)
  awk -v a="$a" -v b="$b" -v n="$(nproc)" 'BEGIN {
    split(a, x); split(b, y); bt = 0; it = 0
    for (i = 2; i <= 9; i++) { d = y[i] - x[i]; bt += d; if (i == 5 || i == 6) it += d }
    printf "%.1f of %d", (bt - it) / bt * n, n }'
}
stamp() { echo "# $(date -u +%FT%TZ) loadavg $(cut -d' ' -f1-3 /proc/loadavg) busy_cpus $(busy)"; }
on() { [[ " $STAGES " == *" $1 "* ]]; }

on host && {
  echo "## host"
  lscpu
  echo "## flags of interest"
  for f in sha_ni avx2 bmi2 adx; do
    printf '%s: ' "$f"; grep -qw "$f" /proc/cpuinfo && echo yes || echo no
  done
  echo "## go"
  go version
  go env GOAMD64 GOARCH GOOS CGO_ENABLED
  echo "## modules"
  go list -m github.com/bsv-blockchain/go-sdk github.com/decred/dcrd/dcrec/secp256k1/v4 github.com/bitcoin-sv/bdk/module/gobdk github.com/lightwebinc/shard-common
  echo "## compilers"
  gcc --version | head -1
  echo "## frequency"
  printf 'intel_pstate no_turbo: '; cat /sys/devices/system/cpu/intel_pstate/no_turbo 2>/dev/null || echo unknown
  printf 'governor: '; cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown
  stamp
} > "$OUT/host.txt" 2>&1

bench() { # name, packages (space separated), pattern, extra args...
  local name=$1 pat=$3 pkgs
  read -r -a pkgs <<< "$2"
  shift 3
  on "$name" || return 0
  echo ">> $name"
  {
    echo "# settings mode=$MODE benchtime=$BENCHTIME count=$COUNT tags=$TAGS pattern=$pat"
    stamp
    go test -tags "$TAGS" -run '^$' -bench "$pat" -benchmem -benchtime "$BENCHTIME" -count "$COUNT" -timeout 0 "$@" "${pkgs[@]}"
    stamp
  } 2>&1 | tee "$OUT/$name.txt" | grep -E '^(Benchmark|ok|FAIL|---)' | tail -3
}

bench primitives ./internal/lab/ 'SHA256|MerkleTreeParent|BUMP'
bench ecdsa ./internal/backends/ 'ECDSAVerify|DecredVerifyRaw'
# ParseCarrier also matches ParseCarrierUnder; ReadTree is the tree layout read.
bench carrier ./internal/carrier/ 'KeyParse|DecodeFunding|ParseCarrier|TreeOutputs|ReadTree|ExpectedFlowKey'
bench coldtree './internal/verify/ ./internal/carrier/' '^(BenchmarkColdTree|BenchmarkReadTree|BenchmarkParseCarrierUnder)$'
bench record ./internal/record/ '^BenchmarkDecode(Trusted)?8x1280$'
bench policy ./internal/policy/ 'Decide|Rewrite'
# Every BCA benchmark: the BCA* rows measurements.md section 5 cites and the
# VerifyCold*, CheckCached, CheckMiss* and CheckLimited rows internal/bca/README.md cites.
bench bca ./internal/bca/ '.'
bench verify ./internal/verify/ '^(BenchmarkBatch|BenchmarkInputSignature|BenchmarkSighash|BenchmarkDecode|BenchmarkColdForged)$'
bench planeb ./internal/verify/ '^BenchmarkBatch$/^direct$/.*/.*/^steady$'
bench batchcpu ./internal/verify/ '^BenchmarkBatchCPU$'
bench parallel ./internal/verify/ '^(BenchmarkBatchParallel|BenchmarkCacheShared)$' -cpu "$CPUS"

if on gobdkraw; then
  echo ">> gobdkraw"
  {
    echo "# settings mode=$MODE benchtime=$BENCHTIME count=$COUNT module=bench/gobdkraw pattern=^Benchmark(Raw|SDK)\$"
    stamp
    (cd bench/gobdkraw && go test -run '^$' -bench '^Benchmark(Raw|SDK)$' -benchmem -benchtime "$BENCHTIME" -count "$COUNT" -timeout 0 .)
    stamp
  } 2>&1 | tee "$OUT/gobdkraw.txt" | grep -E '^(Benchmark|ok|FAIL|---)' | tail -3
fi

if on e2e; then
  echo ">> e2e"
  {
    echo "# settings mode=$MODE duration=$E2E_DURATION cpus=$E2E_CPUS runs=$E2E_RUNS tags=$TAGS"
    stamp
    go run -tags "$TAGS" ./cmd/bgw-bench -duration "$E2E_DURATION" -warmup 2s -cpus "$E2E_CPUS" -runs "$E2E_RUNS" -shapes 1x1280,16x1280,64x1280,64x64
    stamp
  } 2>&1 | tee "$OUT/e2e.txt" | tail -30
fi

python3 bench/summarize.py "$OUT" > "$OUT/summary.md"
echo "summary: $OUT/summary.md"
