#!/usr/bin/env bash
# This driver measured record version 1 code that is no longer in the
# repository, so it does not run here. It is kept as the record of how
# bench/results/router/trusted.txt was produced.
#
# The record.DecodeTrusted before-and-after run (docs/measurements.md section
# 10, steady held-tree path): BenchmarkBatch direct bdk 1x1280 and 64x1280,
# -benchtime 2s -count 5, from two test binaries built with -tags bdk:
# verify-before.test (the tree held, record.Decode parsing the publisher key)
# and verify-after.test (the publisher bytes compared with the held tree's,
# record.DecodeTrusted). They run alternately, before then after, twice, so
# both see the same host load. Then the record-level pair
# (BenchmarkDecode8x1280 and BenchmarkDecodeTrusted8x1280), same settings;
# bench/run.sh's record stage runs that pair too.
#
#   BEFORE_SRC=DIR [AFTER_SRC=DIR] [BIN=DIR] bench/trusted-driver.sh > out.txt
#
# BEFORE_SRC and AFTER_SRC are copies of this repository (AFTER_SRC defaults
# to this one). The repository has no commits to name them by, so the driver
# builds every binary itself and first writes their provenance: a sha256 over
# each source tree's go.mod, go.sum and *.go files, and each binary's sha256
# and `go version -m`. The recorded run (bench/results/router/trusted.txt)
# ran an earlier form of this driver on prebuilt binaries; what is known of
# them is in bench/results/router/trusted-provenance.txt.
echo "$0: this driver measured record version 1 code that is no longer in the repository; it cannot run" >&2
exit 1
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
BEFORE_SRC=$(cd "${BEFORE_SRC:?a copy of the repository before the change}" && pwd)
AFTER_SRC=$(cd "${AFTER_SRC:-$ROOT}" && pwd)
BIN=${BIN:-$(mktemp -d "${TMPDIR:-/tmp}/bgw-trusted.XXXXXX")}
mkdir -p "$BIN"
export GOWORK=off GOPROXY=off GOFLAGS=-mod=mod
busy() {
  local a b
  a=$(head -1 /proc/stat); sleep 1; b=$(head -1 /proc/stat)
  awk -v a="$a" -v b="$b" -v n="$(nproc)" 'BEGIN {
    split(a, x); split(b, y); bt = 0; it = 0
    for (i = 2; i <= 9; i++) { d = y[i] - x[i]; bt += d; if (i == 5 || i == 6) it += d }
    printf "%.1f of %d", (bt - it) / bt * n, n }'
}
stamp() { echo "# $(date -u +%FT%TZ) loadavg $(cut -d' ' -f1-3 /proc/loadavg) busy_cpus $(busy)"; }
# srchash: one sha256 over the module files and Go sources of a tree, by
# relative path, so two trees hash equal exactly when those files are equal.
srchash() {
  (cd "$1" && find . \( -path ./bench/out -o -path ./.git \) -prune -o -type f \( -name go.mod -o -name go.sum -o -name '*.go' \) -print |
    LC_ALL=C sort | xargs sha256sum | sha256sum | cut -d' ' -f1)
}
build() { # source, package, binary
  (cd "$1" && go test -c -tags bdk -o "$BIN/$3" "$2") || exit 1
}
build "$BEFORE_SRC" ./internal/verify verify-before.test
build "$AFTER_SRC" ./internal/verify verify-after.test
build "$AFTER_SRC" ./internal/record record-after.test
echo "# provenance source=before sha256=$(srchash "$BEFORE_SRC")"
echo "# provenance source=after sha256=$(srchash "$AFTER_SRC")"
for b in verify-before.test verify-after.test record-after.test; do
  echo "# provenance binary=$b sha256=$(sha256sum "$BIN/$b" | cut -d' ' -f1)"
  go version -m "$BIN/$b" | sed 's/^/# /'
done
PAT='^BenchmarkBatch$/^direct$/^bdk$/^(1x1280|64x1280)$/^steady$'
cd "$AFTER_SRC/internal/verify"
for pass in 1 2; do
  for which in before after; do
    echo "# settings mode=full benchtime=2s count=5 tags=bdk binary=verify-$which.test pass=$pass pattern=$PAT"
    stamp
    "$BIN/verify-$which.test" -test.run '^$' -test.bench "$PAT" -test.benchmem -test.benchtime 2s -test.count 5 -test.timeout 0
    stamp
  done
done
cd ../record
echo "# settings mode=full benchtime=2s count=5 binary=record-after.test pattern=^BenchmarkDecode(Trusted)?8x1280\$"
stamp
"$BIN/record-after.test" -test.run '^$' -test.bench '^BenchmarkDecode(Trusted)?8x1280$' -test.benchmem -test.benchtime 2s -test.count 5 -test.timeout 0
stamp
