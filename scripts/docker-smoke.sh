#!/usr/bin/env bash
# docker-smoke.sh: run the image on one host, local only.
#
#   scripts/docker-smoke.sh [IMAGE]        (default bgateway:latest)
#
# Environment: DURATION (the bench phase, default 2s), SHAPE (packets x
# bytes of a batch, default 8x1280), NAME (the container's name, default
# bgw-smoke).
#
# One container runs bgw-bench for a short phase: a publisher process writes
# delivery records over loopback TCP and the router stage checks every batch
# (the sheet, then each stamp once), applies the policy, rewrites and emits.
# A refused batch or a dropped packet fails the run. Then every command in
# the image prints its usage, which shows each binary starts on this
# platform.
#
# It does not run bgw-pub into bgw-router: a publishing run spends sheets
# minted on a chain (bgw-pub chain mint), and the image carries no node. That
# path is docs/examples.md, "Publisher to router on one host".
#
# Everything it creates is removed on exit. Nothing is pushed and nothing
# leaves the host.
set -euo pipefail

IMAGE=${1:-bgateway:latest}
DURATION=${DURATION:-2s}
SHAPE=${SHAPE:-8x1280}
NAME=${NAME:-bgw-smoke}

cleanup() { docker rm -f "$NAME" >/dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup

echo "== bgw-bench: $SHAPE batches for $DURATION on one core"
out=$(docker run --rm --name "$NAME" --network none --tmpfs /tmp "$IMAGE" \
  bgw-bench -duration "$DURATION" -warmup 500ms -cpus 1 -runs 1 -shapes "$SHAPE" -backends default -tree 64 2>&1) ||
  { echo "$out"; echo "docker-smoke: bgw-bench failed" >&2; exit 1; }
echo "$out"
echo "$out" | grep -q '^RESULT run=1 record=2 ' ||
  { echo "docker-smoke: no RESULT line" >&2; exit 1; }

for cmd in bgw-router bgw-pub bgw-link bgw-dissect; do
  echo "== $cmd -h"
  docker run --rm --network none "$IMAGE" "$cmd" -h 2>&1 | head -3
done
echo "docker-smoke: ok"
