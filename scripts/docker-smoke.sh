#!/usr/bin/env bash
# docker-smoke.sh: run the image end to end on one host, local only.
#
#   scripts/docker-smoke.sh [IMAGE]        (default bgateway:latest)
#
# Three containers on a private Docker network, sharing one volume for the
# logs: bgw-sink on the BEEF lane (verifying every batch, spv-anyroot),
# `bgw-sink relay` standing in for the plane, and bgw-pub publishing into the
# relay as it would into a plane ingress. The sink exits after COUNT/8
# batches; the report joins the send and receive logs. Everything it creates
# is removed on exit. Nothing is pushed and nothing leaves the host.
set -euo pipefail

IMAGE=${1:-bgateway:latest}
COUNT=${COUNT:-1000}
BATCH=${BATCH:-8}
RATE=${RATE:-1000}
NAME=${NAME:-bgw-smoke}
BATCHES=$((COUNT / BATCH))

cleanup() {
  docker rm -f "$NAME-sink" "$NAME-relay" "$NAME-pub" >/dev/null 2>&1 || true
  docker network rm "$NAME" >/dev/null 2>&1 || true
  docker volume rm "$NAME" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

# The volume is mounted over the image's home directory, which the nonroot
# user owns, so Docker initialises it with that ownership and the logs are
# writable.
docker network create "$NAME" >/dev/null
docker volume create "$NAME" >/dev/null
run() { docker run --network "$NAME" -v "$NAME:/home/nonroot" "$@"; }

run -d --name "$NAME-sink" --hostname sink "$IMAGE" \
  bgw-sink -addr ':9171' -verify spv-anyroot -count "$BATCHES" -log recv.log >/dev/null
run -d --name "$NAME-relay" --hostname relay "$IMAGE" \
  bgw-sink relay -listen ':8725' -to "$NAME-sink:9171" >/dev/null

for _ in $(seq 50); do
  if docker logs "$NAME-sink" 2>&1 | grep -q listening &&
     docker logs "$NAME-relay" 2>&1 | grep -q relay; then
    break
  fi
  sleep 0.1
done

echo "== bgw-pub: $COUNT packets in $BATCH-packet batches at $RATE pps"
run --rm --name "$NAME-pub" --hostname pub "$IMAGE" \
  bgw-pub -addr "$NAME-relay:8725" -batch-packets "$BATCH" -batch-wait 20ms \
  -rate "$RATE" -count "$COUNT" -log send.log

status=$(timeout 60 docker wait "$NAME-sink")
echo "== bgw-sink (exit $status)"
docker logs "$NAME-sink" 2>&1
echo "== relay"
docker logs "$NAME-relay" 2>&1
echo "== bgw-sink report"
run --rm "$IMAGE" bgw-sink report -send send.log -recv recv.log

[ "$status" = 0 ] || { echo "docker-smoke: sink exited $status" >&2; exit 1; }
echo "docker-smoke: ok"
