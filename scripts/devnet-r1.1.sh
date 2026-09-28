#!/usr/bin/env bash
# devnet-r1.1.sh: the R1.1 plane latency profile on devnet (bgw-pub into a
# slot's ingress, bgw-sink on a consumer's BEEF lane). The procedure, its
# prerequisites and its open questions are in docs/r1.1-runbook.md.
#
#   scripts/devnet-r1.1.sh                 print the procedure and exit (the
#                                          default; runs and contacts nothing)
#   scripts/devnet-r1.1.sh -build DIR      build bgw-pub and bgw-sink into DIR
#                                          (local only, no network)
#   scripts/devnet-r1.1.sh -rehearse       run the whole procedure on this host
#                                          over loopback (bgw-sink relay stands
#                                          in for the plane; no devnet)
#   scripts/devnet-r1.1.sh -execute STEP   run ONE step on THIS host against
#                                          devnet; refused unless the
#                                          environment has R1_OWNER_APPROVED=yes
#
# Execute steps and the environment each reads (binaries from BIN, default .):
#   clocks   chronyc tracking and sources into clocks-<host>-<utc>.txt
#            (run on both hosts before and after the window)
#   sink     SINK_LISTEN (where the consumer's BEEF lane lands on this host);
#            runs bgw-sink until interrupted, receive log recv.log
#   pub      INGRESS (the slot's ingress host:port); runs every phase below,
#            send logs send-<size>-<phase>.log
#   report   joins send-*.log and recv.log into r1.1-report.txt, and one
#            report per packet size into r1.1-report-<size>.txt
#
# Devnet runs are an OWNER STOP POINT: announce the run and wait for the
# owner's go. R1_OWNER_APPROVED=yes records that go on the host that runs a
# step; set it only after the owner has said so for this run window. NACK
# repair stays on throughout: nothing here has, or looks for, a switch for it.
set -euo pipefail

TOPIC=${TOPIC:-tm_bgw_lab}
BIN=${BIN:-.}
# The phase plan (runbook section 5). One -batch-wait for every row: 100 ms,
# because a 64-packet batch needs (64 - 1) / 1000 s = 63 ms to fill at
# 1,000 packets per second and bgw-pub warns below 1.2 times that (76 ms);
# the 8 and 16-packet rows fill in 7 and 15 ms and close on size, so the
# larger bound does not touch them. The 1-packet row runs alone at RATE_1PKT
# (default 400 objects per second) because devnet's per-consumer delivery
# budget (tier 3) is 500 objects per second: at 1,000 the edge would shed
# about half, and a shed object reads as loss in the report.
SIZES=${SIZES:-64 512 1280}
BATCH_WAIT=${BATCH_WAIT:-100ms}
RATE=${RATE:-1000}
RATE_1PKT=${RATE_1PKT:-400}
PHASE_SECONDS=${PHASE_SECONDS:-20}
TREE_OUTPUTS=${TREE_OUTPUTS:-256}
LAB_DEPTH=${LAB_DEPTH:-20}

banner() {
  cat <<'EOF'
==============================================================================
  bgateway R1.1 on devnet: OWNER STOP POINT
  Devnet runs wait for the owner's go. Announce the run (hosts, slot,
  consumer, topic, window, expected load) and wait before running anything.
  Default mode only PRINTS the procedure; nothing below has been run.
  -execute refuses unless R1_OWNER_APPROVED=yes, set after the owner's go.
  NACK repair stays on throughout: there is no switch for it and none is to
  be looked for. Lateness is the router's own decision, never the plane's.
==============================================================================
EOF
}

# pub_cmds ADDR COUNT_SCALE LOGDIR: every phase of the plan, one bgw-pub run
# per (packet size, phase). COUNT_SCALE divides the per-phase packet count
# (1 for the real run, larger for a rehearsal).
pub_cmds() {
  local addr=$1 scale=$2 dir=$3 size
  for size in $SIZES; do
    echo "$BIN/bgw-pub -addr $addr -topic $TOPIC -batch-packets 1 -batch-wait $BATCH_WAIT -packet-size $size -rate $RATE_1PKT -count $((RATE_1PKT * PHASE_SECONDS / scale)) -tree-outputs $TREE_OUTPUTS -lab-depth $LAB_DEPTH -limit open -log $dir/send-$size-a.log"
    echo "$BIN/bgw-pub -addr $addr -topic $TOPIC -batch-packets 8,16,64 -batch-wait $BATCH_WAIT -packet-size $size -rate $RATE -count $((RATE * PHASE_SECONDS / scale)) -tree-outputs $TREE_OUTPUTS -lab-depth $LAB_DEPTH -limit open -log $dir/send-$size-b.log"
  done
}

print_procedure() {
  banner
  cat <<EOF

Placeholders (fill in; documentation names only):
  PUB_HOST        host that runs bgw-pub (near the publishing slot)
  SINK_HOST       host behind the consumer tunnel whose BEEF lane lands locally
  INGRESS         the slot's ingress: host:8725 (open tx port, takes 0xBEEF
                  records) or host:8728 (dedicated BEEF lane, if the door
                  runs it)
  SINK_LISTEN     where the consumer's BEEF lane lands on SINK_HOST (the
                  consumer's beef_addrs entry; overlay slots use port 9171)
  CONSUMER_ID     the consumer (cn_...) that owns that BEEF lane
  BROKER          the broker API base URL, with the operator's credentials
  PROM            the devnet Prometheus base URL (for collect-repair.sh)
  TOPIC           $TOPIC   (design section 3.2: tm_bgw_<net>)

0. What travels (so a surprise is recognisable)
   Publisher -> ingress: BRC-149 submission records, back to back on one TCP
     connection: u16 0xBEEF | u8 0x01 | u8 topicCount=1 | u8 len | topic |
     u32 BE objectLen | BEEF object (Atomic BEEF for a tree's first batch,
     BEEF V2 with the tree as a txid-only parent after it).
   Edge -> consumer lane: BRC-149 delivery records, back to back on a
     long-lived TCP connection the edge listener dials: TopicID[32] |
     u32 BE payloadLen | payload, the payload being the submission record
     verbatim. ContentID = SHA-256d(submission record) on both sides.
   The open ingress delivers exactly one topic per record (topic[0]).
   The carriers are non-final and spend outputs of trees on a synthetic lab
   chain: the plane checks grammar, size, marker, topics, dedup and rate,
   never SPV, so it carries them; only bgw-sink -verify spv-anyroot reads
   them, and it accepts every root.

1. Clocks (both hosts, before and after the run; keep the files)
     R1_OWNER_APPROVED=yes scripts/devnet-r1.1.sh -execute clocks
   (chronyc tracking; chronyc sources -v). Every cross-host latency number
   carries the recorded offset as error.

2. Build and stage (on a build host; binaries are local, never published)
     scripts/devnet-r1.1.sh -build bin
     scp bin/bgw-pub  PUB_HOST:bgw-pub
     scp bin/bgw-sink SINK_HOST:bgw-sink
   and copy this script to both hosts.

3. Elect the topic on the consumer (declarative: the list is the WHOLE set)
   Read the consumer's current beef topics first and keep them in the list,
   or the call removes them. An empty election delivers nothing.
     printf '%s' $TOPIC | sha256sum          # the TopicID to look for
     curl -sS -X POST "\$BROKER/v1/consumers/CONSUMER_ID/beef-subscription" \\
       -H 'Content-Type: application/json' \\
       -d '{"topics":["<existing topics...>","$TOPIC"],"replaceTopics":true}'
   Or: portal, Tunnels page, the tunnel's Topics box (same route).
   The change reaches the edge on its next snapshot pull (hot-applied, no
   converge). Confirm the edge snapshot's projected topic_ids contains the
   TopicID above before step 4.

4. Start the sink on SINK_HOST (it must be listening before the edge dials)
     SINK_LISTEN=... R1_OWNER_APPROVED=yes scripts/devnet-r1.1.sh -execute sink
   which runs:
     $BIN/bgw-sink -addr SINK_LISTEN -topic $TOPIC -log recv.log -verify spv-anyroot -backend decred
   spv-anyroot times carrier shape, the one ECDSA signature and the Merkle
   path, and accepts every root: it measures cost, never trust. Use
   -verify none (SINK_VERIFY=none) for a pure latency run.

5. Publish from PUB_HOST
     INGRESS=... R1_OWNER_APPROVED=yes scripts/devnet-r1.1.sh -execute pub
   which runs, per packet size, the 1-packet row alone at $RATE_1PKT objects
   per second and the 8, 16 and 64-packet rows at $RATE packets per second,
   about $PHASE_SECONDS s per phase, -batch-wait $BATCH_WAIT for every row:
$(pub_cmds INGRESS 1 . | sed 's/^/     /')
   Why the wait is 100 ms: a 64-packet batch needs 63 ms to fill at
   $RATE pps, and bgw-pub warns (and the 64-packet size goes unmeasured)
   when -batch-wait is under 1.2 times the fill time. The 8 and 16-packet
   rows fill in 7 and 15 ms and close on size.
   Why the 1-packet row is at $RATE_1PKT: it is one object per packet, and
   devnet's per-consumer delivery budget (tier 3) is 500 objects per second
   for everything the consumer elected; above it the edge sheds, unbilled,
   and the report reads the shed as loss. The door tiers (2,000 objects per
   second per source /64, 20,000 per door) do not bind at these rates.
   Seq starts at the current unix microseconds, so runs never collide and
   the send logs may be concatenated.

6. Injected loss (repair-tail rows; runbook section 6). Described, never
   scripted: the loss step is an owner-approved devnet change made by hand
   and removed by hand. Repeat step 5 for 1280-byte packets only, under
   each loss step, with repair on as always.

7. Collect, while the run window is fresh (Prometheus keeps it for a while,
   but not forever):
     scripts/collect-repair.sh -prom PROM -start <UTC start> -end <UTC end> \\
       -edge-match 'node="<edge>"' -out repair/
   (print-only unless R1_OWNER_APPROVED=yes). Then clocks again on both
   hosts (step 1).

8. Report (anywhere both logs are)
     R1_OWNER_APPROVED=yes scripts/devnet-r1.1.sh -execute report
   which runs:
     cat send-*.log > send.log
     $BIN/bgw-sink report -send send.log -recv recv.log -out r1.1-report.txt
   and one report per packet size (r1.1-report-<size>.txt), its receive
   lines picked by the (pub, seq) pairs of that size's send logs.

9. Restore
   - stop bgw-sink (Ctrl-C)
   - remove $TOPIC from the consumer's election with the same
     declarative call, listing only the topics that were there before
   - confirm every injected loss step is removed
   - delete the staged binaries and logs from both hosts once the report
     is filed

Never: disable or bypass NACK repair; promote anything above devnet; run a
step before the owner's go.

Rehearse on one host first (loopback stand-in, no plane involved):
     scripts/devnet-r1.1.sh -rehearse
EOF
}

need() { # name: refuse when the environment variable is unset
  if [[ -z "${!1:-}" ]]; then
    echo "devnet-r1.1: $1 is not set (see the placeholders in the printed procedure)" >&2
    exit 2
  fi
}

gate() {
  if [[ "${R1_OWNER_APPROVED:-}" != yes ]]; then
    banner >&2
    echo "devnet-r1.1: refused: -execute needs R1_OWNER_APPROVED=yes, set only after the owner's go for this run window" >&2
    exit 3
  fi
}

run_pub() { # addr scale dir
  local line argv
  while IFS= read -r line; do
    echo ">> $line"
    read -ra argv <<< "$line" # split on spaces with no pathname expansion ([::1])
    "${argv[@]}"
  done < <(pub_cmds "$@")
}

build() {
  local dir=$1 root
  root=$(cd "$(dirname "$0")/.." && pwd)
  mkdir -p "$dir"
  dir=$(cd "$dir" && pwd)
  (cd "$root" && GOWORK=off GOFLAGS=${GOFLAGS:--mod=mod} GOPROXY=${GOPROXY:-off} \
    go build -o "$dir/" ./cmd/bgw-pub ./cmd/bgw-sink)
  echo "built $dir/bgw-pub $dir/bgw-sink"
}

# report DIR: one report over every send log, and one per packet size. The
# receive log is split by the (pub, seq) pairs each size's send logs name, so
# a per-size report never counts the other sizes' batches as unknown.
report() {
  local d=$1 size
  cat "$d"/send-*.log > "$d/send.log"
  "$BIN/bgw-sink" report -send "$d/send.log" -recv "$d/recv.log" -out "$d/r1.1-report.txt"
  echo "report: $d/r1.1-report.txt"
  for size in $SIZES; do
    compgen -G "$d/send-$size-*.log" > /dev/null || continue
    cat "$d"/send-"$size"-*.log > "$d/joined-send-$size.log"
    awk 'function key(   i, p, q) {
           for (i = 2; i <= NF; i++) { if ($i ~ /^pub=/) p = $i; if ($i ~ /^seq=/) q = $i }
           return p " " q
         }
         NR == FNR { if ($1 == "send") keep[key()] = 1; next }
         /^#/ || ($1 == "recv" && (key() in keep))' \
      "$d/joined-send-$size.log" "$d/recv.log" > "$d/joined-recv-$size.log"
    "$BIN/bgw-sink" report -send "$d/joined-send-$size.log" -recv "$d/joined-recv-$size.log" \
      -out "$d/r1.1-report-$size.txt"
    echo "report: $d/r1.1-report-$size.txt"
  done
}

rehearse() {
  local work pids=()
  work=$(mktemp -d "${TMPDIR:-/tmp}/bgw-r1.1-rehearse.XXXXXX")
  echo "rehearsal in $work (loopback only)"
  build "$work/bin"
  BIN=$work/bin
  trap 'kill "${pids[@]}" 2>/dev/null || true' EXIT
  "$BIN/bgw-sink" -addr '[::1]:19171' -topic "$TOPIC" -log "$work/recv.log" -verify spv-anyroot -backend decred &
  pids+=($!)
  sleep 0.5
  "$BIN/bgw-sink" relay -listen '[::1]:18725' -to '[::1]:19171' &
  pids+=($!)
  sleep 0.5
  run_pub '[::1]:18725' "${REHEARSE_SCALE:-20}" "$work"
  sleep 1
  kill -INT "${pids[@]}" 2>/dev/null || true
  wait "${pids[@]}" 2>/dev/null || true
  trap - EXIT
  report "$work"
  cat "$work/r1.1-report.txt"
  echo "rehearsal output kept in $work"
}

case "${1:-}" in
  "" | -print | -h | -help | --help)
    print_procedure
    ;;
  -build)
    build "${2:-bin}"
    ;;
  -rehearse)
    rehearse
    ;;
  -execute)
    step=${2:-}
    case "$step" in
      clocks | sink | pub | report) ;;
      *) echo "devnet-r1.1: -execute needs a step: clocks, sink, pub or report" >&2; exit 2 ;;
    esac
    gate
    banner
    case "$step" in
      clocks)
        f="clocks-$(hostname -s)-$(date -u +%Y%m%dT%H%M%SZ).txt"
        { date -u +%FT%TZ; chronyc tracking; chronyc sources -v; } | tee "$f"
        echo "recorded $f"
        ;;
      sink)
        need SINK_LISTEN
        exec "$BIN/bgw-sink" -addr "$SINK_LISTEN" -topic "$TOPIC" -log recv.log \
          -verify "${SINK_VERIFY:-spv-anyroot}" -backend "${SINK_BACKEND:-decred}"
        ;;
      pub)
        need INGRESS
        run_pub "$INGRESS" 1 .
        ;;
      report)
        report .
        ;;
    esac
    ;;
  *)
    echo "devnet-r1.1: unknown mode $1 (none, -build DIR, -rehearse, -execute STEP)" >&2
    exit 2
    ;;
esac
