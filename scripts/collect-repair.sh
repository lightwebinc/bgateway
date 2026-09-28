#!/usr/bin/env bash
# collect-repair.sh: the plane's NACK and repair counters for an R1.1 run
# window, from a Prometheus HTTP API, so a latency tail in the bgw-sink
# report can be attributed (the sink cannot see repair: a repaired batch
# shows only as latency). Which metrics and why: docs/r1.1-runbook.md
# section 7.
#
#   scripts/collect-repair.sh -prom URL -start T -end T [options]
#       prints the queries and the curl commands, and exits (the default;
#       contacts nothing)
#   R1_OWNER_APPROVED=yes scripts/collect-repair.sh -prom URL -start T -end T [options]
#       runs them: one JSON file per query under -out, then a table
#   scripts/collect-repair.sh -format DIR
#       prints the table from a directory an earlier run wrote (offline)
#
# Options:
#   -prom URL          Prometheus base URL (http://host:9090, no trailing /api)
#   -start T, -end T   the run window: unix seconds or anything GNU date -d
#                      reads (2026-10-01T14:00:00Z)
#   -edge-match M      extra matchers for the edge listener's bsl_* series,
#                      e.g. 'node="edge-a"' (default: every edge)
#   -retry-match M     extra matchers for the retry endpoints' bre_* series
#   -proxy-match M     extra matchers for the ingress proxies' bsp_* series
#   -by LABELS         grouping labels, comma separated (default node)
#   -step D            step of the per-interval profiles (default 30s)
#   -out DIR           output directory (default repair-<start>-<end>)
#
# The query is a read of the devnet metrics store, so it is gated like every
# other R1.1 step: R1_OWNER_APPROVED=yes only after the owner's go.
set -euo pipefail

usage() { sed -n '2,30p' "$0" | sed 's/^# \{0,1\}//'; exit 2; }

PROM= START= END= EDGE_MATCH= RETRY_MATCH= PROXY_MATCH= BY=node STEP=30s OUT= FORMAT_DIR=
while [[ $# -gt 0 ]]; do
  case "$1" in
    -prom) PROM=${2:?}; shift 2 ;;
    -start) START=${2:?}; shift 2 ;;
    -end) END=${2:?}; shift 2 ;;
    -edge-match) EDGE_MATCH=${2:?}; shift 2 ;;
    -retry-match) RETRY_MATCH=${2:?}; shift 2 ;;
    -proxy-match) PROXY_MATCH=${2:?}; shift 2 ;;
    -by) BY=${2:?}; shift 2 ;;
    -step) STEP=${2:?}; shift 2 ;;
    -out) OUT=${2:?}; shift 2 ;;
    -format) FORMAT_DIR=${2:?}; shift 2 ;;
    -h | -help | --help) usage ;;
    *) echo "collect-repair: unknown option $1" >&2; usage ;;
  esac
done

# format DIR: one table row per (query, label set), from the saved JSON.
format() {
  python3 - "$1" <<'PY'
import json, os, sys

d = sys.argv[1]
queries = []
with open(os.path.join(d, "queries.tsv")) as f:
    for line in f:
        name, kind, q = line.rstrip("\n").split("\t", 2)
        queries.append((name, kind, q))
meta = {}
p = os.path.join(d, "window.txt")
if os.path.exists(p):
    with open(p) as f:
        meta = dict(l.rstrip("\n").split("=", 1) for l in f if "=" in l)
print(f"# repair counters, window {meta.get('start', '?')} to {meta.get('end', '?')} ({meta.get('window_s', '?')} s)")
print("# increase() over the window, extrapolated by Prometheus to its edges: read as counts, not exact integers\n")
print("| counter | labels | increase |")
print("| --- | --- | --- |")
profiles = []
for name, kind, q in queries:
    p = os.path.join(d, name + ".json")
    if not os.path.exists(p):
        print(f"| {name} | (not collected) | |")
        continue
    with open(p) as f:
        doc = json.load(f)
    if doc.get("status") != "success":
        print(f"| {name} | query failed: {doc.get('error', '?')} | |")
        continue
    res = doc["data"]["result"]
    if kind == "range":
        profiles.append((name, res))
        continue
    if not res:
        print(f"| {name} | (no series: never incremented on these targets, or the matchers match nothing) | |")
        continue
    for r in sorted(res, key=lambda r: sorted(r["metric"].items())):
        labels = ",".join(f"{k}={v}" for k, v in sorted(r["metric"].items())) or "(all)"
        v = float(r["value"][1])
        print(f"| {name} | {labels} | {v:,.1f} |")
for name, res in profiles:
    print(f"\n## {name} (per step)\n")
    if not res:
        print("(no series)")
        continue
    for r in res:
        labels = ",".join(f"{k}={v}" for k, v in sorted(r["metric"].items())) or "(all)"
        pts = " ".join(f"{float(v):.0f}" for _, v in r["values"])
        print(f"- {labels}: {pts}")
PY
}

if [[ -n "$FORMAT_DIR" ]]; then
  format "$FORMAT_DIR"
  exit 0
fi

[[ -n "$PROM" && -n "$START" && -n "$END" ]] || { echo "collect-repair: -prom, -start and -end are required" >&2; usage; }

epoch() {
  if [[ "$1" =~ ^[0-9]+$ ]]; then echo "$1"; else date -u -d "$1" +%s; fi
}
S=$(epoch "$START")
E=$(epoch "$END")
if (( E <= S )); then
  echo "collect-repair: -end must be after -start" >&2
  exit 2
fi
W=$((E - S))
OUT=${OUT:-repair-$S-$E}

sel() { # base matchers, extra matchers
  local m=$1 x=$2
  [[ -n "$x" ]] && m="${m:+$m,}$x"
  echo "{$m}"
}
EDGE_BEEF=$(sel 'flow="brc148"' "$EDGE_MATCH")
EDGE_ALL=$(sel '' "$EDGE_MATCH")
RETRY=$(sel '' "$RETRY_MATCH")
PROXY=$(sel 'reason=~"beef_.*"' "$PROXY_MATCH")

# name, kind (instant or range), extra grouping labels, metric, selector.
# Instant queries are increase() over the whole window at its end; range
# queries are increase() per -step across it, to line up with loss steps.
QUERIES=(
  "gaps_detected|instant||bsl_gaps_detected_total|$EDGE_BEEF"
  "nacks_dispatched|instant||bsl_nacks_dispatched_total|$EDGE_BEEF"
  "gaps_suppressed|instant||bsl_gaps_suppressed_total|$EDGE_BEEF"
  "gaps_unrecovered|instant||bsl_gaps_unrecovered_total|$EDGE_BEEF"
  "gaps_abandoned|instant|reason|bsl_gaps_abandoned_total|$EDGE_BEEF"
  "gaps_late_filled|instant||bsl_gaps_late_filled_total|$EDGE_BEEF"
  "nacks_throttled|instant||bsl_nacks_throttled_total|$EDGE_BEEF"
  "tail_probes_sent|instant||bsl_tail_probes_sent_total|$EDGE_BEEF"
  "tail_probes_recovered|instant||bsl_tail_probes_recovered_total|$EDGE_BEEF"
  "tail_probes_miss|instant||bsl_tail_probes_miss_total|$EDGE_BEEF"
  "seq_rebaselines|instant||bsl_seq_rebaselines_total|$EDGE_BEEF"
  "nack_flows_refused|instant||bsl_nack_flows_refused_total|$EDGE_BEEF"
  "nack_send_errors|instant|endpoint|bsl_nack_send_errors_total|$EDGE_ALL"
  "reassembly_started|instant||bsl_reassembly_started_total|$EDGE_ALL"
  "reassembly_completed|instant||bsl_reassembly_completed_total|$EDGE_ALL"
  "reassembly_abandoned|instant||bsl_reassembly_abandoned_total|$EDGE_ALL"
  "reassembly_late_fragments|instant||bsl_reassembly_late_fragments_total|$EDGE_ALL"
  "beef_shed|instant|consumer_id|bsl_beef_shed_total|$EDGE_ALL"
  "beef_shed_bytes|instant|consumer_id|bsl_beef_shed_bytes_total|$EDGE_ALL"
  "retry_nack_requests|instant||bre_nack_requests_total|$RETRY"
  "retry_cache_hits|instant||bre_cache_hits_total|$RETRY"
  "retry_cache_misses|instant||bre_cache_misses_total|$RETRY"
  "retry_retransmits|instant||bre_retransmits_total|$RETRY"
  "retry_unicast_retransmits|instant||bre_unicast_retransmits_total|$RETRY"
  "retry_rate_limit_drops|instant|level|bre_rate_limit_drops_total|$RETRY"
  "proxy_beef_drops|instant|reason|bsp_packets_dropped_total|$PROXY"
  "profile_gaps_detected|range||bsl_gaps_detected_total|$EDGE_BEEF"
  "profile_nacks_dispatched|range||bsl_nacks_dispatched_total|$EDGE_BEEF"
  "profile_gaps_unrecovered|range||bsl_gaps_unrecovered_total|$EDGE_BEEF"
  "profile_beef_shed|range|consumer_id|bsl_beef_shed_total|$EDGE_ALL"
)

promql() { # kind, extra labels, metric, selector
  local by=$BY
  [[ -n "$2" ]] && by="${by:+$by,}$2"
  local win=${W}s
  [[ "$1" == range ]] && win=$STEP
  if [[ -n "$by" ]]; then
    echo "sum by ($by) (increase($3$4[$win]))"
  else
    echo "sum(increase($3$4[$win]))"
  fi
}

gated() { [[ "${R1_OWNER_APPROVED:-}" == yes ]]; }

if ! gated; then
  cat <<EOF
==============================================================================
  collect-repair: PRINT ONLY. Nothing was queried.
  This reads the devnet metrics store for an R1.1 run window, an owner
  stop point like every devnet step. Re-run with R1_OWNER_APPROVED=yes after
  the owner's go to execute. Window: $S to $E ($W s), output would be $OUT/
==============================================================================
EOF
fi

if gated; then
  mkdir -p "$OUT"
  printf 'prom=%s\nstart=%s\nend=%s\nwindow_s=%s\nstep=%s\nby=%s\ncollected=%s\n' \
    "$PROM" "$S" "$E" "$W" "$STEP" "$BY" "$(date -u +%FT%TZ)" > "$OUT/window.txt"
  : > "$OUT/queries.tsv"
fi

for spec in "${QUERIES[@]}"; do
  IFS='|' read -r name kind extra metric selector <<< "$spec"
  q=$(promql "$kind" "$extra" "$metric" "$selector")
  if [[ "$kind" == instant ]]; then
    args=(--data-urlencode "query=$q" --data-urlencode "time=$E")
    path=/api/v1/query
  else
    args=(--data-urlencode "query=$q" --data-urlencode "start=$S" --data-urlencode "end=$E" --data-urlencode "step=$STEP")
    path=/api/v1/query_range
  fi
  if gated; then
    printf '%s\t%s\t%s\n' "$name" "$kind" "$q" >> "$OUT/queries.tsv"
    curl -fsS -G "${PROM%/}$path" "${args[@]}" -o "$OUT/$name.json" ||
      echo "{\"status\":\"error\",\"error\":\"curl exit $?\"}" > "$OUT/$name.json"
  else
    printf '%-26s %s\n' "$name" "$q"
    printf '  curl -fsS -G %q' "${PROM%/}$path"
    printf ' %q' "${args[@]}"
    printf '\n'
  fi
done

if gated; then
  format "$OUT" | tee "$OUT/summary.md"
fi
