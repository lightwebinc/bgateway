#!/usr/bin/env bash
# lab-ping.sh: a live, two-sided IP path through bgateway over the plane, to
# ping across by hand and watch each echo cross as a signed carrier.
#
# Two gateways run on one lab VM that terminates two consumers' BEEF lanes.
# Each side is a network namespace with one address and a shell to type in:
#
#   side A 2001:db8:a::1 --TUN--> bgw-pub A --topic B--> ingress --plane--> lane B --> bgw-router B --TUN--> side B
#   side B 2001:db8:b::1 --TUN--> bgw-pub B --topic A--> ingress --plane--> lane A --> bgw-router A --TUN--> side A
#
# While it is up the two lanes are BORROWED: the units that normally hold
# them (SINK_UNITS) are stopped, and each consumer's BEEF election gains one
# topic. "down" puts both back exactly as "up" found them.
#
#   scripts/lab-ping.sh up          build, stage, elect, start; waits for the first reply
#   scripts/lab-ping.sh shell A|B   a shell inside that side (ping from here)
#   scripts/lab-ping.sh watch A|B   that side's live trace: carriers it publishes, carriers it verifies
#   scripts/lab-ping.sh demo        tmux: both shells above, both traces below
#   scripts/lab-ping.sh capture A|B pcap of that side's lane for 20 s, pulled here, for bgw-dissect
#   scripts/lab-ping.sh status      units, elections and router counters
#   scripts/lab-ping.sh down        stop everything and restore the lanes and elections
#
# Run it on the operator host, which reaches the VM with lxc and the ingress
# directly. Every lab-specific value comes from the environment, usually a
# file named by LAB_PING_ENV (sourced):
#
#   LXC_PROJECT, VM         the lab VM holding both lanes
#   LANE_A, CONSUMER_A      side A's BEEF lane (host:port on the VM) and its consumer id
#   LANE_B, CONSUMER_B      the same for side B
#   SINK_UNITS              the VM units that hold those lanes, stopped while up
#   INGRESS                 the plane's ingress, host:port
#   RELAY_LISTEN            an address on this host the VM can reach; a relay
#                           there forwards the publishers to INGRESS (set it to
#                           INGRESS when the VM reaches the ingress itself)
#   BROKER_URL, BROKER_TOKEN, or BROKER_TOKEN_CMD (prints the token)
#   BROKER_FORWARD          optional command that makes BROKER_URL reachable
#                           (a port-forward); run for each broker call
#
# The routers trust any Merkle root (the lab trees are on a synthetic chain):
# this shows the path and the per-carrier checks, not anchored trust. NACK
# repair is the plane's and stays on.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(dirname "$HERE")
STATE=${STATE:-$HOME/.cache/bgw-lab-ping}
VMDIR=/tmp/bgw-ping
ADDR_A=2001:db8:a::1
ADDR_B=2001:db8:b::1

die() { echo "lab-ping: $*" >&2; exit 1; }
say() { echo "lab-ping: $*"; }

load_env() {
  if [[ -n ${LAB_PING_ENV:-} ]]; then
    # shellcheck disable=SC1090
    source "$LAB_PING_ENV"
  fi
  local v
  for v in LXC_PROJECT VM LANE_A CONSUMER_A LANE_B CONSUMER_B SINK_UNITS INGRESS RELAY_LISTEN BROKER_URL; do
    [[ -n ${!v:-} ]] || die "$v is not set (see the header of $0)"
  done
  if [[ -z ${BROKER_TOKEN:-} && -n ${BROKER_TOKEN_CMD:-} ]]; then
    BROKER_TOKEN=$(eval "$BROKER_TOKEN_CMD")
  fi
  [[ -n ${BROKER_TOKEN:-} ]] || die "BROKER_TOKEN or BROKER_TOKEN_CMD is not set"
}

vm() { lxc exec --project "$LXC_PROJECT" "$VM" -- "$@"; }

# broker METHOD PATH [BODY]: one broker call, through BROKER_FORWARD if set.
broker() {
  local fwd=""
  if [[ -n ${BROKER_FORWARD:-} ]]; then
    $BROKER_FORWARD >/dev/null 2>&1 &
    fwd=$!
    for _ in $(seq 50); do
      curl -s -o /dev/null "$BROKER_URL/" && break
      sleep 0.1
    done
  fi
  local rc=0
  if [[ $1 == GET ]]; then
    curl -sfS -H "Authorization: Bearer $BROKER_TOKEN" "$BROKER_URL$2" || rc=$?
  else
    curl -sfS -X "$1" -H "Authorization: Bearer $BROKER_TOKEN" -H 'Content-Type: application/json' "$BROKER_URL$2" -d "$3" || rc=$?
  fi
  [[ -n $fwd ]] && kill "$fwd" 2>/dev/null
  return $rc
}

# topics_of CONSUMER: that consumer's BEEF topics as a JSON list.
topics_of() {
  broker GET /v1/state | python3 -c '
import json, sys
d = json.load(sys.stdin)
c = d["consumers"]
c = c if isinstance(c, list) else list(c.values())
m = [x for x in c if x.get("id") == sys.argv[1]]
if not m: sys.exit("consumer %s not in the broker state" % sys.argv[1])
s = m[0].get("subscription", {})
if s.get("allBeefTopics"): sys.exit("consumer %s elects all topics: not borrowing it" % sys.argv[1])
print(json.dumps(s.get("beefTopics") or []))' "$1"
}

# elect CONSUMER JSON_LIST
elect() {
  broker POST "/v1/consumers/$1/beef-subscription" "{\"topics\":$2,\"replaceTopics\":true}" >/dev/null
}

plus() { python3 -c 'import json,sys; print(json.dumps(json.loads(sys.argv[1]) + [sys.argv[2]]))' "$1" "$2"; }

cmd_up() {
  load_env
  [[ -e $STATE/saved ]] && die "already up (or not cleanly down): run '$0 down' first ($STATE/saved)"
  local sa sb
  sa=$(topics_of "$CONSUMER_A")
  sb=$(topics_of "$CONSUMER_B")
  local suf
  suf=$(python3 -c 'import random, string; print("".join(random.choices(string.ascii_lowercase, k=6)))')
  local ta=tm_bgw_ping_a_$suf tb=tm_bgw_ping_b_$suf
  cat <<EOF
lab-ping: about to borrow two BEEF lanes on $VM:
  side A: lane $LANE_A, consumer $CONSUMER_A, topics $sa + $ta
  side B: lane $LANE_B, consumer $CONSUMER_B, topics $sb + $tb
  stopping while up: $SINK_UNITS
  relay $RELAY_LISTEN -> $INGRESS on this host
EOF
  if [[ ${LAB_PING_YES:-} != 1 ]]; then
    read -r -p "Go? [y/N] " ok
    [[ $ok == y || $ok == Y ]] || die "not started"
  fi

  say "building"
  (cd "$REPO" && GOWORK=off GOPROXY=off GOFLAGS=-mod=mod CGO_ENABLED=0 go build -o bin/ ./cmd/bgw-pub ./cmd/bgw-router)

  mkdir -p "$STATE"
  {
    echo "CONSUMER_A=$CONSUMER_A SAVED_A='$sa'"
    echo "CONSUMER_B=$CONSUMER_B SAVED_B='$sb'"
  } >"$STATE/saved"

  say "staging on $VM"
  vm rm -rf "$VMDIR"
  vm mkdir -p "$VMDIR"
  local f
  for f in "$REPO/bin/bgw-pub" "$REPO/bin/bgw-router" "$0"; do
    lxc file push --project "$LXC_PROJECT" "$f" "$VM$VMDIR/"
  done
  vm chmod +x "$VMDIR/bgw-pub" "$VMDIR/bgw-router" "$VMDIR/lab-ping.sh"

  if [[ $RELAY_LISTEN != "$INGRESS" ]]; then
    say "relay $RELAY_LISTEN -> $INGRESS"
    sudo systemd-run --quiet --unit bgw-ping-relay socat "TCP-LISTEN:${RELAY_LISTEN##*:},bind=${RELAY_LISTEN%:*},reuseaddr,fork" "TCP:$INGRESS"
  fi

  say "electing $ta on $CONSUMER_A and $tb on $CONSUMER_B"
  elect "$CONSUMER_A" "$(plus "$sa" "$ta")"
  elect "$CONSUMER_B" "$(plus "$sb" "$tb")"

  say "starting both sides on $VM"
  vm env LANE_A="$LANE_A" LANE_B="$LANE_B" TOPIC_A="$ta" TOPIC_B="$tb" \
    SINK_UNITS="$SINK_UNITS" PUB_ADDR="$RELAY_LISTEN" bash "$VMDIR/lab-ping.sh" vm-up

  say "waiting for the edges to take the new topics (first reply)"
  for _ in $(seq 30); do
    if vm ip netns exec bgwA ping -6 -c 1 -W 2 -I "$ADDR_A" "$ADDR_B" >/dev/null 2>&1; then
      say "up: side A reaches side B through the plane"
      cat <<EOF

  $0 demo          both shells and both traces in tmux
  $0 shell A       then: ping $ADDR_B, or curl http://[$ADDR_B]:8080/
  $0 watch B       side B's carriers, live
  $0 down          when done (restores the lanes and elections)
EOF
      return 0
    fi
    sleep 2
  done
  say "no reply after 60 s: see '$0 status' and '$0 watch A'; '$0 down' restores everything"
  return 1
}

cmd_down() {
  load_env
  say "stopping both sides on $VM and restarting $SINK_UNITS"
  vm env SINK_UNITS="$SINK_UNITS" bash -c "if [ -x $VMDIR/lab-ping.sh ]; then bash $VMDIR/lab-ping.sh vm-down; else systemctl start \$SINK_UNITS; fi"
  vm rm -rf "$VMDIR"
  if systemctl is-active --quiet bgw-ping-relay 2>/dev/null; then
    sudo systemctl stop bgw-ping-relay
  fi
  # socat exits 143 on stop, leaving the transient unit failed; clear it so
  # the next `up` can create the unit again.
  sudo systemctl reset-failed bgw-ping-relay 2>/dev/null || true
  if [[ -e $STATE/saved ]]; then
    local CONSUMER_A CONSUMER_B SAVED_A SAVED_B
    # shellcheck disable=SC1091
    source "$STATE/saved"
    say "restoring elections: $CONSUMER_A $SAVED_A, $CONSUMER_B $SAVED_B"
    elect "$CONSUMER_A" "$SAVED_A"
    elect "$CONSUMER_B" "$SAVED_B"
    # The broker's reads are not read-your-write across replicas: re-read.
    local a b
    for _ in 1 2 3 4 5; do
      sleep 1
      a=$(topics_of "$CONSUMER_A") b=$(topics_of "$CONSUMER_B")
      if [[ $a == "$SAVED_A" && $b == "$SAVED_B" ]]; then
        rm -f "$STATE/saved"
        say "restored"
        return 0
      fi
    done
    die "elections read back as $a and $b, not $SAVED_A and $SAVED_B: re-run '$0 down'"
  fi
  say "down (no saved elections to restore)"
}

cmd_shell() {
  load_env
  local s=${1:-}
  [[ $s == A || $s == B ]] || die "shell A or shell B"
  local me peer
  if [[ $s == A ]]; then me=$ADDR_A peer=$ADDR_B; else me=$ADDR_B peer=$ADDR_A; fi
  lxc exec --project "$LXC_PROJECT" "$VM" -t -- ip netns exec "bgw$s" env PEER="$peer" \
    PS1="[bgw side $s $me] \$ " bash --norc -i
}

cmd_watch() {
  load_env
  local s=${1:-}
  [[ $s == A || $s == B ]] || die "watch A or watch B"
  # Refusals of objects that are not bgateway carriers (the lanes' usual
  # topics) are hidden; WATCH_ALL=1 shows them.
  local filter='refused: (not_record|shape)'
  [[ ${WATCH_ALL:-} == 1 ]] && filter='^$^'
  lxc exec --project "$LXC_PROJECT" "$VM" -t -- bash -c \
    "journalctl -f -n 20 -o cat -u bgw-ping-p$s -u bgw-ping-r$s | grep -Ev --line-buffered '$filter'"
}

cmd_demo() {
  load_env
  command -v tmux >/dev/null || die "tmux is not installed"
  local me sess=bgw-ping
  me=$HERE/$(basename "$0")
  tmux kill-session -t $sess 2>/dev/null || true
  tmux new-session -d -s $sess -x 240 -y 60 "$me shell A"
  tmux split-window -t $sess -h "$me shell B"
  tmux split-window -t $sess:0.0 -v "$me watch A"
  tmux split-window -t $sess:0.1 -v "$me watch B"
  tmux send-keys -t $sess:0.0 "ping -c 5 \$PEER; curl http://[\$PEER]:8080/"
  tmux select-pane -t $sess:0.0
  exec tmux attach -t $sess
}

cmd_capture() {
  load_env
  local s=${1:-} secs=${CAPTURE_SECONDS:-20}
  [[ $s == A || $s == B ]] || die "capture A or capture B"
  local lane
  if [[ $s == A ]]; then lane=$LANE_A; else lane=$LANE_B; fi
  local ip=${lane%]:*} port=${lane##*:}
  ip=${ip#[}
  local out
  out=lane$s-$(date -u +%Y%m%dT%H%M%SZ).pcap
  say "capturing side $s's lane ($lane) for $secs s: ping or curl now"
  vm bash -c "timeout $secs tcpdump -i any -s 0 -w $VMDIR/$out 'ip6 host $ip and tcp port $port' 2>/dev/null; true"
  lxc file pull --project "$LXC_PROJECT" "$VM$VMDIR/$out" .
  vm rm -f "$VMDIR/$out"
  say "wrote $out; read it with: bgw-dissect -pcap $out -topic <side $s's topic, in '$0 status'>"
}

cmd_status() {
  load_env
  vm bash -c "systemctl --no-pager --no-legend list-units 'bgw-ping-*' $SINK_UNITS; ip netns list"
  local s p
  for s in A B; do
    p=$([[ $s == A ]] && echo 9741 || echo 9742)
    echo "== router $s"
    vm curl -s "http://[::1]:$p/metrics" 2>/dev/null |
      grep -E '^bgw_router_(records|accepted|signatures|trees_verified|emitted_packets|refused)_total' | grep -v ' 0$' || echo "(not running)"
  done
  echo "== elections"
  echo "A $CONSUMER_A $(topics_of "$CONSUMER_A")"
  echo "B $CONSUMER_B $(topics_of "$CONSUMER_B")"
}

# vm-up and vm-down run ON the VM (as root), from cmd_up and cmd_down.
vm_up() {
  cd "$VMDIR"
  # shellcheck disable=SC2086
  systemctl stop $SINK_UNITS
  local s
  for s in A B; do
    ip tuntap add "bgw${s}in" mode tun
    ip tuntap add "bgw${s}out" mode tun
  done
  # Side A is published on topic B's lane and back: each router takes the
  # topic the other side publishes on.
  cat >policyA.json <<EOF
{"publisher":{"any_funded":true},"topic":["$TOPIC_A"],"inner_src":[{"prefix":"2001:db8::/32"}],"inner_dst":{"prefixes":["2001:db8::/32"]},"proto_port":{"default":"allow"},"mtu":1500}
EOF
  sed "s/$TOPIC_A/$TOPIC_B/" policyA.json >policyB.json
  local run="systemd-run --quiet -p WorkingDirectory=$VMDIR"
  $run --unit bgw-ping-rA ./bgw-router -policy policyA.json -trust-any-root -trace -listen "$LANE_A" -emit tun:bgwAout -metrics '[::1]:9741'
  $run --unit bgw-ping-rB ./bgw-router -policy policyB.json -trust-any-root -trace -listen "$LANE_B" -emit tun:bgwBout -metrics '[::1]:9742'
  # One packet per carrier, and the funding tree in every carrier: a batch
  # sent before an edge takes a fresh election is lost, and with it the tree
  # the later txid-only batches would need.
  local pub=(-addr "$PUB_ADDR" -batch-packets 1 -batch-wait 1ms -tree-every 1 -trace)
  $run --unit bgw-ping-pA ./bgw-pub -tun bgwAin -topic "$TOPIC_B" -identity 'bgw lab ping A' -log A-send.log "${pub[@]}"
  $run --unit bgw-ping-pB ./bgw-pub -tun bgwBin -topic "$TOPIC_A" -identity 'bgw lab ping B' -log B-send.log "${pub[@]}"
  # Side B also serves a page, for TCP across the path: curl from side A.
  mkdir -p www
  echo "Hello from side B. This page crossed the plane inside signed BEEF transactions." >www/index.html
  sleep 1
  # The processes attached to the TUNs in this namespace; now each side's
  # pair moves into its own. (TUNSETIFF looks the name up in the caller's
  # namespace, so the order matters.)
  local me peer
  for s in A B; do
    if [[ $s == A ]]; then me=$ADDR_A peer=2001:db8:b::/48; else me=$ADDR_B peer=2001:db8:a::/48; fi
    ip netns add "bgw$s"
    ip netns exec "bgw$s" ip link set lo up
    ip netns exec "bgw$s" ip -6 addr add "$me/128" dev lo
    local t
    for t in in out; do
      ip link set "bgw$s$t" netns "bgw$s"
      ip netns exec "bgw$s" sysctl -qw "net.ipv6.conf.bgw$s$t.addr_gen_mode=1"
      ip netns exec "bgw$s" ip link set "bgw$s$t" up
    done
    ip netns exec "bgw$s" ip -6 route add "$peer" dev "bgw${s}in"
  done
  $run --unit bgw-ping-www ip netns exec bgwB python3 -m http.server -d www --bind "$ADDR_B" 8080
}

vm_down() {
  systemctl stop 'bgw-ping-*' 2>/dev/null || true
  systemctl reset-failed 'bgw-ping-*' 2>/dev/null || true
  local s t
  for s in A B; do
    ip netns del "bgw$s" 2>/dev/null || true
    for t in in out; do ip tuntap del "bgw$s$t" mode tun 2>/dev/null || true; done
  done
  # shellcheck disable=SC2086
  systemctl start $SINK_UNITS
  # shellcheck disable=SC2086
  systemctl --no-pager --no-legend list-units $SINK_UNITS
}

case ${1:-} in
  up) cmd_up ;;
  down) cmd_down ;;
  shell) cmd_shell "${2:-}" ;;
  watch) cmd_watch "${2:-}" ;;
  demo) cmd_demo ;;
  capture) cmd_capture "${2:-}" ;;
  status) cmd_status ;;
  vm-up) vm_up ;;
  vm-down) vm_down ;;
  *) sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 2 ;;
esac
