#!/bin/bash
# run.sh: program 39 S4 acceptance on the lab chain, on one lab host, all on loopback.
# A gateway-v1 channel funded from lab wallet 3331 (bflow-payer, payer key = the bgw-pub home's identity key),
# a bflow-payee (lab payee key) and a verify-only bflow-agent whose feed gates a bgw-router that registers
# the channel in funded.channels; bgw-pub sends batches to the router (-deliver).
# Phases: funded -> payer stopped (lapse: slow, delinquent: stop) -> payer back (funded) -> close.
# Run under: flock -s LAB/plane.lock ./run.sh
R=RUN; B=$R/bin; L=$R/log; C=$R/cfg
H=HOMES/bgw-s4; K=HOMES/bflow-s4
A=http://192.0.2.11:20090
REAL="-header-source chaintracks:http://127.0.0.1:8090/chaintracks/v2 -regtest -settle arcade:http://192.0.2.10:8080 -chain-view asset:http://192.0.2.11:20090"
AGENTREAL="-header-source chaintracks:http://127.0.0.1:8090/chaintracks/v2 -regtest"
PAYEE_KEY=0289957849c4fe6daaa635c2dcec8ab082f9cd32faf2bce9b3cf5de6926dbe0e73
TOPIC=tm_bgw_s4
mkdir -p $L $C
exec > >(tee -a $L/run.log) 2>&1
T() { echo "=== $(date -u +%H:%M:%S.%3N) $*" | tee -a $L/phases.log; }
fstate() { curl -s -m 2 http://127.0.0.1:19602/v1/funded | python3 -c 'import sys,json
try:
  e=json.load(sys.stdin).get("channels",{}).get(sys.argv[1]); print(e["state"] if e else "absent")
except Exception: print("down")' $CH; }
metric() { curl -s -m 2 http://127.0.0.1:19797/metrics | awk -v k="$1" '$1==k {print $2}'; }
waitfor() { # waitfor SECONDS WHAT CMD...: poll CMD every second until it succeeds
  local n=$1 what=$2; shift 2
  for ((i = 0; i < n; i++)); do "$@" && { T "reached: $what"; return 0; }; sleep 1; done
  T "TIMEOUT after ${n}s: $what"; return 1; }
is_state() { [ "$(fstate)" = "$1" ]; }
rose() { local v; v=$(metric "$1"); [ -n "$v" ] && [ "${v%.*}" -gt "$2" ]; }
use_snap() { # use_snap LABEL: one-off readings beside the running collectors
  { echo "### $1 $(date -u +%H:%M:%S)"; cat /proc/pressure/cpu /proc/pressure/memory /proc/pressure/io;
    free -m; ss -s | head -3; nstat -az TcpRetransSegs TcpExtListenDrops TcpExtTCPBacklogDrop IpInDiscards UdpRcvbufErrors 2>/dev/null;
    awk '{print "softnet_dropped_cpu" NR-1, strtonum("0x"$2)}' /proc/net/softnet_stat | awk '$2>0';
    ip -s link show lo | sed -n 3,6p; cat /proc/loadavg; } >> $L/use-snap.log 2>&1; }
PIDS=()
stopall() { for p in "${PIDS[@]}"; do kill -INT $p 2>/dev/null; done; sleep 3; for p in "${PIDS[@]}"; do kill $p 2>/dev/null; done; }

T "START host $(hostname) bflow $(cd /var/tmp/bflow-l97-seam && git rev-parse --short HEAD) bgateway $(cd /var/tmp/bgw-l97-s4 && git rev-parse --short HEAD)"
LAB/labnow L97-S4 "agent L97 S4 live: channel sender on the lab chain, one lab host, loopback only (bgw-router, bgw-pub, bflow payee/agent/payer, wallet 3331), plane.lock -s, until about $(date -u -d '+40 min' +%H:%M)Z, pid $$"
PUB=$($B/bgw-pub chain status -home $H | awk '/^identity key/ {print $3}')
T "publisher (payer) key $PUB"
$B/bgw-pub chain status -home $H -asset $A > $L/home-before.txt 2>&1

# USE collectors for the whole run, 5 s intervals.
mpstat -P ALL 5 > $L/use-mpstat.log 2>&1 & UPIDS="$!"
vmstat -t 5 > $L/use-vmstat.log 2>&1 & UPIDS="$UPIDS $!"
iostat -dxt 5 > $L/use-iostat.log 2>&1 & UPIDS="$UPIDS $!"
sar -n DEV,EDEV 5 > $L/use-sar-net.log 2>&1 & UPIDS="$UPIDS $!"
pidstat -h -u -r -d -C 'bgw-|bflow-' 5 > $L/use-pidstat.log 2>&1 & UPIDS="$UPIDS $!"
T "USE before (30 s, nothing of ours running)"
use_snap before-start; sleep 30; use_snap before-end

# Headers for the router: back past both sheets of the home.
$B/bgw-pub chain headers -asset $A -from 27400 -out $C/headers.txt 2> $L/headers.log

# The proposal and the router's policy registering the channel.
$B/bflow-sim contract -schema gateway-v1 -subject $PUB -interval 10 -in 45s | $R/mkcontract.py $PUB > $C/proposal.json
CH=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["channel_id"])' $C/proposal.json)
T "channel $CH"
printf '{"publisher": {"allow": ["%s"]}, "topic": ["%s"],\n "inner_src": [{"prefix": "2001:db8::/64"}],\n "inner_dst": {"prefixes": ["2001:db8::/48"]},\n "funded": {"unknown": "dropped", "channels": {"%s": "%s"}}}\n' $PUB $TOPIC $PUB $CH > $C/policy.json

touch $R/.sample-stop; rm -f $R/.sample-stop
$B/bgw-router -policy $C/policy.json -headers $C/headers.txt -stamps-log $L/router-stamps.log -listen '[::1]:18740' \
  -metrics 127.0.0.1:19797 -usage-listen 127.0.0.1:19741 -usage-period 10s \
  -funded-feed http://127.0.0.1:19602/v1/funded -funded-poll 1s -emit discard 2> $L/router.log & PIDS+=($!); RPID=$!
$B/bflow-payee -lab-key payee -listen 127.0.0.1:19600 -http 127.0.0.1:19601 -state-dir $K/payee \
  -meter bgw-tap:http://127.0.0.1:19741 -escalations $L/escalations.jsonl $REAL 2> $L/payee.log & PIDS+=($!)
sleep 2
$B/bflow-agent -payee-key $PAYEE_KEY -channel $CH -tee 127.0.0.1:19601 -http 127.0.0.1:19602 \
  -meter bgw-tap:http://127.0.0.1:19741 $AGENTREAL 2> $L/agent.log & PIDS+=($!)
$R/sample.py $CH $L/timeline.tsv $R/.sample-stop & SPID=$!
T "router, payee, agent up; payer proposes and funds leg 1 from wallet 3331"
PAYER_ARGS="-key-file $K/payer.key -payee 127.0.0.1:19600 -state $K/payer.json -meter bgw-tap:http://127.0.0.1:19741 -deposit 15000 $REAL -wallet json+http://127.0.0.1:3331 -wallet-budget 48300"
$B/bflow-payer $PAYER_ARGS -contract $C/proposal.json 2> $L/payer-1.log & PAYER=$!
waitfor 900 "the agent's feed shows the channel funded" is_state funded || { T "ABORT"; touch $R/.sample-stop; stopall; kill -INT $PAYER; kill $UPIDS; exit 1; }
use_snap funded-before-traffic

T "bgw-pub starts: 32 packets/s of 1024 bytes in 32-packet batches (one stamp a second)"
$B/bgw-pub -chain-home $H -deliver -addr '[::1]:18740' -topic $TOPIC -rate 32 -packet-size 1024 -batch-packets 32 \
  -batch-wait 1s -count 0 -log $L/send.log 2> $L/pub.log & PUBPID=$!
F0=$(metric 'bgw_router_channel_decisions_total{result="funded"}'); F0=${F0:-0}
waitfor 60 "the door forwards (decisions funded rise)" rose 'bgw_router_channel_decisions_total{result="funded"}' $F0
T "FUNDED phase: 180 s"
sleep 60; use_snap funded; sleep 120

T "PAYER STOPS PAYING: bflow-payer interrupted (pid $PAYER)"
S0=$(metric 'bgw_router_channel_decisions_total{result="slow"}'); X0=$(metric 'bgw_router_channel_decisions_total{result="stopped"}')
kill -INT $PAYER; wait $PAYER; T "payer exited $?"
waitfor 900 "the feed shows the channel lapsed (throttled)" is_state throttled
waitfor 60 "the door slows (decisions slow rise)" rose 'bgw_router_channel_decisions_total{result="slow"}' ${S0%.*}
use_snap slowed
waitfor 900 "the feed shows the channel dropped (delinquent)" is_state dropped
waitfor 60 "the door stops (decisions stopped rise)" rose 'bgw_router_channel_decisions_total{result="stopped"}' ${X0%.*}
T "STOPPED: holding 45 s"
sleep 20; use_snap stopped; sleep 25

T "PAYER PAYS AGAIN: bflow-payer restarted from its state file, closes after 150 s"
F1=$(metric 'bgw_router_channel_decisions_total{result="funded"}')
$B/bflow-payer $PAYER_ARGS -close-after 150s 2> $L/payer-2.log & PAYER=$!
waitfor 600 "the feed shows the channel funded again" is_state funded
waitfor 60 "the door forwards again (decisions funded rise)" rose 'bgw_router_channel_decisions_total{result="funded"}' ${F1%.*}
sleep 30; use_snap resumed
waitfor 1200 "the payer closes the channel and exits" bash -c "! kill -0 $PAYER 2>/dev/null"
wait $PAYER; T "payer exited $?"
X1=$(metric 'bgw_router_channel_decisions_total{result="stopped"}')
waitfor 120 "the feed shows the channel closed" bash -c "curl -s -m2 http://127.0.0.1:19602/v1/funded | grep -q '\"gate\":\"closed\"'"
waitfor 60 "the door stops the closed channel's sender" rose 'bgw_router_channel_decisions_total{result="stopped"}' ${X1%.*}
sleep 15; use_snap closed

T "END: stopping bgw-pub, then the rest"
kill -INT $PUBPID; wait $PUBPID
curl -s -m 2 http://127.0.0.1:19797/metrics > $L/router-final.prom
curl -s -m 2 http://127.0.0.1:19602/v1/funded > $L/agent-final.json
curl -s -m 2 http://127.0.0.1:19601/v1/funded > $L/payee-final.json
touch $R/.sample-stop; wait $SPID
stopall
T "USE after (30 s)"
use_snap after-start; sleep 30; use_snap after-end
kill $UPIDS 2>/dev/null
$B/bgw-pub chain status -home $H -asset $A > $L/home-after.txt 2>&1
LAB/labnow L97-S4 "DONE agent L97 S4 live run ended $(date -u +%H:%M)Z; nothing running; NO lock held"
T "DONE"
