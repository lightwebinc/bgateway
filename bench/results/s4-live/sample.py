#!/usr/bin/env python3
# sample.py CHANNEL OUT STOPFILE: once a second, the agent's and the payee's entry for the channel and the
# router's counters, one TSV line each, until STOPFILE exists.
import json, os, sys, time, urllib.request
ch, out, stop = sys.argv[1:4]
AGENT, PAYEE, ROUTER = "http://127.0.0.1:19602/v1/funded", "http://127.0.0.1:19601/v1/funded", "http://127.0.0.1:19797/metrics"
KEYS = ['bgw_router_channel_decisions_total{result="funded"}', 'bgw_router_channel_decisions_total{result="slow"}',
        'bgw_router_channel_decisions_total{result="stopped"}', 'bgw_router_channel_decisions_total{result="stale"}',
        'bgw_router_emitted_packets_total', 'bgw_router_policy_dropped_packets_total{reason="unfunded_throttle"}',
        'bgw_router_policy_dropped_packets_total{reason="unfunded"}', 'bgw_router_funded_feed_polls_total{result="ok"}',
        'bgw_router_funded_feed_stale', 'bgw_router_usage_records_total']
NAMES = ["door_funded", "door_slow", "door_stopped", "door_stale", "emitted", "unfunded_throttle", "unfunded", "polls_ok", "feed_stale", "usage_records"]
def get(u):
    try:
        with urllib.request.urlopen(u, timeout=2) as r:
            return r.read().decode()
    except Exception:
        return None
def entry(u):
    d = get(u)
    if d is None:
        return "down"
    e = json.loads(d).get("channels", {}).get(ch)
    return "%s/%s" % (e["state"], e["gate"]) if e else "absent"
with open(out, "a") as f:
    f.write("utc\tagent\tpayee\t" + "\t".join(NAMES) + "\n")
    while not os.path.exists(stop):
        t = time.time()
        m = {}
        txt = get(ROUTER) or ""
        for line in txt.splitlines():
            if line and line[0] != "#":
                k, _, v = line.rpartition(" ")
                m[k] = v
        row = [time.strftime("%H:%M:%S", time.gmtime(t)) + ".%03d" % int((t % 1) * 1000), entry(AGENT), entry(PAYEE)] + [m.get(k, "-") for k in KEYS]
        f.write("\t".join(row) + "\n")
        f.flush()
        time.sleep(max(0, 1 - (time.time() - t)))
