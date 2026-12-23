#!/usr/bin/env python3
# condense.py: the decision timeline from log/timeline.tsv: each change of the agent's channel entry,
# with the router's counters, and the door decisions and packets per state span.
import csv
rows = list(csv.DictReader(open("log/timeline.tsv"), delimiter="\t"))
def n(r, k):
    try: return int(float(r[k]))
    except ValueError: return 0
print("| UTC | Agent feed (state/gate) | Door funded | slow | stopped | Emitted | unfunded_throttle | unfunded |")
print("|---|---|---|---|---|---|---|---|")
spans, prev, start = [], None, None
for r in rows:
    if r["agent"] != prev:
        print("| %s | %s | %d | %d | %d | %d | %d | %d |" % (r["utc"][:12], r["agent"], n(r,"door_funded"), n(r,"door_slow"), n(r,"door_stopped"), n(r,"emitted"), n(r,"unfunded_throttle"), n(r,"unfunded")))
        if start: spans.append((start, r))
        start, prev = r, r["agent"]
spans.append((start, rows[-1]))
print()
print("| Span | Agent feed | Seconds | Door funded | slow | stopped | Emitted | throttle-refused | unfunded |")
print("|---|---|---|---|---|---|---|---|---|")
import datetime
def ts(s): return datetime.datetime.strptime(s, "%H:%M:%S.%f")
for a, b in spans:
    d = lambda k: n(b,k) - n(a,k)
    print("| %s to %s | %s | %.0f | %d | %d | %d | %d | %d | %d |" % (a["utc"][:8], b["utc"][:8], a["agent"], (ts(b["utc"])-ts(a["utc"])).total_seconds(),
        d("door_funded"), d("door_slow"), d("door_stopped"), d("emitted"), d("unfunded_throttle"), d("unfunded")))
