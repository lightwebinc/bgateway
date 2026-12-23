#!/usr/bin/env python3
"""Summarize bench/out: the median of every metric per benchmark (over -count
runs), one Markdown table per output file; for the parallel benchmarks and the
bgw-bench runs, min, median and max per row and efficiency ranges against one
worker (lowest N-worker rate over N times the highest 1-worker rate, to the
highest over N times the lowest); and the plane bytes per batch (obj-B, and
plane-B from BenchmarkBatch: the delivery record plus the 92-byte frame header)
from the planeb stage, or from the verify stage when planeb did not run.
Works on a full run (bench/out) and a quick one (bench/out/quick) alike; each
section lists the settings its stage ran with. The recorded runs the
measurements cite are kept, tracked, under bench/results/.

Usage: bench/summarize.py bench/out > bench/out/summary.md
"""
import os
import re
import statistics
import sys

LINE = re.compile(r"^(Benchmark\S+?)(?:-(\d+))?\s+(\d+)\s+(.*)$")
ORDER = ["ns/op", "cpu-ns/op", "ns/pkt", "ns/node", "ns/output", "MB/s",
         "batches/s", "pkts/s", "obj-B", "plane-B", "B/op", "allocs/op"]
STAGES = ["primitives", "ecdsa", "carrier", "coldtree", "record", "gobdkraw", "policy", "fabric", "bca", "verify", "planeb", "batchcpu", "parallel"]


def parse(path):
    runs = {}
    order = []
    loads = []
    with open(path) as f:
        for line in f:
            if line.startswith("# ") and ("loadavg" in line or line.startswith("# settings ")):
                loads.append(line.strip()[2:])
            m = LINE.match(line.strip())
            if not m:
                continue
            name, procs, _, rest = m.groups()
            key = (name, procs or "")
            if key not in runs:
                runs[key] = {}
                order.append(key)
            f2 = rest.split()
            for i in range(0, len(f2) - 1, 2):
                try:
                    v = float(f2[i])
                except ValueError:
                    continue
                runs[key].setdefault(f2[i + 1], []).append(v)
    return order, runs, loads


def fmt(v):
    if v >= 100:
        return f"{v:,.0f}"
    if v >= 10:
        return f"{v:.1f}"
    return f"{v:.2f}"


def table(order, runs):
    units = set()
    for k in order:
        units.update(runs[k])
    cols = [u for u in ORDER if u in units] + sorted(units - set(ORDER))
    out = ["| benchmark | procs | runs | " + " | ".join(f"median {u}" for u in cols) + " |",
           "|" + " --- |" * (3 + len(cols))]
    for k in order:
        r = runs[k]
        n = max(len(v) for v in r.values())
        cells = []
        for u in cols:
            cells.append(fmt(statistics.median(r[u])) if u in r else "")
        spread = ""
        if "ns/op" in r and len(r["ns/op"]) > 1:
            lo, hi = min(r["ns/op"]), max(r["ns/op"])
            spread = f" (ns/op {fmt(lo)} to {fmt(hi)})"
        out.append(f"| {k[0][len('Benchmark'):]} | {k[1]} | {n}{spread} | " + " | ".join(cells) + " |")
    return "\n".join(out)


def eff(lo_n, hi_n, one, n):
    if not one or n == 1:
        return ""
    return f"{lo_n / (n * max(one)):.2f} to {hi_n / (n * min(one)):.2f}"


def parallel(order, runs, metric="pkts/s"):
    """Ranges of a RunParallel metric per benchmark and -cpu value."""
    rows = [k for k in order if metric in runs[k]]
    if not rows:
        return ""
    out = [f"| benchmark | workers | runs | {metric} min | median | max | efficiency vs 1 worker |",
           "|" + " --- |" * 7]
    for k in rows:
        v = runs[k][metric]
        n = int(k[1] or 1)
        one = runs.get((k[0], ""), {}).get(metric)
        out.append(f"| {k[0][len('Benchmark'):]} | {n} | {len(v)} | {fmt(min(v))} | {fmt(statistics.median(v))} | "
                   f"{fmt(max(v))} | {eff(min(v), max(v), one, n)} |")
    return "\n".join(out)


def cpuwall(order, runs):
    rows = [k for k in order if "cpu-ns/op" in runs[k]]
    if not rows:
        return ""
    out = ["| benchmark | wall ns/op min to max | cpu-ns/op min to max | CPU share of wall, per run |",
           "|" + " --- |" * 4]
    for k in rows:
        w, c = runs[k]["ns/op"], runs[k]["cpu-ns/op"]
        ratios = [ci / wi for ci, wi in zip(c, w)]
        out.append(f"| {k[0][len('Benchmark'):]} | {fmt(min(w))} to {fmt(max(w))} | {fmt(min(c))} to {fmt(max(c))} | "
                   f"{min(ratios):.2f} to {max(ratios):.2f} |")
    return "\n".join(out)


def planebytes(order, runs):
    """Plane bytes per batch: one row per steady BenchmarkBatch shape and
    backend. The sizes are deterministic, so every run reads the same."""
    rows = [k for k in order if "plane-B" in runs[k]]
    if not rows:
        return ""
    out = ["| benchmark | obj-B | plane-B | plane-B over obj-B |", "|" + " --- |" * 4]
    for k in rows:
        o = statistics.median(runs[k].get("obj-B", [0]))
        pl = statistics.median(runs[k]["plane-B"])
        ratio = f"{pl / o:.3f}" if o else ""
        out.append(f"| {k[0][len('Benchmark'):]} | {o:,.0f} | {pl:,.0f} | {ratio} |")
    return "\n".join(out)


def e2e(path):
    rows = []
    with open(path) as f:
        for line in f:
            if line.startswith("RESULT "):
                rows.append(dict(kv.split("=", 1) for kv in line.split()[1:]))
    if not rows:
        return ""
    groups = {}
    order = []
    for r in rows:
        # Old result files hold record version 1 lines, which carry no record=; they never share a row with version 2.
        k = (r["backend"] + ("" if r.get("record", "1") == "1" else " v" + r["record"]), r.get("path", "n/a"), r["shape"], int(r["cores"]))
        if k not in groups:
            groups[k] = []
            order.append(k)
        groups[k].append(r)
    out = ["| backend | path | shape | cores | runs | packets/s min | median | max | per core median | batches/s median | "
           "efficiency vs 1 core | router CPU util | publisher CPUs | other tenants' CPUs |",
           "|" + " --- |" * 14]
    for k in order:
        g = groups[k]
        pk = [float(r["pkts_per_s"]) for r in g]
        bt = [float(r["batches_per_s"]) for r in g]
        one = [float(r["pkts_per_s"]) for r in groups.get((k[0], k[1], k[2], 1), [])]
        util = [float(r["cpu_util"]) for r in g]
        pub = [float(r.get("pub_cpus", "nan")) for r in g]
        oth = [float(r.get("other_cpus", "nan")) for r in g]
        rng = lambda v, f="{:.2f}": f"{f.format(min(v))} to {f.format(max(v))}"
        out.append(f"| {k[0]} | {k[1]} | {k[2]} | {k[3]} | {len(g)} | {min(pk):,.0f} | {statistics.median(pk):,.0f} | "
                   f"{max(pk):,.0f} | {statistics.median(pk) / k[3]:,.0f} | {statistics.median(bt):,.0f} | "
                   f"{eff(min(pk), max(pk), one, k[3])} | {rng(util)} | {rng(pub)} | {rng(oth, '{:.1f}')} |")
    return "\n".join(out)


def main():
    d = sys.argv[1] if len(sys.argv) > 1 else "bench/out"
    print("# bgateway benchmark summary (medians)\n")
    parsed = {}
    for name in STAGES:
        p = os.path.join(d, name + ".txt")
        if not os.path.exists(p):
            continue
        order, runs, loads = parse(p)
        parsed[name] = (order, runs)
        print(f"## {name}\n")
        for l in loads:
            print(f"- {l}")
        print()
        print(table(order, runs))
        print()
        if name == "parallel":
            print(parallel(order, runs))
            print()
        extra = cpuwall(order, runs)
        if extra:
            print(extra)
            print()
    src = "planeb" if "planeb" in parsed else "verify"
    if src in parsed:
        pb = planebytes(*parsed[src])
        if pb:
            print(f"## plane bytes per batch (from {src})\n")
            print(pb)
            print()
    p = os.path.join(d, "e2e.txt")
    if os.path.exists(p):
        print("## e2e (bgw-bench)\n")
        print(e2e(p))
        print()


if __name__ == "__main__":
    main()
