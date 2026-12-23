#!/usr/bin/env python3
# use.py: host USE readings per phase of the run from the collectors in log/ (5 s intervals).
import re
PH = [("before", "06:46:18", "06:46:48"), ("funded", "06:47:16", "06:48:32"), ("slowed (leg 1 roll)", "06:48:32", "06:48:52"),
      ("stopped (leg 1 roll)", "06:48:52", "06:49:37"), ("funded", "06:49:37", "06:50:32"), ("slowed (payer down)", "06:50:32", "06:50:53"),
      ("stopped (payer down)", "06:50:53", "06:51:43"), ("funded (resumed)", "06:51:43", "06:54:11"), ("closed", "06:54:11", "06:54:32"),
      ("after", "06:54:36", "06:55:06")]
def inph(t, a, b): return a < t <= b
mp = {}
for l in open("log/use-mpstat.log"):
    f = l.split()
    if len(f) == 12 and re.match(r"\d\d:\d\d:\d\d", f[0]) and f[1] != "CPU":
        mp.setdefault(f[0], {})[f[1]] = 100 - float(f[11])
vm = []
for l in open("log/use-vmstat.log"):
    f = l.split()
    if len(f) >= 19 and f[0].isdigit():
        vm.append((f[-1], int(f[0]), int(f[3]) // 1024, int(f[6]), int(f[7])))
io = {}; cur = None
for l in open("log/use-iostat.log"):
    m = re.match(r"\d\d/\d\d/\d\d (\d\d:\d\d:\d\d)", l)
    if m: cur = m.group(1); continue
    f = l.split()
    if cur and f and re.match(r"(nvme|sd)", f[0]):
        io[cur] = max(io.get(cur, 0), float(f[-1]))
ed = {}
for l in open("log/use-sar-net.log"):
    f = l.split()
    if len(f) == 11 and re.match(r"\d\d:\d\d:\d\d", f[0]) and f[1] != "IFACE" and not f[0].startswith("Average"):
        try: ed[f[0]] = ed.get(f[0], 0) + sum(float(x) for x in f[2:])
        except ValueError: pass
print("| Phase | Window (UTC) | All cores busy, avg % | Busiest core, highest 5 s % | Run queue, highest | Free memory, lowest MiB | Swap in/out, highest pages/s | Disk busy, highest % | NIC errors and drops /s |")
print("|---|---|---|---|---|---|---|---|---|")
for name, a, b in PH:
    al = [v["all"] for t, v in mp.items() if inph(t, a, b) and "all" in v]
    pc = [max(x for k, x in v.items() if k != "all") for t, v in mp.items() if inph(t, a, b)]
    vv = [x for x in vm if inph(x[0][-8:], a, b)]
    d = [v for t, v in io.items() if inph(t, a, b)]
    e = [v for t, v in ed.items() if inph(t, a, b)]
    print("| %s | %s to %s | %.1f | %.0f | %d | %d | %d / %d | %.1f | %.2f |" % (name, a, b, sum(al)/len(al) if al else -1, max(pc) if pc else -1,
        max(x[1] for x in vv) if vv else -1, min(x[2] for x in vv) if vv else -1, max(x[3] for x in vv) if vv else -1, max(x[4] for x in vv) if vv else -1,
        max(d) if d else -1, max(e) if e else -1))
