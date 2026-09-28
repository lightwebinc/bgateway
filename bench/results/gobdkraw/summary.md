# bgateway benchmark summary (medians)

## gobdkraw

- settings mode=full benchtime=2s count=5 module=bench/gobdkraw pattern=^Benchmark(Raw|SDK)$
- 2026-09-28T21:50:06Z loadavg 25.09 31.33 41.22 busy_cpus 25.6 of 72
- 2026-09-28T21:50:33Z loadavg 23.87 30.49 40.63 busy_cpus 22.2 of 72

| benchmark | procs | runs | median ns/op | median B/op | median allocs/op |
| --- | --- | --- | --- | --- | --- |
| Raw | 72 | 5 (ns/op 89,823 to 97,501) | 94,107 | 192 | 3.00 |
| SDK | 72 | 5 (ns/op 93,491 to 97,911) | 96,976 | 576 | 12.0 |

