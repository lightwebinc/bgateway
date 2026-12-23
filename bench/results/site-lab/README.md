# The site gateway between three lab hosts, 2026-12-23

What `docs/measurements.md` section 18 was written from, with host names
and lab addresses replaced by documentation ones (`host-a1`, `host-a2`,
`host-b1`; `2001:db8:ffff:10::/64` for the hosts' own network;
`192.0.2.24` for the plane's ingress).

| File | What |
|---|---|
| `USE-tables.md` | utilization, saturation and errors on each gateway host before, during and after each run |
| `01-functional.txt`, `01b-fragment-check.txt` | reachability, tenancy, the source check at the sender, the size limit, the loop rule: counters and results |
| `02-tcp.txt` | the 3 MB streams: counters before and after, and what `iperf3` reported |
| `03-multicast-and-timed-tcp.txt` | the group runs and the timed 2 MiB stream |
| `04-receiver-source-check.txt` | the source check at the receiver |
| `05-failover.txt` | the kill and the restart of gateway A1 |
| `cfg/a1.json`, `cfg/a2.json`, `cfg/b1.json` | the gateways' configurations as run |
| `cfg/blue.table.json`, `cfg/red.table.json` | the two networks' tables before signing |

The run used one delivery listener per network (`plane.deliver` in each
network of `cfg/b1.json`) behind a small copying program on the one lane,
which wrote every byte of the lane to both listeners; each network
therefore counted the other's records as `topic_wrong_net`. The gateway's
shared delivery listener was built after this run; `docs/measurements.md`
section 20.6 runs it in the lab (`bench/results/site-steady/`).

The text files are the result and counter lines of the run's transcripts;
the commands between them are left out. No home, key, proof or signed file
is here.
