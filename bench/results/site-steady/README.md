# The site gateway at a steady rate, and the shared delivery listener, 2026-12-23

What `docs/measurements.md` section 20 was written from, with host names
and lab addresses replaced by documentation ones (`host-a1`, `host-a2`,
`host-b1`; `2001:db8:ffff:10::/64` for the hosts' own network;
`2001:db8:ffff:59::/64` for the consumer lane; `192.0.2.24` for the plane's
ingress; `wg-lane` for the lane's device).

| File | What |
|---|---|
| `USE-tables.md` | utilization, saturation and errors on each gateway host before, during and after each run, and process and per-core CPU each second |
| `profiles.txt` | where the gateway processes spent their time on CPU and off CPU, by role, in runs 2 to 4 |
| `00-probe.txt` | the 4 s stream that sized the minting |
| `01-steady-blue-ab-p1.txt` to `04-steady-blue-ba-p4.txt` | the four 60 s streams: counters before and after, and what `iperf3` reported each second (`-p1` one stream, A2 stopped; `-p4` four streams, A1 stopped) |
| `05-shared-listener.txt` | both networks on the shared `plane.deliver` at once, the records counted on the lane, the refusals and the check after them |
| `06-shared-listener-second-pass.txt` | the second pass at once, and the replay of an accepted record |
| `cfg/a1.json`, `cfg/a2.json`, `cfg/b1.json` | the gateways' configurations as run |

The text files are the result and counter lines of the run's transcripts;
the commands between them are left out. No home, key, proof or signed file
is here.
