# The virtual network between three lab hosts, 2026-12-24

What `docs/measurements.md` section 23 was written from, with host names
and lab addresses replaced by documentation ones (`host-a1`, `host-a2`,
`host-b1`; `2001:db8:ffff:10::/64` for the hosts' own network;
`192.0.2.120` for the lab node's asset API). `bgw-site` at commit
`1bfd08d`; the records come from two `bvpc-engine` overlay hosts built
from bvpc v0.2.0, one on host-a1 and one on host-b1, each a host of its
own (no catch-up between them).

| File | What |
|---|---|
| `USE-tables.md` | utilization, saturation and errors on each gateway host before, during and after each run that carried traffic, with each network's counters that changed in the window |
| `00-records-in-force.txt` | `bvpc show` of blue as the runs began: the network record, three grants, three route records, on both hosts |
| `01-records.txt` | run 1: a stream on records; the owner withdraws a grant; the stream stops; the grant again and the link back |
| `03a-probe-cost.txt` | run 3: stamps spent by quiet links over 602 s at the default probe interval |
| `03b-locators-under-traffic.txt` | run 3: two locators, the one in use cut under a stream |
| `03c-silent-path-second-death.txt`, `03d-silent-path-after-114s.txt`, `03e-silent-path-after-5min.txt` | run 3: the locator in use cut on a quiet link, after a stream that itself died, after one that lived 114 s, and after one that lived over 5 minutes |
| `06-two-gateways-one-site.txt` | run 6: a topic stream to a site with two gateways |
| `02a-period-change-and-member-removed.txt` | run 2: the period shortened while keys of the old one were in use; a member's grant withdrawn under a topic stream |
| `02b-setup.txt`, `02b-period-rollover.txt` | run 2: a topic stream over 390 s with a 2 minute period from the start |
| `04-shared-gateway.txt` | run 4: two tenants on every gateway, one sent past its stamp bound beside the other's steady stream |
| `05a-peering-nonborder-in-both.txt` | run 5, first try: the sending gateway was a member of both networks (a finding, see section 23) |
| `05b-peering.txt`, `05c-export-list.txt` | run 5: crossing through the border, the source rule, the export list, the peering withdrawn |
| `cfg/a1.json`, `cfg/a2.json`, `cfg/b1.json` | the gateways' configurations as run; `cfg/run4-override.json` what run 4 added; `cfg/b1-run5b.json` B1 in runs 5b and 5c |

The rig differs from `site-lab` and `site-steady` in four ways: the
networks are on records (`records.hosts`, the two overlay hosts, the
default `records.every` of 30 s), not a static file; every attachment is
the network's own `tun` device, and the test programs run in the
network's VRF on the gateway host itself (no VLANs, bridges, host
namespaces or FRR); topic batches go straight to the other gateways'
shared `plane.deliver` by `plane.copies`, so the lab's multicast plane
was not used; and the senders are a small datagram program that numbers
each datagram and stamps its send time (`useq.py`, kept with the scratch),
so loss, gaps, duplicates and stop times are read from the receivers'
files.

USE snapshots were taken in every run that carried traffic. Runs 3c to 3e
were read from B1's counters each second and have none. The run 5 tables
are those of run 5b (5a's were written over).

The text files are the result and counter lines of the runs'
transcripts, with the gateways' JSON counter lines left out. No home, key,
proof or signed carrier is here; the identity keys shown are public keys
of lab chain homes.
