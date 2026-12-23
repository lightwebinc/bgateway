# USE snapshots, condensed from the raw snapshots of each gateway host

Per phase: before (3 s), during (20 s, from second 10 of a steady run; 2 s in the group run), after (3 s).
Busiest core and all cores are the mpstat averages over the window; the gateway's %CPU is pidstat's (100 = one
core), highest and mean one-second figure; devices are packet counts in the window (receive/transmit, then
errors and drops summed); "other nstat" lists any of ListenDrops, BacklogDrop, Ip6 discards and no-routes,
Udp6 errors that moved. Below each table, the whole run each second (pidstat and mpstat for 66 s).
In the runs labelled `-p1` gateway A2 was stopped; in the runs labelled `-p4` gateway A1 was stopped.

### steady-blue-ab-p1

| host (gw) | phase | busiest core %busy | all cores %busy | run queue max | mem avail MiB | PSI some avg10 cpu/mem/io | gw %CPU (100 = one core) | gw RSS MiB | gw fds/threads | devices rx/tx pkts (errs, drops) | softnet drops | host TCP retrans | other nstat | nvme %util max, w/s max | gateway counters changed |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| host-a1 (A1) | before | 3.2 (cpu 10) | 0.81 | 0 | 11680 | 0.00/0.00/0.05 | 1 max, 0 mean | 37.1 | 19/12 | bond0 12/5 (0, 0); enp1s0f0 5/2 (0, 0); enp1s0f1 7/3 (0, 0); trk 2/0 (0, 0); vx 0/2 (0, 0) | 0 | 0 | 0 | 2.0, 2 | - |
| host-a1 (A1) | during | 23.3 (cpu 0) | 10.29 | 7 | 11585 | 0.00/0.00/0.72 | 143 max, 140 mean | 60.4 | 19/21 | bond0 25648/34389 (0, 0); enp1s0f0 29/18 (0, 0); enp1s0f1 25612/34361 (0, 0); tb 70921/134807 (0, 0); trk 35362/70918 (0, 0); vx 0/8 (0, 0) | 0 | 2 | 0 | 16.8, 327 | in_delivered[blue] +70857; in_packets[blue] +70857; link_forwarded[blue] +8915; link_packets[blue] +70857; out_packets[blue] +134689; out_queue_full[blue] +13; out_unicast[blue] +134656; stamps_left[blue] -16832 |
| host-a1 (A1) | after | 0.7 (cpu 8) | 0.17 | 0 | 11503 | 0.00/0.00/2.67 | 1 max, 0 mean | 71.4 | 19/23 | bond0 19/15 (0, 0); enp1s0f0 8/11 (0, 0); enp1s0f1 11/4 (0, 0); trk 1/2 (0, 0); vx 0/2 (0, 0) | 0 | 0 | 0 | 2.0, 4 | - |
| host-a2 (A2) | before | 0.3 (cpu 6) | 0.04 | 0 | 11758 | 0.00/0.00/0.05 | - | - | - | bond0 15/2 (0, 0); enp1s0f0 8/2 (0, 0); enp1s0f1 7/0 (0, 0); trk 2/0 (0, 0); vx 2/0 (0, 0) | 0 | 0 | 0 | 0.0, 0 | - |
| host-a2 (A2) | during | 0.3 (cpu 4) | 0.15 | 0 | 11756 | 0.00/0.00/0.11 | - | - | - | bond0 76/14 (0, 0); enp1s0f0 33/8 (0, 0); enp1s0f1 43/6 (0, 0); trk 8/1 (0, 0); vx 8/0 (0, 0) | 0 | 0 | 0 | 2.8, 30 | - |
| host-a2 (A2) | after | 1.7 (cpu 14) | 0.12 | 0 | 11713 | 0.00/0.00/2.70 | - | - | - | bond0 14/4 (0, 0); enp1s0f0 6/3 (0, 0); enp1s0f1 8/1 (0, 0); trk 2/0 (0, 0); vx 2/0 (0, 0) | 0 | 0 | 0 | 0.0, 1 | - |
| host-b1 (B1) | before | 2.0 (cpu 2) | 0.58 | 0 | 11859 | 0.00/0.00/0.00 | 1 max, 0 mean | 56.7 | 21/13 | bond0 160/81 (0, 0); enp1s0f0 80/79 (0, 0); enp1s0f1 80/2 (0, 0); trk 0/2 (0, 0); wg-lane 3/3 (0, 0) | 0 | 0 | 0 | 0.0, 2 | - |
| host-b1 (B1) | during | 19.7 (cpu 0) | 9.97 | 4 | 11837 | 0.00/0.00/0.00 | 145 max, 139 mean | 79.7 | 21/22 | bond0 35342/26113 (0, 0); enp1s0f0 34989/26103 (0, 0); enp1s0f1 349/7 (0, 0); tb 134808/70919 (0, 0); trk 70906/134781 (0, 0); wg-lane 11/11 (0, 0) | 0 | 0 | 0 | 9.2, 243 | in_delivered[blue] +134659; in_packets[blue] +134656; link_forwarded[blue] +16832; link_packets[blue] +134656; out_packets[blue] +70838; out_unicast[blue] +70841; stamps_left[blue] -8913 |
| host-b1 (B1) | after | 2.3 (cpu 3) | 0.23 | 0 | 11768 | 0.00/0.00/1.96 | 1 max, 0 mean | 93.0 | 21/22 | bond0 466/249 (0, 0); enp1s0f0 309/245 (0, 0); enp1s0f1 157/4 (0, 0); trk 2/1 (0, 0); wg-lane 1/1 (0, 0) | 0 | 0 | 0 | 0.0, 4 | - |

Whole run, each second (gateway %CPU of one core; busiest core %busy):

- host-a1 (A1): gw %CPU mean 141 over seconds 8 to 52, max 150; busiest core each second: mean 24, max 42
- host-a2 (A2): gw %CPU mean 0 over seconds 8 to 52, max 0; busiest core each second: mean 2, max 11
- host-b1 (B1): gw %CPU mean 140 over seconds 8 to 52, max 149; busiest core each second: mean 21, max 36

### steady-red-ba-p1

| host (gw) | phase | busiest core %busy | all cores %busy | run queue max | mem avail MiB | PSI some avg10 cpu/mem/io | gw %CPU (100 = one core) | gw RSS MiB | gw fds/threads | devices rx/tx pkts (errs, drops) | softnet drops | host TCP retrans | other nstat | nvme %util max, w/s max | gateway counters changed |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| host-a1 (A1) | before | 1.3 (cpu 8) | 0.33 | 0 | 11520 | 0.00/0.00/0.29 | 1 max, 0 mean | 62.7 | 19/23 | bond0 14/8 (0, 0); enp1s0f0 6/5 (0, 0); enp1s0f1 8/3 (0, 0); trk 2/2 (0, 0); vx 0/4 (0, 0) | 0 | 0 | 0 | 0.0, 0 | - |
| host-a1 (A1) | during | 19.8 (cpu 0) | 11.10 | 6 | 11490 | 0.00/0.00/0.01 | 166 max, 162 mean | 86.1 | 19/23 | bond0 37375/27340 (0, 0); enp1s0f0 37336/20 (0, 0); enp1s0f1 39/27316 (0, 0); tr 146056/74134 (0, 0); trk 74149/146077 (0, 0); vx 0/8 (0, 0) | 0 | 0 | 0 | 8.4, 225 | in_delivered[red] +146075; in_packets[red] +146072; link_forwarded[red] +18259; link_packets[red] +146072; out_packets[red] +74144; out_unicast[red] +74143; stamps_left[red] -9304 |
| host-a1 (A1) | after | 2.0 (cpu 8) | 0.70 | 1 | 11461 | 0.00/0.00/0.00 | 1 max, 0 mean | 100.8 | 19/23 | bond0 17/6 (0, 0); enp1s0f0 6/3 (0, 0); enp1s0f1 11/3 (0, 0); trk 3/0 (0, 0); vx 0/2 (0, 0) | 0 | 0 | 0 | 0.0, 2 | - |
| host-a2 (A2) | before | 0.3 (cpu 8) | 0.06 | 0 | 11710 | 0.00/0.00/0.18 | - | - | - | bond0 16/2 (0, 0); enp1s0f0 8/2 (0, 0); enp1s0f1 8/0 (0, 0); trk 4/0 (0, 0); vx 4/0 (0, 0) | 0 | 0 | 0 | 0.0, 0 | - |
| host-a2 (A2) | during | 0.6 (cpu 0) | 0.24 | 0 | 11714 | 0.00/0.00/0.63 | - | - | - | bond0 70/13 (0, 0); enp1s0f0 28/6 (0, 0); enp1s0f1 42/7 (0, 0); trk 9/0 (0, 0); vx 8/0 (0, 0) | 0 | 0 | 0 | 2.8, 39 | - |
| host-a2 (A2) | after | 1.0 (cpu 6) | 0.17 | 0 | 11728 | 0.00/0.00/0.11 | - | - | - | bond0 17/4 (0, 0); enp1s0f0 8/3 (0, 0); enp1s0f1 9/1 (0, 0); trk 2/0 (0, 0); vx 2/0 (0, 0) | 0 | 0 | 0 | 0.0, 0 | - |
| host-b1 (B1) | before | 2.3 (cpu 0) | 0.27 | 0 | 11772 | 0.00/0.00/0.63 | 1 max, 0 mean | 73.6 | 21/22 | bond0 270/138 (0, 0); enp1s0f0 157/138 (0, 0); enp1s0f1 113/0 (0, 0); trk 0/2 (0, 0); wg-lane 1/1 (0, 0) | 0 | 0 | 0 | 0.0, 0 | - |
| host-b1 (B1) | during | 20.9 (cpu 0) | 10.40 | 3 | 11672 | 0.00/0.00/0.20 | 150 max, 147 mean | 109.9 | 21/22 | bond0 28287/37845 (0, 0); enp1s0f0 27934/37828 (0, 0); enp1s0f1 352/15 (0, 0); tr 74135/146052 (0, 0); trk 34609/74147 (0, 0); wg-lane 9/9 (0, 0) | 0 | 2 | 0 | 12.0, 368 | in_delivered[red] +74127; in_packets[red] +74127; link_forwarded[red] +9302; link_packets[red] +74127; out_packets[red] +146038; out_queue_full[red] +13; out_unicast[red] +146080; stamps_left[red] -18260 |
| host-b1 (B1) | after | 1.7 (cpu 2) | 0.48 | 0 | 11647 | 0.00/0.00/1.11 | 1 max, 0 mean | 122.3 | 21/22 | bond0 21/9 (0, 0); enp1s0f0 10/9 (0, 0); enp1s0f1 11/0 (0, 0); trk 1/1 (0, 0); wg-lane 2/2 (0, 0) | 0 | 0 | 0 | 0.0, 3 | - |

Whole run, each second (gateway %CPU of one core; busiest core %busy):

- host-a1 (A1): gw %CPU mean 162 over seconds 8 to 52, max 176; busiest core each second: mean 21, max 34
- host-a2 (A2): gw %CPU mean 0 over seconds 8 to 52, max 0; busiest core each second: mean 2, max 27
- host-b1 (B1): gw %CPU mean 148 over seconds 8 to 52, max 161; busiest core each second: mean 28, max 68

### steady-red-ab-p4

| host (gw) | phase | busiest core %busy | all cores %busy | run queue max | mem avail MiB | PSI some avg10 cpu/mem/io | gw %CPU (100 = one core) | gw RSS MiB | gw fds/threads | devices rx/tx pkts (errs, drops) | softnet drops | host TCP retrans | other nstat | nvme %util max, w/s max | gateway counters changed |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| host-a1 (A1) | before | 0.3 (cpu 12) | 0.04 | 0 | 11565 | 0.00/0.00/0.13 | - | - | - | bond0 18/6 (0, 0); enp1s0f0 6/2 (0, 0); enp1s0f1 12/4 (0, 0); trk 4/0 (0, 0); vx 2/2 (0, 0) | 0 | 0 | 0 | 0.0, 0 | - |
| host-a1 (A1) | during | 1.4 (cpu 10) | 0.30 | 1 | 11602 | 0.00/0.00/0.54 | - | - | - | bond0 68660/135823 (0, 0); enp1s0f0 32292/32070 (0, 0); enp1s0f1 36367/103753 (0, 0); trk 9/1 (0, 0); vx 68580/69645 (0, 0) | 0 | 0 | 0 | 4.8, 52 | - |
| host-a1 (A1) | after | 0.7 (cpu 14) | 0.12 | 0 | 11596 | 0.00/0.00/0.22 | - | - | - | bond0 13/5 (0, 0); enp1s0f0 6/3 (0, 0); enp1s0f1 7/2 (0, 0); trk 2/0 (0, 0); vx 0/2 (0, 0) | 0 | 0 | 0 | 0.0, 0 | - |
| host-a2 (A2) | before | 2.7 (cpu 8) | 0.39 | 0 | 11689 | 0.00/0.00/0.23 | 2 max, 1 mean | 37.8 | 19/13 | bond0 17/3 (0, 0); enp1s0f0 7/0 (0, 0); enp1s0f1 10/3 (0, 0); trk 2/2 (0, 0); vx 2/2 (0, 0) | 0 | 0 | 0 | 0.0, 0 | - |
| host-a2 (A2) | during | 21.5 (cpu 0) | 10.41 | 6 | 11666 | 0.00/0.00/0.69 | 143 max, 139 mean | 59.5 | 19/21 | bond0 161252/103189 (0, 0); enp1s0f0 98117/33372 (0, 0); enp1s0f1 63156/69823 (0, 0); tr 68656/135945 (0, 0); trk 69629/68653 (0, 0); vx 69626/68652 (0, 0) | 0 | 3 | 0 | 18.4, 314 | in_delivered[red] +68616; in_packets[red] +68616; link_forwarded[red] +8597; link_packets[red] +68616; out_packets[red] +135842; out_queue_full[red] +45; out_unicast[red] +135904; stamps_left[red] -16988 |
| host-a2 (A2) | after | 2.3 (cpu 2) | 0.58 | 2 | 11606 | 0.00/0.00/0.34 | 1 max, 0 mean | 73.3 | 19/22 | bond0 15/4 (0, 0); enp1s0f0 6/2 (0, 0); enp1s0f1 9/2 (0, 0); trk 2/0 (0, 0); vx 2/0 (0, 0) | 0 | 0 | 0 | 0.0, 2 | - |
| host-b1 (B1) | before | 0.3 (cpu 2) | 0.06 | 0 | 11685 | 0.00/0.00/0.00 | 1 max, 0 mean | 105.4 | 21/22 | bond0 20/7 (0, 0); enp1s0f0 7/6 (0, 0); enp1s0f1 13/1 (0, 0); trk 0/2 (0, 0); wg-lane 2/2 (0, 0) | 0 | 0 | 0 | 0.0, 0 | - |
| host-b1 (B1) | during | 23.4 (cpu 0) | 10.89 | 2 | 11653 | 0.00/0.00/0.14 | 154 max, 149 mean | 135.8 | 22/22 | bond0 35513/25803 (0, 0); enp1s0f0 35159/531 (0, 0); enp1s0f1 350/25269 (0, 0); tr 135936/68639 (0, 0); trk 68629/135909 (0, 0); wg-lane 10/10 (0, 0) | 0 | 0 | 0 | 27.2, 252 | in_delivered[red] +135864; in_packets[red] +135864; link_forwarded[red] +16983; link_packets[red] +135864; out_packets[red] +68614; out_unicast[red] +68616; stamps_left[red] -8597 |
| host-b1 (B1) | after | 0.3 (cpu 6) | 0.08 | 0 | 11616 | 0.00/0.00/0.00 | 1 max, 0 mean | 155.6 | 21/22 | bond0 15/7 (0, 0); enp1s0f0 4/4 (0, 0); enp1s0f1 11/3 (0, 0); trk 1/0 (0, 0); wg-lane 1/1 (0, 0) | 0 | 0 | 0 | 0.0, 3 | - |

Whole run, each second (gateway %CPU of one core; busiest core %busy):

- host-a1 (A1): gw %CPU mean 0 over seconds 8 to 52, max 0; busiest core each second: mean 3, max 26
- host-a2 (A2): gw %CPU mean 140 over seconds 8 to 52, max 150; busiest core each second: mean 26, max 50
- host-b1 (B1): gw %CPU mean 149 over seconds 8 to 52, max 166; busiest core each second: mean 23, max 42

### steady-blue-ba-p4

| host (gw) | phase | busiest core %busy | all cores %busy | run queue max | mem avail MiB | PSI some avg10 cpu/mem/io | gw %CPU (100 = one core) | gw RSS MiB | gw fds/threads | devices rx/tx pkts (errs, drops) | softnet drops | host TCP retrans | other nstat | nvme %util max, w/s max | gateway counters changed |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| host-a1 (A1) | before | 0.3 (cpu 3) | 0.08 | 1 | 11610 | 0.00/0.00/0.25 | - | - | - | bond0 17/8 (0, 0); enp1s0f0 5/6 (0, 0); enp1s0f1 12/2 (0, 0); trk 1/1 (0, 0) | 0 | 0 | 0 | 0.0, 0 | - |
| host-a1 (A1) | during | 2.0 (cpu 13) | 0.59 | 2 | 11591 | 0.00/0.00/0.10 | - | - | - | bond0 148298/66884 (0, 0); enp1s0f0 54532/33461 (0, 0); enp1s0f1 93768/33412 (0, 0); trk 10/1 (0, 0); vx 84845/66841 (0, 0) | 0 | 0 | 0 | 2.8, 50 | - |
| host-a1 (A1) | after | 0.7 (cpu 7) | 0.06 | 0 | 11583 | 0.00/0.00/0.28 | - | - | - | bond0 15/6 (0, 0); enp1s0f0 5/5 (0, 0); enp1s0f1 10/1 (0, 0); trk 2/0 (0, 0); vx 2/0 (0, 0) | 0 | 0 | 0 | 0.0, 0 | - |
| host-a2 (A2) | before | 0.7 (cpu 14) | 0.06 | 1 | 11616 | 0.00/0.00/0.16 | 1 max, 0 mean | 73.3 | 19/22 | bond0 15/4 (0, 0); enp1s0f0 7/2 (0, 0); enp1s0f1 8/2 (0, 0); trk 0/1 (0, 0) | 0 | 0 | 0 | 0.0, 0 | - |
| host-a2 (A2) | during | 22.2 (cpu 0) | 11.07 | 3 | 11598 | 0.00/0.00/0.00 | 164 max, 158 mean | 86.0 | 19/22 | bond0 104709/174862 (0, 0); enp1s0f0 24653/41752 (0, 0); enp1s0f1 80061/133100 (0, 0); tb 148352/66904 (0, 0); trk 66908/148358 (0, 0); vx 66903/148349 (0, 0) | 0 | 0 | 0 | 7.6, 201 | in_delivered[blue] +148280; in_packets[blue] +148280; link_forwarded[blue] +18535; link_packets[blue] +148280; out_packets[blue] +66864; out_unicast[blue] +66865; stamps_left[blue] -8377 |
| host-a2 (A2) | after | 0.3 (cpu 12) | 0.02 | 0 | 11568 | 0.00/0.00/0.00 | 1 max, 0 mean | 100.4 | 19/22 | bond0 10/2 (0, 0); enp1s0f0 4/0 (0, 0); enp1s0f1 6/2 (0, 0); trk 0/2 (0, 0); vx 0/2 (0, 0) | 0 | 0 | 0 | 0.0, 2 | - |
| host-b1 (B1) | before | 0.3 (cpu 6) | 0.08 | 0 | 11613 | 0.00/0.00/0.00 | 1 max, 0 mean | 155.6 | 21/22 | bond0 438/247 (0, 0); enp1s0f0 311/243 (0, 0); enp1s0f1 127/5 (0, 0); trk 1/1 (0, 0); wg-lane 2/2 (0, 0) | 0 | 0 | 0 | 0.0, 0 | - |
| host-b1 (B1) | during | 20.2 (cpu 0) | 10.18 | 4 | 11572 | 0.00/0.00/0.35 | 148 max, 144 mean | 178.1 | 21/23 | bond0 27489/38294 (0, 0); enp1s0f0 631/532 (0, 0); enp1s0f1 26853/37757 (0, 0); tb 66881/148432 (0, 0); trk 73228/66886 (0, 0); wg-lane 13/13 (0, 0) | 0 | 0 | 0 | 15.6, 382 | in_delivered[blue] +66833; in_packets[blue] +66833; link_forwarded[blue] +8373; link_packets[blue] +66833; out_packets[blue] +148343; out_queue_full[blue] +65; out_unicast[blue] +148240; stamps_left[blue] -18530 |
| host-b1 (B1) | after | 0.7 (cpu 8) | 0.10 | 1 | 11571 | 0.00/0.00/0.03 | 1 max, 0 mean | 189.5 | 21/23 | bond0 468/252 (0, 0); enp1s0f0 310/249 (0, 0); enp1s0f1 158/3 (0, 0); trk 0/2 (0, 0); wg-lane 1/1 (0, 0) | 0 | 0 | 0 | 0.0, 3 | - |

Whole run, each second (gateway %CPU of one core; busiest core %busy):

- host-a1 (A1): gw %CPU mean 0 over seconds 8 to 52, max 0; busiest core each second: mean 4, max 28
- host-a2 (A2): gw %CPU mean 159 over seconds 8 to 52, max 165; busiest core each second: mean 23, max 34
- host-b1 (B1): gw %CPU mean 146 over seconds 8 to 52, max 153; busiest core each second: mean 33, max 65

### shared

| host (gw) | phase | busiest core %busy | all cores %busy | run queue max | mem avail MiB | PSI some avg10 cpu/mem/io | gw %CPU (100 = one core) | gw RSS MiB | gw fds/threads | devices rx/tx pkts (errs, drops) | softnet drops | host TCP retrans | other nstat | nvme %util max, w/s max | gateway counters changed |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| host-a1 (A1) | before | 1.9 (cpu 10) | 0.27 | 1 | 11540 | 0.00/0.00/0.15 | 1 max, 1 mean | 56.2 | 21/15 | bond0 17/9 (0, 0); enp1s0f0 8/6 (0, 0); enp1s0f1 9/3 (0, 0); trk 4/1 (0, 0); vx 1/3 (0, 0) | 0 | 0 | 0 | 0.0, 0 | - |
| host-a1 (A1) | during | 5.4 (cpu 0) | 1.92 | 0 | 11535 | 0.00/0.00/0.10 | 31 max, 16 mean | 56.7 | 21/16 | bond0 197/282 (0, 0); enp1s0f0 95/144 (0, 0); enp1s0f1 102/138 (0, 0); tb 0/800 (0, 0); tr 0/800 (0, 0); trk 0/1 (0, 0) | 0 | 0 | 0 | 4.0, 105 | out_packets[blue] +800; out_packets[red] +800; out_topic[blue] +800; out_topic[red] +800; stamps_left[blue] -100; stamps_left[red] -100 |
| host-a1 (A1) | after | 2.0 (cpu 2) | 0.77 | 0 | 11528 | 0.00/0.00/0.05 | 2 max, 1 mean | 56.7 | 21/16 | bond0 17/8 (0, 0); enp1s0f0 7/3 (0, 0); enp1s0f1 10/5 (0, 0); trk 2/1 (0, 0); vx 0/3 (0, 0) | 0 | 0 | 0 | 0.0, 0 | - |
| host-a2 (A2) | before | 2.3 (cpu 2) | 0.54 | 0 | 11577 | 0.00/0.00/0.28 | 1 max, 0 mean | 86.0 | 19/22 | bond0 16/6 (0, 0); enp1s0f0 7/2 (0, 0); enp1s0f1 9/4 (0, 0); trk 4/0 (0, 0); vx 3/0 (0, 0) | 0 | 0 | 0 | 0.0, 0 | - |
| host-a2 (A2) | during | 0.0 (cpu 9) | 0.00 | 0 | 11579 | 0.00/0.00/0.19 | 1 max, 1 mean | 86.0 | 19/22 | bond0 11/2 (0, 0); enp1s0f0 5/1 (0, 0); enp1s0f1 6/1 (0, 0); trk 0/1 (0, 0) | 0 | 0 | 0 | 2.8, 51 | - |
| host-a2 (A2) | after | 3.3 (cpu 6) | 0.35 | 0 | 11579 | 0.00/0.00/0.64 | 1 max, 0 mean | 86.0 | 19/22 | bond0 18/3 (0, 0); enp1s0f0 6/1 (0, 0); enp1s0f1 12/2 (0, 0); trk 3/0 (0, 0); vx 3/0 (0, 0) | 0 | 0 | 0 | 0.0, 0 | - |
| host-b1 (B1) | before | 1.0 (cpu 7) | 0.12 | 0 | 11514 | 0.00/0.00/0.01 | 1 max, 1 mean | 155.8 | 23/23 | bond0 17/9 (0, 0); enp1s0f0 7/4 (0, 0); enp1s0f1 9/5 (0, 0); trk 1/0 (0, 0); wg-lane 1/1 (0, 0) | 0 | 0 | 0 | 0.4, 2 | - |
| host-b1 (B1) | during | 4.4 (cpu 10) | 1.32 | 0 | 11502 | 0.00/0.00/0.00 | 26 max, 13 mean | 183.1 | 23/23 | bond0 919/443 (0, 0); enp1s0f0 306/441 (0, 0); enp1s0f1 613/2 (0, 0); tb 680/0 (0, 0); tr 784/0 (0, 0); trk 0/1 (0, 0); wg-lane 457/185 (0, 0) | 0 | 0 | 0 | 1.2, 82 | deliver_records +200; in_delivered[blue] +680; in_delivered[red] +784; in_packets[blue] +680; in_packets[red] +784; topic_accepted[blue] +85; topic_accepted[red] +98; topic_records[blue] +100; topic_records[red] +100; topic_refused_sheet_miss[blue] +15; topic_refused_sheet_miss[red] +2; topic_sheets[blue] +1; topic_sheets[red] +1 |
| host-b1 (B1) | after | 2.0 (cpu 0) | 0.39 | 1 | 11499 | 0.00/0.00/0.00 | 1 max, 1 mean | 183.1 | 23/23 | bond0 22/10 (0, 0); enp1s0f0 7/8 (0, 0); enp1s0f1 15/2 (0, 0); tb 0/1 (0, 0); trk 1/0 (0, 0); wg-lane 1/1 (0, 0) | 0 | 0 | 0 | 0.0, 2 | out_packets[blue] +1; out_scope[blue] +1 |

