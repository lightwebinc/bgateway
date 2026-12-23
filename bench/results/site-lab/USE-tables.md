# USE snapshots, condensed from the raw snapshots taken on each gateway host (not kept here)

Per-core CPU is the mpstat average over the window; the gateway's %CPU is pidstat's highest one-second figure in the window (100 = one core). The traffic of each run lasted under one second inside its window (see the transcripts), so window averages understate the busy instant; the one-second pidstat figure is the closest reading.

### tcp-blue-ab

| host (gw) | phase | window s | busiest core %busy (cpu) | all-core %busy | run queue max | mem avail MiB | PSI cpu/mem/io some avg10 | gw %CPU max (of one core) | gw RSS MiB | gw fds | LAN bond0 rx/tx pkts (err, drop) | data devices rx/tx pkts (err, drop) | softnet drops | TCP retrans | nvme0n1 %util max, w/s max | stamps record bytes | gateway counters changed in the window |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| host-a1 (A1) | before | 3 | 0.3 (cpu 14) | 0.06 | 0 | 11702 | 0.00/0.00/0.26 | 2 | 19.6 | 19 | 14/5 (0, 0) | trk 2/2 (0, 0) | 0 | 0 | 0.0, 0 | 2382 | - |
| host-a1 (A1) | during | 4 | 17.2 (cpu 0) | 1.92 | 1 | 11703 | 0.00/0.00/0.14 | 1 | 19.7 | 19 | 1534/2637 (0, 0) | tb 13/0 (0, 0); trk 5/18 (0, 0); vx 1511/569 (0, 0) | 0 | 0 | 0.4, 6 | 2886 | in_delivered[blue] +13; in_packets[blue] +13; link_forwarded[blue] +7; link_packets[blue] +13 |
| host-a1 (A1) | after | 3 | 1.0 (cpu 7) | 0.15 | 0 | 11698 | 0.00/0.00/0.09 | 1 | 19.7 | 19 | 14/8 (0, 0) | trk 2/1 (0, 0); vx 0/3 (0, 0) | 0 | 0 | 2.4, 2 | 2886 | - |
| host-a2 (A2) | before | 3 | 2.0 (cpu 2) | 0.33 | 1 | 11798 | 0.00/0.00/0.25 | 2 | 20.6 | 19 | 11/1 (0, 0) | - | 0 | 0 | 0.0, 0 | 11238 | - |
| host-a2 (A2) | during | 4 | 2.7 (cpu 10) | 1.19 | 0 | 11805 | 0.00/0.00/0.13 | 67 | 20.5 | 19 | 3165/2194 (0, 0) | tb 1509/2626 (0, 0); trk 554/1512 (0, 0); vx 554/1511 (0, 0) | 0 | 0 | 5.6, 126 | 25206 | in_delivered[blue] +1509; in_packets[blue] +1509; link_forwarded[blue] +194; link_packets[blue] +1509; out_packets[blue] +2626; out_unicast[blue] +2626; stamps_left[blue] -336 |
| host-a2 (A2) | after | 3 | 0.7 (cpu 6) | 0.10 | 0 | 11806 | 0.00/0.00/0.09 | 1 | 20.8 | 19 | 17/2 (0, 0) | trk 3/0 (0, 0); vx 3/0 (0, 0) | 0 | 0 | 2.4, 15 | 25206 | - |
| host-b1 (B1) | before | 3 | 1.0 (cpu 6) | 0.52 | 4 | 11961 | 0.00/0.00/0.33 | 1 | 21.6 | 25 | 13/4 (0, 0) | trk 0/2 (0, 0); wg0 1/1 (0, 0) | 0 | 0 | 0.0, 0 | 15414 | - |
| host-b1 (B1) | during | 4 | 3.5 (cpu 0) | 1.47 | 0 | 11964 | 0.00/0.00/0.22 | 70 | 22.0 | 25 | 1073/732 (0, 0) | tb 2626/1522 (0, 0); trk 1524/2627 (0, 0); wg0 2/2 (0, 0) | 0 | 0 | 4.4, 97 | 39606 | in_delivered[blue] +2626; in_packets[blue] +2626; link_forwarded[blue] +336; link_packets[blue] +2626; out_packets[blue] +1522; out_unicast[blue] +1522; stamps_left[blue] -201 |
| host-b1 (B1) | after | 3 | 0.3 (cpu 4) | 0.04 | 0 | 11962 | 0.00/0.00/0.12 | 1 | 22.0 | 25 | 213/123 (0, 0) | trk 0/2 (0, 0); wg0 2/2 (0, 0) | 0 | 0 | 0.4, 2 | 39606 | - |

### tcp-blue-ba

| host (gw) | phase | window s | busiest core %busy (cpu) | all-core %busy | run queue max | mem avail MiB | PSI cpu/mem/io some avg10 | gw %CPU max (of one core) | gw RSS MiB | gw fds | LAN bond0 rx/tx pkts (err, drop) | data devices rx/tx pkts (err, drop) | softnet drops | TCP retrans | nvme0n1 %util max, w/s max | stamps record bytes | gateway counters changed in the window |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| host-a1 (A1) | before | 3 | 0.7 (cpu 2) | 0.12 | 0 | 11698 | 0.00/0.00/0.05 | 1 | 20.4 | 19 | 20/3 (0, 0) | trk 2/0 (0, 0); vx 2/0 (0, 0) | 0 | 0 | 0.0, 0 | 2886 | - |
| host-a1 (A1) | during | 4 | 3.0 (cpu 2) | 1.37 | 1 | 11693 | 0.00/0.00/0.02 | 45 | 20.4 | 19 | 688/1855 (0, 0) | tb 2610/0 (0, 0); trk 2/2612 (0, 0); vx 16/1519 (0, 0) | 0 | 0 | 4.4, 21 | 26718 | in_delivered[blue] +2610; in_packets[blue] +2610; link_forwarded[blue] +331; link_packets[blue] +2610 |
| host-a1 (A1) | after | 3 | 0.7 (cpu 13) | 0.12 | 0 | 11692 | 0.00/0.00/0.01 | 1 | 20.4 | 19 | 13/1 (0, 0) | trk 3/0 (0, 0); vx 2/0 (0, 0) | 0 | 0 | 2.4, 2 | 26718 | - |
| host-a2 (A2) | before | 3 | 2.7 (cpu 9) | 0.87 | 0 | 11799 | 0.00/0.00/0.23 | 1 | 21.0 | 19 | 16/4 (0, 0) | trk 0/2 (0, 0); vx 0/2 (0, 0) | 0 | 0 | 2.4, 2 | 25206 | - |
| host-a2 (A2) | during | 4 | 1.5 (cpu 14) | 0.53 | 1 | 11804 | 0.00/0.00/0.37 | 27 | 20.3 | 19 | 1640/217 (0, 0) | tb 16/1515 (0, 0); trk 1519/16 (0, 0); vx 1519/16 (0, 0) | 0 | 0 | 2.0, 69 | 25854 | in_delivered[blue] +16; in_packets[blue] +16; link_forwarded[blue] +9; link_packets[blue] +16; out_packets[blue] +1515; out_unicast[blue] +1515; stamps_left[blue] -198 |
| host-a2 (A2) | after | 3 | 0.7 (cpu 5) | 0.06 | 0 | 11809 | 0.00/0.00/0.20 | 1 | 20.3 | 19 | 12/6 (0, 0) | trk 1/2 (0, 0); vx 0/2 (0, 0) | 0 | 0 | 2.4, 29 | 25854 | - |
| host-b1 (B1) | before | 3 | 2.0 (cpu 6) | 0.71 | 1 | 11951 | 0.00/0.00/0.06 | 1 | 22.3 | 25 | 52/16 (0, 0) | wg0 3/3 (0, 0) | 0 | 0 | 0.0, 0 | 39606 | - |
| host-b1 (B1) | during | 4 | 20.2 (cpu 0) | 2.59 | 1 | 11953 | 0.00/0.00/0.03 | 65 | 22.4 | 25 | 968/1007 (0, 0) | tb 1515/2626 (0, 0); trk 617/1516 (0, 0); wg0 2/2 (0, 0) | 0 | 0 | 6.0, 139 | 53862 | in_delivered[blue] +1515; in_packets[blue] +1515; link_forwarded[blue] +198; link_packets[blue] +1515; out_packets[blue] +2626; out_unicast[blue] +2626; stamps_left[blue] -340 |
| host-b1 (B1) | after | 3 | 0.3 (cpu 9) | 0.06 | 0 | 11952 | 0.00/0.00/0.01 | 2 | 22.4 | 25 | 16/7 (0, 0) | trk 1/2 (0, 0); wg0 2/2 (0, 0) | 0 | 0 | 0.4, 2 | 53862 | - |

### tcp-red-ab

| host (gw) | phase | window s | busiest core %busy (cpu) | all-core %busy | run queue max | mem avail MiB | PSI cpu/mem/io some avg10 | gw %CPU max (of one core) | gw RSS MiB | gw fds | LAN bond0 rx/tx pkts (err, drop) | data devices rx/tx pkts (err, drop) | softnet drops | TCP retrans | nvme0n1 %util max, w/s max | stamps record bytes | gateway counters changed in the window |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| host-a1 (A1) | before | 3 | 0.7 (cpu 6) | 0.21 | 0 | 11699 | 0.00/0.00/0.00 | 1 | 20.5 | 19 | 15/10 (0, 0) | trk 2/2 (0, 0); vx 0/4 (0, 0) | 0 | 0 | 2.0, 1 | 26718 | - |
| host-a1 (A1) | during | 4 | 18.0 (cpu 9) | 2.42 | 1 | 11700 | 0.00/0.00/0.00 | 69 | 20.1 | 19 | 546/693 (0, 0) | tr 1482/2610 (0, 0); trk 649/1483 (0, 0); vx 15/16 (0, 0) | 0 | 0 | 6.4, 126 | 40398 | in_delivered[red] +1482; in_packets[red] +1482; link_forwarded[red] +190; link_packets[red] +1482; out_packets[red] +2610; out_unicast[red] +2610; stamps_left[red] -330 |
| host-a1 (A1) | after | 3 | 1.0 (cpu 4) | 0.19 | 0 | 11698 | 0.00/0.00/0.00 | 2 | 20.1 | 19 | 20/12 (0, 0) | trk 3/2 (0, 0); vx 2/3 (0, 0) | 0 | 0 | 2.4, 6 | 40398 | - |
| host-a2 (A2) | before | 3 | 3.7 (cpu 10) | 0.79 | 0 | 11807 | 0.00/0.00/0.40 | 1 | 21.0 | 19 | 16/2 (0, 0) | trk 4/0 (0, 0); vx 4/0 (0, 0) | 0 | 0 | 2.0, 2 | 25854 | - |
| host-a2 (A2) | during | 4 | 0.5 (cpu 12) | 0.11 | 0 | 11809 | 0.00/0.00/0.27 | 2 | 20.5 | 19 | 40/25 (0, 0) | tr 13/16 (0, 0); trk 16/16 (0, 0); vx 16/15 (0, 0) | 0 | 0 | 2.0, 14 | 26358 | in_delivered[red] +13; in_packets[red] +13; link_forwarded[red] +7; link_packets[red] +13; out_packets[red] +16; out_unicast[red] +16; stamps_left[red] -9 |
| host-a2 (A2) | after | 3 | 0.7 (cpu 4) | 0.21 | 0 | 11809 | 0.00/0.00/0.14 | 1 | 20.5 | 19 | 17/3 (0, 0) | trk 3/2 (0, 0); vx 3/2 (0, 0) | 0 | 0 | 2.4, 3 | 26358 | - |
| host-b1 (B1) | before | 3 | 2.3 (cpu 2) | 0.73 | 1 | 11951 | 0.00/0.00/0.01 | 1 | 22.7 | 25 | 466/256 (0, 0) | trk 2/0 (0, 0); wg0 1/1 (0, 0) | 0 | 0 | 0.4, 3 | 53862 | - |
| host-b1 (B1) | during | 4 | 3.7 (cpu 0) | 1.33 | 0 | 11950 | 0.00/0.00/0.00 | 71 | 22.0 | 25 | 702/537 (0, 0) | tr 2626/1495 (0, 0); trk 1495/2629 (0, 0); wg0 2/2 (0, 0) | 0 | 0 | 3.6, 94 | 78270 | in_delivered[red] +2626; in_packets[red] +2626; link_forwarded[red] +339; link_packets[red] +2626; out_packets[red] +1495; out_unicast[red] +1495; stamps_left[red] -197 |
| host-b1 (B1) | after | 3 | 1.0 (cpu 0) | 0.23 | 0 | 11946 | 0.00/0.00/0.00 | 1 | 22.0 | 25 | 396/246 (0, 0) | trk 2/0 (0, 0); wg0 1/1 (0, 0) | 0 | 0 | 0.4, 2 | 78270 | - |

### tcp-red-ba

| host (gw) | phase | window s | busiest core %busy (cpu) | all-core %busy | run queue max | mem avail MiB | PSI cpu/mem/io some avg10 | gw %CPU max (of one core) | gw RSS MiB | gw fds | LAN bond0 rx/tx pkts (err, drop) | data devices rx/tx pkts (err, drop) | softnet drops | TCP retrans | nvme0n1 %util max, w/s max | stamps record bytes | gateway counters changed in the window |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| host-a1 (A1) | before | 3 | 2.7 (cpu 8) | 0.89 | 0 | 11696 | 0.00/0.00/0.00 | 1 | 20.7 | 19 | 18/8 (0, 0) | - | 0 | 0 | 2.0, 2 | 40398 | - |
| host-a1 (A1) | during | 4 | 2.0 (cpu 0) | 0.93 | 0 | 11695 | 0.00/0.00/0.00 | 46 | 20.6 | 19 | 692/1795 (0, 0) | tr 2610/14 (0, 0); trk 18/2612 (0, 0); vx 18/1456 (0, 0) | 0 | 0 | 2.8, 23 | 64230 | in_delivered[red] +2610; in_packets[red] +2610; link_forwarded[red] +331; link_packets[red] +2610; out_packets[red] +14; out_unicast[red] +14; stamps_left[red] -8 |
| host-a1 (A1) | after | 3 | 0.3 (cpu 6) | 0.08 | 0 | 11695 | 0.00/0.00/0.00 | 1 | 20.6 | 19 | 14/9 (0, 0) | trk 2/1 (0, 0); vx 0/3 (0, 0) | 0 | 0 | 0.4, 2 | 64230 | - |
| host-a2 (A2) | before | 3 | 0.3 (cpu 8) | 0.06 | 0 | 11809 | 0.00/0.00/0.22 | 1 | 20.7 | 19 | 15/4 (0, 0) | - | 0 | 0 | 2.0, 2 | 26358 | - |
| host-a2 (A2) | during | 4 | 1.5 (cpu 13) | 0.58 | 1 | 11810 | 0.00/0.00/0.12 | 27 | 20.4 | 19 | 1573/210 (0, 0) | tr 16/1453 (0, 0); trk 1457/18 (0, 0); vx 1456/18 (0, 0) | 0 | 0 | 5.2, 61 | 27006 | in_delivered[red] +16; in_packets[red] +16; link_forwarded[red] +9; link_packets[red] +16; out_packets[red] +1453; out_unicast[red] +1453; stamps_left[red] -186 |
| host-a2 (A2) | after | 3 | 0.3 (cpu 13) | 0.02 | 0 | 11799 | 0.00/0.00/0.08 | 1 | 20.4 | 19 | 15/0 (0, 0) | trk 3/0 (0, 0); vx 3/0 (0, 0) | 0 | 0 | 2.0, 23 | 27006 | - |
| host-b1 (B1) | before | 3 | 1.7 (cpu 3) | 0.23 | 0 | 11944 | 0.00/0.00/0.00 | 1 | 22.5 | 25 | 19/8 (0, 0) | trk 0/2 (0, 0); wg0 1/1 (0, 0) | 0 | 0 | 0.0, 1 | 78270 | - |
| host-b1 (B1) | during | 4 | 16.0 (cpu 12) | 2.51 | 1 | 11942 | 0.00/0.00/0.00 | 66 | 22.2 | 25 | 910/964 (0, 0) | tr 1467/2626 (0, 0); trk 700/1467 (0, 0); wg0 3/3 (0, 0) | 0 | 0 | 6.4, 139 | 92238 | in_delivered[red] +1467; in_packets[red] +1467; link_forwarded[red] +194; link_packets[red] +1467; out_packets[red] +2626; out_unicast[red] +2626; stamps_left[red] -340 |
| host-b1 (B1) | after | 3 | 0.3 (cpu 4) | 0.04 | 0 | 11940 | 0.00/0.00/0.00 | 1 | 22.2 | 25 | 211/120 (0, 0) | trk 0/1 (0, 0); wg0 2/2 (0, 0) | 0 | 0 | 0.0, 0 | 92238 | - |

### mcast-blue

| host (gw) | phase | window s | busiest core %busy (cpu) | all-core %busy | run queue max | mem avail MiB | PSI cpu/mem/io some avg10 | gw %CPU max (of one core) | gw RSS MiB | gw fds | LAN bond0 rx/tx pkts (err, drop) | data devices rx/tx pkts (err, drop) | softnet drops | TCP retrans | nvme0n1 %util max, w/s max | stamps record bytes | gateway counters changed in the window |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| host-a1 (A1) | before | 3 | 2.7 (cpu 8) | 0.93 | 0 | 11697 | 0.00/0.00/0.22 | 1 | 20.7 | 20 | 16/5 (0, 0) | trk 2/1 (0, 0); vx 2/0 (0, 0) | 0 | 0 | 2.4, 2 | 64230 | - |
| host-a1 (A1) | during | 2 | 2.0 (cpu 15) | 1.05 | 1 | 11701 | 0.00/0.00/0.12 | 18 | 20.8 | 20 | 104/145 (0, 0) | tb 0/800 (0, 0); trk 2/2 (0, 0); vx 0/4 (0, 0) | 0 | 0 | 6.4, 30 | 64230 | out_packets[blue] +800; out_topic[blue] +800; stamps_left[blue] -100 |
| host-a1 (A1) | after | 3 | 1.0 (cpu 2) | 0.21 | 0 | 11702 | 0.00/0.00/0.08 | 1 | 20.9 | 20 | 18/3 (0, 0) | trk 3/0 (0, 0); vx 2/0 (0, 0) | 0 | 0 | 2.4, 2 | 64230 | - |
| host-a2 (A2) | before | 3 | 0.3 (cpu 8) | 0.02 | 0 | 11794 | 0.00/0.00/0.03 | 1 | 20.8 | 19 | 12/4 (0, 0) | trk 0/3 (0, 0); vx 0/2 (0, 0) | 0 | 0 | 0.0, 0 | 27006 | - |
| host-a2 (A2) | during | 2 | 0.5 (cpu 10) | 0.06 | 0 | 11796 | 0.00/0.00/0.01 | 1 | 20.5 | 19 | 14/1 (0, 0) | trk 4/0 (0, 0); vx 4/0 (0, 0) | 0 | 0 | 0.0, 19 | 27006 | - |
| host-a2 (A2) | after | 3 | 1.7 (cpu 11) | 0.15 | 0 | 11794 | 0.00/0.00/0.01 | 2 | 20.8 | 19 | 15/5 (0, 0) | trk 1/2 (0, 0); vx 0/2 (0, 0) | 0 | 0 | 2.0, 2 | 27006 | - |
| host-b1 (B1) | before | 3 | 0.7 (cpu 14) | 0.12 | 0 | 11937 | 0.00/0.00/0.35 | 2 | 22.6 | 25 | 16/6 (0, 0) | trk 0/1 (0, 0); wg0 2/2 (0, 0) | 0 | 0 | 0.0, 8 | 92598 | - |
| host-b1 (B1) | during | 2 | 1.9 (cpu 0) | 0.68 | 0 | 11937 | 0.00/0.00/0.19 | 13 | 22.9 | 25 | 659/347 (0, 0) | tb 800/0 (0, 0); trk 2/0 (0, 0); wg0 231/101 (0, 0) | 0 | 0 | 2.0, 26 | 99798 | in_delivered[blue] +800; in_packets[blue] +800; topic_accepted[blue] +100; topic_records[blue] +100; topic_records[red] +100; topic_wrong_net[red] +100 |
| host-b1 (B1) | after | 3 | 0.3 (cpu 3) | 0.04 | 0 | 11940 | 0.00/0.00/0.13 | 1 | 22.7 | 25 | 17/4 (0, 0) | trk 1/2 (0, 0); wg0 1/1 (0, 0) | 0 | 0 | 0.0, 0 | 99798 | - |

### mcast-red

| host (gw) | phase | window s | busiest core %busy (cpu) | all-core %busy | run queue max | mem avail MiB | PSI cpu/mem/io some avg10 | gw %CPU max (of one core) | gw RSS MiB | gw fds | LAN bond0 rx/tx pkts (err, drop) | data devices rx/tx pkts (err, drop) | softnet drops | TCP retrans | nvme0n1 %util max, w/s max | stamps record bytes | gateway counters changed in the window |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| host-a1 (A1) | before | 3 | 0.7 (cpu 11) | 0.15 | 0 | 11703 | 0.00/0.00/0.18 | 1 | 21.0 | 21 | 16/6 (0, 0) | - | 0 | 0 | 4.0, 60 | 64230 | - |
| host-a1 (A1) | during | 2 | 3.0 (cpu 0) | 0.87 | 0 | 11706 | 0.00/0.00/0.12 | 18 | 20.5 | 21 | 99/139 (0, 0) | tr 0/800 (0, 0); trk 1/2 (0, 0); vx 0/3 (0, 0) | 0 | 0 | 2.4, 30 | 64230 | out_packets[red] +800; out_topic[red] +800; stamps_left[red] -100 |
| host-a1 (A1) | after | 3 | 2.3 (cpu 2) | 0.66 | 1 | 11705 | 0.00/0.00/0.18 | 1 | 20.5 | 21 | 14/5 (0, 0) | - | 0 | 0 | 2.4, 2 | 64230 | - |
| host-a2 (A2) | before | 3 | 0.3 (cpu 6) | 0.04 | 0 | 11791 | 0.00/0.00/0.06 | 1 | 20.8 | 19 | 11/1 (0, 0) | - | 0 | 0 | 0.0, 0 | 27006 | - |
| host-a2 (A2) | during | 2 | 2.0 (cpu 14) | 0.22 | 1 | 11796 | 0.00/0.00/0.04 | 1 | 20.8 | 19 | 10/0 (0, 0) | trk 3/0 (0, 0); vx 3/0 (0, 0) | 0 | 0 | 0.0, 0 | 27006 | - |
| host-a2 (A2) | after | 3 | 0.3 (cpu 2) | 0.04 | 0 | 11795 | 0.00/0.00/0.02 | 1 | 20.9 | 19 | 12/2 (0, 0) | trk 0/1 (0, 0) | 0 | 0 | 0.0, 12 | 27006 | - |
| host-b1 (B1) | before | 3 | 0.7 (cpu 0) | 0.08 | 0 | 11941 | 0.00/0.00/0.23 | 1 | 22.9 | 25 | 15/6 (0, 0) | trk 0/2 (0, 0); wg0 2/2 (0, 0) | 0 | 0 | 0.4, 2 | 100158 | - |
| host-b1 (B1) | during | 2 | 5.3 (cpu 0) | 1.14 | 0 | 11931 | 0.00/0.00/0.15 | 12 | 23.2 | 25 | 688/355 (0, 0) | tr 800/0 (0, 0); trk 2/0 (0, 0); wg0 230/100 (0, 0) | 0 | 0 | 25.2, 94 | 107358 | in_delivered[red] +800; in_packets[red] +800; topic_accepted[red] +100; topic_records[blue] +100; topic_records[red] +100; topic_wrong_net[blue] +100 |
| host-b1 (B1) | after | 3 | 0.3 (cpu 7) | 0.04 | 0 | 11940 | 0.00/0.00/0.08 | 2 | 23.2 | 25 | 18/10 (0, 0) | tr 0/1 (0, 0); trk 0/3 (0, 0); wg0 1/1 (0, 0) | 0 | 0 | 0.4, 32 | 107358 | out_packets[red] +1; out_scope[red] +1 |

### tcp-red-timed

| host (gw) | phase | window s | busiest core %busy (cpu) | all-core %busy | run queue max | mem avail MiB | PSI cpu/mem/io some avg10 | gw %CPU max (of one core) | gw RSS MiB | gw fds | LAN bond0 rx/tx pkts (err, drop) | data devices rx/tx pkts (err, drop) | softnet drops | TCP retrans | nvme0n1 %util max, w/s max | stamps record bytes | gateway counters changed in the window |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| host-a1 (A1) | during | 2 | 3.4 (cpu 0) | 1.12 | 0 | 11704 | 0.00/0.00/0.10 | 16 | 20.5 | 21 | 141/1855 (0, 0) | tr 1008/0 (0, 0); trk 2/1008 (0, 0); vx 2/420 (0, 0) | 0 | 0 | 2.4, 26 | 73446 | in_delivered[red] +1008; in_packets[red] +1008; link_forwarded[red] +128; link_packets[red] +1008 |
| host-a2 (A2) | during | 2 | 4.4 (cpu 14) | 1.27 | 0 | 11797 | 0.00/0.00/0.01 | 28 | 21.0 | 19 | 1969/440 (0, 0) | tr 0/1740 (0, 0); trk 411/2 (0, 0); vx 411/2 (0, 0) | 0 | 0 | 4.4, 70 | 27006 | out_packets[red] +1740; out_unicast[red] +1740; stamps_left[red] -220 |
| host-b1 (B1) | during | 2 | 3.5 (cpu 0) | 1.85 | 0 | 11944 | 0.00/0.00/0.04 | 47 | 23.2 | 25 | 708/422 (0, 0) | tr 1740/1008 (0, 0); trk 1009/1740 (0, 0); wg0 1/1 (0, 0) | 0 | 0 | 4.0, 63 | 123198 | in_delivered[red] +1740; in_packets[red] +1740; link_forwarded[red] +220; link_packets[red] +1740; out_packets[red] +1008; out_unicast[red] +1008; stamps_left[red] -128 |
