# bgateway measurements

> **Note, 2026-12-22.** Record version 1 was retired after section 17.
> Sections that name version 1 commands, flags, packages or counters
> (`bgw-sink`, `bgw-bca-mainnet`, funding trees, flow descriptors,
> `-sig-path`, `bench/router-driver.sh`, `bench/trusted-driver.sh` and the
> like) describe code that is gone. Their figures stand as measured.

Measurements of the research prototype: the router's costs on one host
(sections 1 to 10), the BEEF object plane under a bgateway load on a private
BSV Layered Multicast test fabric (section 11), a certified address under
the paper's mainnet work rule on a synthetic chain (section 12), and
bgateway's own funding trees on a regtest-difficulty chain (section 13).
Sections 14 to 17 are the unicast link and the fabric path on the lab
chain, section 18 the site gateway between three lab hosts, section 19
postage economics, section 20 the site gateway at a steady rate and its
shared delivery listener, section 21 a channel sender on the lab chain,
section 22 the site gateway's memory and send path on loopback, and
section 23 the virtual network (records, sealed topic, locators, tenants,
peering) between three lab hosts, section 24 transit paid in network
namespaces, section 25 the cost of a batch at a transit station
against a direct link, and section 26 a link on a path that drops "packet
too big" and under added delay, in namespaces.


Measured: 2026-09-28. The first pass ran from 17:10 to 18:19 UTC. After
review, the benchmarks behind sections 4.1 (`BatchCPU`), 5 (shared cache) and
6 were corrected and re-run from 18:38 UTC (section 2 says what changed).
After the router changes (the byte-compare tree check, the pending-tree
cache and the trimmed steady path), every benchmark they affect was re-run
from 20:25 to 21:08 UTC with the same settings, into `bench/results/router/`.
Section 9 compares before and after. Rows that measure changed code
(`TreeOutputs` and the new rows in section 3.4, all of section 4, and the
affected rows of section 7) now quote that re-run. Rows of unchanged code
keep their first-pass values; section 9 gives how far their re-run moved.
Section 6 was not re-run. One later change, the trusted record decode on
the steady path, was measured on its own from 21:26 to 21:29 UTC; section 10
has it, and sections 4 and 7 still quote the figures from before it unless
they say otherwise. The GoBDK raw comparison in section 7 ran at 21:50 UTC.
Every serial number below is a median over 5 runs (`-count 5`,
`-benchtime 2s`) unless a row says otherwise; the scaling tables in section 6
give min to max over every run instead, because on this host they do not
reproduce to better than that. The recorded raw output is kept, tracked,
in `bench/results/`: the first pass with the 18:38 re-run at its top level,
the whole first pass as it stood before that re-run in `v1/`, the
router-change re-run in `router/` and the GoBDK comparison of section 7 in
`gobdkraw/`. `bench/run.sh` writes a new run into `bench/out/` (gitignored
scratch), and `bench/summarize.py` turns a run's raw output into its
`summary.md`; `bench/results/summary.md` and
`bench/results/router/summary.md` are the source of every table here.

## 1. Host

| Item | Value |
| --- | --- |
| CPU | Intel Xeon E5-2699 v3 (Haswell-EP), 2 sockets, 18 cores per socket, 2 threads per core (36 cores, 72 threads), 2 NUMA nodes |
| Frequency | **Turbo disabled, fixed 2.3 GHz**: `intel_pstate/no_turbo` is 1, so the cores never reach the part's 3.6 GHz single-core turbo; `lscpu` reports a 2,300 MHz maximum; the governor is `schedutil`. This is the main single-thread reason for the gap to the design's cores (section 7). The clock during a run was not otherwise observed (performance counters are not readable here, `perf_event_paranoid` is 4) |
| SHA extensions | **No** (`sha_ni` absent). Go's `crypto/sha256` runs its AVX2 block function (seen in the profiles as `sha256.blockAVX2`) |
| Other ISA | AVX2 and BMI2 present; ADX absent |
| Caches | L2 256 KiB per core, L3 45 MiB per socket |
| Go | go1.27.1 linux/amd64, GOAMD64=v1, cgo on |
| Modules | go-sdk v1.5.2, decred secp256k1 v4.4.1, GoBDK v1.2.4 (prebuilt static library `libGoBDK_linux_x86_64.a` shipped in the module), shard-common v0.22.0 |
| C toolchain | gcc 13.3.0 (links GoBDK) |
| Host load | **Shared, busy host.** Other tenants (virtual machines) used 18.5 to 33.5 of the 72 logical CPUs (26 to 47 %) during every end-to-end measurement window, measured per phase as host-wide busy CPUs (`/proc/stat`) minus this benchmark's router and publisher. Before and after each re-run stage, with no benchmark running, 20.7 to 27.4 logical CPUs were busy. In the first pass only the load average was recorded: 18.6 to 27.7 at stage starts; the higher readings (up to 48) were taken during or right after 32-worker phases and include this benchmark's own threads. The router-change re-run (section 9) ran on a busier host: load average 29.9 to 42.7 and 17.9 to 43.3 busy logical CPUs at its stage boundaries. Each output file records the load average (and, in the re-runs, busy CPUs) at its start and end |

The host load matters for every absolute number here. Serial benchmarks
report process CPU time next to wall time (`cpu-ns/op`). Per run, CPU is 82
to 100 % of wall (ECDSA and `BatchCPU`, both passes; a few runs read up to
101 %, where the garbage collector's background work adds CPU in parallel),
so the benchmark thread waited for a CPU up to about 18 % of the time, and
typically under 10 %. It was also sharing physical cores with other
tenants' threads (hyperthread siblings), which slows a thread without showing up as waiting. The effect
cannot be separated from the hardware's own speed with the tools available
here, so the absolute numbers are this host under this load, not an idle
Haswell. Ratios between rows measured in the same run are the more
transferable result.

## 2. Method

- **Go benchmarks** (`*_bench_test.go`, `b.ReportAllocs`), built with
  `-tags bdk` so all three ECDSA backends are present. `GOWORK=off`, go-sdk
  pinned at v1.5.2, loopback only.
- **Backends** (package `internal/backends`), selected process-wide before a
  benchmark: `default` (go-sdk's built-in `crypto/ecdsa` over a generic
  curve), `decred` (decred secp256k1 injected into go-sdk's two verifier
  hooks), `bdk` (the BSV node's libsecp256k1 through GoBDK, go-sdk's
  `transaction/bdk.InstallSignatureBackend`). The bdk build worked here: the
  `-tags bdk` tests pass (`TestBackendsAgree`, `TestInterpreterHook`) and
  every bdk row below ran.
- **Batch shapes**: 1, 8, 16 and 64 IPv6 UDP packets of 1,280 bytes, and 64
  of 64 bytes, all built by `packet.BuildUDP` so the policy's parse and
  checksums see real packets.
- **Router verify** is `Verifier.VerifyDelivery` on one BRC-149 delivery
  record, the call `bgw-router` makes per record: frame, split, guard, BEEF
  parse, tree lookup, spent set, `ParseCarrier`, the one signature, record
  decode, topic and publisher checks.
  - *steady*: the tree is held; the object is BEEF V2 with the tree as a
    txid-only parent. A pool of 1,024 carriers over one 1,024-output tree is
    walked, each spending its own output. The pool's tree is checked once
    (`AddTree`, about 74 ms for 1,024 outputs before the router changes,
    about 1.2 ms after); when the pool is used up a
    fresh Verifier (empty spent set) gets that checked tree inserted into its
    cache, which costs microseconds, not a second tree scan.
  - *cold*: the first batch of a tree: Atomic BEEF carrying a 256-output tree
    (the lab publisher's default) and its 20-level BUMP, into an empty
    Verifier made with the timer stopped.
  - The tree sizes differ by workload: the steady pool's tree has 1,024
    outputs, the cold benchmark's and `bgw-bench`'s 256.
  - *direct* path: FORKID sighash plus one `ec.Signature.Verify`.
    *interpreter* path: go-sdk's script engine under strict flags.
- **Parallel**: the steady direct-path batch under `b.RunParallel` at
  `-cpu 1,2,4,8,16,32`, 5 runs each. Each worker has its own Verifier (own
  tree cache and spent set, shared header store). Every Verifier the workers
  will need is built before the timer starts and handed out through a
  channel, so the timed loop is verification only (the benchmark fails if a
  worker ever has to build one inside it). This measures how the per-batch
  work scales, not contention on one shared cache; `BenchmarkCacheShared`
  measures the shared cache's lock separately. The first pass built each
  worker's Verifier, with a full 1,024-output tree scan, inside the timed
  loop (about 73 us per batch, about 20 % of a 1x1280 batch); section 6.1 is
  the corrected re-run.
- **End to end** (`cmd/bgw-bench`): publisher to router over loopback TCP,
  verify, policy B, NPTv6 rewrite and hop-limit decrement, and a discarding
  emitter. Carriers are built and signed before the timed phases (signing is
  the publisher's cost); the publisher only writes bytes. The publisher is a
  separate process (the same binary re-executed), so its writes and the
  sending half of each loopback copy are charged to it, not to the router's
  GOMAXPROCS or CPU time; the receiving half (TCP receive into the router)
  is the router's. Each phase sets the router's GOMAXPROCS to the core count
  and opens one TCP stream per core. Each stream replays a cycle of 256
  records whose first is Atomic BEEF (its tree verified cold in line) and the
  rest BEEF V2; each stream's router side has its own Verifier, replaced at
  every cycle boundary. So the end-to-end numbers include one cold tree check
  per 256 batches (about 80 us per batch; the end-to-end loop ran before the
  router changes and was not re-run), TCP receive, policy, rewrite and
  emit. 2 s warm-up, 8 s measured, and the whole sweep is run 3 times, so
  each phase has 3 samples taken at different moments of the host's load.
  Each phase also records the host's busy logical CPUs over the measured
  window (`/proc/stat`), the router's and the publisher's CPU, and the
  remainder, which is other tenants. In the first pass the publisher ran as
  goroutines inside the router's process and each phase ran once.
- "Per core" below always means per Go worker (GOMAXPROCS slot) on this
  hyperthreaded, shared host.

## 3. Primitives

### 3.1 Hashing (no SHA extensions)

| Operation | Median | Rate |
| --- | --- | --- |
| SHA-256d of a 64-byte Merkle node input (one node) | 1,116 ns | 0.90 M nodes/s |
| SHA-256d of 32 bytes | 775 ns | |
| go-sdk `MerkleTreeParent` (the node function `ComputeRoot` calls) | 1,285 ns | 1 alloc |
| SHA-256 streaming, 1 KiB | 4,812 ns | 213 MB/s |
| SHA-256 streaming, 64 KiB | 292,091 ns | 224 MB/s (4.46 ns/byte) |
| SHA-256d, 1 KiB | 5,206 ns | 197 MB/s |
| SHA-256d, 64 KiB | 293,417 ns | 223 MB/s |

### 3.2 BUMP path verification

| Operation | Median | Per node |
| --- | --- | --- |
| `MerklePath.ComputeRoot`, depth 20 | 25,975 ns | 1,299 ns |
| `MerklePath.ComputeRoot`, depth 24 | 31,298 ns | 1,304 ns |
| `MerklePath.Verify` (root plus header-store lookup), depth 20 | 26,479 ns | |
| `MerklePath.Verify`, depth 24 | 32,335 ns | |

One BUMP path is serial: each level hashes the previous level's output, so a
multi-lane kernel that hashes several independent nodes at once cannot speed
up a single path. For comparison with a SHA-NI core, a single-lane SHA-NI
node on the design's own 0.63 ns per byte is three 64-byte block
compressions, about 40 ns each, so about 120 ns per node and about 3 us per
24-level path (arithmetic on the design's figure, not a measurement).

### 3.3 One ECDSA verification (go-sdk `ec.Signature.Verify`, parsed signature and key)

| Backend | Wall | Process CPU | Verifies per second per core | Allocs |
| --- | --- | --- | --- | --- |
| default (`crypto/ecdsa`, generic curve) | 408 us | 389 us | 2,450 | 73 |
| decred (injected) | 321 us | 288 us | 3,120 | 24 |
| **bdk (native libsecp256k1)** | **97.4 us** | 91.9 us | **10,270** | 13 |
| decred hook alone on serialized bytes (`DecredVerifyRaw`) | 310 us | | | 14 |

With an injected backend go-sdk re-serializes the signature to DER and the
key to 33 bytes on each call, and the backend parses both again (a point
decompression); that is inside these numbers.

### 3.4 Public keys and the carrier's scripts

| Operation | Median |
| --- | --- |
| Compressed key parse, decred (`secp256k1.ParsePubKey`, one decompression) | 22.2 us |
| Compressed key parse, go-sdk (`ec.PublicKeyFromBytes`) | 47.4 us |
| `DecodeFunding` (strict PushDrop; parses its key with both) | 70.5 us |
| `ParseCarrier` with the source output attached (record lock and funding lock, four key parses), 1x1280 | 146 us |
| `ParseCarrier`, 64x1280 | 150 us |
| `ParseCarrierUnder` (the router's steady-path parse since the router changes: the record lock's key compared as bytes with the held flow key, no key parse), 1x1280 / 64x1280 | 1.09 us / 1.17 us |
| `TreeOutputs`, M = 16 / 256 / 1,024, before the router changes (every funding lock decoded) | 1.21 ms / 18.7 ms / 74.1 ms (about 73 us per output) |
| `TreeOutputs`, M = 16 / 256 / 1,024, after (output 0's lock decoded, the rest compared as bytes) | 75.5 us / 81.4 us / 90.8 us |
| `ReadTree` (the whole layout: funding outputs, registration, change), M = 16 / 256 / 1,024 | 80.8 us / 82.5 us / 94.1 us |
| `ExpectedFlowKey` (reader-side BRC-42 derivation, once per tree) | 403 us |

### 3.5 Sighash and parse steps of one batch

| Step | 1x1280 | 64x1280 | 64x64 |
| --- | --- | --- | --- |
| Structural BEEF guard | 175 ns | 176 ns | 188 ns |
| go-sdk `ParseBeef` of the V2 object (hashes the carrier for its txid) | 12.5 us | 461 us | 29.3 us |
| Batch record decode (`record.Decode`, which parses the publisher key) | 38.6 us | 212 us | 67.9 us |
| Carrier txid (SHA-256d over the whole carrier; off the router's path since the router changes, which reuse the parse's txid) | 9.4 us | 452 us | 24.6 us |
| FORKID sighash (hashOutputs covers the record output) | 12.8 us | 416 us | 29.4 us |

Sighash for 8x1280 and 16x1280: 55.1 us and 113 us.

### 3.6 Input signature step (sighash plus verify, as the router runs it)

| Path, backend | 1x1280 | 64x1280 |
| --- | --- | --- |
| direct, default | 456 us | 881 us |
| direct, decred | 322 us | 751 us |
| direct, bdk | 109 us | 534 us |
| interpreter, default | 514 us | 942 us |
| interpreter, decred | 343 us | 770 us |
| interpreter, bdk | 124 us | 554 us |

## 4. Router verify of one batch

Every figure in this section is from the re-run after the router changes
(20:25 to 21:08 UTC, `bench/results/router/`); section 9 has the figures from
before them.

### 4.1 Steady state (tree held), wall time per batch and per packet

| Path | Backend | 1x1280 | 8x1280 | 16x1280 | 64x1280 | 64x64 |
| --- | --- | --- | --- | --- | --- | --- |
| direct | default | 564 us | 715 us (89.4 us/pkt) | 828 us (51.8 us/pkt) | 1,731 us (27.1 us/pkt) | 680 us (10.6 us/pkt) |
| direct | decred | 425 us | 551 us (68.9) | 675 us (42.2) | 1,566 us (24.5) | 512 us (8.00) |
| direct | **bdk** | **206 us** | **381 us (47.6)** | **533 us (33.3)** | **1,324 us (20.7)** | **264 us (4.13)** |
| interpreter | default | 607 us | 742 us (92.7) | 876 us (54.8) | 1,673 us (26.1) | 675 us (10.5) |
| interpreter | decred | 457 us | 622 us (77.7) | 751 us (47.0) | 1,778 us (27.8) | 569 us (8.89) |
| interpreter | bdk | 206 us | 427 us (53.4) | 490 us (30.6) | 1,407 us (22.0) | 302 us (4.72) |

The spread is wider than in the first pass: for example direct bdk
8x1280 ran 345 to 382 us here and 312 to 340 us in the `planeb` stage a few
minutes later (median 325 us), and 16x1280 494 to 608 us against 439 to
463 us (median 445 us). The interpreter and direct paths differ by less than
the run-to-run spread at 64x1280 (every backend's ranges overlap); at 1
packet the interpreter costs 0.3 % (bdk) to 8 % (default, decred) more.

Process CPU against wall for the direct path (`BatchCPU`, timer never
stopped), medians: bdk 1x1280 201 us wall (186 to 223), 196 us CPU; bdk
64x1280 1,455 us wall (1,413 to 1,555), 1,354 us CPU. Per run, CPU was 0.84
to 1.01 of wall across every backend and shape.

### 4.2 Per-core packets per second, steady state (1 / median ns per packet)

| Path | Backend | 1x1280 | 8x1280 | 16x1280 | 64x1280 | 64x64 |
| --- | --- | --- | --- | --- | --- | --- |
| direct | default | 1,770 | 11,180 | 19,310 | 36,960 | 94,090 |
| direct | decred | 2,350 | 14,520 | 23,720 | 40,860 | 125,040 |
| direct | **bdk** | **4,860** | **21,000** | **30,020** | **48,350** | **242,370** |
| interpreter | default | 1,650 | 10,790 | 18,260 | 38,250 | 94,880 |
| interpreter | decred | 2,190 | 12,870 | 21,300 | 35,990 | 112,510 |
| interpreter | bdk | 4,850 | 18,720 | 32,640 | 45,490 | 211,680 |

**The cheapest backend is bdk** on every shape and both paths. Its lead is
largest when the signature is a large share of the batch (2.2 to 2.9 times
default at 1 packet and at 64x64) and smallest at 64x1280 (1.19 to 1.31
times), where hashing dominates (section 4.4). The lead grew with the router
changes, which removed work every backend shared and so left the signature
a larger share of each batch.

### 4.3 Cold (first batch of a 256-output tree)

Every backend and path: 1.19 to 2.73 ms per batch (median), against 19.98 to
23.89 ms before the router changes. Direct bdk 1x1280 is 1.21 ms (was
20.2 ms), 64x1280 2.34 ms (was 21.4 ms). The tree check
(`BenchmarkColdTree` at M = 256, which is `AddTree` on an empty Verifier) is
0.87 to 0.88 ms of it. Within that check the derivation (`ExpectedFlowKey`,
0.40 to 0.44 ms) is about half, `ReadTree` (output 0's lock decoded, the
other outputs compared as bytes) about 0.08 ms and the BUMP about 0.026 ms.
Amortized over the tree's 256 batches the tree check is about 3.4 us per
batch (it was about 80 us).

The tree check by tree size (`BenchmarkColdTree`, median; the ECDSA backend
is not used by the check and moves it by under 6 %):

| Tree outputs M | decred | bdk | Per output |
| --- | --- | --- | --- |
| 16 | 788 us | 776 us | 49 us |
| 256 | 865 us | 880 us | 3.4 us |
| 1,024 | 1.25 ms | 1.21 ms | 1.2 us |
| 16,384 | 7.16 ms | 6.76 ms | 0.41 to 0.44 us |

The check is now a fixed cost (about 0.8 ms at M = 16, of which the
derivation and one lock decode are about 0.5 ms) plus a part that grows with
the tree's bytes. At M = 16,384 the tree
is about 800 KB, and hashing it once for its txid is about 3.6 ms at this
host's 4.46 ns per byte (arithmetic, section 3.1); the byte comparison of
the outputs is small (`ReadTree` grows by about 13 ns per output from M = 16
to 1,024). Allocations per check are 152 to 153 at every M (the first pass's
`TreeOutputs` alone made 16,396 at M = 1,024).

### 4.4 Where one steady batch's time goes (direct, bdk)

Sums of the isolated steps in the same re-run against the measured batch:

| Step | 1x1280 | 64x1280 |
| --- | --- | --- |
| BEEF parse (including the one carrier txid, which `Batch.Carrier` now reuses) | 13.0 us | 474 us |
| `ParseCarrierUnder` (key bytes compared, no key parse) | 1.09 us | 1.17 us |
| Sighash plus ECDSA (bdk) | 113 us | 569 us |
| Record decode (one key decompression) | 44.8 us | 218 us |
| Sum | 172 us | 1,262 us |
| Measured batch | 206 us | 1,324 us |

Before the router changes the same table summed to 316 us and 1,809 us
against measured batches of 360 us and 1,846 us: `ParseCarrier` (146 us,
four key decompressions) and a separate carrier txid (9.4 us and 452 us) are
the rows that went.

- At 1 packet, **the signature step** (113 us, of which the ECDSA
  verification is about 97 us, section 3.3) is now the largest cost, about
  55 % of the batch. Key decompressions outside it fell from five (about
  168 us) to one (the record publisher's, in `record.Decode`, about 22 us),
  and then to none on a held tree (section 10).
- At 64x1280, **two serialize-and-hash passes over the 82 KB carrier** (the
  BEEF parse's txid and the sighash's hashOutputs; 474 and 455 us) are about
  70 % of the batch, and the signature about 7 %. The hashing alone is about
  735 us, about 56 % of the batch (two SHA-256d over 82,411 bytes at the
  measured 4.46 ns per byte, about 367 us each). The third pass, the
  verifier's own carrier txid, is gone.
- The rest of the measured batch (34 us at 1x1280, 62 us at 64x1280) is the
  verifier's own work (framing, split, guard, cache lookup, spent set, topic
  and publisher checks) plus the difference between isolated steps and the
  batch loop.
- Allocation per batch is 13.3 KB at 1x1280 (was 16.1 KB) and 541 KB at
  64x1280 (was 633 KB), 26 fewer allocations per batch on every shape.

### 4.5 A forged carrier against a held-nowhere tree

`BenchmarkColdForged`: a carrier spending an output of a real mined tree,
signed by the right key over the wrong message, sent as Atomic BEEF to one
Verifier again and again. Before the router changes each copy ran the whole
tree check before its signature failed, because the tree was cached only
after a carrier verified; at the old cost of the check (`TreeOutputs`,
about 73 us per output) that was nearly all of each copy's cost. Now the first
copy runs the tree check and leaves the tree in the pending cache (verified,
never held; it cannot evict a held tree), and every later copy costs its
BEEF parse and one signature. The benchmark asserts exactly one tree check
per run. The time per object below is the mean over every copy, the first
included.

| Tree outputs M | Object | Before (backend unknown) | After, decred | After, bdk |
| --- | --- | --- | --- | --- |
| 16 | 2.2 KB | 2.36 ms | 369 us | 151 us |
| 256 | 13.9 KB | 20.1 ms | 531 us | 283 us |
| 1,024 | 51.6 KB | 74.7 ms | 1.04 ms | 750 us |
| 16,384 | 804 KB | 1.16 s | 9.60 ms | 9.34 ms |

At small M the signature is most of a copy's cost, so the backend now
matters (decred about 2.4 times bdk at M = 16). At M = 16,384 the BEEF parse
of the 804 KB object dominates and the backends meet: hashing the attached
tree for its txid alone is about 3.6 ms (arithmetic, as in section 4.3). A
forged copy now costs what parsing any object of its size plus one
signature costs; the tree's output count no longer multiplies it (6.4 times
cheaper at M = 16, 121 times at M = 16,384, against the after decred
column).

The before column's backend is unknown: the first pass's rows
(`BenchmarkColdForged/M16` to `/M16384` in `bench/results/verify.txt`) name
none, and the benchmark then ran under whichever backend was installed
process-wide. The backends differ by at most about 0.31 ms per verification
(section 3.3, default against bdk), about 13 % of the before figure at
M = 16 and under 2 % from M = 256 up, so the before column's order of
magnitude does not depend on it.

This is direct delivery to a router. Through the plane, a byte-identical
copy would be dropped by the plane's ContentID dedup, so an
attacker must make every copy differ. That costs nothing: any record byte
will do, and the signature is invalid anyway. Copies that claim a wrong
publisher are refused before any tree work by the refuted-claim cache (one
SHA-256 and a 32-byte compare); no benchmark times that path, and its test
(`TestWrongClaimCopiesCheckTreeOnce`) asserts one tree check. Anyone who has
seen a large tree on chain can build such objects. About 21,000 outputs fit
the 1 MiB open bound.

## 5. Policy, rewrite, cache and BCA

| Operation | Median |
| --- | --- |
| Policy B `Decide`, no rate rule, 1x1280 | 523 ns per packet |
| `Decide`, no rate rule, 64x1280 / 64x64 | 369 / 348 ns per packet |
| `Decide` with the per-publisher token bucket, 64x1280 / 64x64 | 597 / 602 ns per packet |
| Emitter rewrite (NPTv6 source plus hop limit), per packet | 180 ns |
| Tree cache per batch (Get, Spent, MarkSpent), one worker (18:38 re-run) | 210 ns |
| Same, shared cache, 2 / 4 / 8 / 16 / 32 workers (wall ns per op, all workers together; 18:38 re-run) | 391 / 694 / 814 / 810 / 790 ns |
| BCA `Verify` cold, 256-output registering tree | 266 us |
| BCA checker, first check of an address (fresh checker, limiter off) | 442 us |
| BCA checker, address-cache miss with a known cert (one Hash1 pass) | 59.1 us |
| BCA checker, cached address | 123 ns |

The BCA rows were re-run after the router changes (the BCA code did not
change): 287 us, 442 us, 56.8 us and 126 ns, within 8 % of the values above
at a higher host load, so the table keeps the first pass. The tree cache
rows were not re-run.

The shared tree cache serializes on one mutex, and its aggregate throughput
falls as workers are added (negative scaling): about 4.8 million batch
lookups per second at 1 worker, 2.6 million at 2, 1.4 million at 4, and
about 1.2 to 1.3 million at 8 or more. The first pass measured the same shape
(4.5 falling to about 1.35 million). Even at its low, that is about 26 times
the highest batch rate measured in section 6 (47,304 per second, bdk 1x1280
at 32 workers under `RunParallel`; end to end the highest is 33,211), so it
is not the limit at these rates.

## 6. Scaling across cores

Not re-run after the router changes: every figure in this section was
measured before them (section 9).

### 6.1 Batch verify, `b.RunParallel` (direct path, steady, verification only)

Aggregate packets per second, min to max over 5 runs, and efficiency as a
range: the lowest N-worker rate over N times the highest 1-worker rate, to
the highest over N times the lowest. Every Verifier is built before the timer
starts (section 2), so no tree scan is inside these numbers.

| Backend | Shape | 1 worker | 8 workers | 16 workers | 32 workers | Efficiency at 8 | Efficiency at 16 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| default | 1x1280 | 1,493 to 1,557 | 8,109 to 9,921 | 13,209 to 16,024 | 9,242 to 19,720 | 0.65 to 0.83 | 0.53 to 0.67 |
| default | 16x1280 | 14,034 to 17,219 | 75,050 to 95,696 | 126,659 to 144,466 | 139,185 to 173,213 | 0.54 to 0.85 | 0.46 to 0.64 |
| default | 64x1280 | 28,003 to 31,931 | 156,527 to 178,916 | 158,498 to 289,295 | 201,506 to 297,942 | 0.61 to 0.80 | 0.31 to 0.65 |
| decred | 1x1280 | 1,203 to 1,565 | 11,082 to 12,481 | 18,572 to 21,969 | 25,692 to 32,722 | 0.89 to 1.30 | 0.74 to 1.14 |
| decred | 16x1280 | 17,023 to 17,576 | 106,270 to 123,789 | 185,879 to 204,245 | 129,790 to 241,548 | 0.76 to 0.91 | 0.66 to 0.75 |
| decred | 64x1280 | 30,092 to 31,435 | 152,537 to 204,949 | 124,294 to 295,062 | 211,516 to 402,475 | 0.61 to 0.85 | 0.25 to 0.61 |
| bdk | 1x1280 | 2,156 to 2,804 | 15,059 to 19,851 | 27,366 to 34,670 | 30,251 to 47,304 | 0.67 to 1.15 | 0.61 to 1.01 |
| bdk | 16x1280 | 21,543 to 22,658 | 131,522 to 157,348 | 170,296 to 244,934 | 278,471 to 321,403 | 0.73 to 0.91 | 0.47 to 0.71 |
| bdk | 64x1280 | 32,661 to 36,602 | 181,391 to 226,312 | 262,080 to 370,197 | 274,114 to 378,318 | 0.62 to 0.87 | 0.45 to 0.71 |

Stage start: 1-minute load average 20.8, 20.7 of 72 logical CPUs busy
host-wide; stage end: 30.0 and 22.0. Efficiency above 1 (decred and bdk at
1x1280) is noise: those rows' 1-worker runs spread by 13 to 30 %, and a slow
1-worker run inflates the upper bound. What the table supports: at 8 workers
every row's range lies between 0.54 and 1.3, and at 16 between 0.25 and 1.14;
the spread at 16 and 32 workers is wide enough (for example decred 64x1280 at
16: 124,294 to 295,062) that no single efficiency figure is a result. The
first pass reported point efficiencies at 16 of 0.23 to 0.70 with a tree
scan inside the loop; they are superseded.

### 6.2 End to end (`bgw-bench`, 3 runs per phase, direct path)

Packets per second through verify, policy, rewrite and emit, min to max over
3 runs (at 1 core the aggregate is the per-core rate), and efficiency as a
range computed the same way as in section 6.1. The publisher is a separate
process (section 2); it used 0.00 to 0.25 of a logical CPU per phase, at
most 3.4 % of the router's CPU, so these rates are the router's (including
its TCP receive).

| Backend | Shape | 1 core | 8 cores (aggregate) | 16 cores (aggregate) | 32 cores (aggregate) | Efficiency at 8 | Efficiency at 16 | Efficiency at 32 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| default | 1x1280 | 1,264 to 1,365 | 9,377 to 9,686 | 13,492 to 16,083 | 17,228 to 23,415 | 0.86 to 0.96 | 0.62 to 0.80 | 0.39 to 0.58 |
| default | 16x1280 | 12,812 to 14,549 | 78,730 to 91,335 | 121,544 to 153,893 | 133,371 to 169,086 | 0.68 to 0.89 | 0.52 to 0.75 | 0.29 to 0.41 |
| default | 64x1280 | 24,560 to 26,704 | 151,352 to 161,165 | 205,969 to 230,971 | 162,092 to 291,921 | 0.71 to 0.82 | 0.48 to 0.59 | 0.19 to 0.37 |
| default | 64x64 | 67,751 to 77,302 | 448,517 to 522,201 | 746,265 to 787,088 | 991,925 to 1,034,742 | 0.73 to 0.96 | 0.60 to 0.73 | 0.40 to 0.48 |
| decred | 1x1280 | 1,388 to 1,603 | 9,894 to 10,601 | 15,520 to 17,938 | 17,956 to 25,158 | 0.77 to 0.95 | 0.61 to 0.81 | 0.35 to 0.57 |
| decred | 16x1280 | 14,182 to 15,452 | 85,932 to 102,518 | 86,575 to 166,895 | 184,665 to 202,689 | 0.70 to 0.90 | 0.35 to 0.74 | 0.37 to 0.45 |
| decred | 64x1280 | 28,389 to 30,207 | 156,467 to 173,195 | 216,713 to 265,757 | 276,873 to 320,831 | 0.65 to 0.76 | 0.45 to 0.59 | 0.29 to 0.35 |
| decred | 64x64 | 83,938 to 87,064 | 525,180 to 585,976 | 834,602 to 947,262 | 843,709 to 1,123,387 | 0.75 to 0.87 | 0.60 to 0.71 | 0.30 to 0.42 |
| bdk | 1x1280 | 2,014 to 2,271 | 16,081 to 16,743 | 22,624 to 28,231 | 22,321 to 33,211 | 0.89 to 1.04 | 0.62 to 0.88 | 0.31 to 0.52 |
| bdk | 16x1280 | 19,990 to 20,474 | 110,735 to 128,494 | 184,913 to 193,342 | 211,015 to 250,026 | 0.68 to 0.80 | 0.56 to 0.60 | 0.32 to 0.39 |
| bdk | 64x1280 | 26,972 to 32,469 | 174,825 to 194,153 | 248,654 to 274,001 | 246,281 to 293,596 | 0.67 to 0.90 | 0.48 to 0.63 | 0.24 to 0.34 |
| bdk | 64x64 | 101,178 to 116,587 | 697,736 to 832,546 | 1,226,648 to 1,282,671 | 1,318,763 to 1,597,279 | 0.75 to 1.03 | 0.66 to 0.79 | 0.35 to 0.49 |

Batches per second at 1 core, bdk (min to max): 2,014 to 2,271 (1x1280),
1,249 to 1,280 (16x1280), 421 to 507 (64x1280), 1,581 to 1,822 (64x64).

Across every backend and shape, efficiency is 0.65 to 1.04 at 8 cores, 0.35
to 0.88 at 16 and 0.19 to 0.58 at 32 (values above 1 are run-to-run noise in
the 1-core rate). The router's CPU use per core was 0.86 to 0.95 at 1 core,
0.78 to 0.88 at 8, 0.47 to 0.87 at 16 and 0.32 to 0.73 at 32: past 8 cores
the router's Go workers were increasingly not running. During every measured
window other tenants used 18.5 to 33.5 of the 72 logical CPUs (26 to 47 %;
host-wide busy CPUs from `/proc/stat` minus the router's and the
publisher's). This run cannot say how much of the loss past 8 cores is that
load, hyperthread siblings, the second socket, or the code; a quiet host is
needed for that. The first pass (one run per phase, publisher in the router's
process) quoted point efficiencies such as 0.59 for bdk 64x1280 at 16
(`bench/results/v1/summary.md`); this re-run gives 0.48 to 0.63 for that phase,
so no point value is a result.

## 7. Against the design's cost model

The design's cost model is quoted here in full, so this section stands
alone. Its figures come from several cores. Its hashing figures are a
Zen 4 core with SHA-NI: SHA-256d of a Merkle node 37.8 ns (the throughput of
a multi-lane SHA-NI kernel, `SHA256D64_1024_SHANI`, which hashes many
independent nodes at once) and 0.63 ns per byte streaming. Its ECDSA figures
are libsecp256k1 `ecdsa_verify` on three other cores: 27.3 us on a Ryzen
5950X (Zen 3), 21.5 us on an i9-14900HX and 15.9 us on an Apple M4 Max
(Arm); its tables give 22 to 38 us per verify and 26 to 63 k verifies per
second per core. It also takes tree lookup under
0.3 us and policy under 1 us, and from those about 70 us of crypto per
64-packet batch, about 1.1 us per packet, 0.9 M packets per second per core
at 64-packet batches, 30 to 45 k at 1-packet batches, and 14 M packets per
second on 16 cores.

| Quantity | Design | Measured here | Ratio |
| --- | --- | --- | --- |
| ECDSA verify, native libsecp256k1, x86 | 21.5 to 27.3 us (i9-14900HX, Ryzen 5950X) | 97.4 us (bdk) | 3.6 to 4.5 times |
| ECDSA verify, native libsecp256k1, Arm | 15.9 us (Apple M4 Max) | 97.4 us (bdk) | 6.1 times |
| ECDSA verify, pure Go | not stated | 321 us (decred), 408 us (default) | |
| SHA-256d, one Merkle node, multi-lane kernel throughput | 37.8 ns | not comparable: one BUMP path cannot use lanes (section 3.2) | |
| SHA-256d, one Merkle node, single lane (SHA-NI estimate, arithmetic) | about 120 ns | 1,116 ns | about 9 times |
| SHA-256 streaming | 0.63 ns/byte | 4.46 ns/byte | 7.1 times |
| BUMP path, 24 levels, as the design states it (multi-lane node rate) | about 1 us | 31.3 us | 31 times, of which about 3 times is the design's lane assumption |
| BUMP path, 24 levels, single-lane SHA-NI estimate (arithmetic) | about 3 us | 31.3 us | about 10 times |
| Tree lookup and outpoint check | under 0.3 us | 0.21 to 0.22 us (one worker, both passes) | transfers |
| Policy | under 1 us | 0.35 to 0.60 us per packet | transfers |
| Tree verification, once per tree | about 1 us plus the tree's txid | 0.87 to 0.88 ms at M = 256 (`BenchmarkColdTree`; 20 to 24 ms before the router changes) | about 870 times the 1 us, of which about half is the derivation the design does not count |
| Per packet, 64-packet batch of 1,280 B | about 1.1 us | 20.7 us (bdk, direct; 28.9 us before the router changes) | 19 times |
| Per core, 64-packet batches | about 0.9 M packets/s | 48,350 (bdk, verify only, serial median; 34,660 before the router changes); 26,972 to 32,469 (end to end, 1 core, 3 runs, before the router changes, not re-run) | 19 to 33 times |
| Per core, 1-packet batches | 30 to 45 k/s | 4,860 (verify only; 2,780 before the router changes); 2,014 to 2,271 (end to end, before the router changes, not re-run) | 6 to 22 times |
| 16 cores, 64-packet batches | about 14 M packets/s | 262,080 to 370,197 (verify only, `RunParallel`, 5 runs); 248,654 to 274,001 (end to end, 3 runs); both before the router changes, not re-run | 38 to 56 times |

**What transfers.**

- The structure: one ECDSA verification per batch, whatever the batch size,
  so the per-packet cost falls as batches grow (bdk direct: 206 us per packet
  at 1, 33.3 us at 16, 20.7 us at 64 packets of 1,280 B).
- The per-packet steps the design called cheap are cheap here too: tree
  lookup (0.21 to 0.22 us per batch), policy (0.35 to 0.60 us per packet), rewrite
  (0.18 us per packet), a cached BCA address (0.12 us).
- The plane bytes per batch. The design's plane-bytes model counts, per V2 batch, the
  92-byte frame header, the 36-byte delivery record, the carrier and the
  batch record. The comparison below is against the object plus the 92-byte
  frame header plus the 36-byte delivery record header, not the object
  alone. The recorded `plane-B` metric (`BenchmarkBatch`, steady rows; the
  delivery record's length plus 92) also carries the 19-byte BRC-149
  submission envelope around the object (its 10-byte topic name included),
  which that model does not list, so `plane-B` is the object plus 147 bytes.
  The sizes are deterministic and identical in every run of the re-run's
  `verify` and `planeb` stages (5 runs each, every backend):

  | Shape | Design (plane bytes) | `plane-B` recorded | Against the design | Object alone (`obj-B`) |
  | --- | --- | --- | --- | --- |
  | 1x1280 | about 1.6 KB | 1,724 B | about 8 % over | 1,577 B |
  | 8x1280 | about 10.6 KB | 10,705 B | about 1 % over | 10,558 B |
  | 16x1280 | not stated | 20,970 B | | 20,823 B |
  | 64x1280 | about 82 KB | 82,558 B | under 1 % over | 82,411 B |
  | 64x64 | about 4.5 KB | 4,667 B | about 4 % over | 4,520 B |

  The object alone is within 1.5 % of the design's figures on every shape,
  so the design's numbers match the object more closely than the plane
  bytes it defines; the gap is the 147 bytes of headers, which weigh most on
  the smallest batch. The model's full-ancestry row (a 16-output
  tree) was not measured; the cold benchmark's Atomic BEEF objects carry a
  256-output tree (15,219 B at 1x1280, `obj-B` only).
- The signature is now the largest single cost of a small batch on every
  backend: at 1x1280 the signature step is 434 us of the default backend's
  564 us, and 113 us of bdk's 206 us (before the router changes the bdk
  signature came behind five key decompressions).

**What does not transfer, and why.**

- **Hashing.** This CPU has no SHA extensions and runs at a fixed 2.3 GHz,
  so Go's AVX2 SHA-256 runs at 224 MB/s against the design's 1.59 GB/s
  (7.1 times), and one Merkle node takes three SHA-256 block compressions,
  about 370 ns each. Against a single-lane SHA-NI node (about 120 ns on the
  design's streaming rate) that is about 9 times, and a BUMP path about 10
  times. The design's 37.8 ns per node and 1 us per path are a multi-lane
  kernel's throughput, which a single path (each level waits for the one
  below) cannot use, so about 3 times of the 30 to 31 times gap in those two
  rows is the design's modeling, not this host.
- **The router hashes each carrier twice, not once.** The design's table
  has one SHA-256d over the record (the frame ContentID, which the plane
  computes, not the router). This implementation hashes the whole carrier in
  go-sdk's BEEF parse (for its txid, which `Batch.Carrier` now reuses) and
  again in the sighash (the hashOutputs over the record output). At 64x1280
  those two passes are about 70 % of the batch (72 % for three passes
  before the router changes). On a SHA-NI core they would still be two
  passes.
- **Public-key decompression, which the design does not count.** Each steady
  batch now parses one compressed key outside the signature (the record
  publisher's, in `record.Decode`, about 22 us); before the router changes it
  parsed five (about 168 us). `ParseCarrierUnder` compares the record lock's
  key bytes with the held flow key instead (about 1.1 us). The remaining one
  was not needed on the steady path either, since the Verifier already holds
  the tree's publisher: `record.DecodeTrusted` now compares the record's
  publisher bytes with the held tree's instead of parsing them, so a steady
  batch parses no key outside the signature (section 10). A miss still
  parses the record's key strictly.
- **The cold tree check.** The design expects about 1 us per tree. Here it is
  0.78 to 0.88 ms at 16 to 256 outputs, 1.2 ms at 1,024 and 6.8 to 7.2 ms at
  16,384 (it was about 20 ms at 256, when every funding lock was decoded).
  The derivation (0.40 to 0.44 ms), which the design does not count, is
  about half of it at small trees; the tree's own hash grows with its size.
  Forged copies against one tree now pay the tree check once (section 4.5).
- **ECDSA speed.** The native backend is 3.6 to 4.5 times the design's x86
  figures (21.5 to 27.3 us) and 6.1 times its Arm figure (15.9 us, Apple M4
  Max): an older core held at 2.3 GHz with turbo disabled (the part would
  otherwise reach 3.6 GHz), on a host shared with other tenants. The
  pure-Go backends are 3.3 to 4.2 times the native one on the same host.

  **The go-sdk wrapper adds little to the native figure.** The nested
  module `bench/gobdkraw` (its own go.mod and go.sum, so the root module
  still requires GoBDK only indirectly, through go-sdk's `transaction/bdk`;
  importing GoBDK from the root module would make it a direct requirement)
  calls GoBDK's `secp256k1.VerifySignature` directly on serialized bytes
  and, beside it, go-sdk's `ec.Signature.Verify` with the bdk backend
  installed. `bench/run.sh`'s `gobdkraw` stage, `-benchtime 2s -count 5`,
  2026-09-28 21:50 UTC, load average 23.9 to 25.1 and 22.2 to 25.6 busy
  logical CPUs of 72 at its boundaries: raw 94.1 us (89.8 to 97.5 us, 3
  allocations), through go-sdk 97.0 us (93.5 to 97.9 us, 12 allocations),
  about 3 % apart with overlapping ranges. Raw output:
  `bench/results/gobdkraw/`.
- **Allocation.** 541 KB allocated per 64x1280 batch (633 KB before the
  router changes; record copies and the serializations behind each hash);
  the design's model has none.
- **Scaling** (measured before the router changes, not re-run). The design
  assumes linear scaling by cores keyed on publisher. Here, as ranges over every run, backend and shape (section 6):
  verification only (`RunParallel`), 0.54 to 1.30 at 8 workers and 0.25 to
  1.14 at 16; end to end, 0.65 to 1.04 at 8 cores, 0.35 to 0.88 at 16 and
  0.19 to 0.58 at 32. Values above 1 are noise in the 1-worker rate. Other
  tenants held 26 to 47 % of the logical CPUs throughout, so this run does
  not establish the scaling of a quiet host. It shows only that efficiency
  at 8 is 0.54 or better in every row, and that it falls beyond 8 by an
  amount this host cannot pin down.

**Which of these are the host and which are the code.** The ECDSA ratio
and the streaming-hash ratio are the host (no SHA-NI, older core with turbo
disabled, shared). The Merkle-node and BUMP rows are partly the host (about
9 to 10 times against a single-lane SHA-NI estimate) and partly the design
(about 3 times, from applying a multi-lane kernel's throughput to a serial
path). The two hash passes, the derivation in the cold tree check and the allocation are the implementation,
and they would remain on a Zen 4 core. Applying only the design's hashing and
ECDSA figures to this code's step counts gives a lower bound for a SHA-NI
core of two SHA-256d passes over 82 KB (about 2 x 52 us) plus one verify (16
to 38 us), per 64x1280 batch; that is arithmetic on
the design's figures, not a measurement.

## 8. Reproducing

```sh
GOWORK=off bench/run.sh                  # about 2 hours, writes bench/out/
BENCHTIME=200ms COUNT=1 E2E_DURATION=2s E2E_RUNS=1 bench/run.sh   # a quick pass
STAGES="batchcpu parallel e2e" bench/run.sh   # only the stages re-run after review
OUT=bench/out/router STAGES="host carrier coldtree verify planeb batchcpu bca" bench/run.sh   # the router-change re-run (section 9)
STAGES=coldtree bench/run.sh            # BenchmarkColdTree, BenchmarkReadTree, BenchmarkParseCarrierUnder into coldtree.txt
STAGES=record bench/run.sh              # BenchmarkDecode8x1280 and BenchmarkDecodeTrusted8x1280 into record.txt (section 10)
OUT=bench/out/gobdkraw STAGES="host gobdkraw" bench/run.sh   # the GoBDK raw comparison (section 7), from the nested module
BEFORE_SRC=/path/to/before-copy bench/trusted-driver.sh > trusted.txt   # the section 10 before and after run
GOWORK=off go run -tags bdk ./cmd/bgw-bench -cpus 1,8 -shapes 64x1280 -backends bdk -runs 3
GOWORK=off go run ./cmd/bgw-bca-mainnet -seed 1   # BCA under the mainnet rule, difficulty 1 (section 12)
```

Without cgo or the GoBDK library the bdk rows are absent; the other rows
still run. The benchmarks live in `internal/lab/primitives_bench_test.go`,
`internal/backends/ecdsa_bench_test.go`, `internal/carrier/parse_bench_test.go`,
`internal/carrier/tree_test.go`, `internal/verify/router_bench_test.go`,
`internal/verify/coldtree_bench_test.go`, `internal/policy/decide_bench_test.go`
and `internal/bca/bca_bench_test.go`, and the record decode pair in
`internal/record/record_test.go`. Every `bench/run.sh` command above writes
into `bench/out/` (gitignored scratch); a run the text cites is copied into
`bench/results/`. The router-change re-run's driver is kept as
`bench/router-driver.sh` (it wrote into `bench/out/router/`, now recorded as
`bench/results/router/`); it ran the
`coldtree` rows by hand, before `bench/run.sh` had a `coldtree` stage (the
stage now runs the same three benchmarks into the same file, and
`bench/summarize.py` reads it). Its `carrier` stage pattern did not match
`BenchmarkReadTree`; the stage's pattern now does.

## 9. Before and after the router changes

**What changed.** Three changes to the router's verification, each read
from the code before this re-run:

- **Cold tree check.** `TreeOutputs` and the new `carrier.ReadTree` decode
  output 0's funding lock once; every other funding output must carry a
  byte-identical locking script, and only the first output that differs is
  decoded. Before any tree work the verifier checks that the spent output is
  byte-identical to output 0 (`carrier.SameLock`).
- **Pending-tree cache.** A tree whose BUMP, shape and derivation verified
  waits in `verify.PendingCache` (bounded by trees, bytes and a
  per-publisher quota, separate from the held cache) until a carrier's
  signature verifies, so copies of a forged carrier pay the tree check once.
  A refuted-claim cache refuses a later wrong publisher claim on the same
  tree with one SHA-256 and a 32-byte compare.
- **Steady path.** `carrier.ParseCarrierUnder` compares the record lock's
  key bytes with the held flow key (no key parses), and
  `carrier.DecodeBEEFWithID` returns the txid the BEEF parse already
  computed, so `Batch.Carrier` no longer hashes the carrier again. There is
  still exactly one ECDSA verification per batch.

**How it was measured.** Before: the recorded pass (`bench/results/`, verify
stage 17:18 to 17:46 UTC, carrier and BCA stages 17:13 to 17:18 UTC, load
average 18.6 to 27.7 at those stages' boundaries; `BatchCPU` from the 18:38
re-run). After: `bench/results/router/`, 20:25 to
21:08 UTC, the same settings (`-benchtime 2s -count 5`, `-tags bdk`, medians
of 5), with the host busier: load average 29.9 to 42.7 and 17.9 to 43.3 busy
logical CPUs at stage boundaries. Per group:

| Group (file) | Start: load average, busy CPUs of 72 | End: load average, busy CPUs of 72 |
| --- | --- | --- |
| Cold tree check (`coldtree.txt`) | 42.70, 35.8 | 38.24, 43.3 |
| Carrier parse steps (`carrier.txt`) | 37.26, 26.5 | 33.07, 21.1 |
| BCA (`bca.txt`) | 33.07, 19.8 | 37.34, 17.9 |
| Batch, per-step decomposition, forged copies (`verify.txt`) | 36.99, 20.1 | 33.99, 31.2 |
| Plane bytes, steady direct rows (`planeb.txt`) | 35.19, 19.8 | 29.95, 20.1 |
| Batch with process CPU (`batchcpu.txt`) | 29.95, 25.7 | 33.93, 24.3 |

The host caveats of section 1 apply to both passes, and more to the after
pass: it is the same shared, turbo-disabled host under a higher load, so
the absolute numbers are this host under that load. Ratios between rows of
the same run transfer better than either pass's absolute numbers. Rows of
code the changes did not touch (the key parses, `DecodeFunding`,
`ExpectedFlowKey`, the sighash, the signature step, the record decode,
go-sdk's BEEF parse and BCA) re-ran between 5 % faster and 16 % slower than the first
pass, which is the size of the load effect to allow for below.

**Steady batch, direct path** (wall per batch, median of 5; the `planeb`
stage re-measured the same rows minutes later and is given as a second
sample):

| Backend | Shape | Before | After | After, second sample | Change |
| --- | --- | --- | --- | --- | --- |
| decred | 1x1280 | 575 us | 425 us | 413 us | -26 % |
| decred | 8x1280 | 731 us | 551 us | 551 us | -25 % |
| decred | 16x1280 | 944 us | 675 us | 687 us | -29 % |
| decred | 64x1280 | 2,048 us | 1,566 us | 1,534 us | -24 % |
| decred | 64x64 | 664 us | 512 us | 486 us | -23 % |
| bdk | 1x1280 | 360 us | 206 us | 207 us | -43 % |
| bdk | 8x1280 | 510 us | 381 us | 325 us | -25 % (-36 % on the second sample) |
| bdk | 16x1280 | 698 us | 533 us | 445 us | -24 % (-36 %) |
| bdk | 64x1280 | 1,846 us | 1,324 us | 1,290 us | -28 % |
| bdk | 64x64 | 427 us | 264 us | 260 us | -38 % |

Allocations fell by 26 per batch on every row (for example 131 to 105 at bdk
1x1280, 194 to 168 at bdk 64x1280), and bytes allocated by 14 to 17 %.
`BatchCPU` (timer never stopped), bdk, before then after: 1x1280 349 us
then 201 us wall, 335 us then 196 us CPU; 64x1280 1,776 us then 1,455 us
wall, 1,762 us then 1,354 us CPU.

**Cold batch and tree check.**

| Measure | Before | After |
| --- | --- | --- |
| Cold batch (256-output tree), every backend, path and shape | 19.98 to 23.89 ms | 1.19 to 2.73 ms |
| Cold batch, direct bdk 1x1280 / 64x1280 | 20.2 / 21.4 ms | 1.21 / 2.34 ms |
| `TreeOutputs`, M = 16 / 256 / 1,024 | 1.21 / 18.7 / 74.1 ms | 75.5 / 81.4 / 90.8 us |
| Tree check (`BenchmarkColdTree`, decred), M = 16 / 256 / 1,024 / 16,384 | no benchmark; `ColdForged` per copy (backend unknown, section 4.5), which was a full tree check plus a failing signature: 2.36 / 20.1 / 74.7 / 1,164 ms | 0.79 / 0.87 / 1.25 / 7.16 ms |
| Tree check, bdk | not measured | 0.78 / 0.88 / 1.21 / 6.76 ms |
| Tree check amortized over a 256-output tree | about 80 us per batch | about 3.4 us per batch |

**Forged copies** (`BenchmarkColdForged`, time per object, mean over every
copy to one Verifier):

| Tree outputs M | Before (backend unknown, section 4.5) | After (decred) | After (bdk) |
| --- | --- | --- | --- |
| 16 | 2.36 ms | 369 us | 151 us |
| 256 | 20.1 ms | 531 us | 283 us |
| 1,024 | 74.7 ms | 1.04 ms | 750 us |
| 16,384 | 1.16 s | 9.60 ms | 9.34 ms |

Before, every copy ran the tree check; after, one copy per run does (the
benchmark asserts it).

**Per-step decomposition** (direct, bdk; section 4.4): the steps summed to
316 us and 1,809 us before (1x1280, 64x1280) and 172 us and 1,262 us after.
The rows that went are `ParseCarrier` (146 us, four key decompressions),
replaced by `ParseCarrierUnder` (1.09 us), and the separate carrier txid
(9.4 us and 452 us). Hash passes over the carrier per steady batch fell from
three to two, and key decompressions outside the signature from five to one.

**Not re-run:** the scaling tables (section 6), the end-to-end loop, the
primitives, ECDSA and policy stages and the tree cache rows. The
end-to-end and `RunParallel` rates in sections 6 and 7 still carry the old
steady-path cost and the old amortized tree check.

**Plane bytes:** unchanged by the router changes (the objects are the same
bytes); section 7 compares the recorded `plane-B` values with the design's
plane-bytes model.

## 10. The trusted record decode (steady path)

**What changed.** On a held or pending tree the verifier decodes the batch
record with `record.DecodeTrusted(raw, publisher)`: the record's publisher
bytes must equal the held tree's publisher key exactly (a key the tree check
parsed strictly and bound by the derivation), and that comparison replaces
the key parse; every other record rule still runs. A record naming any other
publisher is refused as `wrong_publisher`. On a miss (the tree check has not
run, so the record's claim is what selects it) and everywhere else the
strict `record.Decode` still parses the key.

**How it was measured.** Two test binaries built with `-tags bdk`, one
before the change and one after, run alternately (before, after, before,
after), each `BenchmarkBatch/direct/bdk/{1x1280,64x1280}/steady` with
`-benchtime 2s -count 5`, from 21:26 to 21:29 UTC at load average 25.0 to
42.0 and 18.3 to 26.2 busy logical CPUs of 72 at the run boundaries. Then
the record-level pair, `BenchmarkDecode8x1280` and
`BenchmarkDecodeTrusted8x1280`, same settings. Raw output:
`bench/results/router/trusted.txt`. The two verify binaries were prebuilt,
and neither source tree was kept or hashed, so the before binary cannot be
rebuilt: `bench/results/router/trusted-provenance.txt`
records what identifies each binary (sha256, build time, `go version -m`,
and the record symbols it links; the before binary links `record.Decode`
and no `record.DecodeTrusted`). The driver, `bench/trusted-driver.sh`, now
builds both binaries from two named source trees and records a sha256 of
each tree and each binary before it runs; the record-level pair is also
`bench/run.sh`'s `record` stage.

| Shape (direct, bdk, steady) | Before, pass 1 / pass 2 | After, pass 1 / pass 2 | Before, all 10 runs | After, all 10 runs | Change of the all-run medians |
| --- | --- | --- | --- | --- | --- |
| 1x1280 | 227 / 231 us | 189 / 209 us | 227 us (212 to 234) | 190 us (182 to 249) | -16 % |
| 64x1280 | 1,300 / 1,352 us | 1,224 / 1,327 us | 1,326 us (1,261 to 1,419) | 1,266 us (1,176 to 1,834) | -4.5 % |

| Record decode, 8x1280 | Median | Range | Allocations |
| --- | --- | --- | --- |
| `record.Decode` | 92.8 us | 89.8 to 95.4 us | 44 |
| `record.DecodeTrusted` | 58.4 us | 55.2 to 83.0 us | 43 |

Allocations per batch fell by one on both shapes (105 to 104 at 1x1280,
168 to 167 at 64x1280). At 1x1280 the gain is larger than the run-to-run
spread in the first pass and within it in the second (the after binary's
second pass ran 184 to 249 us). At 64x1280 the first pass separates (before
1,274 to 1,391 us, after 1,176 to 1,267 us) but the second overlaps (before
1,261 to 1,419 us, after 1,265 to 1,834 us), so the change is not resolved
there: a
decompression saves tens of microseconds against a batch of about 1.3 ms
whose cost is its two hash passes. The record-level pair shows about 34 us
saved per decode on this host at this load, more than the isolated key
parse of section 3.4 (22.2 us, first pass, a quieter host). The before
figures here (227 us and 1,326 us) are higher than section 4's (206 us and
1,324 us) because this was a different run on a host under a different load;
only the before and after of this run compare.

## 11. The plane under a bgateway load (2026-09-28)

Measured on a private BSV Layered Multicast test fabric, from 22:39:54 to
22:53:00 UTC. Roles: a **publisher host** wrote BRC-149 submission records
to the fabric's **plane ingress** (open class, port 8725); the plane
sequenced them there and delivered them across the fabric to a second
**edge**, which wrote delivery records to the **sink** on a consumer's BEEF
lane, on a **consumer lane host**. Same region. Binaries built with
`CGO_ENABLED=0`, the sink verifying with `spv-anyroot` on the decred
backend. Clocks: both hosts on systemd-timesyncd; offsets at the last sync
were -0.9 ms and +0.7 ms before and +0.6 ms and -1.0 ms after, so every
cross-host latency carries about +/-2 ms. The consumer elected
`tm_bgw_lab` for the window; no consumer on the fabric held the all-topics
opt-in. Repair was on throughout at its standing settings (NACK jitter up
to 200 ms, backoff 400 ms to 5 s, 8 retries, gap TTL 10 min; retry
endpoints caching the BEEF band at width 0).

Loss was injected on the delivery edge only: an ingress filter on both of
its core-facing tunnels redirected the BEEF band's multicast group (and
nothing else: NACK repairs, routing and every other group were untouched)
through a netem qdisc, for the 1,280-byte plan at each step, 30 s settled
before and after, removed and read back after each step.

| Window | Packets per batch | Delivered / sent | Lost | Refused (all `tree_miss`) | p50 | p99 | Max |
| --- | --- | --- | --- | --- | --- | --- | --- |
| clean, 64 B | 1 | 8000 / 8000 | 0 | 0 | 4182us | 11.32ms | 26.39ms |
| clean, 64 B | 8 | 2500 / 2500 | 0 | 0 | 4515us | 11.13ms | 37.08ms |
| clean, 64 B | 16 | 1250 / 1250 | 0 | 0 | 6002us | 19.99ms | 34.54ms |
| clean, 64 B | 64 | 313 / 313 | 0 | 0 | 8062us | 26.84ms | 42.47ms |
| clean, 512 B | 1 | 8000 / 8000 | 0 | 1 | 4271us | 26.75ms | 56.25ms |
| clean, 512 B | 8 | 2500 / 2500 | 0 | 0 | 6395us | 797.17ms | 961.63ms |
| clean, 512 B | 16 | 1250 / 1250 | 0 | 0 | 9930us | 542.80ms | 635.61ms |
| clean, 512 B | 64 | 313 / 313 | 0 | 0 | 22.24ms | 33.06ms | 33.83ms |
| clean, 1,280 B | 1 | 8000 / 8000 | 0 | 0 | 5283us | 19.30ms | 39.34ms |
| clean, 1,280 B | 8 | 2500 / 2500 | 0 | 0 | 9448us | 44.97ms | 61.97ms |
| clean, 1,280 B | 16 | 1250 / 1250 | 0 | 0 | 14.65ms | 35.65ms | 58.23ms |
| clean, 1,280 B | 64 | 313 / 313 | 0 | 0 | 41.98ms | 73.27ms | 81.31ms |
| 0.1 % loss, 1,280 B | 1 | 8000 / 8000 | 0 | 146 | 4804us | 18.44ms | 430.61ms |
| 0.1 % loss, 1,280 B | 8 | 2500 / 2500 | 0 | 0 | 8892us | 30.10ms | 471.72ms |
| 0.1 % loss, 1,280 B | 16 | 1250 / 1250 | 0 | 0 | 14.63ms | 343.85ms | 462.68ms |
| 0.1 % loss, 1,280 B | 64 | 313 / 313 | 0 | 0 | 43.12ms | 449.24ms | 507.76ms |
| 1 % loss, 1,280 B | 1 | 8000 / 8000 | 0 | 1008 | 5066us | 370.32ms | 514.45ms |
| 1 % loss, 1,280 B | 8 | 2500 / 2500 | 0 | 85 | 9582us | 432.98ms | 500.46ms |
| 1 % loss, 1,280 B | 16 | 1250 / 1250 | 0 | 0 | 15.42ms | 3583.47ms | 4002.82ms |
| 1 % loss, 1,280 B | 64 | 313 / 313 | 0 | 0 | 260.44ms | 2038.10ms | 3120.37ms |
| 5 % loss, 1,280 B | 1 | 6834 / 8000 | 1166 | 2941 | 8520us | 5989.74ms | 6344.24ms |
| 5 % loss, 1,280 B | 8 | 1852 / 2500 | 648 | 1443 | 11.64ms | 9021.80ms | 9937.37ms |
| 5 % loss, 1,280 B | 16 | 467 / 1250 | 783 | 328 | 18.40ms | 176.44ms | 239.40ms |
| 5 % loss, 1,280 B | 64 | 10 / 313 | 303 | 7 | 47.55ms | 55.79ms | 55.79ms |

Latency runs from the batch's creation on the publisher to its arrival at
the sink. At 5 % the 16 and 64-packet latencies describe the few batches that
arrived, not the population.

**Repair counters at the delivery edge** (`increase()` over each window of
the edge's metrics, BEEF band; counts to about one scrape interval):

| Window | Gaps detected | NACKs sent | Gaps closed | Unrecovered | Reassemblies abandoned | Sheds |
| --- | --- | --- | --- | --- | --- | --- |
| baseline (5 min before, no bgateway traffic) | 0 | 32 | 0 | 0 | 0 | 0 |
| clean (all three sizes) | 364 | 26 | 364 | 0 | 0 | 0 |
| 0.1 % | 192 | 147 | 192 | 0 | 0 | 0 |
| 1 % | 823 | 2,100 | 815 | 0 | 0 | 0 |
| 5 % | 4,404 | 15,158 | 2,018 | 384 | 983 | 0 |

**What it shows:**

1. **The plane carries bgateway batches losslessly at 0 %, 0.1 % and 1 %
   injected loss**: 12,063 of 12,063 batches at every step, every one
   verified or refused only for `tree_miss` (item 3). Reconciliation holds:
   the sink's loss equals the edge's unrecovered gaps plus sheds (all zero).
2. **Repair shapes the tail, as expected.** At 0.1 % the p99 is
   unchanged and the max rises to about 0.5 s (one NACK round). At 1 % the
   p99 of the 16 and 64-packet rows rises to 2 to 3.6 s and the max to 4 s:
   a 60-fragment object needs every fragment, so large batches hit the
   backoff ladder more often. A router's age policy (`max_age_ms`)
   must be sized against this tail, never against a disabled repair.
3. **`tree_miss` is the dominant effect on verifiability, and it is a
   design finding.** Only the first batch of each funding tree carries the
   tree (Atomic BEEF); the rest reference it by txid (BEEF V2). When repair
   delays that one batch, the V2 batches behind it arrive first and a router
   without the tree cannot verify them: 146, 1,093 and 4,719 batches at the
   three steps. When the tree-carrying batch is lost, up to 255 later
   batches become unverifiable. Fetching the tree by txid on a miss is
   therefore required, not optional, and a router should also park
   txid-only batches for a bounded time before refusing them; a publisher
   can reduce the exposure by carrying the tree in more than one batch per
   tree. The router at the time of this run had none of these; section 11.2
   describes the fix and section 11.3 measures it.
4. **At 5 % the plane cannot keep large objects**: 97 % of 64-packet
   batches and 63 % of 16-packet batches were lost; 983 reassemblies were
   abandoned before repair filled them and 384 gaps exhausted their retries.
   The sink's loss (2,900 batches) is larger than the edge's unrecovered plus
   abandoned counts (about 1,367); the counters count frames and objects
   differently and a gap closed by a bare ACK is not proof of repair, so the
   residual is recorded, not explained. The retry endpoints answered about
   6,000 NACKs from cache and missed about 3,900 in that window.
5. **A transient in the clean run.** The 512-byte 8 and 16-packet rows show
   a p99 of 0.5 to 0.8 s with no loss injected; the edge saw 364 gaps in the
   clean window, all closed on their own with only 26 NACKs, which fits
   frames reordered across the fabric's two core paths. Not investigated further.
6. **Latency grows with object size on a clean plane**: p50 about 4 ms at 64
   bytes and 1 packet, 42 ms at 64 x 1,280 bytes (an 82 KB object in about 60
   fragments).

Raw logs, reports and counter JSON are not published; the tables above are
complete.

### 11.1 Cross region (2026-09-29, 02:17 to 02:25 UTC)

The same plan with the sink behind an edge in the test fabric's second
region: the first region's ingress sequenced the objects, the plane carried
them across the inter-region interconnect, and an edge of the second region
delivered them to a second consumer's lane on the same consumer lane host.
Clocks within +/-0.5 ms at the last sync on both hosts. **Caveat that
governs every number here:** the two regions of the test fabric are virtual
machines on one physical host, so "cross region" adds the interconnect's
hops and tunnels but no geographic distance. A real cross-region latency
needs the edges in two locations.

| Window | Packets per batch | Delivered / sent | Lost | Refused (all `tree_miss`) | p50 | p99 | Max |
| --- | --- | --- | --- | --- | --- | --- | --- |
| cross region, clean, 64 B | 1 | 8000 / 8000 | 0 | 0 | 3937us | 9188us | 22.05ms |
| cross region, clean, 64 B | 8 | 2500 / 2500 | 0 | 0 | 4547us | 9999us | 15.10ms |
| cross region, clean, 64 B | 16 | 1250 / 1250 | 0 | 0 | 5896us | 12.00ms | 27.07ms |
| cross region, clean, 64 B | 64 | 313 / 313 | 0 | 0 | 8702us | 16.98ms | 30.51ms |
| cross region, clean, 512 B | 1 | 8000 / 8000 | 0 | 0 | 4103us | 10.57ms | 28.34ms |
| cross region, clean, 512 B | 8 | 2500 / 2500 | 0 | 0 | 6156us | 13.25ms | 22.07ms |
| cross region, clean, 512 B | 16 | 1250 / 1250 | 0 | 0 | 9765us | 19.14ms | 45.46ms |
| cross region, clean, 512 B | 64 | 313 / 313 | 0 | 0 | 24.43ms | 40.98ms | 47.88ms |
| cross region, clean, 1280 B | 1 | 8000 / 8000 | 0 | 0 | 5518us | 17.28ms | 37.32ms |
| cross region, clean, 1280 B | 8 | 2500 / 2500 | 0 | 0 | 10.01ms | 1619.12ms | 1814.49ms |
| cross region, clean, 1280 B | 16 | 1250 / 1250 | 0 | 0 | 16.00ms | 38.97ms | 62.69ms |
| cross region, clean, 1280 B | 64 | 313 / 313 | 0 | 0 | 44.98ms | 81.75ms | 95.90ms |
| cross region, 1 % loss, 1280 B | 1 | 8000 / 8000 | 0 | 418 | 7565us | 970.46ms | 1290.70ms |
| cross region, 1 % loss, 1280 B | 8 | 2500 / 2500 | 0 | 63 | 11.87ms | 367.63ms | 567.18ms |
| cross region, 1 % loss, 1280 B | 16 | 1250 / 1250 | 0 | 17 | 17.09ms | 1911.70ms | 2072.68ms |
| cross region, 1 % loss, 1280 B | 64 | 313 / 313 | 0 | 0 | 185.58ms | 1984.78ms | 2037.38ms |

Repair counters at the second region's delivery edge: clean window 436 gaps detected, 16
NACKs, 436 closed on their own, 0 unrecovered, 0 sheds; 1 % window 982 gaps,
1,838 NACKs, 980 closed, 0 unrecovered, 0 reassemblies abandoned, 0 sheds.
The 1,280-byte 8-packet row's p99 of 1.6 s in the clean window is the same
kind of transient the same-region clean run showed at 512 bytes (gaps that
closed on their own, few NACKs); two of six clean rows across the two runs
show it, so it is a property of the path, not of one run.

Findings added by the cross-region run: lossless at 1 % again; the repair
tail at 1 % is about 2 s for the largest batches, similar to the same-region
run; `tree_miss` again (498 of 12,063) and for the same reason.

### 11.2 The tree_miss fix

All three remedies item 3 names are built, with conservative defaults. The
counts above describe a router and sink without them; section 11.3
measures the sink's parking over the same fabric, and the router's own
parking and tree fetch are measured over loopback only.

- **Parking** (`internal/verify`, the router's asynchronous path): a
  txid-only batch whose tree is unknown waits in a bounded park (entries,
  bytes, per claimed publisher, per tree) for at most `-park-max-age`,
  default 2 s. The default covers the whole 0.1 % tail above and the
  8-packet 1 % rows (max 0.50 s same region, 0.57 s cross region); it does
  not cover the 16-packet 1 % rows (p99 3.58 s and max 4.0 s same region,
  max 2.07 s cross region), and a tree-carrying batch of a 256-output tree
  (about 15 KB) sits between those two rows. The rest is left to a fetch
  or to `-tree-every`, not to a longer wait. The parked waits measured in
  section 11.3 (`parked_us`: p99 357 ms, max 363 ms) sit well inside the
  default. The batch that makes the tree known
  verifies first and releases the rest; every other batch of the tree is
  verified in arrival order (a batch arriving while its tree's queue
  drains joins the queue). Expiry refuses as before (`tree_miss`, on the
  router and in the harness); a bound evicts with `park_full`.
  Claims the router cannot tie to a verified tree, the allow list or a
  flow descriptor share a quarter of the park and evict only each other,
  so a flood of forged records under random claims cannot evict a real
  publisher's parked batches. The synchronous API still refuses at once.
- **Fetch on a miss** (`internal/treesource`): the router asks the flow
  descriptors' registering trees (`-flows`), then `GET <-tree-fetch-url>/tree/<txid>`
  (bounded response and timeout, one request per txid, a negative cache,
  a rate per known publisher, one shared rate for all unknown claims and
  a global rate), while the batches wait; a failed fetch is retried after
  a backoff (an eighth of the park age) while batches still wait. A
  fetched tree gets the full tree check and is held pending until a
  signed carrier spends it.
- **Publisher side** (`bgw-pub`): `-tree-listen` serves its own trees by
  txid, and `-tree-every N` also carries the tree in every Nth batch
  (default 0, the first batch only, as measured above).
- **Harness** (`bgw-sink -verify spv-anyroot`): parks the same way
  (`-park-max-age`), logs `parked_us`, and the report counts parked
  batches that verified after the wait apart from those that expired as
  `tree_miss`.

A loopback test replays the reordering this section measured (txid-only
batches ahead of their tree's batch, and a lost tree-carrying batch): with
parking no batch is refused as a tree miss, and without it the old count
returns. Loopback shows the mechanism, not the plane's tail.

### 11.3 The tree_miss fix over the test fabric (2026-09-29, 03:28 to 03:31 UTC)

Same region, same lane, same 1 % injected loss on the delivery edge as the
first 1 % step, with the sink parking txid-only batches for their tree at
the default `-park-max-age` of 2 s (section 11.2).

| | First 1 % run (no parking) | Re-run (parking) |
| --- | --- | --- |
| Batches sent | 12,063 | 12,064 |
| Refused `tree_miss` | 1,093 | **0** |
| Parked, then verified | none | 666 (wait p50 222 ms, p99 357 ms, max 363 ms) |
| Lost | 0 | 14 (13 of 1,251 16-packet, 1 of 313 64-packet) |
| Edge: gaps detected / unrecovered | 823 / 0 | 924 / 0 |
| Edge: reassemblies abandoned | 0 | 15 |

**The fix works:** every batch that arrived before its tree waited and
verified, none expired, and the wait sits well inside the default.

**The 14 losses reconcile exactly** with the edge's abandoned reassemblies
(about 14.6 by `increase()`), with no unrecovered gap and no shed: every
missing fragment's gap was repaired, but not before the edge gave up on the
object. Three retry endpoints also dropped about 56 repair requests each at
their chain rate limit in this window. So at 1 % loss the plane can lose a
small fraction of large fragmented objects (here 1 % of 16-packet batches);
the first 1 % run did not, so it varies run to run. This is a property of
the plane's reassembly timeout and repair rate limits, recorded for the
network, not something an application changes.

### 11.4 Cross region with simulated distance (2026-09-29, 15:24 to 15:33 UTC)

The test fabric's two regions share one host, so distance was simulated:
`netem` added 70 ms each way to all traffic on the inter-region tunnels of
the second region's core routers (ingress through an ifb, egress
directly), with queues large enough never to drop. The measured round trip
across the interconnect went from about 2 ms to 141 ms and back to 2 ms
after removal. Same plan as 11.1: the first region's ingress sequenced, an
edge of the second region delivered, the sink parked batches for their tree
(default 2 s). The 1 % step injected loss at the second region's delivery
edge, as before, on top of the distance.

| Window | Packets per batch | Delivered / sent | Lost | Refused | p50 | p99 | Max |
| --- | --- | --- | --- | --- | --- | --- | --- |
| simulated distance, clean 64 B | 1 | 8000 / 8000 | 0 | 0 | 73.74ms | 322.59ms | 503.69ms |
| simulated distance, clean 64 B | 8 | 2500 / 2500 | 0 | 0 | 74.21ms | 79.12ms | 89.72ms |
| simulated distance, clean 64 B | 16 | 1250 / 1250 | 0 | 0 | 75.73ms | 80.96ms | 88.51ms |
| simulated distance, clean 64 B | 64 | 313 / 313 | 0 | 0 | 78.08ms | 83.82ms | 86.67ms |
| simulated distance, clean 512 B | 1 | 8000 / 8000 | 0 | 0 | 73.74ms | 81.23ms | 107.72ms |
| simulated distance, clean 512 B | 8 | 2500 / 2500 | 0 | 0 | 76.11ms | 156.75ms | 262.79ms |
| simulated distance, clean 512 B | 16 | 1250 / 1250 | 0 | 0 | 79.33ms | 92.25ms | 108.52ms |
| simulated distance, clean 512 B | 64 | 313 / 313 | 0 | 0 | 93.47ms | 268.41ms | 452.17ms |
| simulated distance, clean 1280 B | 1 | 8000 / 8000 | 0 | 0 | 82.41ms | 240.03ms | 430.67ms |
| simulated distance, clean 1280 B | 8 | 2502 / 2502 | 0 | 0 | 110.70ms | 887.96ms | 1080.05ms |
| simulated distance, clean 1280 B | 16 | 1252 / 1252 | 0 | 0 | 164.24ms | 398.07ms | 435.91ms |
| simulated distance, clean 1280 B | 64 | 314 / 314 | 0 | 0 | 169.93ms | 297.57ms | 338.30ms |
| simulated distance, loss-1 1280 B | 1 | 7985 / 8000 | 15 | 0 | 107.72ms | 475.85ms | 749.72ms |
| simulated distance, loss-1 1280 B | 8 | 2488 / 2502 | 14 | 0 | 171.48ms | 802.56ms | 1194.85ms |
| simulated distance, loss-1 1280 B | 16 | 1244 / 1252 | 8 | 0 | 167.32ms | 2148.46ms | 2390.77ms |
| simulated distance, loss-1 1280 B | 64 | 279 / 316 | 37 | 0 | 263.60ms | 2169.30ms | 2377.68ms |

Repair counters at the second region's delivery edge: clean window 1,306 gaps detected,
43 NACKs, all closed, 0 unrecovered, 0 reassemblies abandoned, 0 sheds;
1 % window 3,227 gaps, 1,725 NACKs, 3,169 closed, 0 unrecovered, **76
reassemblies abandoned**, 0 sheds. Across both windows 372 batches parked for
their tree and all 372 verified after a wait of p50 167 ms, p99 330 ms.

**What it shows:**

1. **Distance adds itself and nothing more on a clean path**: p50 rises by
   about the 70 ms one-way delay, and delivery stays lossless (36,194 of
   36,194).
2. **Distance turns reassembly into the loss mechanism at 1 %**: 74 batches
   lost (0.6 %), 37 of 316 64-packet batches (12 %), matching the 76
   abandoned reassemblies with no unrecovered gap. Repairs from the far
   region's retry caches cost a 140 ms round trip, and the edge's reassembly
   gives up first. In one region, the same step lost 0 and then 14. This is
   the strongest evidence so far that the reassembly timeout should scale
   with repair round-trip time; it is the network's to decide.
3. **Parking absorbs reordering from distance**: batches arriving before
   their tree waited under 0.4 s and all verified, with no `tree_miss`.

## 12. BCA under the mainnet rule on a synthetic difficulty-1 chain

Every certified address elsewhere in this document is under `bca.Lab`. This
section runs the paper's exact rule, `bca.Mainnet` (the leftmost 16*(sec+2)
bits of the header's double SHA-256 are zero, sec = floor(log2(difficulty)/16)
from nBits), on a lab chain whose block carries real Bitcoin difficulty 1.

```sh
GOWORK=off go run ./cmd/bgw-bca-mainnet -seed 1
BGW_GRIND=1 GOWORK=off go test ./cmd/bgw-bca-mainnet -run GrindReproduces -v
```

`cmd/bgw-bca-mainnet` funds a publisher on a lab chain, builds its
16-output registering funding tree (with a BCA registration output), and
mines the tree into a block of 2^20 leaves whose header carries nBits
`0x1d00ffff` (target `00000000ffff0000...`). `lab.Chain.MineTarget` grinds
that header's nonce and timestamp on every core until its hash meets the
target; the header keeps the block's Merkle root, so the tree's BUMP still
reaches it. The search order is fixed and the result is its first match, so
a seed always yields the same header whatever the worker count. The command
then generates the publisher's address with `bca.Generate` and verifies it
with `bca.Verify`.

The recorded run, seed 1, 2026-09-29 15:28:22 to 15:28:34 UTC
(`bench/results/bca-mainnet/run-seed1.txt`; the header's 80 bytes are
`bench/results/bca-mainnet/header.bin`):

| Item | Value |
| --- | --- |
| nBits, difficulty, sec | `0x1d00ffff`, 1, 0 (Mainnet requires 32 leading zero bits) |
| Header hash | `00000000220cf8d2...b493c247`, 34 leading zero bits, meets the nBits target |
| Grind | first match at search index 91,218,123; 242,671,819 hashes by 72 workers in 11.9 s, 20.3 million hashes per second |
| Address | `2001:db8:0:1:18f8:ceec:526f:710c`, sec 0 |
| `bca.Mainnet` | VERIFIED; also VERIFIED with the chain check (`Params.Chain`) |
| Same address, a lab header over the same block (regtest bits, 10 zero bits) | REFUSED under `bca.Mainnet`: `ErrWork`, 10 leading zero bits where sec 0 needs 32 |
| That lab header's own address | VERIFIED under `bca.Lab(8)`, REFUSED under `bca.Mainnet` (`ErrWork`) |

Seed 1 was lucky: its match came at about 2 % of the expected 2^32 hashes.
Three more seeds (`bench/results/bca-mainnet/run-seed2.txt` to `run-seed4.txt`,
15:28 to 15:36 UTC) all VERIFIED:

| Seed | First match at search index | Grind time | Hash rate | Zero bits |
| --- | --- | --- | --- | --- |
| 1 | 91,218,123 (0.02 x 2^32) | 11.9 s | 20.3 M/s | 34 |
| 2 | 8,870,389,479 (2.07 x 2^32, third timestamp) | 351.3 s | 25.5 M/s | 34 |
| 3 | 566,744,707 (0.13 x 2^32) | 34.6 s | 16.4 M/s | 36 |
| 4 | 662,560,381 (0.15 x 2^32) | 42.5 s | 21.0 M/s | 36 |

One grind worker costs a median 887 ns per candidate header (1.13 million
per second; `BenchmarkGrindTarget`, `-count 5`, in
`bench/results/bca-mainnet/grind-bench.txt`; the benchmark now lives in
bcommon's `headerwork` package); it hashes the header's fixed
first 64 bytes once and resumes from that state. The host was busy (load
average 32 to 218 across the four runs, counting the grind's own 72 threads,
and 109 to 119 around the benchmark with nothing of ours running), so 72
workers gave 16 to 25 million hashes per second. At 20 million per second
the expected 2^32 hashes take about 3.6 minutes.

The default test suite checks the mainnet path on every run without
grinding: `cmd/bgw-bca-mainnet/testdata/difficulty1.json` records seed 1's
tree, BUMP, block root and header, the tests verify the address from those
bytes under `bca.Mainnet`, check that the seed rebuilds exactly that tree,
BUMP and root, and check the refusals above. `BGW_GRIND=1` re-runs the grind
and requires it to reproduce the recorded header (it did, in 25 s).

**What it proves.** `bca.Verify` under the paper's exact rule, with no lab
relaxation, accepts an address whose registering tree sits under a header
carrying real difficulty-1 nBits and real difficulty-1 work; sec from those
nBits is 0, and the rule's 32 zero bits at sec 0 are difficulty-1 work to
within 1 part in 65,536 (the difficulty-1 target is 0xffff x 2^208, just under
2^224; the recorded header meets both). The verifier checks only the
zero-bit rule, never the header's own nBits target, so here the real
difficulty-1 work comes from `lab.MineTarget`. The registration, transaction proof, modifier proof, chain
check and Hash1 all hold under that header, and the same address with a lab
header in its place is refused for its work.

**What it does not.** The chain is synthetic: the lab holds the header store,
and the block's other leaves and the previous block are the lab's. Only sec 0
is exercised; sec 1 needs difficulty 65,536 and 48 zero bits, about 2^16
times this work (months on this host). A regtest chain mines at regtest
difficulty (nBits `0x207fffff`, whose target needs only the top bit clear,
about 1 leading zero bit), so trees mined on one pass only the Lab rule. Mainnet-level difficulty today is far beyond any lab. The run
also shows why `Params.Chain` matters (`internal/bca/README.md`): a
difficulty-1 header over a given root costs seconds to minutes on one host,
so under `bca.Mainnet` at sec 0 without the chain check, re-grinding the
header is a cheap way to a new certified address.

## 13. Funding trees on a regtest-difficulty chain (2026-09-29, 20:43 to 20:48 UTC)

bgateway's funding trees minted on a node's chain, and certified addresses
verified against that chain's headers under the lab rule. The chain is a
private test network's Teranode chain at regtest difficulty, which mines a
block about every 30 s. Every tree in the sections above is on the
synthetic lab chain. The tools are `bgw-pub chain` and `bgw-pub
-chain-home` ([architecture.md](architecture.md#real-chain-trees-regtest));
the commands are in
[examples.md](examples.md#funding-trees-on-a-regtest-chain-you-run).

**Funding** (coinbase: only on a regtest chain you run (development and
tests)). A lab home (0700, outside the repository) funded itself with one
block mined through the node's `generatetoaddress` to its own funding key,
a testnet and regtest address. The coinbase paid 456,845 satoshis (the
chain's coinbase carries its block's fees alone), and it matured under the
chain's own blocks 100 blocks later. One block was mined in all.

**Two trees**, bgateway's own (`carrier.BuildTree`: 1-satoshi funding
outputs under the flow key, the registration output for one /64, change
back to the home), the fee taken from the pool through bcommon's
`producer.Payer` at 1 satoshi a byte, settled through arcade and proven
with `Payer.SettleAndWait`:

| Tree | Funding outputs | Size | Fee | Mint, build to proof | Mined | Header hash leading zero bits |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 256 x 1 sat | 12,862 B | 12,864 sat | 5.3 s | the next block | 2 |
| 2 | 128 x 1 sat | 6,589 B | 6,591 sat | 23.4 s | the next block | 2 |

Before each tree was kept, the header of its block was read whole from the
node and checked (its hash, its work against its own nBits, the tree's BUMP
reaching its Merkle root), and the certified address derived from it was
verified under `bca.Lab(1)` with that header bound. The pool ended at
437,004 satoshis, the coinbase less both trees' outputs and fees to the
satoshi.

**The chain's headers.** Every header at the time (the whole chain,
close to 19,000 headers) carries nBits `0x207fffff`, regtest's target,
just under 2^255: about half of all hashes meet it, and every one that does
has its top bit clear. Their leading zero bits:

| Zero bits | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 | 11 | 12 | 15 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Share of headers | 50.6 % | 24.9 % | 11.9 % | 6.4 % | 3.1 % | 1.5 % | 0.82 % | 0.45 % | 0.14 % | 0.074 % | 0.058 % | 0.016 % | 0.005 % |

That is the geometric distribution a hash under that target gives. The
minimum is 1, so `-bca-lab-bits 1` is the rule these headers support; a
given header may carry more (both trees' carried 2).

**The loopback run.** On one host, `bgw-pub -chain-home` wrote delivery
records straight to `bgw-router` (`-deliver`, no plane). The router was
given only the exported whole headers of ten consecutive blocks, the
last two the trees' (`bgw-pub chain headers`), the home's flow descriptor
(`-flows`),
`-bca-lab-bits 1`, and a policy admitting only the home's identity and
requiring certified inner sources in the registered /64. Batches of 8
synthetic 1,280-byte IPv6/UDP packets at 1,000 packets a second, each
batch's packets from the certified address of the tree it spends:

| Run | Batches | Verified | Refused by verify | Packets certified and emitted | Packets refused by policy |
| --- | --- | --- | --- | --- | --- |
| certified sources, both trees (all 256 outputs of tree 1, 44 of tree 2) | 300 | 300 | 0 | 2,400 (2,048 from tree 1's address, 352 from tree 2's) | 0 |
| spoofed source: another address in the same /64 | 10 | 10 | 0 | 0 | 80 `not_certified` (BCA: 80 `unregistered`) |

The router's counters over both runs: 310 records, 310 accepted, 310
signatures, 2 tree checks (one per tree, its BUMP verified against the
exported real header) and 308 tree cache hits, 0 refusals under every verify
reason, nothing parked; 2,400 inner sources certified, 2 full BCA
verifications (one per tree's address) and 2,398 answers from the checker's
cache. The UDP counter behind the router received exactly 2,400 datagrams
(3,072,000 bytes, hop limit 63): 2,048 from tree 1's certified address, 352
from tree 2's, none from the spoofed run.

**Two controls**, 10 batches each from the second tree, each against a
fresh router:

| Router | Verified | Refused by verify | Packets emitted | BCA refusals |
| --- | --- | --- | --- | --- |
| `-bca-lab-bits 3` (the trees' headers carry 2) | 10 | 0 | 0 of 80 | 8 `work`, 72 `rate_limited` (a refusal is not cached, so the per-publisher cold-check limiter took the rest) |
| `-headers` without the two trees' blocks | 0 | 1 `bad_proof` (the tree-carrying batch), 9 `tree_miss` (parked; the descriptor's copy of the tree failed the same check; expired at 2 s) | 0 of 80 | none (nothing verified) |

**What it shows.**

1. bgateway's own funding tree, registration output and all, mints,
   settles and proves on a node's chain through bcommon's `producer.Payer`,
   paid from a pool funded by mined coinbase.
2. A router that trusts only that chain's headers verifies every batch
   against the real tree, its real BUMP and the real header, certifies the
   inner sources the trees register (across a tree change, each tree with
   its own address), and refuses a spoofed source in the same /64 while its
   batches verify.
3. The checks rest on the header: without the trees' blocks in `-headers`
   nothing verifies, and a lab rule above the header's work refuses every
   address.

**What it does not.**

- Under the lab rule at 1 bit the work prices nothing (the chain's target
  is regtest's): an address here costs a mined registering tree, a fee of
  6,591 to 12,864 satoshis at 1 satoshi a byte, not the paper's work.
  Section 12 has the paper's rule, on a synthetic difficulty-1 chain.
- The headers came from the node the trees were mined through. The export
  checks their links and work, not their truth against an independent
  source; the router trusts its operator's file.
- The plane was not in the path (a loopback direct write), so this says
  nothing about delivery; section 11 does.
- The funding outputs hold 1 satoshi each: a carrier is never mined, so
  their value is bookkeeping.

Raw logs, txids, heights and block hashes are not published.

## 14. The unicast link on the lab chain (2026-12-21)

Two `bgw-link` ends on one host over loopback, version 2 sheets mined on
the lab chain, the homes funded from a lab wallet (`bgw-pub chain fund
-from-wallet`). The sender's home held 22 sheets of 1,023 stamps, so its
state file was 2.2 MB. Batches of 8 synthetic packets, sealed, no rate
limit. Every batch sent was delivered once and no refusal counter moved in
either run. Method: USE (utilization, saturation, errors) sampled each
second on the host, before and after one change.

| | Before | After |
|---|---|---|
| Change | stamps reserved in the state file | stamps reserved in `stamps.json` |
| Batches | 10,000 | 5,000 |
| Batches a second, median | 448 | 631 |
| Packets a second | about 3,600 | about 5,050 |
| CPU, all cores, mean | 10% | 7% |
| CPU, busiest core, peak | 78% | 30% |
| Home's disk, write peak | 68 MB/s | 32 MB/s |
| Home's disk, utilization peak | 40% | 58% |
| Home's disk, queue peak | 2.2 | 14.4 |
| TCP retransmits on the host | 34 | 26 |

**What it shows.**

1. Before, the sender wrote and synced the whole state file for every 16
   stamps: 28 writes of 2.2 MB a second were the limit, not the CPU.
2. After, a reservation is a file of about 1.5 kB. The rate rose by 41%.
3. The reservation still looks like the limit: about 40 synced writes a
   second, each a file sync, a rename and a directory sync, and no core
   is busy. The evidence is indirect: a throwaway build that reserved
   1,024 stamps at a time sent about 980 batches a second, which bounds
   what a larger reservation buys; a killed run would then lose up to
   1,023 stamps in place of 15. The reservations are about 60 kB a
   second, so most of the 32 MB/s the disk still saw was not theirs: the
   disk is shared with the rest of the host and with each end's record
   of stamps seen, and the writers were not told apart.
4. The two runs differ in length (10,000 and 5,000 batches); the rates
   are medians over the busy seconds of each.

**Refusals on the same link.** Each case is one sender asked for 64
packets against a listener set to refuse it; nothing was delivered in any
of them, and a clean run between them delivered all 64.

| Listener set with | Counter that moved | Count |
|---|---|---|
| another peer's key (`-peer`) | `not_allowed` | 2 |
| another network (`-topic`) | `wrong_network` | 2 |
| `-max-age 5`, the sender's sheet 33 blocks old | `stale` | 4 |

In each the sender's offer was not taken, it backed off, and it spent one
stamp for each try. A duplicate (the same carrier again) needs a stream
replayed, which no command does: the unit tests cover it.

**Across two hosts.** The sender on one host and the listener on a lab
host, over the lab's 10 Gb/s network, at the sender's default rate of
1,000 packets a second: 1,357 batches (8,941 packets) were sent and each
was delivered once, with no refusal, until the sender's last stamp was
spent; the sender then stopped with exit code 1, as it does when stamps run
out. This run proves the link between hosts and says nothing about rate.

**Across two hosts, measured (2026-12-22).** The same two hosts with no
rate limit (`-rate 0`), batches of 8, nothing else running on the lab:
7,000 batches (56,000 packets) were sent and each was delivered once in
15.4 s. The median busy second carried 519 batches (peak 650), against 631
on one host.

| Resource | Utilization | Saturation | Errors |
|---|---|---|---|
| Sender CPU, busiest core | peak 38%, mean 19% | run queue 11 of 32 | - |
| Sender disk | peak 74% busy, 26 MB/s written | queue peak 1.7, I/O pressure 14% | - |
| Sender 10 Gb/s port | 7 MB/s (1%) | no drops on the port (2 on the bond above it) | 0 |
| Sender TCP pipe | - | send queue peak 10.7 kB, limited by the receiver's window 16% of its busy time | `ss` retrans 0/6 (none outstanding, 6 in all) |
| Switch | - | no port dropped | - |
| Receiver CPU, busiest core | peak 21%, mean 6% | run queue 2 of 16 | - |
| Receiver disk | peak 4% busy, 25 MB/s written | queue peak 0.2 | - |
| Receiver 10 Gb/s port | 7 MB/s (1%) | no drops | 0 |
| Receiver TCP pipe | - | receive queue peak 321 kB | 0 retransmitted |

Nothing on the network is near a limit. The busiest resource is the
sender's disk, which fits the reservation write found on one host; the
receiver's queue shows it fell behind for moments but never held the sender
for long. One run, so the drop from 631 to 519 is not attributed.

**What it does not.** All but the last measured run are one host and
loopback, and the two-host run is one run on a quiet 10 Gb/s network with
no distance. The synthetic packets are small. The rate past the reservation
limit (signing a carrier for each batch, one at a time) was not profiled.

## 15. The fabric path: record version 1 against version 2 (2026-12-22)

Both versions of the router's per-record work, back to back in one session
on one host, so the two share its condition. `bgw-bench` (section 2's end to
end loop) ran with `-record 1` and then `-record 2` in each of three passes:
shapes 1x1280, 16x1280, 64x1280 and 64x64, at 1, 8 and 16 cores, backends
default and bdk, 2 s warm-up and 8 s measured per phase, cycles of 256
records. Version 2 is the shared checker (`internal/fabric`) with one sheet
per cycle and the router's durable record of stamps used on tmpfs. Loopback
only. Raw lines: `bench/results/fabric-v2/`.

Host: AMD Ryzen 9 5900XT (16 cores, 32 threads, SHA extensions), go1.27.5,
the lab's load host, held for the run (no other lab work). This is not the
host of sections 1 to 13, so the version 1 figures here are not those
sections' figures.

### 15.1 Batches per second

Median of three passes, with the lowest and highest. No batch was refused
and no packet dropped in any phase.

| Backend | Shape | Cores | Version 1 batches/s | Version 2 batches/s | Version 1 over version 2 | Router CPU per core, v1 / v2 |
|---|---|---|---|---|---|---|
| default | 1x1280 | 1 | 6,037 (5,921 to 6,259) | 1,329 (1,300 to 1,349) | 4.5 | 0.97 / 0.98 |
| default | 1x1280 | 8 | 41,222 (40,989 to 41,386) | 8,859 (8,807 to 8,895) | 4.7 | 0.92 / 0.92 |
| default | 1x1280 | 16 | 69,115 (68,634 to 69,849) | 14,693 (13,830 to 14,883) | 4.7 | 0.92 / 0.92 |
| default | 16x1280 | 1 | 4,827 (4,815 to 4,841) | 1,167 (1,123 to 1,177) | 4.1 | 0.99 / 0.99 |
| default | 16x1280 | 8 | 30,132 (29,459 to 30,195) | 7,397 (7,279 to 7,512) | 4.1 | 0.92 / 0.91 |
| default | 16x1280 | 16 | 41,669 (41,340 to 42,509) | 11,204 (10,386 to 11,243) | 3.7 | 0.83 / 0.87 |
| default | 64x1280 | 1 | 2,891 (2,754 to 2,914) | 823 (797 to 848) | 3.5 | 0.98 / 0.98 |
| default | 64x1280 | 8 | 14,554 (14,277 to 14,825) | 4,589 (4,325 to 4,683) | 3.2 | 0.88 / 0.89 |
| default | 64x1280 | 16 | 15,682 (15,336 to 15,806) | 5,777 (5,188 to 5,867) | 2.7 | 0.77 / 0.80 |
| default | 64x64 | 1 | 5,267 (5,197 to 5,335) | 1,247 (1,220 to 1,254) | 4.2 | 0.97 / 0.98 |
| default | 64x64 | 8 | 34,693 (34,402 to 35,214) | 8,409 (8,343 to 8,410) | 4.1 | 0.92 / 0.92 |
| default | 64x64 | 16 | 54,775 (54,762 to 55,050) | 13,365 (12,418 to 13,743) | 4.1 | 0.90 / 0.90 |
| bdk | 1x1280 | 1 | 21,949 (21,572 to 22,728) | 1,919 (1,893 to 1,922) | 11.4 | 0.99 / 0.94 |
| bdk | 1x1280 | 8 | 144,078 (141,365 to 144,089) | 13,134 (12,993 to 13,169) | 11.0 | 0.96 / 0.94 |
| bdk | 1x1280 | 16 | 220,957 (219,400 to 228,344) | 21,533 (21,300 to 21,578) | 10.3 | 0.90 / 0.92 |
| bdk | 16x1280 | 1 | 10,960 (10,878 to 11,380) | 1,607 (1,518 to 1,679) | 6.8 | 0.98 / 0.96 |
| bdk | 16x1280 | 8 | 58,993 (58,236 to 61,620) | 10,248 (10,063 to 10,431) | 5.8 | 0.90 / 0.93 |
| bdk | 16x1280 | 16 | 65,483 (60,376 to 66,123) | 14,784 (13,148 to 14,850) | 4.4 | 0.78 / 0.86 |
| bdk | 64x1280 | 1 | 4,234 (4,180 to 4,370) | 1,018 (1,005 to 1,024) | 4.2 | 0.98 / 0.95 |
| bdk | 64x1280 | 8 | 19,294 (18,495 to 20,377) | 5,403 (5,091 to 5,527) | 3.6 | 0.90 / 0.88 |
| bdk | 64x1280 | 16 | 16,247 (14,500 to 16,448) | 6,033 (5,942 to 6,090) | 2.7 | 0.75 / 0.74 |
| bdk | 64x64 | 1 | 13,715 (13,178 to 13,885) | 1,809 (1,722 to 1,838) | 7.6 | 0.97 / 0.96 |
| bdk | 64x64 | 8 | 85,865 (73,093 to 89,059) | 11,942 (11,824 to 12,103) | 7.2 | 0.93 / 0.93 |
| bdk | 64x64 | 16 | 115,366 (100,734 to 117,707) | 19,114 (16,184 to 19,173) | 6.0 | 0.84 / 0.90 |

Version 2 takes 2.7 to 11.4 times the CPU of version 1 for one batch. The
gap is widest where the signature is most of a batch (one packet) and with
the native backend, which makes a one-packet version 1 batch 3.6 times
cheaper (166 to 46 us) and a version 2 one 1.4 times (752 to 521 us).

### 15.2 Time per batch at one core

One over the median rate; the difference is what version 2 adds to a batch.

| Shape | default: v1 | default: v2 | added | bdk: v1 | bdk: v2 | added |
|---|---|---|---|---|---|---|
| 1x1280 | 166 us | 752 us | 587 us | 46 us | 521 us | 476 us |
| 16x1280 | 207 us | 857 us | 650 us | 91 us | 622 us | 531 us |
| 64x1280 | 346 us | 1,215 us | 869 us | 236 us | 982 us | 746 us |
| 64x64 | 190 us | 802 us | 612 us | 73 us | 553 us | 480 us |

Version 2 adds about 480 to 870 us to a batch, most of it whatever the
batch holds. A profile of the check shows where that fixed cost goes
(default backend, 1x1280, `BenchmarkCheck` in `internal/fabric`, samples
under bcommon's check only):

| Share of the check | What |
|---|---|
| about 52% | two signature checks: the record's, and the stamp's spend inside the script engine |
| about 19% | parsing public keys (each parse of a compressed key costs a square root) |
| about 13% | deriving the record key and the stamp key from the publisher's identity |
| about 8% | the rest of the script engine's spend check (transaction ids, set-up) |
| about 8% | decoding the carrier and hashing |

Version 1 makes one signature check against a key it holds with the tree.
The native backend takes both of version 2's signature checks: it saves
about 230 us a batch on version 2 and about 120 us on version 1's one
check. What is left on the native backend, about 480 us, is the key
parsing, the derivations, the decoding and the script engine's own work,
none of which a signature backend touches. That is why the ratio against
version 1 is worst on the native backend.

### 15.3 The record of stamps used

| Backend | Shape | Cores | Stamps in the durable log (median of 3) | Stamps in memory (1 run) |
|---|---|---|---|---|
| bdk | 1x1280 | 1 | 1,919 | 2,045 |
| bdk | 1x1280 | 8 | 13,134 | 13,012 |
| bdk | 64x1280 | 1 | 1,018 | 1,086 |
| bdk | 64x1280 | 8 | 5,403 | 5,267 |
| default | 1x1280 | 1 | 1,329 | 1,318 |
| default | 1x1280 | 8 | 8,859 | 8,007 |
| default | 64x1280 | 1 | 823 | 815 |
| default | 64x1280 | 8 | 4,589 | 4,506 |

Keeping the stamps in the router's log on tmpfs shows no cost here: the log
was within 7% of memory in every row, and faster by 10% in one. The memory
figures are one run each. The bench writes at most 256 entries to a log before it starts a
new one, and does not write through on a timer as the router does.

### 15.4 The host during the run (USE)

Sampled each second over the 1,719 s of the run.

| Resource | Utilization | Saturation | Errors |
|---|---|---|---|
| CPU, all 32 | mean 27%, peak 59% | run queue up to 39 of 32, CPU pressure 37% | - |
| CPU, busiest core | peak 100%, mean 67% | softirq peak 3% | - |
| CPU heat and clock | 90 C at the hottest | clock as low as 3,045 of 4,982 MHz | - |
| Memory | half used, 30 GiB free at the lowest | memory pressure 1%, no scans, 36,524 pages swapped | no OOM kill |
| TCP, host wide | - | no backlog or receive queue drops | 14,109 retransmits and 1,806 resets, not attributed |
| Network ports | 1% of 10 Gb/s | no drops | 0 |
| Disks | two data disks busy, 260 MB/s written; the system disk 66% busy | queue peak 3.1, I/O pressure 13% | - |

The bench's router side is CPU bound by design: at one core its core is 94
to 99% busy in both versions. Three things on the host were not the bench:
other processes used 1.6 to 3.9 CPUs during the measured
windows, another job wrote to two data disks (the bench writes to tmpfs),
and the CPU ran hot enough to lower its clock. All three fall on both
versions alike within a pass, and the passes agree (the ranges above), so
the ratios stand; the absolute rates are this host on this day. Past 8
cores the router's cores were less busy in both versions (0.74 to 0.92 at
16), so the 16-core rows say little about either version's scaling.

### 15.5 What this decides

Version 1 stays until version 2's fixed cost is brought down. No single
change removes it: the signature checks are needed, and the rest is spread
over key parsing, derivation, decoding and the script engine.

One change has been tried, alone: keeping per sheet the two keys derived
from the publisher's identity (bcommon `postage`, not merged). Two short
runs on a shared host, without the exclusive lock, so indicative only:

| Backend | Shape | Before | With the keys kept | Gain |
|---|---|---|---|---|
| default | 1x1280 | 1,236 to 1,260 /s | 1,421 to 1,553 /s | 13 to 23% |
| bdk | 1x1280 | 1,838 to 1,878 /s | 2,393 to 2,430 /s | about 30% |
| default | 64x1280 | 753 to 823 /s | 839 to 869 /s | 2 to 12% |
| bdk | 64x1280 | 883 to 988 /s | 986 to 1,117 /s | about 12% |

That brings the worst ratio from 11.4 to about 9. The next changes to try,
one at a time, are fewer parses of the same public key within one check,
and the stamp's spend checked directly in place of the script engine. Each
is in bcommon `postage`, and each gets this section's table again under
the exclusive lock.

### 15.6 After two changes in bcommon (2026-12-22)

The same run again, same host, same script, exclusive lock, three passes,
1,719 s, with the bench built against bcommon at `bd1f713` (merged, not
tagged; raw lines in `bench/results/fabric-v2-keys/`). Two changes lie
between the tables: a held sheet keeps the keys a passed carrier derived,
and a reader parses a lock's public key once in place of three times.
Version 1's code did not change; its one-core rates moved by 0 to 7%, the
noise between the two runs. No refusals, nothing left in the stamps
directory.

Batches a second, median of 3, one core:

| Backend | Shape | Version 1 | Version 2 before | Version 2 after | Ratio before | Ratio after |
|---|---|---|---|---|---|---|
| default | 1x1280 | 6,157 | 1,329 | 2,009 | 4.5 | 3.1 |
| bdk | 1x1280 | 22,499 | 1,919 | 3,902 | 11.4 | 5.8 |
| default | 16x1280 | 4,811 | 1,167 | 1,658 | 4.1 | 2.9 |
| bdk | 16x1280 | 11,260 | 1,607 | 2,805 | 6.8 | 4.0 |
| default | 64x1280 | 2,855 | 823 | 1,064 | 3.5 | 2.7 |
| bdk | 64x1280 | 4,245 | 1,018 | 1,503 | 4.2 | 2.8 |
| default | 64x64 | 5,313 | 1,247 | 1,845 | 4.2 | 2.9 |
| bdk | 64x64 | 14,657 | 1,809 | 3,384 | 7.6 | 4.3 |

Across every row (1, 8 and 16 cores) the ratio is now 2.6 to 5.8, from 2.7
to 11.4. What version 2 adds to a batch at one core fell from 475 to 869 us
to 211 to 589 us. The rows that gained least are 64x1280 at 8 and 16
cores, where the packets, not the check, are most of the work.

The host was as loaded as in the first run (same other jobs):

| Resource | Utilization | Saturation | Errors |
|---|---|---|---|
| CPU, all 32 | mean 27%, peak 60% | run queue up to 36, CPU pressure 35% | - |
| CPU, busiest core | peak 100%, mean 67% | - | - |
| Temperature and clock | 90 C, clock down to 2,928 MHz | hot | - |
| Memory | 50% used at peak | no pressure | 0 |
| Network ports | 1% | no drops | 0 |
| Two data disks (another job) | busy, about 130 MB/s written each | queue 4.6 | - |
| TCP, host-wide | - | - | 10,873 retransmits, 1,809 resets, not attributed |

The ratios stand; the absolute rates are this host on this day.

**What is left in a version 2 check** is two signature checks, the script
engine, one parse of each key, and decoding. The script engine stays the
judge of every stamp spend (ruled 2026-12-22), so no further large step is
known. Whether 2.6 to 5.8 times version 1 is low enough to retire version
1 is the owner's decision; the gateway also needs a bcommon tag that
carries the two changes first.

## 16. The fabric path on record version 2, on the lab chain (2026-12-22)

`bgw-pub -v2` writing straight to `bgw-router -v2` (`-deliver`, no plane)
on one host over loopback, at commit `0512d90`. One version 2 sheet of 400
stamps and one registration of 8 addresses were mined on the lab chain
through the lab's broadcaster; two certificates were written (`chain
cert`), and the router was given the first (`-cert`), whole headers
(`-headers`), the lab work rule at 1 bit, a stamp record (`-stamps-log`)
and a policy that takes one publisher and only certified sources in the
registered /64. Batches of 8 synthetic packets at the publisher's default
1,000 packets a second. A fresh router and stamp record for each case; a
UDP counter stood behind the router's emitter.

| Case | Sent | Router counters | Datagrams out |
|---|---|---|---|
| Source = the certified address | 200 batches, 1,600 packets | `v2_accepted` 200, `v2_sheets` 1, `v2_stamps_recorded` 200, `v2_certified` 1,600 | 1,600 |
| Source = an address nobody certified | 8 batches, 64 packets | `v2_accepted` 8, `v2_not_certified` 64, batches `no_packet_forwarded` 8 | 0 |
| Source = the second certified address, its certificate not given to the router | 8 batches, 64 packets | `v2_accepted` 8, `v2_not_certified` 64 | 0 |
| A policy listing another publisher | 8 batches | `v2_refused{not_allowed}` 8 | 0 |
| Source = the certified address, again | 8 batches, 64 packets | `v2_accepted` 8, `v2_certified` 64 | 64 |

**A first attempt delivered nothing, correctly.** The home held an older
sheet with stamps left and the publisher spent that one first; its block
was below the first header given to the router. The router refused the
sheet twice (`bad_sheet`), and the 198 batches that arrived without it
waited in the park and expired (`sheet_miss`). The headers file must reach
back to every sheet the home may spend.

**What it does not show.** No plane: the publisher wrote to the router
directly, one to one. No rate (section 15). No batch sent twice and no
restart on the stamp record, which no command can stage; the unit tests
cover both.

## 17. The fabric path on record version 2, through the plane (2026-12-22)

The same sheet, registration, certificate and policy as section 16, now
through the lab edge: `bgw-pub -v2` on one host submits to the edge's
ingress proxy, the plane carries the batches under the topic
`tm_bgw_fabric`, the edge's listener hands them to two consumer lanes, and
a `bgw-router -v2` on each of two other hosts reads its lane. Each router
host announced the topic to the edge (signed topic interest) before the
run. Binaries at commit `1d9d915` (bcommon v0.68.0). Batches of 8 synthetic
packets at 1,000 packets a second; a UDP counter stood behind each router.

| Case | Sent | Router A | Router B |
|---|---|---|---|
| Source = the certified address | 200 batches, 1,600 packets | `v2_accepted` 201, emitted 1,608 | `v2_accepted` 200, emitted 1,600 |
| Source = an address nobody certified | 8 batches, 64 packets | `v2_accepted` 8, `not_certified` 64, emitted 0 | the same |
| Router A restarted on its stamp record, then the certified source | 8 batches, 64 packets | `v2_accepted` 8, emitted 64, `v2_stamps_recorded` 217; 1 old batch parked, `sheet_miss` | `v2_accepted` 8, emitted 64 |
| Router A withdraws the topic, then the certified source | 8 batches, 64 packets | nothing arrives | `v2_accepted` 8, emitted 64 |

The publisher reported no build failure and no dropped packet in any case.
Between the edge's metric snapshots the listener dispatched 12 repair
requests on the BEEF flow; no router missed a batch.

**One batch arrived twice at router A, and was taken twice.** Router A had
run alone a few minutes earlier and taken 200 batches. The last of those
(stamp 512) was delivered to its lane again when the lane came back for
this run. Router A took it because its stamp record from the earlier pass
had been deleted with its directory (the host removes a user's files in
shared memory when the last session ends). With the record in place the
stamp is refused; that is the reason `-v2` with `-listen` will not start
without `-stamps-log`, and the record must sit on a disk that outlasts the
session.

**A restarted router forgets its sheets.** After the restart the same old
batch arrived a third time. It carries no sheet, the restarted router no
longer held one, so it parked, the fetch found nobody serving
(`-tree-fetch-url` pointed nowhere in this run) and it expired as
`sheet_miss`. Harmless here, but a router that restarts in the middle of a
publisher's sheet waits for the next batch that carries the sheet
(`-tree-every`) unless it can fetch it. Sheets it has checked are not kept
across a restart.

**What it does not show.** No rate through the plane (section 15 is one
host). One publisher. One edge. Router B's host was lent by another
consumer for about a minute.

## 18. The site gateway between lab hosts (2026-12-23)

`bgw-site` ([site.md](site.md)) at commit `8c8e7b1`, on three lab hosts,
on the lab chain, with the topic carried by the lab's plane. The run took
26 minutes (03:17 to 03:43 UTC). What is kept of it is in
`bench/results/site-lab/`: the result and counter lines of each case, the
USE table, the configurations and the two tables, with host names and lab
addresses replaced.

### 18.1 Setup

| Item | Value |
|---|---|
| Sites | A with two gateways (A1 and A2, one host each), B with one (B1) |
| Networks | two, blue and red, each with its own provable topic, static file, stamps and VRF; both use the same prefixes, `2001:db8:a::/48` at site A and `2001:db8:b::/48` at site B |
| Gateway process | one `bgw-site` per host, serving both networks |
| Attachments | a VLAN sub-interface per network at every gateway (tags 100 and 200); a TUN attachment as well at A1 and B1 |
| Site hosts | one per network at site A and at site B, each a network namespace behind the VLAN; at site A the two gateway hosts' LANs are joined, so both gateways and the site hosts share one segment |
| Site routing | FRR OSPFv3, one instance per VRF at each gateway, redistributing the gateway's routes; the site hosts run OSPFv3 too and have no static route |
| Links | sealed, gateway to gateway, over the hosts' own network: A1 to B1 and A2 to B1 in each network |
| Topic | submissions to the plane's ingress; deliveries on one consumer lane at B1 |
| Stamps | one sheet of 1,023 stamps of 1 sat per gateway and network, six in all; the mint fee was 50,322 or 50,323 sat a sheet, 49.2 sat a stamp |
| Static files | sequence 1; each gateway granted its site's /48; A1 and B1 hold two /64 routes, A2 one |

### 18.2 Results

Every case passed. Counters are the gateways' own (`bgw_site_..._total`).

| Case | Result |
|---|---|
| Reachability, VLAN host to VLAN host, both ways, both networks | 5 of 5 echo replies each way; average round trip 17.3 to 18.4 ms |
| Reachability between the TUN attachments, and VLAN host to TUN host | 3 of 3 each; average 16.1 to 17.9 ms |
| The same address in both networks | `[2001:db8:b::10]:7000` answered as blue in blue and as red in red |
| Routes | site A's hosts learned site B's two prefixes by OSPFv3 with both gateways as next hops; each gateway's table held the other site's prefixes under protocol 201 and the closing unreachable default |
| Tenancy | from a site host the gateway host's own address was unreachable. Given a host route to it through the gateway, 0 of 2 echo replies came back and a TCP connection to the link listener was refused. Both `l3mdev_accept` settings were 0 |
| Source check at the sender | 4 echo requests from `2001:db8:f::10`, outside the grant: 0 replies, `out_source` 4 at the sending gateway, `in_delivered` at B1 unchanged (935 in blue, 41 in red) |
| Size limit | a 1,400-byte echo request was answered `Packet too big: mtu=1280` by the gateway, the host's route took `mtu 1280`, and later requests went through in fragments (in blue from site A one of the next two went by the other gateway and drew its `Packet too big` as well). In a later pass of 10 such requests 9 were answered and 1 drew the second gateway's `Packet too big`; the host counted 13 packets fragmented, 12 reassembled, 0 reassembly failures |
| Loop rule (blue only) | a site A host announced an extra prefix, `2001:db8:a:5::/64`, by OSPFv3. Both site A gateways' VRFs learned it from the site; the gateways' own routes, the static file (same hash) and its sequence did not change; site B had no route to it. With a static route at B1 pointing the prefix at the data device, 3 echo requests drew 0 replies and `out_no_path` 3 at B1 |
| TCP, 3 MB, each direction, each network | 4 streams, 0 retransmissions (18.3) |
| A group on the topic, each network | 800 datagrams of 1,000 bytes sent in 0.500 s; 800 received, 800 distinct, over 0.503 s (blue) and 0.515 s (red); 100 stamps at A1, `topic_accepted` +100 at B1. A first pass of 5 datagrams at 10 a second took 5 stamps |
| Source check at the receiver | with the sender's own check patched out at A2, 4 echo requests from `2001:db8:f::10` and 2 from the granted address: at B1 `in_packets` +6, `in_delivered` +2, `in_source` 4, in each network |
| Two gateways, one site | 18.5 |

During the group runs each network at B1 also counted the other network's
100 records as `topic_wrong_net`: one lane brought both topics, and a copy
of every record went to each network's listener (18.6).

### 18.3 Throughput

These are short streams, and their size was set by the stamps on hand, not
by the path.

| Stream | Sender's view | Receiver's view | Retransmissions |
|---|---|---|---|
| blue, A to B, `iperf3 -n 3M` | 3.00 MB in 1.00 s, 25.1 Mbit/s | 24.7 Mbit/s over 1.02 s | 0 |
| blue, B to A, `iperf3 -n 3M` | 25.1 Mbit/s | 24.7 Mbit/s over 1.02 s | 0 |
| red, A to B, `iperf3 -n 3M` | 25.1 Mbit/s | 24.5 Mbit/s over 1.03 s | 0 |
| red, B to A, `iperf3 -n 3M` | 25.1 Mbit/s | 24.7 Mbit/s over 1.02 s | 0 |
| red, A to B, 2 MiB, timed by hand | connect 0.031 s; written and closed after 0.336 s, 49.9 Mbit/s | 2,097,152 bytes in 0.321 s after the first byte, 52.2 Mbit/s | not read |

Limits of these figures:

- `iperf3` reports one interval of one second for a transfer that fits in
  it, so its 25.1 Mbit/s is 3 MB over one second, not the rate while the
  bytes moved. The hand-timed stream is the better reading: about 50
  Mbit/s for a third of a second.
- Every stream ended inside TCP slow start (congestion windows of 190 to
  333 KBytes at the end). None reached a steady rate, so none says what the
  path sustains.
- Stamps bound the size. A gateway spends one stamp a batch, of up to 8
  packets:

| Stream | Stamps at the sending gateway | Stamps at the gateway carrying the ACKs back |
|---|---|---|
| blue, A to B, 3 MB | 336 (2,626 packets) | 201 (1,522 packets) |
| blue, B to A, 3 MB | 340 (2,626 packets) | 198 (1,515 packets) |
| red, A to B, 3 MB | 330 (2,610 packets) | 197 (1,495 packets) |
| red, B to A, 3 MB | 340 (2,626 packets) | 194 (186 at A2, 8 at A1) |
| red, A to B, 2 MiB | 220 (1,740 packets) | 128 (1,008 packets) |

  In the 3 MB streams that is 110 to 113 stamps a megabyte at the sender
  and 65 to 67 at the gateway that carries the returning ACKs, about 178 a
  megabyte in all (the 2 MiB stream: 105 and 61). At 49.2 sat of mint fee
  and 1 sat of face value a stamp, a megabyte one way cost about 8,900 sat
  on this chain. A sender's sheet of 1,023 stamps carries about 9 MB of
  one-way TCP.

### 18.4 USE

Utilization, saturation and errors were read on each gateway host before,
during and after every stream and group run (3 s before and after, 2 to 4
s during). The full table is `bench/results/site-lab/USE-tables.md`.

| Resource | Before and after | During, highest reading |
|---|---|---|
| Gateway process CPU (highest one-second figure, 100 = one core) | 1 to 2 | 71 (B1, receiving 3 MB in red); 45 to 71 at the two gateways on a 3 MB stream's path; 12 to 18 in the group runs |
| Busiest core, average over the window | 0.3 to 3.7 % | 20.2 % (B1, blue B to A) |
| All cores, average over the window | 0.02 to 0.93 % | 2.59 % |
| Run queue, highest | 0 to 1, once 4 (B1, before a run) | 1 |
| Pressure (PSI some, avg10) | CPU 0.00, memory 0.00, I/O up to 0.40 | CPU 0.00, memory 0.00, I/O up to 0.37 |
| Memory available | 11,692 to 11,964 MiB | unchanged |
| Gateway resident memory, descriptors | 19.6 to 23.2 MiB; 19 to 25 | unchanged |
| Host network port, data devices | 0 errors, 0 drops | 0 errors, 0 drops |
| Softnet drops, TCP retransmissions on the host | 0 | 0 |
| Disk (the record of stamps used) | up to 4.0 % busy | 25.2 % busy at 94 writes a second (B1, group run in red); at most 139 writes a second |

The busiest resource was the gateway process itself, on one core: 71 % of
one core in its busiest second, at B1. Nothing was saturated and no error or drop was
counted. The record of stamps used grew 72 bytes a batch (24,192 bytes for
the 336 batches of the first stream at B1).

Two limits. The traffic of each run lasted under one second inside its
window, so the window averages understate the busy instant; the one-second
process figure is the closest reading there is. And no off-CPU profile was
taken, so these readings do not say what a longer stream would wait on.

### 18.5 Two gateways, one site

Six paced flows per network ran from a site A host to a site B host (200
bytes every 0.7 s, 14 times, each chunk read back and compared) while
gateway A1, serving both networks, was killed with SIGKILL.

| Time (UTC) | What happened |
|---|---|
| 03:40:46.2 | the flows start; site A's hosts hold both gateways as next hops |
| 03:40:50.247 to 03:40:51.345 | the kill command runs on A1's host |
| 03:40:50.307 (red), 03:40:50.397 (blue) | the kernel removes A1's data device and, with it, the gateway's routes in that table |
| 03:40:50.317, 03:40:50.407 | A1's host installs the site's OSPFv3 route to site B through A2, 10 ms later |
| 03:40:50.328 (red), 03:40:50.418 (blue) | the site hosts' routes change to A2 alone, 21 ms after the device went |
| 03:40:56.3 to 03:40:57.3 | 11 of 12 flows end with 14 of 14 round trips; worst round trip 0.024 s |
| after | B1 shows one link up per network (was two); A2 carries everything; the TUN host behind A1 is unreachable from site B (0 of 2, `out_no_path` +2 at B1), as only A1 holds its route |
| 03:41:14.432 | A1 is started again; it takes over the VRFs and the marked VLAN sub-interfaces the kill left |
| 03:41:21.721 | B1 shows two links up per network again, 7.3 s after the start |
| 03:41:26.525 | the site hosts hold both next hops again, 12.1 s after the start (polled every 2 to 3 s) |

After the restart 8 short flows per network and the TUN host behind A1
all answered, and A1 counted traffic in both directions.

The twelfth flow (red, flow 6) never started: the test's own remote
session to the host was reset before the flow's program ran. It is not a
result about the gateway either way.

The caveat that matters: the flows were paced, one small exchange every
0.7 s, and the routes moved in about 20 ms. No packet was in flight
through A1 when it died, so this run shows that the site reroutes quickly
and that flows continue; it does not show what a busy stream loses.

### 18.6 Deviations

| Deviation | Why, and what it means |
|---|---|
| Six homes | a home holds one identity and its stamps, and each network of a gateway needs its own, so three gateways with two networks took six homes, each funded and minted on its own |
| Route protocol 201 | the first start used the default of the day, 197, which FRR holds for OpenFabric: FRR showed the gateway's routes as its own, did not redistribute them as kernel routes, and left them across its restart. The gateways were restarted with 201 and every case ran on it. The default is now 201 and the numbers routing daemons hold are refused |
| Groups between TUN hosts | the group runs sent from the TUN attachment at A1 to the one at B1. A group from a host behind a VLAN sub-interface needs multicast routing between the sub-interface and the data device, which the gateway does not set up |
| A copying program on the lane | the run used one delivery listener per network. A consumer has one lane, so a small copying program stood between the lane and the gateway and wrote every byte of the lane to both listeners. That is why each network counted the other's records as `topic_wrong_net`. The gateway's one shared delivery listener, which hands each record to the network it names, was built after this run; section 20.6 runs it in the lab |
| Loop rule on one network | the extra-prefix case ran in blue only |
| Receiver's source check through a patched sender | the sending gateway refuses an outside source itself, so the receiver's check never sees one. For that one case A2 ran a build with the sender's check turned off (one line), then the released build again |
| A clean stop printed errors | the gateway closed its device before it removed its routes, so each removal failed with "Cannot find device". The order is fixed since |

### 18.7 What it does not show

- No sustained rate: every stream was under one second and inside slow
  start, and the stamps on hand would not carry a longer one. Section 20
  measures one.
- Nothing about loss when a gateway dies under load (18.5).
- What the 16 to 18 ms round trip is made of. It was not broken down.
- No off-CPU profile, and no reading of what limits a longer stream
  (section 20.5).
- One plane, one edge, one consumer lane, three hosts on one network.
- IPv6 only; no group from a VLAN host; one site with two gateways.
- A static file ending or being replaced under traffic.

## 19. Postage economics (2026-12-23)

What a sender pays to move bytes on record version 2, from the figures of
sections 15.6 and 18 and one lab sheet. Computed, not a new run. The sender
pays all of it: a router checks stamps and pays nothing.

### 19.1 Inputs

| Input | Value | Source |
|---|---|---|
| A sheet | 1,023 stamps of 1 sat in one transaction of 50,320 bytes; fee 50,323 sat | a lab home of section 18 |
| Bytes of transaction a stamp | 49.2 | 50,320 / 1,023 |
| Fee rate on the lab chain | 1 sat a byte | the same sheet |
| Fee rate on a public mainnet broadcaster | 100 sat a kilobyte (0.1 sat a byte) | its published policy, read 2026-12-23 04:47 UTC |
| Stamps a megabyte, site gateway (one stamp a batch of up to 8 packets) | 110 to 113 at the sender; 65 to 67 more at the gateway carrying the ACKs; about 178 for one-way TCP | section 18 |
| Stamps a megabyte, full batches of 64 packets of 1,280 bytes | 12.2 | 1,000,000 / 81,920 |
| BSV price | 13.83 USD, 12.95 EUR | CoinGecko, 2026-12-23 04:47 UTC |

A stamp costs its share of the sheet's fee plus its 1 sat face value: 50.2
sat on the lab chain, 5.9 sat at the mainnet rate.

### 19.2 Cost a megabyte and a gigabyte

| Case | Stamps a MB | Lab chain, sat a MB | Mainnet rate, sat a MB | Mainnet rate, a GB |
|---|---|---|---|---|
| Site gateway, sender only | 111 | 5,570 | 657 | 0.091 USD, 0.085 EUR |
| Site gateway, one-way TCP (both gateways) | 178 | 8,930 | 1,050 | 0.146 USD, 0.136 EUR |
| Full 64-packet batches, one way | 12.2 | 613 | 72 | 0.010 USD, 0.009 EUR |

The fee rate sets the cost: the lab chain charges ten times the mainnet
rate. After it, batch size does: the site gateway's 8-packet batches cost
nine times what full batches would, because a stamp pays for a batch, not
for its bytes. These are prices at one broadcaster's rate on one day; the
real price is set by the miners' fees and by the senders' own batching,
not by us.

### 19.3 The design's scenario: 10,000 packets a second in 64-packet batches

| Quantity | Value |
|---|---|
| Stamps a second | 156 |
| Sheets of 1,023 a minute | 9.2, one transaction of about 50 kB every 6.5 s |
| Cost at the mainnet rate | 925 sat a second, 0.46 USD an hour |
| Cost on the lab chain | 7,840 sat a second, 3.90 USD an hour at the same price |
| Router check at one core (section 15.6, 64x1280) | 1,064 to 1,503 batches a second: a 156-a-second flow takes 10 to 15% of one core |

What binds first is the sender's minting: one sheet transaction every 6.5
s, each to be mined before its stamps are good, and the coin to fund it.
The router's check does not bind: one core checks six to nine such flows.
A larger sheet mints less often but holds more coin unspent; a sender
sizes sheets to its rate. The plane's own ingress limits are the network's
terms and were not measured against postage here.

### 19.4 Not known

- The fee rate other miners take, and how it moves.
- Whether the face value comes back to anyone: it is counted here as a cost.
- A site gateway with batches larger than 8 packets: not built or run.

## 20. The site gateway at a steady rate, and the shared delivery listener (2026-12-23)

`bgw-site` at commit `1888865`, on the three lab hosts of section 18, on
the lab chain. Two cases section 18 left open: a TCP stream long enough to
reach a steady rate, under the USE method with on-CPU and off-CPU
profiles, and the gateway's one shared `plane.deliver` with both networks'
topics arriving on it at once. The runs took 05:13 to 07:13 UTC, after
1 h 50 min of minting. What is kept is in `bench/results/site-steady/`,
with host names and lab addresses replaced.

### 20.1 Setup

As in 18.1, with these differences:

| Item | Value |
|---|---|
| Gateways in a steady run | one site A gateway at a time, so the stream has one path: A2 stopped for the 1-stream runs, A1 stopped for the 4-stream runs. B1 serves both networks throughout |
| Stamps | 394 sheets of 1,023 stamps, 403,062 in all, across the six homes; mint fee 50,322 or 50,323 sat a sheet |
| `max_age` | 0 (no limit on a sheet's age): sheets minted at the start would otherwise have aged out during the session |
| Delivery at B1 | one top-level `plane.deliver` on the consumer lane's address, no per-network listener, no copying program; the edge connects to it directly |
| Measurement | for each steady run, on every gateway host: a USE snapshot 3 s before, 20 s during (from second 10), 3 s after; process and per-core CPU each second for the whole run; `perf record` at 499 Hz with call graphs, 8 s from second 34; an off-CPU trace (bpftrace on `sched_switch`), 8 s from second 46 |
| Load | `iperf3 -t 60`, one stream or four, from a host behind one site's VLAN attachment to a host behind the other's |

### 20.2 Steady TCP

| Run | Network, direction | Streams | Sending gateway | Sender's view | Receiver's view | Retransmissions | `out_queue_full` at the sending gateway |
|---|---|---|---|---|---|---|---|
| 1 | blue, A to B | 1 | A1 | 446 MiB, 62.4 Mbit/s | 441 MiB over 60.15 s, 61.5 Mbit/s | 111 | 96 |
| 2 | red, B to A | 1 | B1 | 478 MiB, 66.8 Mbit/s | 472 MiB, 65.8 Mbit/s | 176 | 160 |
| 3 | red, A to B | 4 | A2 | 448 MiB, 62.6 Mbit/s | 444 MiB, 62.0 Mbit/s | 215 | 215 |
| 4 | blue, B to A | 4 | B1 | 494 MiB, 69.0 Mbit/s | 486 MiB, 67.7 Mbit/s | 255 | 216 |

| Run | Mean of seconds 6 to 60 | Range of one-second figures | Four streams, each |
|---|---|---|---|
| 1 | 61.5 Mbit/s | 50.3 to 79.7 | |
| 2 | 65.7 | 26.2 to 85.0 | |
| 3 | 62.1 | 50.3 to 69.2 | 14.3, 15.7, 17.7, 14.9 |
| 4 | 68.2 | 56.6 to 83.9 | 18.9, 15.0, 13.5, 21.7 |

- The rate was steady at 62 to 69 Mbit/s a link, in both directions and
  both networks, and four streams carried no more than one.
- Every loss TCP saw was the sending gateway's own queue: the per-peer
  queue of 1,024 packets filled and dropped (`out_queue_full`), 96 to 216
  times a run against 111 to 255 retransmissions. No device, softnet or
  host counter dropped a packet (20.4).
- The congestion window held at about 0.9 to 1.2 MB. At about 8,000
  packets a second, a full queue of 1,024 packets is about 130 ms of
  waiting; the window is sized by that queue (an inference, not measured).
- The profiles did not lower the rate: seconds 10 to 30 against seconds 34
  to 54 gave 61.4 and 61.6, 66.7 and 67.0, 62.2 and 61.9, 68.7 and 67.8
  Mbit/s.
- A probe of 4 s before the runs (blue, A to B, both site A gateways up)
  sized the minting: 76.8 Mbit/s at the sender, 61.6 at the receiver, 58
  retransmissions, inside slow start.

### 20.3 Stamps a megabyte

| Run | Stamps at the sending gateway | Stamps at the gateway carrying the ACKs | Packets a stamp (sender, ACKs) | Batches a second at the sender | Stamps a megabyte (sender + ACKs) |
|---|---|---|---|---|---|
| 1 | 47,946 | 25,634 | 8.00, 7.94 | 799 | 102.5 + 54.8 = 157 |
| 2 | 51,351 | 26,482 | 8.00, 7.96 | 856 | 102.5 + 52.8 = 155 |
| 3 | 48,373 | 24,811 | 8.00, 7.98 | 806 | 103.0 + 52.8 = 156 |
| 4 | 52,849 | 24,196 | 8.00, 7.98 | 881 | 102.0 + 46.7 = 149 |

A megabyte here is 10^6 bytes of what the sender's `iperf3` wrote. Every
batch was full (8 packets) at the sender and nearly full at the gateway
carrying the ACKs. A steady stream takes 149 to 157 stamps a megabyte, one
way, both gateways together: less than the 178 of section 18's short
streams, which section 19 used. At 50.2 sat a stamp (19.1) that is 7,480 to
7,880 sat a megabyte on the lab chain; at the mainnet rate of 5.9 sat a
stamp, 880 to 930 sat.

### 20.4 USE

Each steady run's sending and receiving gateway, over the four runs. The
third host's gateway was stopped. The full tables, with every host and
phase, are `bench/results/site-steady/USE-tables.md`.

| Resource | Before and after | During, range over the four runs |
|---|---|---|
| Gateway process CPU, one-second figure (100 = one core) | 0 to 2 | mean 139 to 162, highest 176 over the whole run |
| Busiest core, average over the 20 s window | 0.3 to 3.2 % | 19.7 to 23.4 %; each second, mean 21 to 33 %, highest 68 % |
| All 16 logical CPUs, average | 0.02 to 0.81 % | 9.97 to 11.10 % |
| Run queue, highest | 0 to 2 | 2 to 7 |
| Pressure (PSI some, avg10) | CPU 0.00, memory 0.00, I/O up to 2.70 | CPU 0.00, memory 0.00, I/O up to 0.72 |
| Memory available | 11,461 to 11,859 MiB | 11,490 to 11,837 MiB |
| Gateway resident memory | grew from run to run: A1 37 to 101 MiB, A2 38 to 100 MiB, B1 57 to 190 MiB | |
| Host network ports and the gateway's devices | 0 errors, 0 drops | 0 errors, 0 drops |
| Softnet drops; other drop counters (listen, backlog, IPv6 discards and no-route, UDP errors) | 0 | 0 |
| TCP retransmissions on the host itself | 0 | 0 to 3 a window |
| Disk (the stamp reservations and the record of stamps used) | up to 2.0 % busy | 7.6 to 27.2 % busy, up to 382 writes a second |
| Gateway error counters | none moved | only `out_queue_full`: 13 to 65 in the window |

Nothing on the hosts was saturated and nothing but the gateway's own queue
dropped. The gateway process used about one and a half cores of sixteen.
The resident memory growth is not explained by this run; it did not fall
back between runs and is worth a look of its own.

### 20.5 What limits the rate

The sending gateway's send loop for its one peer: one goroutine per peer
link (`sendLoop`) takes a batch from the queue, mints its stamp and writes
it, one batch at a time.

| Gateway's role | On CPU (cores; the process used 1.35 to 1.58) | Off CPU, in 8 s |
|---|---|---|
| Sending | `sendLoop` and `link.Send` 0.87 to 0.99; of that `carrier.Mint` 0.76 to 0.87, `DeriveChild` 0.57 to 0.64, `CreateSignature` 0.39 to 0.44 | the stamp reservation's `fsync` (`saveStamps`, every 16 stamps) 0.87 to 1.14 s, which is 11 to 14 % of the time, on the same goroutine |
| Receiving (and sending the ACKs) | the link's read loop (`link.carrier`) 0.75 to 0.79; of that the stamp check (`Verifier.CheckOn`) 0.57 to 0.61. Its own send loop for the ACKs 0.45 to 0.52 | the record of stamps used, `fsync`, 0.10 to 0.17 s |

Both processes otherwise only waited in the scheduler's idle path (119 to
132 s of thread time in 8 s). No lock, channel or network wait showed.

- The send loop is busy all the time: 0.87 to 0.99 of a core on CPU plus
  11 to 14 % of the time in `fsync` is one goroutine's whole time, within
  the error of the two readings. That is about 1.2 ms a batch, 800 to 880
  batches a second, 62 to 69 Mbit/s.
- Because it is busy, the queue in front of it stays full, every batch
  takes 8 packets, and the queue drops what does not fit: those drops are
  the retransmissions in 20.2.
- Four TCP streams share one peer, one link and one send loop, so they
  carry no more than one.
- The next limit is the receiving gateway's read loop at 0.75 to 0.79 of a
  core, mostly the script check of each stamp: 20 to 25 % above today's
  rate.
- Three-quarters of the send loop's time is the mint, and the mint is a
  cost per stamp, not per byte. A stamp per batch of up to 64 packets
  (`batch_packets`, within its limit of 64) or minting off the loop would
  move the limit; neither was tried here, one change at a time.

### 20.6 The shared delivery listener

B1 ran with one `plane.deliver` for both networks, at the consumer lane's
address. Both carry names were announced on the lane, the edge connected
to the listener directly, and the lane was captured to count the records
the edge wrote.

| Case | Result |
|---|---|
| Both networks at once, first pass: 800 datagrams of 1,000 bytes to a group from site A in each network, sent together in 0.500 s | blue received 680 and red 784, each only its own network's datagrams. The capture held 200 whole records, 100 under each name. B1 counted `deliver_records` +200, `topic_records` +100 in each network, `topic_accepted` 85 in blue and 98 in red, `topic_refused_sheet_miss` 15 and 2, `topic_wrong_net` 0 |
| Both networks at once, second pass | 800 of 800 in each, each only its own; `topic_accepted` +100 in each, nothing refused |
| A record under a name no network has | `deliver_unknown_topic` +1; no network's counters moved |
| A blue record rewrapped under red's name | red `topic_refused_not_allowed` +1; blue unchanged |
| A broken record (100 bytes) under red's name | red `topic_refused_malformed` +1; blue unchanged |
| An accepted blue record sent again | blue `topic_refused_duplicate` +1; red unchanged |
| Both networks after the refusals, 50 datagrams each at once | 50 of 50 in each |

- The sheet misses in the first pass were records whose sheet B1 did not
  yet hold: A1 had moved to new sheets, and `sheet_every` 16 means a sheet
  rides with every sixteenth batch. They are dropped, not parked, as
  site.md says, and account for the 120 and 16 datagrams not received.
- The first replay tried was of a record refused that way. It was
  accepted: its stamp had never been used, so this was a late delivery,
  once, not a duplicate. The replay of an accepted record was refused.
- B1's process used 13 % of a core on average, 26 % at most, through
  these cases.

### 20.7 Deviations

| Deviation | Why, and what it means |
|---|---|
| One site A gateway per steady run | with both up, OSPF spreads flows over two links and two send loops; one path gives the figure for one link |
| The network alternates by run | runs 1 and 4 in blue, 2 and 3 in red, to spread the stamps; the two networks run the same code |
| `max_age` 0 | the session lasted longer than the sheets' default age of 144 blocks would allow for sheets minted first |
| Run 1 has no profile | the script waited for the stream before profiling, so its profiles caught an idle gateway and were discarded; runs 2 to 4 were profiled during the stream, and run 1's rate and USE stand |
| A first shared-listener attempt failed | the announcement program was not on the host, so the edge delivered nothing, and a test argument was in the wrong order; it spent 850 topic stamps a network at A1 and is not a result |
| The first replay was accepted | 20.6: the record had been refused for a sheet miss, so its stamp was unused. A replay of an accepted record was then added and refused |
| Profiling during the run | 20.2 shows the rate with and without it is the same |

### 20.8 What it does not show

- More than one link at a time, or both site A gateways under a steady
  load: the site's rate with two gateways is not measured.
- A batch size other than 8, or any change to the send loop.
- Why the resident memory grows.
- A gateway dying under a steady stream (18.5's caveat stands).
- Paths with real delay or loss: these hosts share one network.

## 21. A channel sender on the lab chain (2026-12-23)

The acceptance run of channel senders: a sender prepays a router through a
channel funded on the lab's chain, and the router slows, then stops, the
sender when it does not pay and forwards it again when it pays. Everything
ran on one lab host over loopback from 06:46:18 to 06:55:06 UTC, with
bgateway at `44f5e6a` and bflow at `26b276b` (the run's build was the bflow
branch of the seam test, which changes no daemon). Every transaction named
here is on the lab chain only. The run's raw files are not kept in this
repository; the tables below are drawn from them.

### 21.1 Setup

| Item | Value |
|---|---|
| Publisher | `bgw-pub -deliver` from its own home: 32 packets a second of 1,024 bytes in batches of 32, one stamp a batch; two sheets of 1,023 stamps of 1 sat minted for it from the lab wallet |
| Channel | `gateway-v1`, bound mode, 10 s periods, `max_unsettled_periods` 2, `lapse_action` throttle, `delinquency_action` suspend, prepay cap 2,000 sat, deposit 15,000 sat a leg (labeled examples) |
| Payer | `bflow-payer` with the home's identity key, so the channel's payer key is the key of every batch; each leg funded from a BRC-100 lab wallet within a budget of three legs (48,300 sat); metered by the router's usage tap |
| Payee | `bflow-payee` (a lab key) on the same tap; settles through the lab's broadcaster, reads the chain view, checks proofs against the host's header daemon (bheaderd) |
| Agent | `bflow-agent`, verify-only, following the payee's tee; its feed is the router's `-funded-feed` (polled every second, credit window 10 s) |
| Router | `bgw-router` with `-headers` back past both sheets, `-stamps-log`, `-usage-period 10s` and a policy that registers the publisher's channel in `funded.channels` ([bflow-seam.md](bflow-seam.md#channel-senders-the-door)) |
| Not paying | the payer process was interrupted, then started again on its state file, which closed the channel 150 s later |

### 21.2 The decision timeline

From the one-second sample of the agent's entry for the channel and the
router's counters:

| Span (UTC) | Agent feed | Door decisions (batches) | Packets forwarded | Refused `unfunded_throttle` | Refused `unfunded` |
|---|---|---|---|---|---|
| 06:46:53 to 06:47:16 | absent (leg 1 not yet funded) | none (no batch sent) | 0 | 0 | 0 |
| 06:47:16 to 06:48:32 | funded | funded 75 | 2,400 | 0 | 0 |
| 06:48:32 to 06:48:52 | lapsed: throttled | slow 20 | 160 | 480 | 0 |
| 06:48:52 to 06:49:37 | delinquent: dropped | stopped 44, slow 1 | 8 | 24 | 1,408 |
| 06:49:37 to 06:50:32 | funded | funded 54, stopped 1 | 1,728 | 0 | 32 |
| 06:50:17 | the payer is interrupted | | | | |
| 06:50:32 to 06:50:53 | lapsed: throttled | slow 20, funded 1 | 192 | 480 | 0 |
| 06:50:53 to 06:51:43 | delinquent: dropped | stopped 49, slow 1 | 8 | 24 | 1,568 |
| 06:51:40 | the payer starts again on its state file | | | | |
| 06:51:43 to 06:54:11 | funded | funded 147, stopped 1 | 4,704 | 0 | 32 |
| 06:54:11 to 06:54:32 | closed: dropped | stopped 20, funded 1 | 32 | 0 | 640 |

Over the run the router took 435 batches (`stamps_recorded` 435): the door
decided 278 funded, 42 slow and 115 stopped, and none stale. Of 13,920
packets, 9,232 were forwarded, 1,008 refused `unfunded_throttle` and 3,680
refused `unfunded`, which is every packet the publisher sent. A slowed batch
of 32 passed 8 packets, the feed's bucket of 8,333 bytes a second. The one
batch of the other kind in each span is the one that arrived inside the
second between the feed's change and the router's next poll.

The payer was restarted 3 s before the feed showed the channel funded, and
the router forwarded the publisher's next batch. The close moved the
channel to `closed`, which the feed lists as dropped, and the router stopped
the sender at once.

**The first slow and stop came while the payer was paying.** At 06:47:36
the payee's elapsed trigger asked to settle leg 1, and the payer funded leg
2. The payee settled leg 1 at 06:48:15 and froze it; the payer went on
signing its commitments on leg 1, which the payee refused (`leg_frozen`),
until it had seen the settlement mined and moved to leg 2 at 06:49:35. In
those 80 seconds its prepaid credit ran out, and the router slowed, then
stopped, a sender that was paying. The same freeze came again at 06:50:15,
two seconds before the payer was interrupted, so the second episode has
both causes. Only the third leg ran to the close: the budget held three
legs, so the payee's request at 06:52:05 to settle leg 3 was refused by the
payer's wallet budget and the channel stayed on it. The router did what the
feed said each time; the gap is bflow's, and a paying sender should not see
it.

### 21.3 On the chain

Every transaction below was checked from the chain view, the raw bytes
hashed to the txid and the proof's Merkle root found in the header daemon's
header at that height; the payer also SPV-verified each
funding and settlement itself.

| What | txid | Height |
|---|---|---|
| Wallet payment for leg 1 | `9afc8bc4481be67330534457c546f6746b1c2c153d6bc8ff52c93a6d629c4805` | 27476 |
| Leg 1 funding | `824d80d1a7d771a5f084d596006127f84f8204b7d01704c655eca0e3bccd21e0` | 27476 |
| Wallet payment for leg 2 | `a8ab5ba1edc63e9c5b8a441e7ec01cfe20e9709a3f977253a3baebc8237f935a` | 27477 |
| Leg 2 funding | `00d7cdc4d47a1000f92cf6f219646dc4b75d18e6f2d722a0c34af0d68c5a4702` | 27477 |
| Leg 1 settlement (1,977 sat to the payee) | `fbb9478c63f4807cf56ca507b3aa19f8696d6d3fe19470edbee8415d9328ad21` | 27478 |
| Wallet payment for leg 3 | `409282a50dd39f60576831ce1dbdb6e2f78a1562aa074c0f733a26fa3eadd960` | 27479 |
| Leg 3 funding | `d3b58b603d71a3a481abde192dd47d75a96d5ca5cddbf1c0f29eaa3c8236d839` | 27479 |
| Leg 2 settlement (1,961 sat) | `ac5e09f042ebd3d0703374de0091a4a4571d1d497ff4cb825d5e3d7648265f21` | 27480 |
| Close, leg 3 (5,767 sat to the close key) | `f9a4665693b1b17febb028f10871a90f41c916d1b9b0d48ef6dbbf5ed04ef995` | 27483 |
| The home's funding | `37cea9b60c59a90cce9e1ada20276526bc783c6b159bba7e0ad0ab0bced1834c` | 27467 |
| Sheet 1 | `e0b91d29b4be7092817e77c587c6720b15ca8f288baa43d79ed27a4d476a4db4` | 27468 |
| Sheet 2 | `0ac15f0f636a977c65fc7ec261919da9a9853e9bda33b60e96aa32d16f132829` | 27469 |

The lab wallet paid 153,000 sat: 104,700 to the home and 16,100 for each
leg. The two sheets' fees were 100,645 sat; the payee was paid 9,705 sat
for the 9,232 packets (9.5 MB) the router forwarded; the rest of the legs stays at keys
derived from the payer's key, and the home kept 2,009 sat and 852 unused
stamps.

### 21.4 USE

The host's own readings, 5 s intervals, before, during and after the run
The host was shared: another test suite and stamp
mints ran during it, so the host figures are mostly theirs.

| Phase | All cores busy, average % | Busiest core, highest % | Run queue, highest | Free memory, lowest MiB | Disk busy, highest % |
|---|---|---|---|---|---|
| Before (06:46:18 to 06:46:48) | 24.0 | 69 | 49 | 6,707 | 46.5 |
| Funded (06:47:16 to 06:48:32) | 9.2 | 56 | 12 | 7,917 | 34.6 |
| Slowed, leg 1 roll | 9.3 | 47 | 4 | 7,957 | 15.2 |
| Stopped, leg 1 roll | 10.0 | 50 | 13 | 7,349 | 27.4 |
| Funded | 9.9 | 76 | 7 | 7,285 | 22.6 |
| Slowed, payer down | 9.5 | 50 | 4 | 7,322 | 16.1 |
| Stopped, payer down | 8.7 | 51 | 4 | 7,283 | 41.3 |
| Funded, resumed (06:51:43 to 06:54:11) | 7.5 | 82 | 10 | 7,068 | 19.6 |
| Closed | 5.5 | 15 | 5 | 7,099 | 10.9 |
| After (06:54:36 to 06:55:06) | 5.1 | 17 | 4 | 7,224 | 2.7 |

| Process | CPU, highest 5 s (100 = one core) | CPU, average | Resident memory, highest |
|---|---|---|---|
| `bgw-router` | 1.0 | 0.3 | 19.2 MiB |
| `bgw-pub` | 0.6 | 0.4 | 19.6 MiB |
| `bflow-payee` | 3.4 | 0.4 | 25.6 MiB |
| `bflow-agent` | 0.6 | 0.2 | 19.2 MiB |
| `bflow-payer` (both runs) | 1.6 | 0.3 | 22.0 MiB |

Errors and saturation: the loopback device counted no errors or drops;
CPU pressure (some, avg10) was at most 1.39 and memory pressure 0.00 at
every snapshot; the host swapped in (up to 14,110 pages a second once,
none out) from its own load. The host's bonded uplink counted 0.40
received drops a second in every phase, before and after included, and
carried none of this run. The run's own processes used at most 3.4 % of
one core: nothing on its path was near saturation, and the decision times
above are set by the one-second feed poll and the 10 s periods, not by any
resource.

### 21.5 Deviations

| Deviation | Why, and what it means |
|---|---|
| Not paying = the payer process stopped | bflow-payer has no switch to withhold its commitments. Interrupting it stops them, and starting it on its state file resumes the channel; the seam test withholds in process instead |
| A paying sender was slowed and stopped | the leg roll gap (21.2), a bflow fault. The second, intended episode overlaps the next leg's freeze |
| One host, loopback | `bgw-pub -deliver` wrote straight to the router: no plane; one publisher, one router |
| A shared host | other tests and stamp mints ran at the same time (21.4) |

### 21.6 What it does not show

- A sender over the plane, or a router on another host from the payer.
- A payer that withholds while it stays connected (the in-process seam
  test, bflow `internal/seam`, does that on the synthetic chain).
- A leg roll without the gap; nor the refund path of a payee that vanishes.
- Any rate: the publisher offered 32 KB a second.

## 22. The site gateway's memory and send path, on loopback (2026-12-23)

`bgw-site` on one host, in network namespaces: two gateways of one network
and a host behind each, joined by veth pairs and bridges, with `iperf3`
between the hosts (`TestPerf` in `cmd/bgw-site`, run with `BGW_PERF=1`).
The chain is the tests' in-memory one; each home holds 40 to 110 sheets
of 1,023 stamps; `max_age` 0, as in section 20. It is loopback: no wire,
and the host is a 32-thread workstation shared with other work (two
virtual machines used about 1.6 cores, and its NVMe disk, the gateways'
writes included, was 28 to 60 % busy during the runs). Rates here are for comparing one change with the
last, not with section 20's lab hosts.

Each run is one TCP stream for 30 s. During it: a CPU profile of each
gateway for 10 s and an execution trace for 3 s (`-pprof`, a new
loopback-only flag); after it: a heap profile of each, and the resident
memory. "ga" sends the stream, "gb" receives it and sends the ACKs.

### 22.1 Why the resident memory grew

| Run of 30 s | 1 | 2 | 3 | 4 |
|---|---|---|---|---|
| ga resident memory, MiB, before the change | 39 to 59 | 71 | 78 | 92 |
| ga live heap at the last collection, before | 23.7 MiB | 30.2 | 33.8 | 42.1 |
| ga resident memory, MiB, after the change | 39 to 56 | 62 | 67 | 76 |
| ga live heap, after | 23.3 MiB | 26.9 | 27.4 | 31.7 |
| gb live heap, after | 26.5 MiB | 33.9 | 36.4 | 42.1 |

What grew in the heap from run 1 to run 4 (`go tool pprof -base`):

| Structure | Grows with | Bounded |
|---|---|---|
| The record of stamps used (`postage.Log`, a map in memory beside its file) | every stamp received: about 150 bytes each in memory (72 on disk); gb: 10 MB for 65,000 stamps | only by age: `max_age` 0 keeps every stamp. With a limit, stamps older than it are now forgotten at start (below); the headers file is read once, so within a run the tip and the window do not move |
| The sender's parsed sheets (`realtree.Stamps`) | every sheet the run spent: about 80 KB each, never let go | fixed: a sheet's parse is let go when its last stamp is handed out, so one is held |
| The link's sheets: the peer's, parsed, and its own, as proofs | each new sheet | already: 64 of each (`link.MaxSheets`) |
| The home's state file, read whole (each sheet's transaction as text) | the home's size | constant for a run |

- The resident memory is about twice the live heap: Go collects when the
  heap reaches twice what was live (GOGC 100), and freed pages go back
  to the system slowly. So a live heap that grows by 20 MB shows as about
  40 to 50 MiB of resident memory. There is no leak beyond the two rows
  above.
- Section 20's figures fit this, though they were not profiled: B1
  received about 150,000 stamps over the four runs (about 22 MB of record,
  about 45 MiB resident), spent about 100 sheets (about 8 MB of parses),
  and started at 57 MiB with section 18's record already read in.
- At 64 packets a batch (22.2) a megabyte takes an eighth of the stamps,
  so the record grows eight times slower.

### 22.2 The send path, one change at a time

| | Batch | Rate sent, Mbit/s | ga CPU, cores | ga send loop on CPU | ga send loop in `fsync` | gb read loop on CPU | gb CPU | Disk busy, writes a second | `out_queue_full` a run |
|---|---|---|---|---|---|---|---|---|---|
| Before (4 runs) | 8 | 41.0 to 44.9 | 0.83 to 0.90 | 0.51 to 0.53 | 44 to 48 % | 0.47 to 0.50 | 0.89 to 0.97 | 55 to 60 %, 373 to 474 | 66 to 89 |
| Change 1: `batch_packets` 64 (3 runs) | 64 | 276.9 to 290.2 | 1.05 to 1.11 | 0.54 to 0.57 | 35 to 40 % | 0.78 to 0.86 | 1.49 to 1.60 | 50 to 55 %, 336 to 400 | 72 to 210 |
| Change 2: the reservation written ahead (3 runs) | 64 | 311.0 to 321.1 | 1.20 to 1.23 | 0.61 to 0.64 | 1 to 2 % | 0.93 to 0.95 | 1.68 to 1.73 | 28 to 37 %, 187 to 285 | 403 to 1,569 |
| Change 2 alone (3 runs) | 8 | 79.4 to 81.4 | 1.53 to 1.56 | 0.92 to 0.94 | 1 to 2 % | 0.82 to 0.85 | 1.68 to 1.73 | 50 to 54 %, 335 to 365 | 179 to 509 |

USE, every run: no drop or error on any device of the four namespaces,
no softnet drop, run queue 5 to 13 of 32 threads, memory pressure 0.
CPU pressure (some, avg10) was 0.2 to 10.6 before, 0.7 to 4.5 during and
1.0 to 6.5 after; I/O pressure 0.7 to 12.8, 0.7 to 6.1 and 0.8 to 8.2:
the host's other work, larger before and after the runs than during
them. The only drops were the sending gateway's queue (`out_queue_full`):
equal to the stream's retransmissions in every run but the first of each
set, which had 15 retransmissions more.

- Before: the send loop was busy all the time, as in section 20.5: 0.52
  of a core on CPU and 46 % of its time in the reservation's `fsync`
  (this host's disk is slower than the lab's, where it was 11 to 14 %).
- Change 1 (configuration only): a stamp, a mint and a seal cost the same
  for 64 packets as for 8, so the rate rose 6.5 times with the send loop
  still busy. Every batch was full (63.6 packets a stamp).
- Change 2: `realtree.Stamps` writes the next reservation of 32 stamps in
  the background once 32 or fewer reserved ones are left, and hands out a
  stamp only once the reservation holding it is on disk; a caller waits
  for the disk only if it outruns the write. The `fsync` left the send
  loop (1 to 2 %). At 64 packets the rate rose 10 %, and the send loop
  then waited for packets a third of the time: the receiving gateway's
  read loop, at 0.93 to 0.95 of a core, is the limit. At 8 packets the
  rate nearly doubled, and the send loop is on CPU all the time, nearly
  nine tenths of it in the mint.
- A crash now loses up to 64 stamps where it lost up to 15 (a clean end
  gives them back); a stamp is still never used twice (`TestStampsAhead`
  checks the file on disk at every stamp handed out).

### 22.3 What was not changed, and why

| Option | Finding |
|---|---|
| Minting carriers ahead | not possible as such: a carrier signs its record, which holds the sealed packets, so it cannot exist before its batch. What does not depend on the batch is the key derivation: three of them a stamp (`DeriveChild`, 0.63 of the mint's 0.83 core at 8 packets), the same for every stamp of a sheet. Deriving once a sheet would cut the mint by about three quarters; it is a change to how the wallet signs, not tried here |
| More than one send loop for a peer | the records carry a sequence; minting in parallel needs the writes put back in order. At 64 packets the sender is no longer the limit |
| The receiving read loop | the next limit: one goroutine a link checks each stamp (`CheckOn`, 0.44 to 0.65 of a core after the changes; two signature checks by the script engine) and delivers the packets |
| The default `batch_packets` | left at 8: a larger default changes the stamps a megabyte and the packets one lost batch takes with it, which is a choice for the operator's table in site.md |

### 22.4 What it does not show

- A wire: the gateways and hosts share one kernel; nothing here was
  delayed or lost but by the sending gateway's own queue.
- More than one stream, or both directions at once.
- The lab hosts' figures after these changes: section 20 is the lab's,
  before them.

## 23. The virtual network between lab hosts (2026-12-24)

`bgw-site` at commit `1bfd08d`, on the three lab hosts of section 18, on
the lab chain, with the networks on records: two `bvpc-engine` overlay
hosts (bvpc v0.2.0) hold each network's network record, grants and route
records, and every gateway asks both. Six runs, each short: records and a
withdrawn grant, the sealed topic across a period rollover and a member
removed, two locators and probe cost, a shared gateway with one tenant past
its bound, peering through a border gateway, and two gateways at one site.
The runs took 17:15 to 18:31 UTC. What is kept is in
`bench/results/s6-lab/`, with host names and lab addresses replaced.

### 23.1 Setup

| Item | Value |
|---|---|
| Hosts | A1 and A2 at site "a", B1 at site "b"; each gateway runs both networks, blue and red, as in 18.1 |
| Records | network record (period 1 h, sealed topic), three grants (blue `2001:db8:a::/48` to A1 and A2, `2001:db8:b::/48` to B1; red `2001:db8:c::/48` and `2001:db8:d::/48`) and three route records a network, signed with `bvpc` and taken by both hosts; `records.every` 30 s (default). The network record names a group, and `members` is not set, so every key with a live grant is a member (23.8) |
| Attachments | the network's `tun` device only; the test programs run in the network's VRF on the gateway host |
| Topic | `plane.copies` to the other two gateways' shared `plane.deliver`: the lab's multicast plane was not used |
| Headers | a headers file of heights 26,000 to the tip, written before each start |
| Load | numbered datagrams of 1,000 bytes, each carrying its send time, at a fixed rate; receivers write every arrival |
| Measurement | a USE snapshot on each gateway host before, during and after each run that carried traffic (3 to 5 s windows), and the gateways' counters each run, per network |
| Stamps | 32 or 64 record stamps a home (`bvpc sheet mint`, paid from each home's own lab coin), and 3 more sheets of 1,023 for B1's blue home (156,038 lab sat from a lab wallet) |

### 23.2 Records (run 1)

A stream B1 to A1 (blue, 500 datagrams a second). The owner withdrew A1's
grant at the hosts; later granted it again.

| Event | Time after the owner's command |
|---|---|
| Last datagram at A1 | 11.2 s |
| B1's table without the link to A1 (read each second) | 14.6 s |
| B1's link to A1 back up after the grant again | 22.0 s |

- The stop is bound by `records.every` (30 s): no control topic was
  delivered here, so each gateway learned of the withdrawal at its next
  ask. With the plane delivering the control topic it would be the
  record's travel time.
- B1 counted 1,278 packets `out_no_path` in the moment between its own
  table swap and the route leaving its VRF; after that the sending host's
  kernel refused them itself (no route).
- A1's route record waited (`records_routes_waiting` 1) while its grant was
  withdrawn and came back with the grant: no route was published again.
- 26,887 packets took about 7,860 stamps at B1: 3.4 packets a stamp at
  500 a second, batches filled by `batch_wait` (5 ms).

### 23.3 The sealed topic (run 2)

**Period rollover under load.** The blue network record was given a
period of 2 minutes before the gateways started, so every topic key was
drawn for 2 minutes. B1 sent to group `ff15::97` at 10 a second for 390 s.

| Receiver | Received | Gaps | Largest interval between two arrivals (sent every 100 ms) |
|---|---|---|---|
| A1 | 3,900 of 3,900 | 0 | 131 ms |
| A2 | 3,900 of 3,900 | 0 | 130 ms |

B1 handed over 8 keys in the run (4 to each of A1 and A2), and each
receiving gateway dropped expired ones as they ended; no batch was refused
for want of a key.

**A period shortened while a key is in use.** In a first run the period
went from 1 h to 2 minutes while the gateways ran: in the 4 minutes of the
run no key was handed over, since a key keeps the length it was drawn with
(site.md, "The network record"). The new period holds from the next key.

**A member removed.** In that first run (10 a second for 240 s) the owner
withdrew A2's grant at 180 s.

| Receiver | Received | After the withdrawal |
|---|---|---|
| A1 | 2,400 of 2,400, no gap | unaffected |
| A2 | 2,083, numbers 0 to 2,082, no gap | last datagram 25.6 s after the owner's command; the next 317 refused `topic_refused_no_key` |

### 23.4 Locators and probes (run 3)

**Probe cost.** 602 s with nothing sent, default probe interval 30 s:

| Gateway | Links | Stamps spent | A day, each link end | Expected (site.md) |
|---|---|---|---|---|
| A1 blue, A1 red, A2 blue, A2 red | 1 | 19 to 20 | 2,727 to 2,870 | 2,880 |
| B1 blue, B1 red | 2 | 38 to 39 | 2,727 to 2,799 | 2,880 |

**Two locators, the one in use cut.** A1's blue route record named two
locators of equal priority and weight; the one B1's link used was cut by
dropping inbound TCP to it at A1's host.

| Case | Link ended by | Ended after the cut | Next stream | `failovers` |
|---|---|---|---|---|
| 3b: a stream of 20 a second | the 5 s write deadline (the TCP send queue filled), not silence | gap in arrivals 31.7 s, 633 datagrams lost | on the other locator, in the same gap | 0 |
| 3c: quiet, the stream before had itself died | silence (`links_dead`), 61.0 s after the last probe taken | | 4.8 s later, after `link.retry` | 0 |
| 3d: quiet, the stream had lived 114 s | silence, 61.2 s after the last probe taken while the path was open (one more was counted taken at 63.4 s and did not keep the link up) | 69.5 s | 6.1 s later, after `link.retry` | 0 |
| 3e: quiet, the stream had lived over 5 minutes | silence | 62.1 s | at once, in the same second | 1 |

- A dead path was noticed 61 to 62 s after the last sign of life at the
  default interval: site.md's 60 to 61 s, plus the one-second reading.
- The move "at once" happens only after a sound stream: 3c and 3d were the
  second death in a row (a stream that ends dead is not sound until it has
  lived 5 minutes), and waited `link.retry` as site.md says. 3e moved at
  once and counted `failovers`.
- A busy link that is cut ends at the write deadline before any probe
  interval passes, and that end is not counted in `failovers` or
  `links_dead`: only the log says why the stream ended.

### 23.5 A shared gateway (run 4)

Both tenants on every gateway. Red was held to `bounds.stamps_per_second`
50; blue had no bound. Blue sent A1 to B1 at 80 a second for 120 s; from
42.3 s to 87.3 s red sent A1 to B1 at 5,000 a second, past its bound.

| Blue, by send time | Received | Lost | Delay p50, p90, p99 (ms) |
|---|---|---|---|
| 0 to 42 s, blue alone | 3,363 | 0 | 8.96, 9.44, 9.81 |
| 42 to 87 s, red flooding | 3,600 | 0 | 8.04, 8.58, 8.95 |
| 87 to 120 s, after | 2,617 | 0 | 8.90, 9.40, 9.75 |

All 9,600 blue datagrams arrived. The delay is read across two hosts'
clocks: compare the windows, not the figures. It includes the 5 ms
`batch_wait` a lone datagram waits.

| Counter at A1, whole run | Blue | Red |
|---|---|---|
| `stamps_spent` | 9,603 | 2,431 (about 50 a second for 48 s) |
| `stamp_waits`, `stamp_wait_millis` | 0, 0 | 2,374, 42,836 |
| `out_queue_full` | 0 | 205,576 |
| `out_queued_max` | 0 | 1,024 (the bound) |
| delivered at B1 | 9,600 | 19,424 (8 a batch, 50 batches a second) |

- Red lost what its own bound refused, counted under red only; no blue
  saturation or error counter moved. One tenant did not starve the other
  (site.md, "A USE table for each tenant").
- A1's gateway process: 13 to 15 % of one core with blue alone, 22 to 23 %
  with red at its bound beside it. Busiest core under 7 %, run queue at
  most 2, no PSI, no device, softnet or TCP error on any host.
- The run sets no figure for the defaults: it shows the stamp bound holds
  a tenant to its rate and keeps the cost of the excess (one queue drop a
  packet) on that tenant.

### 23.6 Peering (run 5)

Blue and red peer through A1, a border in both (grant role border, both
keys named in both peering records). Blue imports `2001:db8:c::/48` and
exports `2001:db8:b::/48`; red imports blue's `2001:db8:b::/48` and exports
only `2001:db8:c:1::/64`. A1 published a route by peering for
`2001:db8:c:1::/64` in blue. B1 is a member of blue only and names red
under `records.peers` (23.8 says why).

| Case | Result | Counted |
|---|---|---|
| B1's site to red `c:1::10`, 10 a second for 60 s | 600 of 600 crossed and arrived | A1 blue `cross_out`, A1 red `cross_in` and `cross_delivered` |
| B1's site to red `c::10` (granted in red, not exported) | B1 holds no route for it: the sending host's kernel refused all 100 | nothing at a gateway |
| A1's own blue site to `c::10`, through a route put in A1's blue table by hand | 100 refused at the border: the source `2001:db8:a:1::10` is not in red's import list | `cross_source` 100 |
| The same, red's peering importing `2001:db8:a::/48` too | 100 refused at the border; 100 to `c:1::10` crossed | `cross_not_exported` 100 |
| Red's peering withdrawn under a crossing stream | last crossing datagram 17.5 s after the owner's command (bound by `records.every`) | the route by peering waits again (`records_routes_waiting`) |

### 23.7 Two gateways at one site (run 6)

B1 sent to group `ff15::97` at 50 a second for 60 s on the sealed topic;
A1 and A2, both of site "a", each delivered it. A receiver at each
gateway's device; joined as one receiver behind both would see them:

| | Received | Distinct | Gaps |
|---|---|---|---|
| A1 alone | 3,000 | 3,000 | 0 |
| A2 alone | 3,000 | 3,000 | 0 |
| Both | 6,000 | 3,000 | 0: every datagram twice |

The site's receiver sees each datagram from each gateway of the site and
never a gap, as site.md says. B1 spent 3,006 stamps (one a datagram at 50 a
second).

### 23.8 Findings

| Finding | Where |
|---|---|
| A gateway that is a member of both peered networks but not a border crosses its own site's packets for the peer's imported prefix itself, and refuses them (`cross_no_peering`, 600 of 600 at B1 in run 5a), where it would otherwise forward them to the border by the route by peering it holds. The rig was changed (B1 on blue only, with `records.peers`) to measure the crossing | `internal/site/site.go:2241` (`peerFor` before `forward`) |
| A busy link that is cut ends at the 5 s write deadline, before liveness: the move to another locator works, but `failovers` and `links_dead` stay 0 for it | run 3b |
| Pulling a home back from a lab host over the operator's copy put an older `bvpc.json` (its record stamp counter) in place; the next record was signed on a used stamp and both overlay hosts refused it (`stamp_fork`). The stamp counter was set right and the record issued again under the next sequence. A procedure matter, not the gateway's | `02b-setup.txt` |
| Members were not read from a borg group: the network record names a group no host holds, and `members` was not set. Removal was by grant withdrawal, which site.md says cuts a member off at the first of the two | run 2 |

### 23.9 USE

Every resource on the path, before, during and after; the full tables are
`bench/results/s6-lab/USE-tables.md`.

| Resource | Highest in any run |
|---|---|
| Gateway process CPU (one-second figure, 100 = one core) | 24 (run 1, 500 a second); 23 (run 4, red at its bound) |
| Busiest core, window average | 6.0 % |
| Run queue | 3 |
| PSI some avg10 (CPU, memory, I/O) | 0.00, 0.00, up to 0.41 |
| Memory available | at least 11,573 MiB |
| Device and LAN errors and drops | 0 |
| Softnet drops, TCP retransmissions | 0, 0 |
| Gateway TCP send queue | 8,845 bytes (run 4) |
| Disk busy | 11.2 % (run 6) |

Nothing on the hosts was saturated; the only saturation in any run was
red's own stamp bound and queue in run 4, which is what that run set out
to cause.

### 23.10 What it does not show

- The control topic delivered by the plane: the gateways learned of each
  record by asking the hosts every 30 s, so the stop and start times above
  are bound by that interval.
- A borg group read by the gateways (`members.hosts`), and so a removal by
  a new epoch.
- Rates: every stream here was 10 to 500 datagrams a second; sections 20
  and 22 measure rate.
- A wire between sites, or a site LAN behind its gateways.

## 24. Transit paid, in namespaces (2026-12-25)

Gateways a, b and c reach each other only through
the transit station t (`TestNetnsTransitPaid`, `BGW_NETNS=1`,
`BGW_BFLOW_BIN` naming bflow's `bflow-sim`, `bflow-station` and
`bflow-payer`), on one development host in network namespaces. Each
gateway pays t on a prepay `flow5-v1` channel of its own (period 5 s,
`lookahead_periods` 1, `max_unsettled_periods` 2, `lapse_action`
throttle, `delinquency_action` suspend), settled on bflow's synthetic lab
chain. t's bflow station reads t's link meter and serves the feed t's door
reads every 500 ms. Each payer reads t's tap too: a gateway does not meter
its hop links yet. bflow holds an escalated prepay stop until a new
commitment; t carries only the network each
neighbor's `networks` names and takes meter links only for verified
carriers.

| Phase | What happened |
|---|---|
| before | all three channels funded; 20 s of a to b (40 pings of 1,000 bytes a round) and b to c (5 a round) |
| a stops paying | a's payer is stopped; a keeps sending |
| slow | 44.7 s later a's channel lapsed (its prepaid headroom, three periods of spend, ran out): `throttled` in the feed, t's door slowed a (151 carriers over its bucket, `transit_refused_slow`) |
| stop | 55.9 s after the payer stopped, two periods in lapse, the bflow station escalated a's channel to `dropped`: t refused a both ways (52 in the run, `transit_refused_unfunded`); no ping from a to b or from c to a crossed |
| quiet | 20 s with a quiet: its spend estimate decayed, and a stayed `dropped` |
| pays again | a's payer restarted from its state file and committed above the best held at the stop (above the best held at the stop): `funded` 16.6 s later, and a crossed again |
| the others | b to c and c to b crossed throughout (38 of 40 or better in each check); b and c stayed funded and settled their legs on the lab chain (SPV verified to depth 1) |
| the meter | at the end the leaves of t's tap held 3,007 carriers and 4,443,520 bytes in and the same out, equal to `transit_metered_in`, `transit_metered_in_bytes` and their `out` pair |

USE at t (32 cores; CPU from `/proc/<pid>/stat`, deltas over each phase).
The host was otherwise quiet (load average 3 to 6.5 on 32 cores); t was
not short of CPU.

| Resource | Before (45 s to the slow) | Slow (11 s) | Stopped and quiet (27 s) | Paying again (20 s) |
|---|---|---|---|---|
| CPU, `bgw-site` t | 12.6% of one core | 4.1% | 2.5% | 0.8% |
| CPU, `bflow-station` | 1.6% | 2.0% | 1.7% | 3.0% |
| CPU saturation | load average 3 to 6.5 on 32 cores; t's involuntary switches flat at 15 | same | same | same |
| Memory, `bgw-site` t | 28.9 to 34.1 MB resident | 33.7 MB | 34.2 MB | 35.0 MB |
| NIC t `up0` | about 100 KB/s each way; 0 errors, 0 drops | 0, 0 | 0, 0 | 0, 0 |
| TCP at t | Recv-Q and Send-Q 0; 2 retransmitted segments in the run (4 host-wide at the end), 0 listen or backlog drops | same | same | same |
| Station queues | `transit_queue_full` 0, `transit_send_errors` 0, `transit_refused_network` 0, `transit_refused_unmetered` 0 | 0 | 0 | 0 |

Nothing was saturated; the door and the meter add no measurable cost at
these rates. Not measured: rate (sections 20 and 22 do), a gateway's own
meter of its hop links, lab hosts.

Findings:

- A neighbor's channel pays for both ways, so what a sends to b is billed
  to b as well as a. b's payer must keep its headroom over what others send
  it.
- Before bflow held an escalated stop, a stop did not hold: a's gate went back to
  `funded` 7 s after the stop with no payment, its spend estimate decayed
  (the first run of this section). bflow now holds an escalated stop until
  a commitment above the one held at the escalation.
- The test's ping checks count requests answered by a deadline, not what
  `ping -c` alone reports (R374). With `-c` alone, once one reply has come
  ping exits twice the largest round trip so far after its last request,
  whatever `-W` says. On a loaded host the last replies came later than
  that, and runs failed with 37 of 40 while every gateway counter showed
  each packet delivered. The test also stops its processes before it
  removes its fixture directory: it removed it first, and a gateway still
  writing there failed a passing run.

## 25. The cost of a batch at a transit station, against a direct link (2026-12-25)

The measurement that forwarding with proof (#78) left. Gateways a and b on one underlay bridge, on one development host in
network namespaces (`TestNetnsTransitCost`, `BGW_NETNS=1 BGW_COST=1`;
`BGW_COST_RATE`, `BGW_COST_SECONDS`, `BGW_COST_SIZE` set the load,
`BGW_MEASURE_OUT` keeps the tables). The same load twice: first over a
link of their own (route locators name each other), then with routes that
name only via locators, through the transit station t. Each phase has
homes of its own, so both start with the same stamps. The load is 5,000
pings of 1,000 bytes from a's host to b's, asked at 500 a second; ping sent
them at 133 a second (direct) and 120 (transit), 0% loss in both. CPU is
each `bgw-site` process's user and system time from `/proc/<pid>/stat`,
divided by the batches carried both ways in the window: `link_forwarded`
at a and b on the direct link, `transit_forwarded` at t.

| Phase | Batches, both ways | a, CPU a batch | b, CPU a batch | t, CPU a batch | All, CPU a batch | Round trip, mean |
|---|---|---|---|---|---|---|
| direct | 6,768 | 1.17 ms | 1.13 ms | none | 2.30 ms | 14.1 ms |
| through t | 8,066 | 2.15 ms | 2.11 ms | 2.93 ms | 7.19 ms | 25.5 ms |

Two earlier runs of the same test gave the same shape (direct 1.16 and
1.14 ms an end; through t 2.19 and 2.15 ms an end, 2.90 ms at t).

USE (32 cores; before and after are 5 s quiet windows around the load):

| Phase | Resource | Before | During | After |
|---|---|---|---|---|
| direct | CPU, `bgw-site` a; b | 0.2%; 0.2% of one core | 21.1%; 20.3% | 0.1%; 0.1% |
| direct | CPU, host: all cores; busiest core | 6.5%; 15.7% | 8.6%; 14.6% | 7.1%; 15.7% |
| direct | CPU saturation: load average (1 min); involuntary switches of a and b | 2.93; 0, 0 | 2.72; 0, 0 | 2.66; 0, 0 |
| direct | Memory, resident a; b | 31.6; 32.2 MB | 30.2; 31.0 MB | 30.2; 30.9 MB |
| direct | NIC `up0`, every namespace: errors; drops | 0; 0 | 0; 0 | 0; 0 |
| direct | TCP: retransmitted segments; listen drops | 0; 0 | 0; 0 | 0; 0 |
| direct | Queues, a and b: `out_queue_full`, `in_queue_full`, `stamp_waits`, `check_waits` (totals for the whole phase, from each gateway's last stats line) | 0 | | |
| through t | CPU, `bgw-site` a; b; t | 0.4%; 0.2%; 0.0% | 41.7%; 40.8%; 56.7% | 0.1%; 0.3%; 0.1% |
| through t | CPU, host: all cores; busiest core | 7.8%; 20.0% | 12.6%; 19.5% | 8.0%; 20.7% |
| through t | CPU saturation: load average (1 min); involuntary switches of a, b, t | 2.55; 0, 0, 0 | 4.87; 0, 0, 0 | 4.35; 0, 0, 0 |
| through t | Memory, resident a; b; t | 31.0; 34.5; 24.4 MB | 37.2; 36.9; 43.4 MB | 37.3; 36.9; 43.4 MB |
| through t | NIC `up0`, every namespace: errors; drops | 0; 0 | 0; 0 | 0; 0 |
| through t | TCP: retransmitted segments; listen drops | 0; 0 | 16; 0 | 0; 0 |
| through t | Queues at t: `transit_queue_full`, `transit_send_errors`, `hop_send_errs`; at a and b as above (totals for the whole phase, from the last stats lines) | 0 | | |

Nothing was saturated: no process was switched out involuntarily, no
queue filled, no NIC counted an error or a drop, and the busiest core
stayed near 20%. The limit of the load was ping's own sending rate, not
the gateways. Through t the round trip rose from 14.1 to 25.5 ms on
the mean, one more hop with its check each way.

Findings:

- A batch costs t 2.9 ms of CPU, 2.5 times what one end of a direct link
  pays (1.15 ms). t checks the hop carrier below it and the origin's stamp
  and signature, then signs a hop carrier of its own on a stamp of its
  own.
- Each end pays about twice as much on the transit path as on a direct
  link (2.1 against 1.15 ms): the sender makes the origin's carrier and a
  hop carrier, on two stamps (a spent about two stamps a batch), and the
  receiver checks both.
- All told a batch through one station costs 3.1 times a direct one (7.2
  against 2.3 ms), and two stamps more. At 2.9 ms a batch, one core of a
  station forwards about 340 batches a second; whether its work spreads
  over more cores was not measured.
- t held 19 MB more while it carried (two hop links, 17 sheets kept).
- The 16 TCP retransmissions through t, against none direct, were on the
  namespaces' veth bridge with no loss configured; not followed up.

Not measured: lab hosts, rates above what ping sends (section 20's tools
reach them), batches of more than one or two packets (the load filled a
batch with 1.2 packets on the mean), a station with more neighbors.

## 26. A link on a narrow path, and under added delay, in namespaces (2026-12-30)

Two gateways in network namespaces on one development host, their underlay
path through two routers: 1500, then a link between the routers, then
1500 (`TestNetnsPathMTU`, `TestNetnsLinkDelay` in
`cmd/bgw-site/path_netns_test.go`, `BGW_NETNS=1`). The lab QC of
2026-12-29 found both effects; this section reproduces and explains them.
Output: `bench/results/path-netns/`.

### 26.1 A path that drops "packet too big"

The routers' link at 1280, and both routers drop the ICMPv6 "packet too
big" they would send. A 1,400-byte ping with "don't fragment" does not
cross and the sender learns nothing; a 1,000-byte one does.

| Build | `link.mss` | Link | What the opening end's socket held | Log |
|---|---|---|---|---|
| main `cde7734` | (none) | none in 40 s | | `link ... ended: EOF`, `use of closed network connection` |
| this change | 0 (none) | none; the try ended at 10.3 s | 1 of 22,848 bytes acknowledged, 11 segments unacknowledged, 5 retransmitted, segments of 1,428, path MTU 1500 | `link_opening_stalled` 1, and the line that names the path |
| this change | 1220 (the default) | up 0.4 s after the start; pings of 1,200 bytes cross | segments of 1,208 (1,220 less 12 of timestamps) | |
| this change, `net.ipv4.tcp_mtu_probing` 1 at both gateways | 0 (none) | none in 60 s | the answering end received the peer's opening in segments of 1,024 after its timeouts, then its own answer met the same timeouts, past the 10 s the opening end waits | `link_opening_stalled` |

A plain TCP echo of 50 KB across the same path with probing on took 12.8 s.
Files: `bench/results/path-netns/pmtu-main.txt`,
`bench/results/path-netns/pmtu-fix.txt`,
`bench/results/path-netns/pmtu-probing.txt` (the probing row comes from a
phase added to the test for this record only).

What the clamp costs, with nothing narrow on the path: 2,000 datagrams of
1,000 bytes a second for 10 s, two runs each, in alternating order
(`bench/results/path-netns/clamp-cost.txt`):

| `link.mss` | Segments | Received | Delay p50 / p99 ms | CPU, a and b, ticks |
|---|---|---|---|---|
| 0 | 1,428 | 20,000 of 20,000, twice | 4.1 / 12.1; 4.1 / 10.8 | 367, 306; 368, 314 |
| 1220 | 1,208 | 20,000 of 20,000, twice | 4.1 / 20.8; 4.2 / 13.0 | 368, 313; 372, 318 |

The same work within 1 % of CPU. The p99 moves more between runs of one
setting than between the settings.

### 26.2 Stalls under added delay

A netem delay on the routers' link, each way, applied under a link that
formed without it, then 10 datagrams of 1,000 bytes a second for 30 s from
a's host to b's, as in the lab's step 4.

| Build, sheets | Delay each way | p50 / p99 / max ms | Largest gap | A change of sheet in the stream |
|---|---|---|---|---|
| main, 1,000 stamps | 0 | 7.3 / 12.4 / 30.5 | 0.12 s | no |
| main, 1,000 stamps | 20 ms | 27.3 / 29.9 / 112.4 | 0.19 s | no |
| main, 1,000 stamps | 80 ms | 87.3 / 90.1 / 147.2 | 0.14 s | no |
| main, 1,000 stamps | 200 ms | 207.4 / 442.1 / 640.3 | 0.53 s | yes, at 9.7 s |
| this change, 1,023 | 20 ms | 27.3 / 38.3 / 137.9 | 0.21 s | yes, placed |
| this change, 1,023 | 80 ms | 87.3 / 244.1 / 442.4 | 0.46 s | yes, placed |
| this change, 1,023 | 200 ms | 207.3 / 439.2 / 637.7 | 0.53 s | yes, placed |
| this change, 100 | 20 ms | 27.2 / 38.3 / 41.3 | 0.11 s | yes, every 10 s |
| this change, 100 | 200 ms | 207.3 / 223.6 / 306.4 | 0.20 s | yes, every 10 s |

Nothing was lost in any run. The stall comes with a change of sheet, and
its size with the sheet's:

- A gateway sends each sheet it spends from to the peer once a stream,
  just before the first carrier on it (`internal/link/link.go`, `mint`).
  For 1,023 stamps that is about 48 KB: the link socket's send queue went
  from about 6 KB to 52 to 56 KB at the change in every run with such
  sheets, and to 7 to 11 KB with sheets of 100.
- The link carried a trickle, so its congestion window was 20 to 24
  segments (24 to 34 KB). The sheet took two round trips and more to go
  through, and the batches written after it waited behind it: at 200 ms
  each way the send queue stayed over 40 KB for about 0.4 s, and four
  datagrams arrived 640, 541, 442 and 343 ms after they were sent.
- No segment was retransmitted during the stall (`retrans` stayed at 0
  in flight, 2 in all); the window, not loss, set the pace.
- A smaller, separate wait: the first segments after the delay is added
  wait for the retransmission timer, which was set for a round trip of
  under a millisecond (one timeout, two segments sent again, about 0.4 s
  into each run at 200 ms). That is TCP meeting a path whose delay just
  changed, and the 306 ms of the runs with small sheets.

The lab's step 4 fits this. Its gaps came in the 20 ms and 200 ms runs and
not in the 80 ms one. Gateway b1 spent about 600 stamps in each 30 s
stream (the unicast and topic streams); from its `stamps_left` before each
run (15,843, 15,138 and 14,437) the gaps, at 25.1 s and 6.0 s, fall where
about 15,340 and 14,317 were left: 1,023 apart, one sheet, and the 80 ms
run holds no such point. That is an inference from counters; the lab's TCP
state was not sampled, and its gap at 20 ms (0.45 s) is longer than here
(0.21 s) for a reason not found.

What would remove it is a change to the link's frames: a sheet sent ahead
of need in pieces between batches, so no batch waits behind more than one
piece. That is a wire change and is not made here. Until then the wait is
bounded by a sheet's size against the path's round trip, once a sheet; a
smaller sheet (`bgw-pub chain mint -outputs`) makes it smaller.

USE for the 200 ms run with sheets of 1,023
(`bench/results/path-netns/use-delay200.txt`,
`bench/results/path-netns/delay-use-run.txt`); 32 cores:

| Resource | Utilization | Saturation | Errors |
|---|---|---|---|
| CPU, host | load 3.4 to 3.9 | PSI some avg10 0.33 to 0.54 | |
| CPU, `bgw-site` a; b | 52; 49 ticks over about 38 s (under 2 % of a core) | | |
| Memory | | PSI 0 | |
| netem qdiscs, both routers | | backlog at most 2 packets; 0 overlimits | 0 dropped |
| Link TCP, gateway a | congestion window 20 segments at the change of sheet (1 to 74 over the run) | send queue 56 KB at the change of sheet, 35 KB of it not yet sent | 2 segments retransmitted, 1 timeout, both at the delay step |

The one saturated resource is the link socket's send queue, for the time
the sheet takes to go through.

Not measured: lab hosts (this lane does not touch them), IPv4 paths.

