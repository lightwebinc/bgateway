# bgateway

bgateway is research track R1 of the overlay application portfolio. It
carries IP packets in batches inside unmined BSV carrier transactions,
delivered over the BEEF object plane. A router checks each batch with SPV
and one ECDSA signature, then strips the BEEF and emits the inner packets.

This repository is local only and unpublished. It has no remote. The design
is in the operations repository at `docs/apps/bgateway/` (`design.md`,
`decisions.md`).

## Status

R1 (research track, beside the epics) has run locally only, on one shared
host, loopback only:

- Done here: the measurement harness (`bgw-pub`, `bgw-sink`, the loopback
  relay and the report join), the router core in Go (tree check once per
  tree, spent set, one ECDSA verification per batch, strip-and-emit with
  NPTv6), policy B, the Bitcoin-Certified Address check under the lab work
  rule, the R1.0 router measurements (`docs/measurements.md`) and the R1.1
  procedure rehearsed over loopback (`docs/r1.1-runbook.md`).
- Built after R1.1: the fix for its `tree_miss` finding
  (`docs/measurements.md` section 11.2): the router parks txid-only batches
  for their tree and fetches missed trees; `bgw-pub` serves its trees and
  can repeat them; `bgw-sink` parks the same way. The sink's parking is
  measured on devnet (section 11.3: `tree_miss` refusals fell from 1,093 to
  0); the router's is not yet.
- R1.4, the pay-per-flow binding to bflow (proof of concept), is done over
  loopback: the router's usage tap of `bgw-v1` leaves and its `funded`
  policy rule, which reads bflow's funded-state feed
  ([docs/bflow-seam.md](docs/bflow-seam.md)). A batch the router releases
  from the park passes the same policy, `funded` rule, usage tap and emit
  as a batch verified directly.
- Done on devnet (owner-approved, 2026-09-28 and 29): the R1.1 run, same
  region and cross fabric, lossless to 1 % injected loss, and the tree_miss
  fix re-run ([docs/measurements.md](docs/measurements.md) section 11).
  Not yet measured on devnet: the router's own parking and tree fetch (the
  sink's parking was).
- Done in the lab: BCA under the paper's exact mainnet work rule, on a
  synthetic chain whose block carries real difficulty-1 work
  (`cmd/bgw-bca-mainnet`, [docs/measurements.md](docs/measurements.md)
  section 12). Devnet-mined trees pass only `bca.Lab` (regtest-level
  difficulty).
- Waits on the owner: a geographic cross-region run (the lab's regions are
  virtual machines on one host).
- Waits on E1 (bcommon): re-basing onto bcommon v0.1.0 when it is tagged
  (this repository builds on go-sdk v1.5.2 directly until then), and the
  library's tag and protocol registry replacing the provisional `gw` tags
  and protocol names in `internal/tags`.

## Documents

- [docs/measurements.md](docs/measurements.md): the R1.0 router
  measurements on one host, against the design's sections 6.1 and 6.2.
- [docs/r1.1-runbook.md](docs/r1.1-runbook.md): the R1.1 devnet run (plane
  latency and the repair tail), for the owner to approve. Devnet runs are an
  owner stop point.
- [docs/bflow-seam.md](docs/bflow-seam.md): the usage tap and the funded
  rule, the two HTTP/JSON seams to bflow (R1.4).
- [internal/bca/README.md](internal/bca/README.md): Bitcoin-Certified
  Addresses, the lab relaxation of the work rule, and the patent note.

## Checks

Every target runs with `GOWORK=off` (the Makefile sets it, with
`GOPROXY=off` and `GOFLAGS=-mod=mod`: the module cache is warm and nothing is
fetched).

```sh
make test         # go test ./...
make test-race    # go test -race ./...
make test-bdk     # the native secp256k1 backend (cgo, -tags bdk)
make fuzz         # every Fuzz target, FUZZTIME each (default 30s): make fuzz FUZZTIME=5m
make bench        # every benchmark once, default settings
make vet
make all          # vet, then test
make bench-quick  # bench/run.sh -quick
bench/run.sh -quick   # the recorded run, quick mode (-benchtime 1s -count 3) into bench/out/quick
bench/run.sh          # the recorded run, full mode (-benchtime 2s -count 5), about 2 hours
```

`bench/summarize.py DIR` turns a run's raw output into `DIR/summary.md`.
`bench/run.sh` writes into `bench/out/` (gitignored scratch); the recorded
runs the documents cite, and the drivers of the two runs made outside
`bench/run.sh` (`bench/router-driver.sh`, `bench/trusted-driver.sh`), are
tracked in `bench/results/` and `bench/`.
The golden record vector is regenerated with
`GOWORK=off go test ./internal/record -run TestGolden -update`.

**Provisional tags.** The PushDrop tags and the BRC-42/43 protocol names in
`internal/tags` are placeholders until the bcommon tag and protocol registry
assigns them (boundary decision D10; bgateway uses `gw` because the design's
`bg` collides with borg). Nothing in this repository is frozen: every
record, carrier and descriptor it writes may change when the registry rules.

## Router bounds

Every structure a delivery stream can make `bgw-router` hold is bounded by a
flag (`bgw-router -h` lists them all). The metering and pending-tree bounds:

| Flag | Default | What it bounds |
| --- | --- | --- |
| `-meter-publishers` | 64 | Publishers metered under their own label; the rest are `other` (0 = all `other`, at most 1024) |
| `-max-pending` | 1024 | Pending trees: BUMP and derivation verified, no signed carrier yet (at most 1048576) |
| `-max-pending-bytes` | 16 MiB (16777216) | Estimated bytes the pending trees hold; a larger tree is never held pending (at most 1 GiB) |
| `-max-pending-per-publisher` | 8 | Pending trees of one publisher (at most `-max-pending`); past it, its own least recently used goes |
| `-park-max-age` | 2s | How long a txid-only batch waits for its tree before it is refused as `tree_unknown` (at most 1m) |
| `-park-max` | 4096 | Batches parked at once (at most 1048576); past a park bound a batch is refused as `park_full` (unknown claims hold at most a quarter and evict only each other) |
| `-park-max-bytes` | 32 MiB (33554432) | Bytes the parked batches hold (at most 1 GiB) |
| `-park-max-per-publisher` | 1024 | Parked batches of one claimed publisher (at most `-park-max`) |
| `-park-max-per-tree` | 256 | Parked batches waiting for one tree (at most `-park-max`) |
| `-tree-fetch-timeout` | 1s | One tree fetch on a miss, response included (at most 1m) |

A pending or park bound of 0 takes the default; a negative bound, or one
above its cap, is refused. On a tree miss the router asks the `-flows`
descriptors' trees, then `GET <-tree-fetch-url>/tree/<txid>` (off by
default; response bounded by `-limit`, one request per txid, misses
remembered, a rate per known publisher, one shared rate for unknown
claims, a global rate, retried after a backoff while the batches wait).
A claim is known when the allow list or a flow descriptor names it or
the router holds a verified tree of it. A slot that passes to a heavier
publisher folds the lighter one's counts into `other`, so a sum over any metered family never
goes down. The held-tree cache (`-max-trees`, at most 1048576, and
`-max-trees-per-publisher`) and the stream limits
(`-max-conns`, `-idle-timeout`, `-record-timeout`, `-max-inflight`) are
listed by `-h` with their defaults.

## Package map

| Package | What |
| --- | --- |
| `internal/tags` | Provisional PushDrop tags and the BRC-42/43 protocol triple |
| `internal/record` | The batch record: a deterministic CBOR codec with a parse guard (`Decode`, and `DecodeTrusted` for a caller already holding the verified publisher key) |
| `internal/lab` | A synthetic chain for tests: header store, Merkle proofs, ground headers (to a few zero bits or, on every core, a real nBits target), keys |
| `internal/carrier` | The funding tree, the non-final batch carrier, and their BEEF and BRC-149 encodings |
| `internal/backends` | Signature verifiers for go-sdk: default, decred, and native BDK (`-tags bdk`) |
| `internal/verify` | The router's verification pipeline: object bound, BEEF decode, tree check once per tree, spent set, the one input signature; the park for txid-only batches whose tree is not known yet |
| `internal/treesource` | Tree sources for a miss: the flow descriptors' trees, and an HTTP fetch of Atomic BEEF by txid |
| `internal/policy` | The policy record schema, read as policy B on the router (publishers, topics, inner sources and destinations, rates, rewrites, age policy) |
| `internal/policy/packet` | Bounded header parse of one raw inner IPv4 or IPv6 packet, and test packet builders |
| `internal/emit` | Strip-and-emit (TUN or UDP) with NPTv6 and hop-limit rewrite; BEEF-through is an interface only |
| `internal/bca` | Bitcoin-Certified Addresses and the router's cached, rate-limited checker |
| `internal/flowdesc` | The flow descriptor: publisher key, topic, funding trees and BCA parameters |
| `internal/pubsink` | The R1 measurement harness: batcher, lab publisher, sink, loopback relay and the send and receive log join |
| `internal/docscheck` | Tests only: every `bench/` file the documents cite exists and is not gitignored |
| `cmd/bgw-router` | The router: delivery records in, verified inner packets out |
| `cmd/bgw-pub` | The measurement publisher (BRC-149 submissions to a plane ingress); `-tree-listen` serves its trees at `/tree/<txid>`, `-tree-every N` repeats the tree every Nth batch (default 0: first batch only) |
| `cmd/bgw-sink` | The measurement sink on a consumer's BEEF lane (`-verify` parks txid-only batches up to `-park-max-age`); `report` joins the logs, `relay` stands in for the plane |
| `cmd/bgw-bench` | The router end to end on one host (publisher process to router over loopback) |
| `cmd/bgw-bca-mainnet` | BCA under the paper's mainnet work rule on a lab chain ground to real difficulty 1 |

## Scripts

- `scripts/devnet-r1.1.sh`: prints the R1.1 devnet procedure (default),
  builds the binaries, rehearses the whole procedure over loopback, and runs
  one step on one host only with `R1_OWNER_APPROVED=yes`.
- `scripts/collect-repair.sh`: the plane's NACK and repair counters for a
  run window from the Prometheus HTTP API; print-only unless
  `R1_OWNER_APPROVED=yes`.
