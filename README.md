# bgateway

> Research track R1 of the overlay application portfolio. The design is in the
> operations repository at `docs/apps/bgateway/` (`design.md`, `decisions.md`).

bgateway carries **IP packets in batches inside unmined BSV carrier
transactions, delivered over the BEEF object plane.** A publisher batches raw
IP packets, signs one carrier per batch that spends one output of a mined
funding tree, and publishes it once; the plane fans it out to every
subscribed router. A router checks each batch with SPV (once per tree) and
one ECDSA signature, applies its policy, strips the BEEF and emits the inner
packets.

```text
   publish (up)
   IP packets ─▶ batcher ─▶ carrier (one unmined tx per batch, spending one
                            output of a mined funding tree)
              ─▶ BRC-149 submission record ══▶ plane ingress

   deliver (down)
   plane ══push══▶ bgw-router
       delivery record ─▶ verify ─▶ policy B ─▶ rewrite ─▶ emit ─▶ TUN or UDP
                          │  tree BUMP once per tree, spent set,
                          │  ONE input signature per batch
                          └─ tree miss ─▶ park ◀── tree source
                                                      (flow descriptors, GET /tree/<txid>)
       usage tap ──▶ bflow meter          bflow funded-state feed ──▶ policy B
```

## Quick start

```sh
export GOWORK=off GOPROXY=off GOFLAGS=-mod=mod   # workspace off, nothing fetched
make test
CGO_ENABLED=0 go build -o bin/ ./cmd/...    # every command into bin/ (gitignored)
BGW=$PWD/bin; cd "$(mktemp -d)"             # the logs land in a scratch directory

# A publisher, a loopback stand-in for the plane, and a verifying sink.
$BGW/bgw-sink -addr '[::1]:9171' -verify spv-anyroot -count 125 -log recv.log & SINK=$!
$BGW/bgw-sink relay -listen '[::1]:8725' -to '[::1]:9171' & RELAY=$!
$BGW/bgw-pub -addr '[::1]:8725' -batch-packets 8 -batch-wait 20ms -count 1000 -log send.log
wait $SINK                                  # the sink exits after 125 batches
$BGW/bgw-sink report -send send.log -recv recv.log
kill $RELAY
```

The container image is built and smoke-tested locally with
`make docker-build docker-smoke`; nothing pushes it.

The Makefile exports the same three settings. [docs/examples.md](docs/examples.md)
walks through every command on loopback, with the output each one gives.

## Commands

| Command | What it is |
| --- | --- |
| `bgw-router` | The router: BRC-149 delivery records in, verified inner packets out (TUN, UDP or discard), with policy B, parking, tree fetch, certified sources and the bflow seams |
| `bgw-pub` | The measurement publisher: synthetic or pcap packets, batched and minted from a lab funding tree (or, `-chain-home`, a tree mined on a real lab node's chain), written to a plane ingress; can serve its own trees. `bgw-pub chain` funds, mints and keeps those real-chain trees and exports the router's headers |
| `bgw-sink` | The measurement sink on a consumer's BEEF lane (optionally verifying and parking); `report` joins the send and receive logs, `relay` stands in for the plane on one host |
| `bgw-dissect` | A lane capture taken apart layer by layer: outer TCP/IP, BRC-149 records, BEEF, the carrier transaction, the batch record, the inner packets |
| `bgw-bench` | The router end to end on one host, publisher process to router over loopback, swept over backends, batch shapes and core counts |
| `bgw-bca-mainnet` | A Bitcoin-Certified Address under the paper's mainnet work rule, on a lab chain ground to real difficulty 1 |

## Documentation

- [Architecture](docs/architecture.md): the components, the data flow from publisher to router, the verify pipeline, parking and tree sources, policy, emit, certified addresses, the bflow seam, and the package map
- [Configuration](docs/configuration.md): every flag of every command with defaults and bounds, the policy document, the headers file, the flow descriptor, and the metrics
- [Examples](docs/examples.md): runnable loopback walkthroughs (including a live ping and web page both ways, and the same over a real plane with `scripts/lab-ping.sh`), and the container
- [Measurements](docs/measurements.md): the R1.0 router measurements on one host, against the design's sections 6.1 and 6.2, and the R1.1 plane runs
- [R1.1 runbook](docs/r1.1-runbook.md): the R1.1 devnet run (plane latency and the repair tail); devnet runs are an owner stop point
- [The bflow seam](docs/bflow-seam.md): the usage tap and the funded rule, the two HTTP/JSON seams to bflow (R1.4)
- [internal/bca/README.md](internal/bca/README.md): Bitcoin-Certified Addresses, the lab relaxation of the work rule, and the patent note

## Status

This repository is private and unpublished. R1 (research track, beside the
epics) has run locally, on one shared host over loopback, and on devnet:

- Done here: the measurement harness (`bgw-pub`, `bgw-sink`, the loopback
  relay and the report join), the router core in Go (tree check once per
  tree, spent set, one ECDSA verification per batch, strip-and-emit with
  NPTv6), policy B, the Bitcoin-Certified Address check under the lab work
  rule, the R1.0 router measurements ([docs/measurements.md](docs/measurements.md))
  and the R1.1 procedure rehearsed over loopback ([docs/r1.1-runbook.md](docs/r1.1-runbook.md)).
- Built after R1.1: the fix for its `tree_miss` finding
  ([docs/measurements.md](docs/measurements.md) section 11.2): the router
  checks txid-only batches (their signature included) and parks them for
  their tree, and fetches missed trees through a bounded queue with bounded
  retries; `bgw-pub`
  serves its trees and can repeat them; `bgw-sink` parks the same way. The
  sink's parking is measured on devnet (section 11.3: `tree_miss` refusals
  fell from 1,093 to 0); the router's is not yet.
- R1.4, the pay-per-flow binding to bflow (proof of concept), is done over
  loopback: the router's usage tap of `bgw-v1` leaves and its `funded`
  policy rule, which reads bflow's funded-state feed
  ([docs/bflow-seam.md](docs/bflow-seam.md)). A batch the router releases
  from the park passes the same policy, `funded` rule, usage tap and emit as
  a batch verified directly.
- Done on devnet (owner-approved, 2026-09-28 and 29): the R1.1 run, same
  region and cross fabric, lossless to 1 % injected loss, and the tree_miss
  fix re-run ([docs/measurements.md](docs/measurements.md) section 11).
  Not yet measured on devnet: the router's own parking and tree fetch (the
  sink's parking was).
- Done on the same fabrics, 2026-09-29: cross region with simulated
  distance (70 ms each way on the inter-fabric tunnel), lossless when clean
  and every parked batch verified ([docs/measurements.md](docs/measurements.md)
  section 11.4).
- Done in the lab: BCA under the paper's exact mainnet work rule, on a
  synthetic chain whose block carries real difficulty-1 work
  (`cmd/bgw-bca-mainnet`, [docs/measurements.md](docs/measurements.md)
  section 12). Devnet-mined trees pass only `bca.Lab` (regtest-level
  difficulty).
- Done on devnet (owner ruling G8, 2026-09-29): real funding trees.
  `bgw-pub chain` funded a lab home with one mined coinbase and minted two of
  bgateway's own funding trees on devnet's chain (the fee through bcommon's
  `producer.Payer`, settled through arcade, proven); `bgw-pub -chain-home`
  spent them into a router trusting only exported devnet headers, under the
  lab rule at 1 bit (what devnet's regtest-level headers support): 310 of
  310 batches verified against the real trees, BUMPs and headers, 2,400
  certified inner sources forwarded, and a spoofed source refused
  ([docs/measurements.md](docs/measurements.md) section 13).
- Waits on the owner: a geographic cross-region run (the lab's regions are
  virtual machines on one host).
- Re-based onto bcommon v0.1.0 (E1): the reader-side flow key derivation,
  the carrier's lock time and sequence, the record's canonical CBOR, the
  BUMP guard and the RFC 6962 node hash come from the library, with every
  wire format byte-identical; go-sdk stays pinned at exactly v1.5.2
  ([docs/architecture.md](docs/architecture.md), "What comes from
  bcommon"). The library's registry assigns bgateway the `gw` tags and the
  `[1, "bgateway"]` protocol it already used, provisional until they are
  first committed on chain. Nothing here is frozen: every record, carrier
  and descriptor it writes may change before then (the devnet trees of
  section 13 are on a lab chain, not a commitment). Now on bcommon v0.2.0,
  whose `producer` package pays the real-chain trees' fees; the lab home's
  funding key id `fund` is not in the registry yet.

## Licence

Apache-2.0 (see `LICENSE`). Third-party dependencies and the attribution their
licences require are in `NOTICE`, and every linked module's licence text is in
`LICENSE-THIRD-PARTY` (generated by `make licences-update`; the image carries
all three). The certified-address construction is patented by nChain; see the
patent note in [internal/bca/README.md](internal/bca/README.md). There is no
licence check in this software and no call home.
