# bgateway

[![CI](https://github.com/lightwebinc/bgateway/actions/workflows/ci.yml/badge.svg)](https://github.com/lightwebinc/bgateway/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/lightwebinc/bgateway)](https://github.com/lightwebinc/bgateway/releases)
[![Go version](https://img.shields.io/github/go-mod/go-version/lightwebinc/bgateway)](go.mod)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

> [!WARNING]
> **Experimental software: research prototype.** bgateway builds on [bstack](https://github.com/lightwebinc/bstack) and [BSV Layered Multicast](https://github.com/lightwebinc/bsv-multicast). It is published to be built on and improved. Interfaces, formats and behavior may change rapidly between releases; pin an exact version.

> [!NOTE]
> **Restarted 2026-12-21.** After a deferral from 2026-10-10 this prototype is under active work again, as the data path of the BEEF over IP program. What it does not do yet is listed under Status.

bgateway is a research prototype that carries **IP packets in batches inside
unmined BSV carrier transactions, delivered over the BEEF object plane.** A
publisher batches raw IP packets, signs one carrier per batch that spends one
output of a mined funding tree, and publishes it once; the plane fans it out
to every subscribed router. A router checks each batch with SPV (once per
tree) and one ECDSA signature, applies its policy, strips the BEEF and emits
the inner packets.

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

## Install

| | |
| --- | --- |
| Go | `go install github.com/lightwebinc/bgateway/cmd/bgw-router@latest` (and likewise `bgw-pub`, `bgw-link`, `bgw-sink`, `bgw-dissect`, `bgw-bench`, `bgw-bca-mainnet`; Go 1.27.2 or later) |
| Binary | [Releases](https://github.com/lightwebinc/bgateway/releases): `bgateway_<version>_<os>_<arch>.tar.gz` for Linux and macOS, amd64 and arm64, each with all seven commands, `LICENSE`, `NOTICE`, `LICENSE-THIRD-PARTY` and this README, plus `SHA256SUMS` |
| Container | `docker run --rm ghcr.io/lightwebinc/bgateway:<version> bgw-router -h` (every command under `/usr/local/bin`; [configuration](docs/configuration.md#the-container-image)) |
| Source | `make test`, then `go build -o bin/ ./cmd/...` |

## Quick start: a publisher, a plane stand-in and a verifying sink

Everything runs on one host over loopback, on a synthetic lab chain built in
process: no node, no coin, no network.

```sh
BGW=$(go env GOPATH)/bin                    # or wherever the binaries are
cd "$(mktemp -d)"
$BGW/bgw-sink -addr '[::1]:9171' -verify spv-anyroot -count 125 -log recv.log & SINK=$!
$BGW/bgw-sink relay -listen '[::1]:8725' -to '[::1]:9171' & RELAY=$!
$BGW/bgw-pub -addr '[::1]:8725' -batch-packets 8 -batch-wait 20ms -count 1000 -log send.log
wait $SINK                                  # the sink exits after 125 batches
$BGW/bgw-sink report -send send.log -recv recv.log
kill $RELAY
```

The report includes `delivered and verified 125; lost or refused 0`. The
publisher sent 1,000 packets as 125 signed carriers (one Atomic BEEF batch
carrying the funding tree, 124 BEEF V2 batches naming it by txid), and the
sink verified every one. [docs/examples.md](docs/examples.md) continues with
the router, its policy, parking and tree fetch, certified sources, the bflow
seam, and a live ping and web page carried both ways.

## Commands

| Command | What it is |
| --- | --- |
| `bgw-router` | The router: BRC-149 delivery records in, verified inner packets out (TUN, UDP or discard), with policy B, parking, tree fetch, certified sources and the bflow seams |
| `bgw-pub` | The measurement publisher: synthetic, pcap or TUN packets, batched and minted from a lab funding tree (or, with `-chain-home`, a tree mined on a regtest chain you run), written to a plane ingress; can serve its own trees. `bgw-pub chain` mints and keeps those regtest trees and exports the router's headers |
| `bgw-sink` | The measurement sink on a consumer's BEEF lane (optionally verifying and parking); `report` joins the send and receive logs, `relay` stands in for the plane on one host |
| `bgw-dissect` | A lane capture taken apart layer by layer: outer TCP/IP, BRC-149 records, BEEF, the carrier transaction, the batch record, the inner packets |
| `bgw-bench` | The router end to end on one host, publisher process to router over loopback, swept over backends, batch shapes and core counts |
| `bgw-link` | One end of a unicast link between two gateways: IP packets in sealed batches, each on a stamp the other end checks from headers with bcommon's postage verifier. Needs no fabric. Lab only |
| `bgw-bca-mainnet` | A Bitcoin-Certified Address under the paper's mainnet work rule, on a synthetic chain ground to real difficulty 1 |

## Documentation

| If you want to | Read |
| --- | --- |
| Understand the components, the data flow, the verify pipeline, parking, policy, emit and certified addresses | [docs/architecture.md](docs/architecture.md) |
| Look up a flag of any command, the policy document, the headers file, the flow descriptor, the container image or a metric | [docs/configuration.md](docs/configuration.md) |
| Copy a working command (loopback runs, the router, parking, certified sources, regtest trees, the bflow seam, a live ping) | [docs/examples.md](docs/examples.md) |
| See what was measured: router CPU on one host, the plane under load, BCA under the mainnet rule, regtest funding trees | [docs/measurements.md](docs/measurements.md) |
| Connect the router to bflow's pay-per-flow channel | [docs/bflow-seam.md](docs/bflow-seam.md) |
| Run a sealed link between two gateways, and what the record version 2 is | [docs/link.md](docs/link.md) |
| Read the Bitcoin-Certified Address construction and its lab relaxation | [internal/bca/README.md](internal/bca/README.md) |

## Supported networks

bgateway runs on two kinds of chain, and on neither mainnet nor testnet:

- **The synthetic lab chain**, built in process (`internal/lab`): `bgw-pub`,
  `bgw-sink`, `bgw-bench` and `bgw-bca-mainnet` mint their funding trees on
  it. Its headers are known to no node, so a router reading those trees runs
  with `-trust-any-root`: SPV cost is paid, trust is not anchored.
- **A regtest chain you run** (a Teranode regtest node with its JSON-RPC and
  asset API, and an arcade or the node's `sendrawtransaction`): `bgw-pub
  chain` mints bgateway's funding trees on it and `bgw-pub -chain-home`
  spends them, into a router that trusts exactly that chain's exported
  headers. The home's coin pool is funded by `bgw-pub chain fund`: from a
  wallet on that chain (`-from-wallet`), or by mining (coinbase: only on a
  regtest chain you run (development and tests)). Its address is the
  testnet and regtest form and a mainnet form is refused; a wallet is asked
  to pay only when the node is a regtest chain and the wallet and the header
  source both hold the node's own block.

The router itself reads whatever headers its `-headers` file names, and
`bca.Mainnet` is the paper's work rule, but no tool here mints a funding tree
on mainnet or testnet.

## Status

This is a research prototype. What it demonstrates:

- The router core: a tree check once per funding tree, a spent set, one
  ECDSA verification per batch, strip-and-emit with NPTv6, policy B, and
  the Bitcoin-Certified Address check, with measured costs on one host.
- Parking and tree fetch: a txid-only batch whose tree has not arrived is
  verified (its signature included) and parked, and the tree is fetched
  through a bounded queue with bounded retries.
- Over a private BSV Layered Multicast test fabric: lossless delivery at up
  to 1 % injected loss in one region and across two regions (with 70 ms of
  simulated distance added, 1 % loss cost 0.6 % of batches to reassembly
  timeouts), and parking that removed every `tree_miss` refusal in the
  measured run.
- A certified address verified under the paper's exact mainnet work rule on
  a synthetic difficulty-1 chain, and bgateway's own funding trees minted on
  a regtest-difficulty chain, verified by a router trusting only that
  chain's headers, with a spoofed inner source refused.
- The bflow seam over loopback: a usage tap of `bgw-v1` leaves and a
  `funded` policy rule that reads bflow's funded-state feed.

What it does not: any mainnet or testnet use, a geographic cross-region run
(the measured regions are virtual machines on one host), the router's own
parking over a real plane (the sink's was measured), BEEF-through
forwarding, and flow descriptors fetched as committed records (they are
local JSON files). Nothing is frozen: the tags and protocol come from
bcommon's registry and stay provisional until first committed on chain, and
every record, carrier and descriptor bgateway writes may change before then.

bgateway builds on [bcommon](https://github.com/lightwebinc/bcommon) v0.62.0
for what the overlay applications share, with go-sdk pinned at exactly
v1.7.11 ([docs/architecture.md](docs/architecture.md#what-comes-from-bcommon)).

## License

Apache-2.0 (see `LICENSE`). Third-party dependencies and the attribution
their licenses require are in `NOTICE`; every linked module's license text
is in `LICENSE-THIRD-PARTY` (generated by `make licenses-update`; release
tarballs and the image carry all three). go-sdk is under the Apache
License 2.0 from v1.7.5, and bgateway builds on v1.7.11; `NOTICE` carries
the attribution notices that requires. The certified-address construction may be subject to
third-party patent rights; this software grants none. Check before any
production use. There is no license check in this software and no call
home.
