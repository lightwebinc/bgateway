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
publisher batches raw IP packets, signs one carrier per batch on one stamp
of a mined sheet, and publishes it once; the plane fans it out to every
subscribed router. A router checks each batch from headers (the sheet once,
the stamp once ever), applies its policy, strips the BEEF and emits the
inner packets.

![IP packets batched by a publisher, carried once over the BEEF object plane, then checked and emitted by each router](docs/figures/ip-over-beef.svg)

```text
   publish (up)
   IP packets ─▶ batcher ─▶ carrier (one unmined tx per batch, on one stamp
                            of a mined sheet)
              ─▶ BRC-149 submission record ══▶ plane ingress

   deliver (down)
   plane ══push══▶ bgw-router
       delivery record ─▶ check ─▶ policy B ─▶ rewrite ─▶ emit ─▶ TUN or UDP
                          │  the sheet once, the stamp used once,
                          │  the record of stamps used kept on disk
                          └─ sheet miss ─▶ park ◀── sheet fetch (GET /tree/<txid>)
       usage tap ──▶ bflow meter          bflow funded-state feed ──▶ policy B
```

## Install

| | |
| --- | --- |
| Go | `go install github.com/lightwebinc/bgateway/cmd/bgw-router@latest` (and likewise `bgw-pub`, `bgw-link`, `bgw-dissect`, `bgw-bench`; Go 1.27.2 or later) |
| Binary | [Releases](https://github.com/lightwebinc/bgateway/releases): `bgateway_<version>_<os>_<arch>.tar.gz` for Linux and macOS, amd64 and arm64, each with all five commands, `LICENSE`, `NOTICE`, `LICENSE-THIRD-PARTY` and this README, plus `SHA256SUMS` |
| Container | `docker run --rm ghcr.io/lightwebinc/bgateway:<version> bgw-router -h` (every command under `/usr/local/bin`; [configuration](docs/configuration.md#the-container-image)) |
| Source | `make test`, then `go build -o bin/ ./cmd/...` |

## Quick start

With no node, `bgw-bench` runs the whole path on one host: it mints a
sheet on a synthetic chain in process, publishes batches on its stamps
over loopback, and checks, polices and discards them in the router stage.

```sh
BGW=$(go env GOPATH)/bin                    # or wherever the binaries are
$BGW/bgw-bench -duration 2s -warmup 1s -runs 1 -cpus 1 -shapes 16x1280 -backends default
```

A publisher into a router needs a sheet mined on a regtest chain you run
(a Teranode regtest node):

```sh
$BGW/bgw-pub chain init -home $LABHOME
$BGW/bgw-pub chain fund -home $LABHOME -rpc $RPC -asset $ASSET -blocks 101
$BGW/bgw-pub chain mint -home $LABHOME -asset $ASSET -settle arcade:$ARCADE -outputs 1023
$BGW/bgw-pub chain headers -asset $ASSET -from $FROM -out headers.txt
$BGW/bgw-router -policy policy.json -headers headers.txt -stamps-log stamps.log -listen '[::1]:8740' &
$BGW/bgw-pub -chain-home $LABHOME -deliver -addr '[::1]:8740' -count 1000
```

[docs/examples.md](docs/examples.md) has each step with its policy, and
continues with parking and sheet fetch, certified sources, the bflow seam,
and a live ping and web page carried both ways.

## Commands

| Command | What it is |
| --- | --- |
| `bgw-router` | The router: BRC-149 delivery records in, checked inner packets out (TUN, UDP or discard), with policy B, parking, sheet fetch, certified sources and the bflow seams |
| `bgw-pub` | The publisher: synthetic, pcap or TUN packets, batched, each batch on a stamp of a sheet mined on a regtest chain you run, written to a plane ingress; can serve its own sheets. `bgw-pub chain` funds the home, mints and keeps the sheets, registers certified addresses and exports the router's headers |
| `bgw-link` | One end of a unicast link between two gateways: IP packets in sealed batches, each on a stamp the other end checks from headers with bcommon's postage verifier. Needs no fabric. Lab only |
| `bgw-site` | A site gateway: one routing domain per network, TUN and VLAN attachments, routes from the network owner's signed file, sealed links to the gateways that hold a route and the topic for the rest. Lab only |
| `bgw-dissect` | A lane capture taken apart layer by layer: outer TCP/IP, BRC-149 records, BEEF, the carrier transaction, the batch record, the inner packets |
| `bgw-bench` | The router end to end on one host, publisher process to router over loopback, swept over backends, batch shapes and core counts |

## Documentation

| If you want to | Read |
| --- | --- |
| Understand the components, the data flow, the check, parking, policy, emit and certified addresses | [docs/architecture.md](docs/architecture.md) |
| Look up a flag of any command, the policy document, the headers file, the container image or a metric | [docs/configuration.md](docs/configuration.md) |
| Copy a working command (a home and a sheet, publisher to router, parking, certified sources, the bflow seam, a live ping) | [docs/examples.md](docs/examples.md) |
| See what was measured | [docs/measurements.md](docs/measurements.md) |
| Connect the router to bflow's pay-per-flow channel | [docs/bflow-seam.md](docs/bflow-seam.md) |
| Run a sealed link between two gateways | [docs/link.md](docs/link.md) |
| Join a site to a network, or two networks with the same prefix | [docs/site.md](docs/site.md) |

## Supported networks

bgateway runs on neither mainnet nor testnet:

- **A regtest chain you run** (a Teranode regtest node with its JSON-RPC and
  asset API, and an arcade or the node's `sendrawtransaction`): `bgw-pub
  chain` mints bgateway's sheets on it, and `bgw-pub -chain-home` and
  `bgw-link` spend their stamps, into a router that trusts exactly that
  chain's exported headers. The home's coin pool is funded by `bgw-pub
  chain fund`: from a wallet on that chain (`-from-wallet`), or by mining
  (coinbase: only on a regtest chain you run (development and tests)). Its
  address is the testnet and regtest form and a mainnet form is refused; a
  wallet is asked to pay only when the node is a regtest chain and the
  wallet and the header source both hold the node's own block.
- **The synthetic lab chain**, built in process (`internal/lab`):
  `bgw-bench` and the tests mint their sheets on it. Its headers are known
  to no node.

The router itself reads whatever headers its `-headers` file names, but no
tool here mints a sheet on mainnet or testnet.

## Status

This is a research prototype. What it demonstrates:

- The router core: a sheet checked once, each stamp used once and
  recorded on disk, strip-and-emit with NPTv6, policy B, and certified
  inner sources from the publishers' certificates.
- Parking and sheet fetch: a batch whose sheet has not arrived is parked,
  bounded, while the sheet is fetched with bounded retries.
- A unicast link between two gateways with sealed batches.
- A site gateway: two networks with the same prefixes between three lab
  hosts, on sealed links and on the plane's topic, with two gateways at one
  site ([docs/measurements.md](docs/measurements.md), section 18), and a
  steady 62 to 69 Mbit/s a link, bound by the sending gateway's per-peer
  send loop (section 20).
- The bflow seam over loopback: a usage tap of `bgw-v1` leaves and a
  `funded` policy rule that reads bflow's funded-state feed.

What it does not: any mainnet or testnet use, BEEF-through forwarding, and
pruning of the record of stamps used. Nothing is frozen: the tags and
protocol come from bcommon's registry and stay provisional until first
committed on chain, and every record and carrier bgateway writes may
change before then.

bgateway builds on [bcommon](https://github.com/lightwebinc/bcommon) v0.68.0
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
