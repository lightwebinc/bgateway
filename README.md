# bgateway

[![CI](https://github.com/lightwebinc/bgateway/actions/workflows/ci.yml/badge.svg)](https://github.com/lightwebinc/bgateway/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/lightwebinc/bgateway)](https://github.com/lightwebinc/bgateway/releases)
[![Go Reference](https://pkg.go.dev/badge/github.com/lightwebinc/bgateway.svg)](https://pkg.go.dev/github.com/lightwebinc/bgateway)
[![Go version](https://img.shields.io/github/go-mod/go-version/lightwebinc/bgateway)](go.mod)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

**IP packets carried in BSV transactions that prove themselves.** A gateway
puts IP packets in batches, each batch in one unmined carrier transaction on
a stamp of a mined sheet. Whoever receives a batch checks it from block
headers before a packet leaves.

> [!WARNING]
> **Experimental software.** bgateway is a research prototype, published to
> be built on and improved. Nothing in this repository is frozen: every record, carrier and file may change before it is first
> committed on chain. Sheets of stamps are minted only on a regtest chain
> you run; the benchmark and the tests use a synthetic chain built in
> process. It has been run on lab hosts on a lab regtest chain, through a
> private test fabric, and in network namespaces on one host. It has
> carried no packet on mainnet or testnet. One command is made for a real
> chain: `bgw-pub register`, which has a BRC-100 wallet pay a station's
> certified-address registration.

![IP packets batched by a publisher, carried once over the BEEF object plane, then checked and emitted by each router](docs/figures/ip-over-beef.svg)

The figure shows the one-to-many path. `bgw-site`, the site gateway, is
both ends in one process: it sends to a network's topic and checks what
arrives from it, and it sends a known destination straight to the gateway
that holds its route, over a sealed link.

## Why bgateway

| What you get | How bgateway does it |
| --- | --- |
| Batches that prove themselves | A sheet is checked once against block headers. Each stamp is used once, and the record of stamps used is kept on disk |
| One publish, every router | A carrier is published once to a topic; the BEEF object plane delivers it to every router that asked for the topic |
| Packets only the two ends read | A link between two gateways is sealed with one-time keys. A network's topic is sealed under a key only its members hold |
| Names and addresses that are owned | A network is named by a provable topic and its /48 is derived from the name. A source can be held to an address its sender certified in a mined registration |
| Routes only the owner allowed | The network's owner signs a grant for each member. A source outside its sender's grant is refused at both doors |
| Many networks on one gateway | One Linux VRF for each network, so two networks may use the same prefixes on one host |
| Peering between networks | Each owner signs what it accepts from the other and what it opens to it. A border gateway holds each packet that crosses to those lists |
| Transit that is trusted with nothing it could read | A transit station checks the origin's carrier and the last hop's and sends the batch on. It holds no key of the end-to-end link |
| Carriage that can be paid for | The router, the site gateway and the transit station meter what they carried. The router and the station read from bflow which senders are funded, and slow or stop the rest |

## How it works

1. A home mints a sheet: one mined transaction whose outputs are stamps, at
   most 1,023 of them.
2. A sender puts up to 256 IP packets in a batch record and signs one
   carrier for it that spends one stamp. The carrier is never mined.
3. The carrier travels one of two ways: as BEEF, once, to a topic of the
   BEEF object plane, which fans it out; or on a stream between two
   gateways, directly or through a transit station.
4. The receiver checks the sheet against its own headers, the signature,
   and that the stamp was not used before. It then applies its policy or
   the network's grants, and writes the packets out.

The parts, the check step by step and what is trusted:
[docs/architecture.md](docs/architecture.md).

## What is built

| Piece | What | Where |
| --- | --- | --- |
| `bgw-router` | The router: BRC-149 delivery records in, checked packets out to a TUN device or UDP, with policy, parking, sheet fetch, certified sources and the bflow seams | `cmd/bgw-router`, [docs/architecture.md](docs/architecture.md) |
| `bgw-pub` | The publisher: made, pcap or TUN packets, batched and written to a plane ingress. `bgw-pub chain` keeps the home (`init`, `fund`, `mint`, `register`, `cert`, `topic`, `prove`, `status`, `headers`). `bgw-pub register` pays a registration from a BRC-100 wallet | `cmd/bgw-pub`, [docs/configuration.md](docs/configuration.md#bgw-pub) |
| `bgw-link` | One end of a unicast link between two gateways: sealed batches on stamps, no fabric | `cmd/bgw-link`, [docs/link.md](docs/link.md) |
| `bgw-site` | The site gateway: a VRF for each network, TUN and 802.1Q attachments, grants and routes from a signed file or from records, links, the sealed topic, peering, an Internet border. With a `transit` block it is a transit station. `bgw-site grants` signs, shows and verifies a static file | `cmd/bgw-site`, [docs/site.md](docs/site.md) |
| `bgw-dissect` | A capture of a BEEF lane taken apart layer by layer; it checks nothing | `cmd/bgw-dissect` |
| `bgw-bench` | The publisher and the router end to end on one host, on a synthetic chain | `cmd/bgw-bench` |
| Batch record | The record `gwr` version 2, the one record of the fabric path and the link; version 1 is removed | `internal/record`, `internal/tags` |
| Stamps and carriers | The stamp profile, the sheet's layout, the BEEF and BRC-149 framing | `internal/stamp`, `internal/carrier` |
| Fabric path | Making and checking batches on a topic, the park for a batch whose sheet is not held yet, the sheet fetch, the publisher's side | `internal/fabric`, `internal/park`, `internal/treesource`, `internal/pubsink` |
| Policy and emit | The router's policy document, the inner packet parse, rewrite (NPTv6, DSCP, hop limit) and emit | `internal/policy`, `internal/emit`, `internal/pktinfo` |
| Link and sealing | The link's frames, offers and keys, and the TCP settings of its stream; sealing suite 1 (between two gateways) and suite 2 (the topic) | `internal/link`, `internal/linksock`, `internal/seal`, [docs/topic-sealing.md](docs/topic-sealing.md) |
| Site gateway | The static file, records read from overlay hosts and the control topic, members, the forwarding table, attachments, one network at a gateway | `internal/grants`, `internal/records`, `internal/members`, `internal/fwd`, `internal/attach`, `internal/site` |
| Transit | Hop links and the transit station | `internal/transit`, [docs/site.md](docs/site.md#transit) |
| Headers and interest | The gateway's own headers, from a file or the header daemon on the host; signed topic interest (BRC-223) | `internal/chain`, `internal/announce` |
| Certificates and stamps used | Certificates held past their first check and checked again each minute; the record of stamps used and its pruning | `internal/certspend`, `internal/stampslog` |
| Link meter | What each link carried, both ways, as bflow `flow5-v1` leaves on loopback | `internal/flowtap`, [docs/bflow-seam.md](docs/bflow-seam.md) |
| The home | Wallet, coin pool, sheets, registration and stamp reservations on a regtest chain you run | `internal/realtree` |
| ECDSA backends | go-sdk's default, decred, and the BSV node's native library (`-tags bdk`, cgo) | `internal/backends` |
| Test support | A synthetic chain, a node and an arcade in process, certificates for tests, a check that cited benchmark files exist | `internal/lab`, `internal/fakenode`, `internal/bcatest`, `internal/docscheck` |

A grant and a route record in the static file have the same form as the
single records [bvpc](https://github.com/lightwebinc/bvpc) publishes
(`gwg` and `gwo` version 1,
[BRC-288](https://github.com/lightwebinc/bsv-internet/blob/main/docs/brc-288-virtual-networks.md)
section 3), and every record a gateway reads goes through bvpc's own check
(`vrec.CheckCarrier`), the one an overlay host runs.

## What it runs with

| Part | What |
| --- | --- |
| A regtest chain you run | a Teranode regtest node with its JSON-RPC and asset API, and an arcade or the node's `sendrawtransaction`, to fund a home and mint its sheets |
| Block headers | a headers file (`bgw-pub chain headers` writes one), or for `bgw-site` the header daemon on the same host |
| The BEEF object plane | [BSV Layered Multicast](https://github.com/lightwebinc/bsv-multicast), for the one-to-many path. A link needs no fabric |
| [bcommon](https://github.com/lightwebinc/bcommon) v0.69.0 | postage, carriers, certified addresses, provable topics, the home's wallet; go-sdk is pinned at v1.7.11 |
| [bvpc](https://github.com/lightwebinc/bvpc) v0.10.3 | the records, their check, the lookup client and the evidence check, for a network on records; its overlay hosts hold the records |
| [borg](https://github.com/lightwebinc/borg) v0.17.0 | reading the group that says who is a member of a network |
| [shard-common](https://github.com/lightwebinc/shard-common) v0.34.0 | the topic interest client |
| [bflow](https://github.com/lightwebinc/bflow) | optional: payment by channel. Nothing is imported from it; the seam is HTTP and JSON on loopback |
| Linux | `bgw-site` makes devices, VRFs and routes with `ip`; TUN devices are Linux only |

## Build and try

```sh
make test                                             # go test ./...
GOWORK=off CGO_ENABLED=0 go build -o bin/ ./cmd/...   # the six commands
bin/bgw-bench -duration 2s -warmup 1s -runs 1 -cpus 1 -shapes 16x1280 -backends default
```

`bgw-bench` needs no node: it mints a sheet on a synthetic chain, publishes
batches over loopback, and checks and discards them. Go 1.27.2 or later.

Everything else needs a home and a sheet on a regtest chain you run.
[docs/examples.md](docs/examples.md) has each step: a home and a sheet,
publisher to router, parking, certified sources, the bflow seam, a live
ping and web page, and a site gateway.

## Documentation

| If you want to | Read |
| --- | --- |
| Understand the parts, the check, parking, policy, emit, certified addresses and the home | [docs/architecture.md](docs/architecture.md) |
| Look up a flag of any command, the policy document, the headers file, the container image or a metric | [docs/configuration.md](docs/configuration.md) |
| Copy a working command | [docs/examples.md](docs/examples.md) |
| Run a sealed link between two gateways, with a provable name and certified sources | [docs/link.md](docs/link.md) |
| Join a site to a network: tenants, attachments, routes, records, members, peering, transit, the Internet border, every counter and limit | [docs/site.md](docs/site.md) |
| Read how a network's topic is sealed | [docs/topic-sealing.md](docs/topic-sealing.md) |
| Connect the router, a site gateway or a transit station to bflow | [docs/bflow-seam.md](docs/bflow-seam.md) |
| See what was measured, with the host's state for each run | [docs/measurements.md](docs/measurements.md) |
| See what changed in each release | [docs/release-notes.md](docs/release-notes.md) |

## Test

```sh
make test-race
make test-bdk                 # the native secp256k1 backend (cgo)
make fuzz                     # every fuzz target, 30 s each
make bench-quick              # the recorded benchmark run, quick mode
make licenses                 # LICENSE-THIRD-PARTY matches what is linked
make docker-build docker-smoke
```

The namespace tests of `cmd/bgw-site` run real routing tables, TUN devices
and VLAN sub-interfaces in network namespaces of their own, and only with
`BGW_NETNS=1`. CI runs `TestNetns`, `TestNetnsRecords`, `TestNetnsTransit`,
`TestNetnsPathMTU` and `TestNetnsTransitPaid` (with bflow v0.11.0 built from
source). The others skip, even with `BGW_NETNS=1`, until what they need is
given, and so does `TestNetnsTransitPaid` outside CI:

| Test | What it covers | It also needs |
|---|---|---|
| `TestNetnsInternet` | the Internet border: FRR, origin validation, revoked evidence | `BGW_INTERNET=1`; `BGW_BVPC_DIR`, a bvpc checkout (v0.9.0 or later: the protocol id `ip gateway`); FRR in `/usr/lib/frr` (or `FRR_LIB`); Routinator and rpki-client on `PATH`; python3 with cryptography; rsync; subordinate IDs for `unshare --map-auto` |
| `TestNetnsTransitPaid` | paid transit: a lapsed payer slowed, then stopped | `BGW_BFLOW_BIN`, a directory with `bflow-sim`, `bflow-station` and `bflow-payer` (tested with bflow v0.11.0) |
| `TestNetnsTransitCost` | the CPU cost of a batch, direct and through a station | `BGW_COST=1` |
| `TestNetnsLinkDelay` | a link measured under added delay | `BGW_DELAY=1` |

The recorded runs the documents cite are kept in `bench/results/`.

## Not built

BEEF-through forwarding at the router. The site gateway carries IPv6 only. [docs/link.md](docs/link.md#limits-today)
and [docs/site.md](docs/site.md#limits-today) list the limits of today.

## License

Apache 2.0; see [LICENSE](LICENSE). Third-party attributions are in
[NOTICE](NOTICE) and every linked module's license text in
[LICENSE-THIRD-PARTY](LICENSE-THIRD-PARTY) (`make licenses-update` writes
it). The certified-address construction may be subject to third-party
patent rights; this software grants none.
