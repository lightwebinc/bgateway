# Architecture

A publisher, the BEEF object plane, and routers. The publisher batches IP
packets into unmined carrier transactions and publishes each one once; the
plane delivers it to every router whose consumer elected the topic; each
router verifies the batch and emits its inner packets. Nothing here holds
state of record: every structure a router keeps is a bounded cache that a
restart empties.

bgateway is a research prototype. It runs on a synthetic lab chain built in
process and on a regtest chain you run; it has no mainnet or testnet path
([Supported networks](#supported-networks)).

## Components

| Command | Role | Package |
| --- | --- | --- |
| `bgw-router` | The router: reads BRC-149 delivery records from a TCP listener or a file, verifies, applies policy B, rewrites and emits; serves Prometheus text, the bflow usage tap, and reads bflow's funded-state feed | `cmd/bgw-router` over `internal/verify`, `internal/policy`, `internal/emit`, `internal/treesource`, `internal/bca`, `internal/flowdesc` |
| `bgw-pub` | The measurement publisher: synthetic IPv6/UDP, pcap or TUN packets, batched under the batch window, one carrier per batch from a lab funding tree or (`-chain-home`) a tree minted on a regtest chain you run, written as BRC-149 submission records to a plane ingress; optionally serves its own trees over HTTP. `bgw-pub chain` funds (coinbase: only on a regtest chain you run (development and tests)), mints and keeps the regtest trees and exports the headers a router trusts | `internal/pubsink` (publisher, batcher, packet sources, tree store), `internal/realtree` (the regtest home) |
| `bgw-sink` | The measurement sink on a consumer's BEEF lane: stamps arrivals, optionally verifies (`spv-anyroot`) and parks, writes one receive log line per batch. `bgw-sink report` joins a send log and a receive log; `bgw-sink relay` is a loopback stand-in for the plane | `internal/pubsink` (sink, relay, report) |
| `bgw-dissect` | A capture of a consumer's BEEF lane taken apart layer by layer: outer TCP/IP, the BRC-149 records, the BEEF, the carrier transaction, the batch record and the inner packets; it decodes and verifies nothing | `cmd/bgw-dissect` over `internal/carrier`, `internal/record` |
| `bgw-bench` | The router end to end on one host: a publisher process writing delivery records over loopback into a router stage, swept over ECDSA backends, batch shapes and core counts | `cmd/bgw-bench` |
| `bgw-link` | One end of a unicast link: sealed batches of IP packets on version 2 stamps, checked from headers ([link.md](link.md)) | `internal/link`, `internal/record`, `internal/seal`, `internal/stamp`, `internal/realtree` |
| `bgw-bca-mainnet` | A Bitcoin-Certified Address verified under the paper's exact mainnet work rule, on a lab chain whose block is ground to real difficulty 1 | `internal/bca`, `internal/lab` |

`bgw-pub`, `bgw-sink` and `bgw-bench` are measurement tools on a synthetic
lab chain (`internal/lab`): their funding trees carry real Merkle paths to
ground headers that no node knows, so a receiver can measure SPV cost but
cannot anchor trust in them. `bgw-pub -chain-home` is the exception: its
trees are mined on a regtest chain you run, so a router can trust exactly
that chain's headers ([Real-chain trees](#real-chain-trees-regtest)).
`bgw-router` is the product the research is about.

## Supported networks

| Chain | Used by | Trust |
| --- | --- | --- |
| The synthetic lab chain, in process (`internal/lab`) | `bgw-pub`, `bgw-sink`, `bgw-bench`, `bgw-bca-mainnet`, the tests | none anchored: a router reading these trees runs with `-trust-any-root` |
| A regtest chain you run (a Teranode regtest node, its JSON-RPC and asset API, an arcade or `sendrawtransaction`) | `bgw-pub chain`, `bgw-pub -chain-home` | the router trusts exactly the headers `bgw-pub chain headers` exports |
| Mainnet, testnet | nothing | not supported |

The regtest home is funded by `bgw-pub chain fund`: by a wallet on that
chain (`-from-wallet`, asked to pay only when the node is a regtest chain
and wallet and header source both hold the node's own block), or by mining
coinbase (coinbase: only on a regtest chain you run (development and
tests)), to a testnet and regtest address; a mainnet-encoded address is
refused. The router reads whatever headers
its `-headers` file names and implements the paper's mainnet work rule
(`bca.Mainnet`), but no tool here mints a funding tree on a public network.

## The two transactions

**The funding tree** is mined. It has M outputs locked to the publisher's
flow key under the funding tag, plus one BCA registration output (the
identity hash, the modifier root and the subnet prefix a certified address
is derived under). The flow key is derived from the publisher's identity key
under BRC-42/43 with the counterparty "anyone", so a router derives the lock
key from the identity key alone.

**The batch carrier** is never mined. Input 0 spends one tree output with
nSequence 0 under an nLockTime of 2100-01-01, so it is non-final and cannot
be mined before then; the fee is zero; output 0 is a PushDrop holding the
batch record. The input's signature is SIGHASH_ALL|FORKID, which covers output 0
and so the record: the record carries no signature of its own. SPV still
verifies a carrier through its proven tree wherever the check has no
finality rule: the router's pipeline checks the tree's BUMP and the input
signature itself (`internal/verify`), and bcommon's `verify.Check` (the
overlay plane's SPV) leaves finality out; go-sdk's `spv.Verify` refuses a
non-final transaction from v1.7.2 whenever its chain tracker has a real chain
tip (with `spv.GullibleHeadersClient`, as `spv.VerifyScripts` uses, it skips
finality).

**The batch record** (`internal/record`) is a deterministic CBOR map: magic,
publisher key, topic, a sequence number per publisher and topic, the mode
(BEEF-through, strip-and-emit, or either), the raw IP packets (up to 256, up
to 9,000 bytes each), a created time in unix microseconds, and 8 bytes of
salt. Decoding is strict: the input must be the exact deterministic encoding
of what it decodes to, and every bound is checked before anything is
allocated. The codec is bcommon's canonical CBOR (`bcommon/cbor`), behind
the record's own bounds walk.

The PushDrop tags (`gw` 0x01 and 0x04), the record magic (`gwr` 0x01) and
the BRC-43 protocol `[1, "bgateway"]` with key id `flow` in `internal/tags`
are the ones bcommon's tag and protocol registry assigns to bgateway
(the prefix `bg` collides with another application's, and the magic
`bgw` 0x01 is retired and refused). The
registry marks them **provisional** until bgateway first commits them on
chain. Nothing in this repository is frozen: every record, carrier and
descriptor it writes may change before that first commitment.

## Data flow: publisher, plane, router

```text
   bgw-pub
     packets ─▶ batcher (maxPackets, maxBytes, maxWait)
             ─▶ carrier: the first batch of a tree as Atomic BEEF (tree + BUMP),
                         the rest as BEEF V2 with the tree txid-only
             ─▶ BRC-149 submission record, one topic ══▶ plane ingress (8725)

   plane
     ingress ─▶ fan-out ─▶ edge ══ BRC-149 delivery record ══▶ consumer's BEEF lane
                           (TopicID[32], u32 BE length, the submission record verbatim)

   bgw-router
     stream ─▶ Handle ─▶ verify ─▶ policy B ─▶ usage reserve ─▶ rewrite ─▶ emit
                           │                                              TUN, UDP, discard
                           └─ tree miss ─▶ park ─▶ tree source ─▶ released through
                                                                       the same path
```

A tree's first batch carries the tree and its BUMP (Atomic BEEF, BRC-95);
every later batch carries the tree as a txid-only parent (BEEF V2, BRC-96),
which is what makes the steady batch small. `bgw-pub -tree-every N` also
carries the tree in every Nth batch, and `-tree-listen` serves the
publisher's trees by txid for a router that missed one.

The delivery record carries the TopicID and the payload, but no ContentID:
the frame ContentID check is the plane edge's, and a
router reading delivery records relies on it.

The router's input is bounded before verification starts: concurrent
connections (`-max-conns`), the wait for a record header (`-idle-timeout`),
the time to finish a record (`-record-timeout`), the bytes held by records
in flight across every connection (`-max-inflight`), and the object bound
(`-limit`: 1 MiB open, 8 MiB authenticated). Sequence numbers are tracked
per publisher and topic for the metrics only (gaps and regressions); a
replay is refused by the spent set, and lateness is the policy's age rule.

## The verify pipeline

`internal/verify` runs each delivery record through its checks cheapest
first, and every refusal is a reason with its own counter
(`bgw_router_refused_total{reason=...}`):

1. **Framing and bound**: the delivery record's framing, and its TopicID
   naming one of the submission record's topics (`delivery`); the object
   bound (`oversize`).
2. **BEEF decode** (`malformed`) and the **carrier shape**: one input, one
   output, and no Merkle proof of its own, since a carrier is never mined
   (`shape`).
3. **Admission**: a publisher policy B's publisher rule refuses is dropped
   before any tree work or signature (`blocked`). On a miss the claim is
   read from the record for this.
4. **Tree membership, once per tree**: a held tree is found by txid; an
   evicted one is retired and its carriers refused (`tree_retired`); an
   unknown txid-only tree parks the batch once it passes the checks
   before parking (below). A tree that arrived in
   the BEEF is checked once: the spent output must be funding-shaped (a
   byte compare with output 0's lock, `not_funding`), the BUMP must verify
   against the router's headers (`unproven`, `bad_proof`), the layout must
   be a funding tree (the tags, one key, the registration output;
   `not_tree`), and the claimed publisher must derive the tree's key and
   its registration (`wrong_publisher`).
5. **The spent set**: the output is within the tree's M funding outputs
   (`not_funding`) and not already spent by an accepted carrier
   (`double_spend`).
6. **The carrier**: non-final (`mineable`), output 0 a record PushDrop under
   the tree's key (`not_record`) carrying the whole input value (`fee`).
7. **ONE input signature** under the tree output's key (`signature`): by
   default the FORKID sighash and one ECDSA verification (`-sig-path
   direct`), or go-sdk's script interpreter (`-sig-path interpreter`).
   Only then is the output marked spent.
8. **The record**: it decodes (`record`), its publisher is the tree's
   (`wrong_publisher`), and its topic is the delivery's (`topic`).

A panic anywhere in the pipeline is recovered and counted (`panic`) as a
second layer; the parse guards come first.

Three bounded caches keep a forged carrier from costing more than one tree
check. **Held trees** (`-max-trees`, `-max-trees-per-publisher`) carry their
spent sets; an evicted tree is retired and its carriers refused
(`tree_retired`), never re-verified, so eviction cannot open a replay.
**Pending trees** (`-max-pending`, `-max-pending-bytes`,
`-max-pending-per-publisher`) hold a tree whose BUMP and derivation verified
but that no signed carrier has spent yet: copies of a carrier with a bad
signature cost the tree check once and can never evict a held tree. A tree
check that refuted the claimed publisher leaves the registration's identity
hash in a small **refuted** cache, so copies claiming anyone else are
refused by a hash compare. On a held tree, the carrier's keys are compared
as bytes with the cached flow key rather than parsed.

The ECDSA backend is go-sdk's default, the decred verifier (`-backend
decred`), or the BSV node's native secp256k1 through GoBDK (`-backend bdk`,
built with `-tags bdk`, cgo only). The measured costs of each, and of every
step above, are in [measurements.md](measurements.md) sections 3 to 7.

## Parking and tree sources

A txid-only batch whose tree the router does not hold yet is **parked**,
not refused: the plane repairs loss and can reorder, so a later batch can
arrive before the tree-carrying one. The park (`internal/verify/park.go`)
holds it until the tree arrives, in a tree-carrying batch or from a tree
source, for at most `-park-max-age` (default 2 s, sized from the measured
repair tail; [measurements.md](measurements.md) section 11.2). It is bounded
by entries, bytes, per claimed publisher and per tree; a batch a bound
evicts is refused as `park_full`, and one whose tree never came is refused
as `tree_miss`. Claims the router cannot tie to a verified tree, the
allow list or a flow descriptor share a quarter of the park and evict only
each other, so a flood of records under random claims cannot evict a real
publisher's parked batches.

**Verify before parking.** A batch is checked before it parks
(`internal/verify/prepark.go`), so a forger naming a real publisher cannot
take that publisher's share of the park. The input signature is
SIGHASH_ALL|FORKID, whose preimage includes the spent output's locking
script and value, which only the tree holds. Both are still fixed if the
claim is true: the funding lock is determined by the claimed publisher's
flow key (`<flow> OP_CHECKSIG "gw" 0x01 OP_DROP`), and a carrier's fee is
zero, so the spent value is output 0's. So the whole signature check runs
before the tree arrives, under that assumed spent output:

| Before parking, proven | Before parking, not proven (checked on release) |
| --- | --- |
| The record decodes strictly, its claimed publisher is a valid key (decred's strict parse), passes policy B's publisher rule and is not a claim a check on this tree already refuted | That the tree exists and is mined: its BUMP against the router's headers |
| The carrier is non-final with the exact lock time, one input, one output, no proof of its own | That the tree is a funding tree registered to the claimed publisher (its layout, the registration's identity hash, the derivation) |
| Output 0 is a record PushDrop under the claimed publisher's flow key | That the named output is one of the tree's M funding outputs, locked to exactly that funding lock and holding exactly output 0's value |
| The ONE input signature verifies under that flow key over the assumed spent output: the holder of the claimed publisher's identity key signed this exact carrier (outpoint, record, lock time) | That the output is unspent (the spent set); a byte-identical copy of a genuine batch passes before parking and is refused as `double_spend` on release (through the plane it is dropped by ContentID dedup first) |

A batch that fails is refused with the pipeline's own reason (a bad
signature as `signature`) and never parked. A batch that would queue behind
its known tree's parked batches is checked under that tree instead, as its
release would be. The result is carried to the release: the park keeps the
batch's bytes (the router allocates each record afresh), so when the tree's
output is exactly the assumed one (the same lock bytes and value) the
signature stands and is not verified again
(`bgw_router_signatures_carried_total`); otherwise it is verified again
under the tree. A genuine parked batch therefore still costs one signature
check in all. Measured on one host (`bench/results/router/prepark.txt`):
a parked batch cost 100 to 126 us of CPU more than the same batch arriving
after its tree, against 96 to 112 us before the check, within run-to-run
noise; a forged txid-only batch is refused for about 500 us (its parse and
one signature check, about 385 us of it the signature) where before it cost
its parse and took a park slot until it expired.

The claimed publisher's flow key comes from a held tree of that publisher
(every tree of one publisher is locked to the same key), then from a memo of
1,024 keys derived before, and only then from the derivation (bcommon's,
about 450 us of CPU, more than one ECDSA verification). Unknown claims share
a budget of 64 derivations a second (burst 64), so records under fresh
random claims cannot buy one derivation each; past it such a batch is
refused as `park_full`, like an unknown claim's batch with no room in its
share (`bgw_router_claim_keys_limited_total`). These bounds are built in,
not flags.

The batch that makes the tree known verifies first and releases the rest in
arrival order. A released batch takes exactly the path of a batch verified
at once: policy B (with the `funded` rule), the usage tap's key reservation,
rewrite and emit.

On a miss the router asks its **tree sources** (`internal/treesource`)
while the batches wait:

- the flow descriptors' registering trees (`-flows`), parsed once at
  startup;
- then `GET <-tree-fetch-url>/tree/<txid>`, which returns the tree as
  Atomic BEEF (the form `bgw-pub -tree-listen` serves). Every fetch is
  bounded: the response by `-limit`, the time by `-tree-fetch-timeout`, one
  request in flight per txid, a negative cache for misses, a rate per known
  publisher, one shared rate for every unknown claim, and a global rate.

Fetches are scheduled by the verifier (`internal/verify/fetchq.go`). At most
16 run at once; a tree whose fetch finds every slot busy waits in a bounded
first-in first-out queue (`-tree-fetch-queue`, default 64, one entry per
txid) and starts when a slot frees, and one that finds the queue full is
dropped (counted), to be asked again by a later batch that parks for it. A
fetch that fails for a reason other than a definite miss (an error, a spent
rate, a timeout) is retried after a backoff that doubles each time, up to
`-tree-fetch-attempts` (default 3) attempts per tree. The attempts are kept
by the park with the tree's parked batches, so they end when the batches
do: a queued or retrying fetch whose batches were all released or expired
is dropped rather than started, and no fetch outlives the park's deadline
for its tree. A txid is running, queued or waiting to retry at most once,
so the queue never multiplies the requests a source sees.

Neither source is trusted. A returned tree gets the full tree check, and is
held pending until a signed carrier spends it.

The harness parks the same way: `bgw-sink -verify spv-anyroot` parks
txid-only batches for `-park-max-age`, logs how long each waited
(`parked_us`), and logs `tree_miss` only for a batch whose tree never came.
It forwards nothing (it is a measurement tool), and it does not check
batches before they park.

## Policy B

The policy document (`internal/policy`; the schema is in
[configuration.md](configuration.md#the-policy-document)) decides what a
verified batch may do. Unknown fields are refused, so a typo cannot widen
what a router forwards, and empty allow lists fail closed. It checks:

1. **Batch rules**: the publisher (allow list, block list, or any funded
   publisher), the topic, the `funded` rule when present (`unfunded` for a
   dropped publisher), the mode, the router's own age policy
   (`max_age_ms`; lateness is the router's decision, the plane always
   repairs), the batch size, and mixed address families.
2. **Per packet**: a bounded parse of the inner IPv4 or IPv6 header
   (`internal/policy/packet`), the MTU, the inner source prefix (longest
   match; a `certified` prefix also needs the source to be a certified
   address), the destination prefixes and multicast groups, the ordered
   5-tuple filter, and source routing (refused unless allowed).
3. **Rates**: a per-publisher token bucket in packets and bytes, and the
   `funded` rule's throttle for a throttled publisher.

A strip-and-emit batch is decided packet by packet; a BEEF-through batch is
forwarded whole or not at all. Every drop is counted per reason
(`bgw_router_policy_dropped_packets_total`) and per publisher and
destination class.

## Emit

`internal/emit` writes each allowed inner packet out, after the rewriter
applies the policy's rewrite rules: RFC 6296 NPTv6 checksum-neutral prefix
translation of the source or destination, an optional DSCP, and the hop
limit (TTL) decrement that makes the router a hop (a packet whose hop limit
would reach zero is dropped).

| `-emit` | Where the packets go |
| --- | --- |
| `tun:NAME` | A Linux TUN device, no packet-information header, so they enter the kernel's IP stack as if received on that interface. Needs `CAP_NET_ADMIN` or a device made persistent for this user |
| `udp:HOST:PORT` | Each packet as the payload of one UDP datagram to a fixed address, byte for byte as it would leave a TUN device; for tests and the lab |
| `discard` | Counted and dropped (the default) |

BEEF-through (handing the verified object to a next hop) is an interface
only; a policy that selects it counts the batch under
`bgw_router_beef_through_errors_total`.

## Certified addresses

A router that emits inner packets needs to know an inner source belongs to
the publisher that signed the batch. A policy `inner_src` rule marked
`certified` requires each such source to be a **Bitcoin-Certified Address**:
an IPv6 address whose interface identifier is derived from one
of the publisher's committed modifiers, the header of the block that mined
its registering funding tree, the subnet prefix and a collision count, so
forging one costs mining a registering transaction rather than grinding a
hash.

The router learns each publisher's parameters from its **flow descriptor**
(`internal/flowdesc`, `-flows`): the publisher key, the topic, the funding
tree txids, and per registering tree its raw transaction, block header and
BUMP; per address its prefix, modifier, collision count and modifier proof.
For now a descriptor is a local JSON file; a committed record of the
publisher, fetched through lookup, is not built.

The checker (`internal/bca`) binds each certified header to the router's
own `-headers` (whole 80-byte header lines, not roots only), checks the
proofs and the work rule, and caches: certified addresses by one map
lookup, verified certs by one SHA-256 pass, and cold checks rate limited
per publisher so a spoofing publisher throttles only itself. The paper's
rule is `bca.Mainnet`; `-bca-lab-bits` selects the lab relaxation for lab
chains. Construction, work rules, measurements and the patent caveat:
[internal/bca/README.md](../internal/bca/README.md). The mainnet rule on a
difficulty-1 lab chain: [measurements.md](measurements.md) section 12.

**The station's registration (record version 2).** With version 2 sheets
the registration leaves the funding tree: a station registers once, in a
transaction of its own, under a registration key of its own (bcommon `bca`:
the `certified address` protocol, key id `registration`, counterparty
anyone), and every sheet after it carries stamps only, so its addresses
stay put while sheets come and go. Spending the registration output
withdraws its addresses. In the lab, `bgw-pub chain register` pays it from
the home's pool and `chain cert` writes a certificate; on a real chain,
`bgw-pub register` has a BRC-100 wallet sign and pay it, and `-finish`
writes the certificates once it is mined, each verified under the paper's
rule ([configuration.md](configuration.md#bgw-pub-register)). The version 1
funding tree still carries its own registration output, as above.

**Named networks.** A network's name may be a provable topic
(`tm_pt_<sheet txid>_<n>`, bcommon `postage`): its owner proves it with a
stamp of a topic sheet, a gateway checks that proof once, and the network's
inner /48 is derived from the name (`fd` and the first 40 bits of the
TopicID). On such a network the link delivers a packet only from a source
inside the prefix and, when asked, only from an address the peer has
certified ([link.md](link.md#names-and-addresses)).

## Real-chain trees (regtest)

Every other tree in this repository is mined on the synthetic lab chain.
`internal/realtree` (driven by `bgw-pub chain`) mints bgateway's own funding
trees on a regtest chain you run instead (a Teranode regtest node), never
mainnet or testnet. It exists so a router can verify batches, and certify
inner sources, against headers a node produced.

```text
   bgw-pub chain init    home: lab identity key, coin pool (0700, outside any repository)
   bgw-pub chain fund    from a wallet on the chain, or coinbase: only on a regtest chain you run (development and tests)
                         generatetoaddress to the home's funding key ─▶ coinbase in the pool
                         (spendable once 100 blocks bury it)
   bgw-pub chain mint    fee coin from the pool (producer.Payer.Take)
                         ─▶ carrier.BuildTree: M funding outputs, the registration output, change
                         ─▶ recorded pending ─▶ settled (arcade or sendrawtransaction), proof
                            awaited (Payer.SettleAndWait) ─▶ change back to the pool
                         ─▶ the block's whole header read and checked ─▶ certified address
                            derived and verified under bca.Lab against that header
                         ─▶ the tree, BUMP, header and address kept; flow descriptor written
   bgw-pub chain headers whole headers for a height range ─▶ the router's -headers file
   bgw-pub -chain-home   spends the home's trees (never mines, never mints)
```

**The home** holds bcommon's embedded wallet (`bwallet`: `identity.json`,
the lab key, and `wallet.json`, the coin pool, both 0600) under bgateway's
protocol with the key id `fund` (counterparty self; bcommon's registry
assigns it beside `flow`, provisional like the rest), the minted trees
(`bgateway.json`), one flow descriptor per topic
(`flows/<topic>.json`), and optionally the node's RPC credentials
(`rpc-auth`, one line, 0600, read and never printed). `chain init` refuses
a directory inside a repository, and one that already exists unless it is
empty and private; every command refuses a home with any group or other
permission, and holds a lock on it while it runs, so two processes never
take the same outputs. The identity key never leaves the wallet: the trees
and every carrier are signed through it (its BRC-100 `CreateSignature`),
which costs a key derivation per carrier that the lab publisher's cached
flow key does not.

**Funding** (coinbase: only on a regtest chain you run (development and
tests)) is bcommon's `bwallet.FundFromCoinbase`: blocks mined through
the node's JSON-RPC `generatetoaddress`, paying the funding key's testnet
and regtest address (version 0x6f; a mainnet-encoded address is refused
before anything is mined), each block's coinbase added to the pool. A
coinbase is spendable once 100 blocks bury it, whoever mines them, so on a
chain that mines on its own one funding block is enough. The other way coin
enters the pool is a wallet on the same chain (`chain fund -from-wallet`),
and it is held to that chain before anything is paid: the node's headers
must carry the regtest target, and the wallet and the header source must
both hold the node's own block one below its tip. That is why the home has
no mainnet or testnet use. Mining and
minting are deliberate steps; publishing never spends coin.

**Minting** takes the fee coin from the pool through bcommon's
`producer.Payer` and builds the tree with this repository's
`carrier.BuildTree` (bcommon's `mint.FundingTree` has no registration
output), paying a fee by bcommon's fee policy (`mint.LegacyFees`, 1
satoshi a byte with a 250 satoshi floor, the rate the recorded trees were
minted at; bcommon's `mint.DefaultFees` is 100 satoshis per 1000 bytes with a 100 satoshi floor) withheld from the change
(`TreeParams.Fee`), and the change paid back to the funding key. The tree
is written to the home as pending before it is settled; `Payer.SettleAndWait`
submits it (to an arcade, `POST /tx`, or the node's `sendrawtransaction`)
and polls the node's asset API until its proof is served. A settlement that
was never accepted is forgotten and its coin returned to the pool; one
accepted but not proven when the wait ends stays pending, blocks the next
mint, and `chain prove` waits for it again. Once proven, the change enters
the pool (spendable at once), the header of the block that mined the tree is
read whole (`GET /api/v1/header/<hash>`) and checked (it hashes to the block
the node names at that height, meets its own nBits target, and its Merkle
root is where the tree's BUMP leads), and the certified address of the
registration's first modifier is derived from that header and verified with
`bca.Verify` under `bca.Lab(-lab-bits)` with the header bound as the chain.
Under the lab rule nothing is ground: the header's work is what the chain
gave it, and `-lab-bits` must not exceed its leading zero bits.

**Publishing** from the home (`bgw-pub -chain-home DIR`) hands the proven
trees to the publisher (`pubsink.TreeSource`), oldest first, each from its
first output no earlier run took. Outputs are reserved in the state file 16
at a time before they are spent, so a later run never reuses one (a router
refuses a second carrier on one output as `double_spend`); a run, or a
crash, leaves at most 16 reserved outputs unspent. By default each synthetic packet's source is rewritten to the
certified address of the tree its batch spends (the UDP checksum
recomputed), because a router certifies an address only under the batch's
own funding tree; `-src ADDR` sends from any address instead, which is how a
spoofed source is tried. A publisher that runs out of trees stops; it never
mints.

**Headers.** `chain headers` writes the router's `-headers` file for a
height range: the block the node names at the top height, every header back
to the bottom linked by its previous-block hash and meeting its own nBits,
and the bottom one checked against the block the node names there; nothing
is written unless every check passes. It also reports the headers'
leading zero bits, which bound the router's `-bca-lab-bits`. The node is
trusted to tell the truth about its chain; this is a lab tool, and a
router's `-headers` stays a file it reads, with no node access of its own.

`internal/fakenode` stands in for the node and an arcade in the tests: a
chain that mines real headers over real Merkle trees, serving the RPC, the
asset API and arcade's two routes, and checking every submission's scripts,
spent outputs and coinbase maturity as a node would. The measured run on a
regtest-difficulty chain is [measurements.md](measurements.md) section 13.

## The bflow seam

bflow is the pay-per-flow proof of concept. The router touches its channel
at two points, both HTTP/JSON on loopback, and imports nothing from it:

- **the usage tap** (`-usage-listen`): the router's own exact counters of
  what it forwarded, as canonical `bgw-v1` leaves per (publisher, topic,
  destination class) per period, read by bflow's meter. A batch whose keys
  the tap cannot hold is shed rather than carried free;
- **the funded-state feed** (`-funded-feed`): bflow's gate, polled and read
  by the policy's `funded` rule. Funded publishers pass, throttled ones get
  the feed's token bucket, dropped ones are refused. A feed that stays
  stale or unreachable past its credit window throttles every publisher
  rather than cutting any off.

The whole contract, its bounds and its failure behavior are in
[bflow-seam.md](bflow-seam.md).

## Trust

`-headers` is the router's trust anchor: a file of `HEIGHT MERKLE_ROOT` or
`HEIGHT HEADER` lines naming the blocks it trusts
([configuration.md](configuration.md#the-headers-file)); for a regtest
chain you run, `bgw-pub chain headers` writes it. `-trust-any-root`
replaces it with a tracker that accepts every root: the SPV cost is paid
but trust is not anchored, which is what a measurement against a lab chain
needs and nothing else does. The two are exclusive, and `-flows` requires
`-headers`.

## Measurement harness

`bgw-pub` writes one send log line per batch and `bgw-sink` one receive log
line; `bgw-sink report` joins them into loss, duplicates, reordering,
verify cost, and latency percentiles per batch size and encoding. Latency
is the sink's arrival clock minus the publisher's created clock, so across
hosts it is only as good as the clock sync between them. `bgw-sink relay`
stands in for the plane on one host for rehearsals; its numbers say nothing
about the plane. Nothing in the harness disables or bypasses the plane's
NACK repair.

[measurements.md](measurements.md) has the router measurements on one
host and the plane runs on a private test fabric.

## What comes from bcommon

bgateway builds on bcommon v0.62.0 (`github.com/lightwebinc/bcommon`, the
overlay applications' common library) for what the two share, with every
wire format byte-identical to bgateway's own earlier code (the record's golden vector and the
recorded BCA fixture are unchanged, and a test holds the funding lock byte
for byte to the one bcommon builds):

| From bcommon | Used for |
| --- | --- |
| `pushdrop.Derivation.ExpectedLockingKey`, `pushdrop.Anyone` | The reader-side flow key derivation (`tags.Flow`, `carrier.ExpectedFlowKey`) |
| `carrier.LockTime`, `carrier.Sequence` | The carrier's finality: nLockTime 4102444800, nSequence 0 |
| `cbor` | The batch record's canonical CBOR codec |
| `guard.ParseBUMP` | The flow descriptors' BUMPs, walked before go-sdk parses them |
| `commit.NodeHash` | The BCA modifier tree's RFC 6962 node hash |
| `producer.Payer` | The real-chain tree's fee: `Take` a pool coin, `GiveBack` it when the tree never reaches the network, `SettleAndWait` or `Await` the proof, `Change` back into the pool (`internal/realtree`) |
| `bwallet` (`Embedded`, `Pool`, `Profile`, `FundFromCoinbase`) | The real-chain home: the lab identity key and coin pool, the funding key, and funding by mined coinbase |
| `nodeapi` (`RPC`, `Asset`) | The node's JSON-RPC and asset API (tip, block list, blocks, placement, BUMPs) |
| `publish` (`Arcade`, `RPCSettler`) | The settlement leg a tree is submitted through |
| `mint` (`Input`, `Fees`) | The fee input's shape and the fee policy |

What stays here, and why:

| Kept | Why |
| --- | --- |
| The lock builders (`FundingLock`, `RegistrationLock`, `RecordLock`) | bcommon builds a lock only through a wallet; the router and the lab publisher build them from the public flow key (M outputs, one key) |
| The strict PushDrop readers | Each key here passes decred's strict parse, and one encoding per key is what lets a tree's outputs be compared as bytes. bcommon has its own strict forms (`pushdrop.CheckCanonical`, `guard.ParsePubKey`, which refuse non-minimal pushes and a compressed key with x >= p); bgateway keeps its readers, which hold the same rule, so its behavior is unchanged |
| The carrier (`BuildCarrier`, `ParseCarrierUnder`) | bcommon's carrier signs its record in a PushDrop field; bgateway's record has no field signature (the input's SIGHASH_ALL covers it), a different wire format |
| The funding tree (`BuildTree`, `ReadTree`) | The registration output after the M funding outputs; bcommon's `mint.FundingTree` has none |
| The BEEF guard (`internal/verify/guard.go`) | bcommon has had a BEEF guard since v0.5.0 (`guard.CheckBEEF`, `guard.ParseBEEF`); bgateway keeps its own walk, which holds the same rules (every count bounded by the bytes present, every count and script length inside a transaction in its shortest form, nothing allocated, the walk ends at the last byte), so the router's refusals and their reasons are unchanged |
| The record's bounds walk (`internal/record/guard.go`) | The record's own bounds (256 packets, 64 map pairs, 8 levels) are not bcommon's |
| The modifier tree's leaves and proof | A modifier is 16 bytes (bcommon hashes 32-byte leaves), and the proof is RFC 9162's index form, where bcommon's path carries a side per step |
| `FlowSigner` | bcommon derives private keys only inside a wallet |
| The real-chain tree's minting (`internal/realtree`) | bcommon's `producer.Trees` mints `mint.FundingTree`, which has no registration output, and does not derive a certified address |
| The whole-header reads and the headers export | bcommon's asset client reads a header as JSON fields (`nodeapi.Header`, which `Check` rebuilds into the 80 bytes and hashes); bgateway reads the raw 80 bytes (`GET /api/v1/header/<hash>`) and checks them itself, because a certified address binds the whole header byte for byte |

go-sdk is pinned at exactly v1.7.11, the version bcommon v0.62.0 requires.
go-sdk through v1.7.6 parsed a compressed key with x >= p (from v1.7.7 it
refuses one), which is why every key here passes decred's strict parse
first, so no key's acceptance rests on the go-sdk pin. On the
record decode, bcommon's codec used less CPU than the one it replaced
(about 47 to 53 us against 59 to 72 us per trusted 8x1280 decode, on an
oversubscribed host) with 91 allocations against 43
(`bench/results/router/record-bcommon.txt`). The one input class the new
codec refuses that the old one took is an unknown key's value holding a
negative integer below -2^63, which bcommon's CBOR subset does not carry; no
record bgateway writes has one.

## Package map

| Package | What |
| --- | --- |
| `internal/tags` | The PushDrop tags and the BRC-42/43 protocol triple bcommon's registry assigns (provisional until first committed on chain), and the flow derivation as a `bcommon/pushdrop.Derivation` |
| `internal/record` | The batch record: a deterministic CBOR codec on `bcommon/cbor` with a parse guard (`Decode`, and `DecodeTrusted` for a caller already holding the verified publisher key) |
| `internal/lab` | A synthetic chain for tests: header store, Merkle proofs, ground headers (to a few zero bits or, on every core, a real nBits target), keys |
| `internal/carrier` | The funding tree, the non-final batch carrier, and their BEEF and BRC-149 encodings |
| `internal/backends` | Signature verifiers for go-sdk: default, decred, and native BDK (`-tags bdk`). The installer is bcommon's `sigbackend`; this package keeps the flag words and adds the decred verifier |
| `internal/verify` | The verification pipeline: object bound, BEEF decode, tree check once per tree, spent set, the one input signature; the park for txid-only batches whose tree is not known yet |
| `internal/treesource` | Tree sources for a miss: the flow descriptors' trees, and an HTTP fetch of Atomic BEEF by txid |
| `internal/policy` | The policy record schema, read as policy B on the router (publishers, topics, inner sources and destinations, rates, rewrites, age policy, the `funded` rule) |
| `internal/policy/packet` | Bounded header parse of one raw inner IPv4 or IPv6 packet, and test packet builders |
| `internal/emit` | Strip-and-emit (TUN or UDP) with NPTv6, DSCP and hop-limit rewrite; BEEF-through is an interface only |
| `internal/pktinfo` | One-phrase summaries of an inner IP packet, for the `-trace` lines of `bgw-pub` and `bgw-router` |
| `internal/bca` | Bitcoin-Certified Addresses and the router's cached, rate-limited checker |
| `internal/flowdesc` | The flow descriptor: publisher key, topic, funding trees and BCA parameters |
| `internal/pubsink` | The measurement harness: batcher, lab publisher (or one over a tree source and a wallet signer), packet sources, sink, loopback relay, tree store, and the send and receive log join |
| `internal/realtree` | Real-chain trees on a regtest chain you run: the home (wallet, pool, trees, lock), funding by mined coinbase (coinbase: only on a regtest chain you run (development and tests)) or by a wallet on that chain, minting through `producer.Payer`, the certified address against the real header, the flow descriptor, the publisher's tree source, and the headers export |
| `internal/fakenode` | Tests only: a node and an arcade in process, mining real headers over real Merkle trees |
| `internal/docscheck` | Tests only: every `bench/` file the documents cite exists and is not gitignored |
| `cmd/*` | The seven commands above |
| `bench/` | `bench/run.sh` (every benchmark and the end-to-end loop), `bench/summarize.py`, the drivers of the runs made outside it (`bench/router-driver.sh`, `bench/trusted-driver.sh`), the GoBDK comparison module `bench/gobdkraw/`, and the recorded runs the documents cite in `bench/results/` |
| `scripts/` | `docker-smoke.sh` (the image end to end), `gen-third-party-licenses.py` (`LICENSE-THIRD-PARTY`) |
