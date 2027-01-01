# Architecture

A publisher, the BEEF object plane, and routers. The publisher batches IP
packets into unmined carrier transactions, each on one stamp of a mined
sheet, and publishes each one once; the plane delivers it to every router
whose consumer elected the topic; each router checks the batch and emits
its inner packets. A router keeps one piece of state across a restart: the
record of stamps used. Everything else it holds is a bounded cache.

bgateway is an experimental research prototype. Its sheets are minted on a regtest
chain you run; it has no mainnet or testnet path for packets
([Supported networks](#supported-networks)). The site gateway, the link
and transit have pages of their own ([site.md](site.md), [link.md](link.md)).

## Components

| Command | Role | Package |
| --- | --- | --- |
| `bgw-router` | The router: reads BRC-149 delivery records from a TCP listener or a file, checks each batch, applies policy B, rewrites and emits; serves Prometheus text and the bflow usage tap, and reads bflow's funded-state feed | `cmd/bgw-router` over `internal/fabric`, `internal/park`, `internal/treesource`, `internal/policy`, `internal/emit` |
| `bgw-pub` | The publisher: synthetic IPv6/UDP, pcap or TUN packets, batched under the batch window, one carrier per batch on a stamp of the home's sheets, written as BRC-149 submission records to a plane ingress; optionally serves its own sheets over HTTP. `bgw-pub chain` funds the home, mints and keeps the sheets, registers certified addresses and exports the headers a router trusts | `internal/pubsink` (publisher, batcher, packet sources, sheet store), `internal/fabric`, `internal/realtree` (the home) |
| `bgw-link` | One end of a unicast link: sealed batches of IP packets on stamps, checked from headers ([link.md](link.md)) | `internal/link`, `internal/record`, `internal/seal`, `internal/stamp`, `internal/realtree` |
| `bgw-site` | A site gateway: one VRF per network, TUN and 802.1Q attachments, routes from the owner's signed static file or from records, each packet to the gateway that holds its route over a sealed link or to the network's topic, a source check at both doors ([site.md](site.md)) | `cmd/bgw-site` over `internal/grants`, `internal/fwd`, `internal/attach`, `internal/site`, `internal/link`, `internal/fabric` |
| `bgw-dissect` | A capture of a consumer's BEEF lane taken apart layer by layer: outer TCP/IP, the BRC-149 records, the BEEF, the carrier transaction, the batch record and the inner packets; it decodes and checks nothing | `cmd/bgw-dissect` over `internal/carrier`, `internal/record` |
| `bgw-bench` | The router end to end on one host: a publisher process writing delivery records over loopback into a router stage, swept over ECDSA backends, batch shapes and core counts | `cmd/bgw-bench` |

## Supported networks

| Chain | Used by | Trust |
| --- | --- | --- |
| A regtest chain you run (a Teranode regtest node, its JSON-RPC and asset API, an arcade or `sendrawtransaction`) | `bgw-pub chain`, `bgw-pub -chain-home`, `bgw-link` | the router trusts exactly the headers `bgw-pub chain headers` exports |
| The synthetic lab chain, in process (`internal/lab`) | `bgw-bench`, the tests | none anchored: its headers are known to no node |
| Mainnet, testnet | nothing | not supported |

The home is funded by `bgw-pub chain fund`: by a wallet on that chain
(`-from-wallet`, asked to pay only when the node is a regtest chain and
wallet and header source both hold the node's own block), or by mining
coinbase (coinbase: only on a regtest chain you run (development and
tests)), to a testnet and regtest address; a mainnet-encoded address is
refused. The router reads whatever headers its `-headers` file names, but
no tool here mints a sheet on a public network. `bgw-pub register` is the
one command made for a real chain: it has a BRC-100 wallet pay a station's
certified-address registration.

## The two transactions and the record

The stamp, the sheet and the carrier are those of
[BRC-283](https://github.com/lightwebinc/bsv-internet/blob/main/docs/brc-283-internet-postage.md)
(sections 2 to 5) under bgateway's profile; the batch record and its
carrier are specified in
[BRC-286](https://github.com/lightwebinc/bsv-internet/blob/main/docs/brc-286-ip-over-beef.md)
(sections 3.1 and 3.2).

**The sheet** is mined. It has M outputs, the stamps (at most 1,023), each
locked to one key under the funding tag (`gw` 0x01), and change. The stamp
key is derived from the publisher's identity key and the sheet's own
16-byte key under BRC-42/43 with the counterparty "anyone", so a router
recomputes it from the identity key and what a batch record names. A sheet
carries stamps only.

**The batch carrier** is never mined. It spends one stamp and carries the
batch record in its record output, signed; it cannot be mined. bcommon's
`carrier` package mints it and bcommon's postage verifier checks it under
bgateway's profile (`internal/stamp`): the stamp is made out to no door,
so every router on a path checks it from headers, and the stamp key is one
per sheet.

**The batch record** (`internal/record`) is a deterministic CBOR map with
integer keys: the magic `gwr` 0x02, the publisher's identity key, the
network (a TopicID), a sequence number per publisher and network, the
sheet key, a payload type, a sealing suite, a key reference, the body, and
a created time in unix microseconds. On the fabric the body is not sealed
and holds raw IP packets (up to 256, up to 9,000 bytes each). Keys 10 to
63 are kept and ignored; an unknown key of 64 or above refuses the record,
so a field a router must obey can be added later. Decoding is strict: the
input must be the exact deterministic encoding of what it decodes to, and
every bound is checked before anything is allocated. The codec is
bcommon's canonical CBOR (`bcommon/cbor`), behind the record's own bounds
walk.

The PushDrop tag, the record magic and the BRC-43 protocol
`[1, "ip gateway"]` in `internal/tags` are the ones bcommon's tag and
protocol registry assigns to bgateway. The registry marks them
**provisional** until bgateway first commits them on chain. Nothing in
this repository is frozen: every record and carrier it writes may change
before that first commitment.

## Data flow: publisher, plane, router

```text
   bgw-pub
     packets ─▶ batcher (maxPackets, maxBytes, maxWait)
             ─▶ carrier on one stamp: the first object on a sheet as Atomic BEEF
                         (sheet + BUMP), the rest as BEEF V2 with the sheet txid-only
             ─▶ BRC-149 submission record, one topic ══▶ plane ingress (8725)

   plane
     ingress ─▶ fan-out ─▶ edge ══ BRC-149 delivery record ══▶ consumer's BEEF lane
                           (TopicID[32], u32 BE length, the submission record verbatim)

   bgw-router
     stream ─▶ intake ─▶ check ─▶ policy B ─▶ usage reserve ─▶ rewrite ─▶ emit
                           │                                             TUN, UDP, discard
                           └─ sheet miss ─▶ park ─▶ sheet fetch ─▶ checked again
```

The first object a run makes on a sheet carries the sheet and its BUMP
(Atomic BEEF, BRC-95); every later one names the sheet as a txid-only
parent (BEEF V2, BRC-96), which is what makes the steady batch small.
`bgw-pub -tree-every N` also carries the sheet on every Nth stamp, and
`-tree-listen` serves the publisher's sheets by txid for a router that
missed one.

The delivery record carries the TopicID and the payload, but no ContentID:
the frame ContentID check is the plane edge's, and a router reading
delivery records relies on it.

The router's input is bounded before any check starts: concurrent
connections (`-max-conns`), the wait for a record header (`-idle-timeout`),
the time to finish a record (`-record-timeout`), the bytes held by records
in flight across every connection (`-max-inflight`), and the size of a
record (`-limit`: 1 MiB open, 8 MiB authenticated; an object is checked
only up to 1 MiB and 64 KiB in either class). Sequence numbers are tracked
per publisher and topic for the metrics only (gaps and regressions); a
replay is refused by the record of stamps used, and lateness is the
policy's age rule.

## The check

One checker (`internal/fabric`) is shared by every station that reads
batches from the fabric. It runs each object through these steps, and
every refusal is a reason with its own counter
(`bgw_router_refused_total{reason=...}`):

1. **Framing and bound**: the delivery record frames and its TopicID names
   one of the submission record's topics (`delivery`, the router's own);
   the object bound (`oversize`).
2. **BEEF decode** (`malformed`) and the **carrier shape**: one input, no
   Merkle proof of its own, and a record output that parses (`shape`).
3. **Admission**: the record's claimed publisher is asked of policy B's
   publisher rule before any signature is checked
   (`not_allowed`). It is a policy, not a shield: the claim is proven only
   at the signature.
4. **The record**, judged before the stamp is, so a copy shown under
   another topic leaves the stamp unused: it is for the delivery's network
   (`wrong_network`), its payload type is packets (`type`), it is not
   sealed (`sealed`), and its body is 1 to 256 packets (`bad_body`).
5. **The sheet**: held already, or it came with the object and is checked
   once (its Merkle path against the router's headers, one confirmation,
   a face value of at least 1 satoshi a stamp) and then held
   (`bad_sheet`). When it is not held, the publisher's claim is proven
   first, with or without the sheet: its two signatures on the carrier are
   checked against the stamp the record names (bcommon `postage`, claim
   check; the script engine judges the spend). One that fails is refused
   as `claim`, and nothing is kept for it. A sheet neither held nor
   carried is then a miss (`sheet_miss`): the router parks the batch
   (below).
6. **The stamp**, by bcommon's postage verifier: the carrier cannot be
   mined, the record and stamp keys derive from the publisher, and the
   script engine judges the spend of the stamp. The stamp is then looked
   up in the record of stamps used: the same carrier again is `duplicate`,
   another carrier on the stamp is `double_use`; a sheet too young or too
   old is `stale`; any other refusal of the verifier's is `refused`. No
   verdict (the header source or the record of stamps used did not
   answer) is `unavailable`.

A panic anywhere in the intake is recovered and counted (`panic`); the
parse guards come first.

The checker holds at most 4,096 sheets and 128 MiB of them, each in the
name of the publisher whose proven batch it came with or was fetched for.
One publisher holds at most a quarter of each bound, its own oldest going
first; past the whole bound the oldest sheet of the publisher that holds
the most goes. A batch whose stamp was used here already has the sheet it
brings held only where there is room. One whose key is not held has it held
where there is room, or in place of the same publisher's sheets from lower
blocks, the lowest first. So the next sheet is held before its key comes.
The sheets that publisher's batches passed on last are kept from this, up to
half its share in number and in bytes: old batches shown again move none of
them and none from a later block. They can move a sheet from a lower block
that no batch has passed on yet, or one past that half; its batches then
wait for it as for any sheet not held. A sheet that was refused is remembered for a moment, so
copies of an object with a bad sheet do not each cost a sheet check. The
memory is of the sheet with its Merkle path, so a false path shown first
does not keep the true one out. In `bgw-site` the headers are asked again
once a minute about the sheets held within 100 blocks of the tip, and a
sheet whose block left the chain is dropped. A source that does not answer,
or whose tip is below the sheet, gives no verdict, and the sheet stays. This
needs a header source that follows the chain (`header_source`). The router,
and a gateway on a headers file, read the file once: there a reorg takes
effect at a restart with a new one.

With `-stamps-log` the router writes the sheets it holds to a file beside
that record, and holds them again at its next start after the full check
of each. The file is not trusted: whoever can write it can only choose
which genuine sheets are held at the start.

**The record of stamps used** (`-stamps-log`) is what makes a batch count
once. It is a file one router holds at a time, written through every
`-stamps-sync`; a stop between two writes forgets the stamps used since
the last one, and those batches could be taken once more after the
restart, which IP allows. With `-in` and no `-stamps-log` it lives in
memory. Stamps on sheets older than `-stamps-max-age` are refused and
their records pruned, so the file stays bounded. Keep the file on a disk
that outlasts restarts and login sessions, never in shared memory or a
temporary directory: the delivery plane can bring an old batch again, and
a router that lost its record takes it a second time.

A record is pruned by its sheet's height, and a reorg can put the sheet in
a later block, where it is young again. So the router keeps, in a small file
beside the record (`FILE.mined`), the height each sheet had when a stamp of
it was first used. Once the prune has passed that height the whole sheet is
refused as `stale`, wherever it now lies; a sheet of which nothing was used
is judged by its own height alone. A sheet mined again more than
`-stamps-max-age` blocks above its first height therefore has all its unused
stamps refused as soon as the tip is there. `bgw-link` and `bgw-site` keep
their records the same way.

A reorg could still get a used stamp taken again in these cases, each only
once the stamp's record is pruned:

- the sheet was in no block for so long that its height is gone too: heights
  are kept for 4,320 blocks, about 30 days, after the prune has passed them;
- `FILE.mined` was lost: the heights of sheets still in the record are made
  again from it, those of sheets already pruned are not;
- the stamp was pruned before `FILE.mined` was first kept (v0.2.0 and
  earlier), or it was used and pruned while such an older version ran after a
  downgrade.

At a start that finds a pruned record and no `FILE.mined`, as at the first
start after an upgrade, the command says so on stderr.

When either file cannot be written, the gateway takes no more batches until
it is restarted (`unavailable`), and says so once on stderr: a stamp taken
on a record that is not kept could be used again. A prune that cannot write
the shorter file is no such failure: the record stays whole and in use, and
the next prune tries again.

The ECDSA backend is go-sdk's default, the decred verifier (`-backend
decred`), or the BSV node's native secp256k1 through GoBDK (`-backend bdk`,
built with `-tags bdk`, cgo only). The measured cost of the check is in
[measurements.md](measurements.md) sections 15 to 17.

## Parking and sheet fetch

A batch whose sheet the router does not hold yet is **parked**, not
refused: the plane repairs loss and can reorder, so a later batch can
arrive before the one that carries the sheet. The park (`internal/park`)
holds it until the sheet arrives, inside a later batch or from a fetch,
for at most `-park-max-age` (default 2 s, sized from the measured repair
tail; [measurements.md](measurements.md) section 11.2). It is bounded by
entries, bytes, per publisher and per sheet; a batch a bound
evicts is refused as `park_full` (at the bound of one sheet, the oldest
batch of the publisher with the most batches waiting for it), and one whose sheet never came is
refused as `sheet_miss`.

A batch parks only once its publisher's claim is proven, which needs no
sheet (step 5 above), so a record forged under a publisher's key takes no
room and starts no fetch. The same carrier parks once at a time: a copy
that arrives while it waits is a `duplicate`. A publisher gets its own
share of the park when the policy lists it or a batch of its passed here.
All others share a quarter of the park and evict only each other's
batches: a key costs nothing to make, so a proven claim alone earns no
share under a policy that admits any publisher.

A parked batch is checked again, in full, when its sheet arrives. A batch
that arrives while others wait for its sheet is not held behind them, so
batches of one sheet may be emitted out of arrival order across a park. A
released batch takes exactly the path of a batch checked at once: policy B
(with the `funded` rule), the usage tap's key reservation, rewrite and
emit. A batch refused before policy leaves its stamp unused.

On a miss the router fetches the sheet (`internal/treesource`) while the
batches wait: `GET <-tree-fetch-url>/tree/<txid>`, which returns the sheet
as Atomic BEEF (the form `bgw-pub -tree-listen` serves). Every fetch is
bounded: the response by `-limit`, the time by `-tree-fetch-timeout`, one
request in flight per txid, a negative cache for misses, a rate per listed
publisher, one shared rate for every other publisher, and a global rate. At
most 8 sheets are fetched at once, 2 of them for publishers the policy does
not list and at most 6 for any one it lists. The last free slot is only for
a listed publisher that has none, so one whose sheets do not come leaves room for the rest.
The others wait their turn, listed publishers' first, and among these the
publisher with the fewest under way. A fetch whose publisher's
batches have expired counts against another one that waits for the sheet,
and when none does it stays that publisher's until it ends. A fetch
that fails for a reason other than a definite miss gives its slot back and
is retried after a backoff that doubles, up to `-tree-fetch-attempts`
(default 3). A listed publisher whose batch waits for a sheet pays for its
fetch, even when a stranger named the sheet first. The source is not trusted: a fetched
sheet gets the full sheet check before it is held.

## Policy B

The policy document (`internal/policy`; the schema is in
[configuration.md](configuration.md#the-policy-document)) decides what a
checked batch may do. Unknown fields are refused, so a typo cannot widen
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

A record names its network by TopicID and carries no mode: it is served
when the policy's `topic` list holds a name with that TopicID, and is
stripped and emitted when the policy's `mode` allows that. Every drop is
counted per reason (`bgw_router_policy_dropped_packets_total`) and per
publisher and destination class.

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

BEEF-through (handing the checked object to a next hop) is an interface
only; a policy that selects it counts the batch under
`bgw_router_beef_through_errors_total`.

## Certified addresses

A router that emits inner packets needs to know an inner source belongs to
the publisher that signed the batch. A policy `inner_src` rule marked
`certified` requires each such source to be a **Bitcoin-Certified Address**
(bcommon `bca`, specified in
[BRC-285](https://github.com/lightwebinc/bsv-internet/blob/main/docs/brc-285-certified-addresses.md)): an IPv6 address whose interface identifier is derived from
one of the station's committed modifiers, the header of the block that
mined its registration, the subnet prefix and a collision count, so forging
one costs mining a registering transaction rather than grinding a hash.

**The station's registration.** A station registers once, in a transaction
of its own, under a registration key of its own (the `certified address`
protocol, key id `registration`, counterparty anyone), apart from every
sheet, so its addresses stay put while sheets come and go. Spending the
registration output withdraws its addresses. In the lab,
`bgw-pub chain register` pays it from the home's pool and `chain cert`
writes a certificate; on a real chain, `bgw-pub register` has a BRC-100
wallet sign and pay it, and `-finish` writes the certificates once it is
mined, each verified under the mainnet work rule of BRC-285 section 4
([configuration.md](configuration.md#bgw-pub-register)).

**At the router.** The router is given the certificates it honors
(`-cert`, one file an address). Each is checked at start, under the
registrant's own key and the header the router's `-headers` holds for its
block (whole 80-byte header lines, not roots only), with the spend view of
`-chain`; one that does not verify stops the router. While it runs, each is
checked again once a minute, and one that no longer verifies (registration
spent, or no answer from the spend view) stops counting at once
(`bgw_router_certificates_dropped_total`, `bgw_router_certificates_out`).
It came from the router's own `-cert` files, so it is kept and checked
again every pass, and counts again once a pass verifies it: an unanswered
check costs at most a pass, and a spent registration stays out while it is
spent.
A pass checks 16 certificates at once, every node of `-chain` asked at
once with 5 s for the question, and the whole pass ends within 50 s
whatever the count (4096 at most) and however slow the nodes: a
certificate whose check has not finished by then is treated as unanswered
and stops counting until a later pass verifies it. The 50 s is a bound on the pass, not a promise that every
certificate is checked in it: if each whole check (headers and spend view)
ends within 5 s, at least 160 are; slower checks reach fewer, and a router
holding more relies on checks faster than that. A packet under a certified rule then passes when
the batch's publisher is the registrant of a certificate for exactly the
packet's source address. The mainnet work rule is the default;
`-bca-lab-bits` selects the lab relaxation for regtest chains. The
certificate files are read at start only: a restart adds or removes one.

**Named networks.** A network's name may be a provable topic
(`tm_pt_<sheet txid>_<n>`, bcommon `postage`): its owner proves it with a
stamp of a topic sheet, a gateway checks that proof once, and the network's
inner /48 is derived from the name (`fd` and the first 40 bits of the
TopicID). On such a network the link delivers a packet only from a source
inside the prefix and, when asked, only from an address the peer has
certified ([link.md](link.md#names-and-addresses)).

## The home and its sheets

`internal/realtree` (driven by `bgw-pub chain`) mints bgateway's sheets on
a regtest chain you run (a Teranode regtest node), never mainnet or
testnet, so a router can check batches against headers a node produced.

```text
   bgw-pub chain init     home: lab identity key, coin pool (0700, outside any repository)
   bgw-pub chain fund     from a wallet on the chain, or coinbase: only on a regtest chain
                          you run (development and tests)
   bgw-pub chain mint     fee coin from the pool ─▶ the sheet: M stamps under a key of its
                          own, change ─▶ recorded pending ─▶ settled (arcade or
                          sendrawtransaction), proof awaited ─▶ change back to the pool
   bgw-pub chain register the station's registration, paid the same way; chain cert
                          writes a certificate for one of its addresses
   bgw-pub chain headers  whole headers for a height range ─▶ the router's -headers file
   bgw-pub -chain-home    spends the home's stamps (never mines, never mints)
```

**The home** holds bcommon's embedded wallet (`bwallet`: `identity.json`,
the lab key, and `wallet.json`, the coin pool, both 0600), the minted
sheets and the registration (`bgateway.json`), the stamp reservations
(`stamps.json`), and optionally the node's RPC credentials (`rpc-auth`,
one line, 0600, read and never printed). `chain init` refuses a directory
inside a repository, and one that already exists unless it is empty and
private; every command refuses a home with any group or other permission,
and holds a lock on it while it runs, so two processes never take the same
stamps. The identity key never leaves the wallet: the sheets and every
carrier are signed through it.

**Funding** (coinbase: only on a regtest chain you run (development and
tests)) is bcommon's `bwallet.FundFromCoinbase`: blocks mined through the
node's JSON-RPC `generatetoaddress`, paying the funding key's testnet and
regtest address (version 0x6f; a mainnet-encoded address is refused before
anything is mined), each block's coinbase added to the pool. A coinbase is
spendable once 100 blocks bury it, whoever mines them. The other way coin
enters the pool is a wallet on the same chain (`chain fund -from-wallet`),
and it is held to that chain before anything is paid: the node's headers
must carry the regtest target, and the wallet and the header source must
both hold the node's own block one below its tip. That is why the home has
no mainnet or testnet use. Mining and minting are deliberate steps;
publishing never spends coin.

**Minting** takes the fee coin from the pool through bcommon's
`producer.Payer`, pays a fee by bcommon's fee policy (`mint.LegacyFees`,
1 satoshi a byte with a 250 satoshi floor), and pays the change back to
the funding key. The sheet is written to the home as pending before it is
settled; it is then submitted (to an arcade, `POST /tx`, or the node's
`sendrawtransaction`) and the node's asset API polled until its proof is
served. A settlement that was never accepted is forgotten and its coin
returned to the pool; one accepted but not proven when the wait ends stays
pending, and `chain prove` waits for it again.

**Publishing** from the home (`bgw-pub -chain-home DIR`) spends the proven
sheets oldest first, each from its first stamp no earlier run took. Stamps
are reserved in the home 32 at a time before they are spent, the next 32
written ahead, so a later run never reuses one (a router refuses a second
carrier on one stamp as `double_use`); a run that is killed leaves at most
64 reserved stamps unspent. A publisher that runs out of stamps stops; it never mints.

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
spent outputs and coinbase maturity as a node would.

## The bflow seam

bflow is the pay-per-flow proof of concept. The router touches its channel
at two points, both HTTP/JSON on loopback, and imports nothing from it:

- **the usage tap** (`-usage-listen`): the router's own exact counters of
  what it forwarded, as canonical `gateway-v1` leaves per (publisher, topic,
  destination class) per period, read by bflow's meter. A batch whose keys
  the tap cannot hold is shed rather than carried free;
- **the funded-state feed** (`-funded-feed`): bflow's gate, polled and read
  by the policy's `funded` rule. Funded publishers pass, throttled ones get
  the feed's token bucket, dropped ones are refused. A feed that stays
  stale or unreachable past its credit window throttles every publisher
  it showed funded or throttled rather than cutting any off, and keeps a
  dropped one dropped (staleness never lifts a stop). A publisher that
  pays by a registered channel is admitted by the door on that channel's
  own state.

The whole contract, its bounds and its failure behavior are in
[bflow-seam.md](bflow-seam.md).

## Trust

`-headers` is the router's trust anchor: a file of `HEIGHT MERKLE_ROOT` or
`HEIGHT HEADER` lines naming the blocks it trusts
([configuration.md](configuration.md#the-headers-file)); for a regtest
chain you run, `bgw-pub chain headers` writes it. `-trust-any-root`
replaces it with a tracker that accepts every root: the SPV cost is paid
but trust is not anchored, which is what a measurement against a lab chain
needs and nothing else does. The two are exclusive, and `-cert` requires
`-headers` with whole headers.

A site gateway that reaches another through a transit station trusts the
station with nothing it could read or forge: the end-to-end link is sealed
between the two gateways, and a batch carries the origin's carrier and the
last hop's, each checked against the headers. The station checks both
before it sends a batch on; the destination checks both again, and the
grant ([site.md](site.md#transit)).

## What comes from bcommon

bgateway builds on bcommon v0.71.1 (`github.com/lightwebinc/bcommon`, the
overlay applications' common library) for what the two share:

| From bcommon | Used for |
| --- | --- |
| `postage` | The verifier that checks a sheet and a stamped carrier, the record of stamps used, and provable topics |
| `carrier` | Minting the batch carrier and its finality rule |
| `verify` | The verdict codes of a check |
| `bca` | Certified addresses: the registration, the certificate and its verification |
| `pushdrop` | The key derivations (`Derivation`, `Anyone`) |
| `record`, `chaintoken` | The signed envelope of the static file, and the token a group's state is read from |
| `door`, `interestsig` | The verdict on a sender that pays by channel, and signed topic interest |
| `headers` | The header source a site gateway follows |
| `module` | The build's module versions, for the version a command reports |
| `cbor`, `guard` | The batch record's canonical CBOR codec, and bounded parsing |
| `headerwork` | The header store and proof-of-work helpers |
| `producer.Payer`, `mint`, `publish` | A sheet's fee coin, the fee policy, and the settlement leg (arcade or the node's RPC) |
| `bwallet`, `walletfund`, `jsonwallet` | The home: the lab identity key and coin pool, funding by mined coinbase or by a wallet |
| `nodeapi` | The node's JSON-RPC and asset API |
| `sigbackend` | Installing an ECDSA backend |

What stays here: the batch record and its bounds walk (`internal/record`),
the stamp profile (`internal/stamp`), the sheet's layout and its strict
readers (`internal/carrier`), sealing for the link (`internal/seal`), the
BEEF guard a fetched sheet is walked with before go-sdk parses it
(`internal/treesource`), and the whole-header reads and the headers
export, because a certificate binds the whole header byte for byte.

go-sdk is pinned at exactly v1.7.11, the version bcommon v0.71.1 requires.

## Package map

| Package | What |
| --- | --- |
| `internal/tags` | The PushDrop tag and the BRC-42/43 protocol bcommon's registry assigns (provisional until first committed on chain) |
| `internal/record` | The batch record: a deterministic CBOR codec on `bcommon/cbor` with a parse guard, and the packet body |
| `internal/stamp` | bgateway's postage profile: what makes a stamp a batch stamp |
| `internal/carrier` | The sheet of stamps, its keys and scripts, and the BEEF and BRC-149 framing of the objects the plane carries |
| `internal/fabric` | Batches on the fabric: a publisher makes objects (`Mint`), a router checks them (`Checker`) |
| `internal/park` | The bounded park for batches whose sheet is not held yet |
| `internal/treesource` | The sheet source for a miss: an HTTP fetch of Atomic BEEF by txid, bounded and rate limited |
| `internal/policy` | The policy record schema, read as policy B on the router (publishers, topics, inner sources and destinations, rates, rewrites, age policy, the `funded` rule) |
| `internal/policy/packet` | Bounded header parse of one raw inner IPv4 or IPv6 packet, and test packet builders |
| `internal/emit` | Strip-and-emit (TUN or UDP) with NPTv6, DSCP and hop-limit rewrite; BEEF-through is an interface only |
| `internal/pktinfo` | One-phrase summaries of an inner IP packet, for the `-trace` lines of `bgw-pub` and `bgw-router` |
| `internal/backends` | Signature verifiers for go-sdk: default, decred, and native BDK (`-tags bdk`). The installer is bcommon's `sigbackend`; this package keeps the flag words and adds the decred verifier |
| `internal/pubsink` | The publisher's side: batcher, publisher, packet sources, the sheet store, and the send log |
| `internal/realtree` | The home on a regtest chain you run: wallet, pool, sheets, registration, lock, funding, minting through `producer.Payer`, the stamp source that never hands a stamp out twice, and the headers export |
| `internal/link`, `internal/linksock`, `internal/seal` | The unicast link, the TCP settings of its stream (segment size, keepalive, timeouts), and its sealing ([link.md](link.md)) |
| `internal/certspend`, `internal/stampslog` | The certificates held past their first check and checked again each minute, and the record of stamps used with its pruning |
| `internal/grants`, `internal/fwd`, `internal/attach`, `internal/site` | The site gateway: the signed static file, the forwarding table, the VRF and its attachments, one network at a gateway ([site.md](site.md)) |
| `internal/records`, `internal/members` | A network's grants and routes read as signed records (bvpc `vrec`), and who is a member, from the group the network record names ([site.md](site.md#records)) |
| `internal/chain`, `internal/announce`, `internal/flowtap` | The site gateway's own headers, its signed topic interest, and its link meter ([site.md](site.md#the-gateways-headers), [bflow-seam.md](bflow-seam.md#the-link-meter-flow5-v1)) |
| `internal/transit` | Hop links and the transit station: frames of an end-to-end link carried in hop carriers, checked and sent on ([site.md](site.md#transit)) |
| `internal/lab` | A synthetic chain for tests and `bgw-bench`: header store, Merkle proofs, keys |
| `internal/fakenode` | Tests only: a node and an arcade in process, mining real headers over real Merkle trees |
| `internal/bcatest` | Tests only: certified-address certificates on a test header store |
| `internal/docscheck` | Tests only: every `bench/` file the documents cite exists and is not gitignored |
| `cmd/*` | The six commands above |
| `bench/` | `bench/run.sh` (every benchmark and the end-to-end loop), `bench/summarize.py`, the GoBDK comparison module `bench/gobdkraw/`, and the recorded runs the documents cite in `bench/results/` |
| `scripts/` | `docker-smoke.sh` (the image's commands), `gen-third-party-licenses.py` (`LICENSE-THIRD-PARTY`) |
