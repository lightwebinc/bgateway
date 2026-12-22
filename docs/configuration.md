# Configuration

Every setting is a flag, so a unit file or a container command is the whole
configuration. The commands read **no environment variables**. The flag
lists below are taken from each command's `-h`; a bound given as "at most"
is enforced at startup, and a value past it is refused rather than clipped.

The files a router reads (the policy document, the headers file, flow
descriptors, the funded-state feed) are described after the flags, and the
container image at the end.

**Supported networks.** bgateway is a research prototype. Its commands run
on the synthetic lab chain built in process (`bgw-pub`, `bgw-sink`,
`bgw-bench`, `bgw-bca-mainnet`) and on a regtest chain you run (`bgw-pub
chain`, `bgw-pub -chain-home`). Neither mainnet nor testnet is supported:
the regtest home is funded by mining coinbase or by a wallet shown to be on
that same regtest chain, to a testnet and regtest address. A router
trusts whatever its `-headers` file names.

## bgw-router

```text
bgw-router -policy FILE (-headers FILE | -trust-any-root) (-listen ADDR | -in FILE) [flags]
```

The router refuses to start without `-policy`, without exactly one of
`-listen` and `-in`, and without exactly one of `-headers` and
`-trust-any-root`. It has no default listener: every address is given
explicitly.

### Input

| Flag | Default | Notes |
| --- | --- | --- |
| `-listen` | none | TCP address to read delivery-record streams from (a plane consumer's BEEF lane) |
| `-in` | none | a file of back-to-back delivery records to read instead (`-` is stdin). The router drains parked batches, writes its counters to stderr and exits |
| `-limit` | `open` | object bound: `open` (1 MiB) or `authenticated` (8 MiB). Also bounds a fetched tree's response |
| `-max-conns` | `64` | concurrent delivery connections; one past it is accepted and closed at once |
| `-idle-timeout` | `10m0s` | close a connection that sends no record header for this long (`0` = never) |
| `-record-timeout` | `1m0s` | close a connection that does not finish a record this long after its header (`0` = never) |
| `-max-inflight` | `67108864` (64 MiB) | bytes held by records being read or handled, across every connection (raised to one whole record) |

### Trust

| Flag | Default | Notes |
| --- | --- | --- |
| `-headers` | none | the blocks this router trusts: a file of `HEIGHT MERKLE_ROOT_HEX` or `HEIGHT HEADER_HEX` lines (see [the headers file](#the-headers-file)); whole headers are needed to bind certified addresses |
| `-trust-any-root` | `false` | LAB MEASUREMENT ONLY: accept every Merkle root. SPV cost is paid but trust is not anchored. Exclusive with `-headers`; logs a warning |
| `-flows` | none | a flow descriptor file, or a directory of `*.json` descriptors: the publishers' BCA parameters, for `certified` inner_src rules, and their registering trees as a tree source. Needs `-headers` |
| `-bca-lab-bits` | `0` | LAB ONLY: certify addresses under the lab proof-of-work rule with this minimum of leading zero header bits (`0` = the paper's rule, 16 x (sec + 2) zero bits). Needs `-flows`, or `-cert` under `-v2`; logs a warning |

A policy with a `certified` inner_src rule refuses to load without
`-flows`, and says so. At startup the router warns for every descriptor
whose registering header `-headers` does not hold as a whole header, or
holds as a different header: those addresses will be refused (fail closed).

### Verification

| Flag | Default | Notes |
| --- | --- | --- |
| `-sig-path` | `direct` | `direct` (the FORKID sighash plus one ECDSA verify) or `interpreter` (go-sdk's script engine) |
| `-backend` | `default` | ECDSA backend: `default` (go-sdk), `decred`, or `bdk` (the BSV node's native secp256k1, only in a binary built with `-tags bdk` and cgo; the container image is pure Go and has no `bdk`) |

### Tree cache and pending trees

| Flag | Default | Bound | Notes |
| --- | --- | --- | --- |
| `-max-trees` | `4096` | at most 1048576 | funding trees held; an evicted tree is retired and its carriers refused |
| `-max-trees-per-publisher` | `256` | | trees one publisher may hold; past it, that publisher's least recently used tree is evicted |
| `-max-pending` | `1024` | at most 1048576 | pending trees: BUMP and derivation verified, no signed carrier yet |
| `-max-pending-bytes` | `16777216` (16 MiB) | at most 1073741824 (1 GiB) | estimated bytes the pending trees hold; a larger tree is never held pending |
| `-max-pending-per-publisher` | `8` | at most `-max-pending` | pending trees of one publisher; past it, its own least recently used goes |

A pending bound of `0` takes the default; a negative bound, or one above its
cap, is refused.

### Park and tree fetch

| Flag | Default | Bound | Notes |
| --- | --- | --- | --- |
| `-park-max-age` | `2s` | at most `1m0s` | how long a txid-only batch whose tree is not known yet waits for it (the tree-carrying batch, or a fetch) before it is refused as `tree_miss`; sized from the measured repair tail |
| `-park-max` | `4096` | at most 1048576 | batches parked at once; past it the oldest is refused as `park_full` |
| `-park-max-bytes` | `33554432` (32 MiB) | at most 1073741824 (1 GiB) | bytes the parked batches hold |
| `-park-max-per-publisher` | `1024` | at most `-park-max` | parked batches of one claimed publisher |
| `-park-max-per-tree` | `256` | at most `-park-max` | parked batches waiting for one tree |
| `-tree-fetch-url` | none | | on a tree miss, `GET <url>/tree/<txid>` (Atomic BEEF) while the batches wait; the tree gets the full tree check before use. With `-flows`, the descriptors' trees are asked first |
| `-tree-fetch-timeout` | `1s` | at most `1m0s` | one tree fetch, response included |
| `-tree-fetch-queue` | `64` | at most 4096 | trees waiting for a fetch slot when all 16 are busy, one entry per txid, first in first out; past it a fetch is dropped (`tree_fetch_dropped_full_total`) and a later batch parking for that tree may ask again |
| `-tree-fetch-attempts` | `3` | at most 16 | fetches of one tree while its batches wait: the first, then retries of a failed one (an error, a spent rate or a timeout; not a definite miss) after a backoff of an eighth of `-park-max-age` that doubles each time (250 ms, then 500 ms at the default age) |

A park bound of `0` takes the default. Claims the router cannot tie to a
verified tree, the allow list or a flow descriptor hold at most a quarter of
the park and evict only each other. Every batch is checked before it parks,
its one signature included, under the claimed publisher's flow key
([architecture.md](architecture.md#parking-and-tree-sources)); the key comes
from a held tree, a memo of 1,024 derived keys, or a derivation, and
unknown claims together get 64 derivations a second (burst 64), past which
their batch is refused as `park_full`. Those bounds are built in, not
flags.

At most 16 tree fetches run at once (built in). A tree's attempts are kept
with its parked batches: a queued or retrying fetch whose batches have all
been released or expired is dropped rather than started
(`tree_fetch_abandoned_total{reason="nothing_waits"}`), one whose attempts
are spent is given up (`{reason="attempts_spent"}`), and a tree parked for
afresh later starts with fresh attempts. So the fetches for one wait are
bounded by 16 in flight, `-tree-fetch-queue` waiting and
`-tree-fetch-attempts` per tree, and the HTTP source's own bounds below
apply to every attempt. The HTTP fetch sends one request per
txid, remembers misses for 5 s, and is rate limited per known publisher
(4 per second, burst 8), across every unknown claim together (2 per second,
burst 4) and globally (32 per second, burst 32); those rates are built in,
not flags.

### Emit and metrics

| Flag | Default | Notes |
| --- | --- | --- |
| `-policy` | none, required | the policy B document ([below](#the-policy-document)) |
| `-emit` | `discard` | `udp:HOST:PORT` (each inner packet as one datagram's payload), `tun:NAME` (Linux; needs `CAP_NET_ADMIN` or a persistent device), or `discard` |
| `-metrics` | none (off) | address to serve Prometheus text on at `/metrics` |
| `-trace` | `false` | one line per record to stderr: each refusal with its reason, and each verified batch's carrier txid, publisher, tree output, age (router clock minus the publisher's created stamp) and inner packets with what became of each |
| `-meter-publishers` | `64` | publishers metered under their own label, by verified bytes; the rest are `other` (`0` = every publisher is `other`, at most 1024) |

### The bflow seam

| Flag | Default | Notes |
| --- | --- | --- |
| `-usage-listen` | none (off) | a loopback IP literal and port to serve the usage tap on: `GET /v1/usage` (JSON lines of `bgw-v1` leaves) and `/v1/bflow/usage` (bflow's tap document); anything not loopback is refused |
| `-usage-period` | `1m0s` | tap period, whole seconds, aligned to the unix epoch (match the bflow contract's `interval_sec`) |
| `-usage-ring` | `256` | tap records held (at most 65536) |
| `-usage-ring-bytes` | `16777216` (16 MiB) | bytes the tap's records may hold (the newest record is always kept) |
| `-usage-max-keys` | `2048` | (publisher, topic, destination class) keys metered per epoch (at most 2048); a batch that needs a new key past it is shed with reason `unmetered` |
| `-funded-feed` | none | bflow's funded-state feed, polled: `http://<loopback IP>:<port>/v1/funded`, or a file. Needs a policy with a `funded` rule, and a policy with one needs this flag |
| `-funded-poll` | `1s` | feed poll interval |

The contract behind these flags, the leaf and feed formats, and the
failure behavior are in [bflow-seam.md](bflow-seam.md).

### Record version 2

| Flag | Default | Notes |
| --- | --- | --- |
| `-v2` | off | read record version 2: each object is checked as a batch on a stamp of a sheet, by the checker every version 2 station shares (`internal/fabric`). A router reads one version: with `-v2` a version 1 record is refused |
| `-stamps-log` | none | the file that records the stamps used, so a restart does not take a batch twice. Required with `-v2 -listen`; without it (`-in` only) the record lives in memory. One router holds the file at a time (a lock file sits beside it) |
| `-stamps-sync` | `1s` | how often the record of stamps used is written through to disk. A stop that is not a clean exit forgets the stamps used since the last write: those batches could be taken once more after the restart |
| `-cert` | none | a certificate of an inner address of a publisher's (`bgw-pub chain cert -out`), for certified `inner_src` rules; repeat for more (at most 4096 files of at most 16 KiB) |

Under `-v2`:

- The park flags (`-park-*`) bound batches that wait for a sheet, and
  `-tree-fetch-url`, `-tree-fetch-timeout` and `-tree-fetch-attempts` fetch
  sheets (`GET <url>/tree/<txid>`, which `bgw-pub -v2 -tree-listen` serves).
  At most 8 sheets are fetched at once; `-tree-fetch-queue` does not apply:
  with every slot busy, the next batch that parks for the sheet asks again.
- A batch that parks is checked again when its sheet arrives, by a fetch or
  inside a later batch (also one that is itself refused), and is refused as
  `sheet_miss` at `-park-max-age`. A batch refused before policy
  (`sheet_miss`, `park_full`, `wrong_network` and the like) leaves its stamp
  unused; a batch that passes the check and is then dropped by policy has
  used its stamp. Batches of one sheet may be emitted out of arrival order
  across a park.
- A sheet is fetched at most `-tree-fetch-attempts` times while its batches
  wait. A fetch that fails is tried again after an eighth of
  `-park-max-age`, then double that; a sheet the source does not have is
  not asked for again.
- When a batch parks, its publisher is only claimed: the sheet that would
  prove it is what is missing. A record forged under an admitted
  publisher's key therefore parks and starts a fetch under that
  publisher's share, and can crowd out that publisher's own waiting
  batches and fetches until its sheets are held. Carry sheets in band
  (`bgw-pub -tree-every`) where forged input is possible. A publisher gets
  its own park share when the policy lists it or a batch of its passed
  here; every other claim shares a quarter of the park.
- The record of stamps used grows by one entry (72 bytes) for every batch
  taken and is not pruned yet. When a write to it fails, every later batch
  is refused as `unavailable` until the router is restarted, and
  `bgw_router_v2_stamps_sync_errors_total` climbs.
- A record names its network by TopicID. It is served when the policy's
  `topic` list holds a name with that TopicID. A version 2 record carries
  no mode: the policy treats it as a publisher that takes either, so it is
  stripped and emitted when the policy's `mode` allows that.
- A certified `inner_src` rule is answered from `-cert`: a packet passes
  when the batch's publisher is the registrant of a certificate for
  exactly the packet's source address. Each certificate is checked once,
  at start, under the registrant's own key and the header the router holds
  for its block (`-headers` with whole headers; `-bca-lab-bits` selects
  the lab work rule); one that does not verify stops the router. A policy
  with a certified rule and no `-cert` is refused at start, and so is
  `-flows`, which is version 1's. Certificates are read at start only:
  restart the router to add or drop one. A registration withdrawn (its
  output spent) after that is not noticed: drop the file and restart.
- `-sig-path`, `-max-trees*` and `-max-pending*` do not apply. A sheet needs
  one confirmation and a face value of at least 1 satoshi a stamp.
- The counters are `bgw_router_v2_*`: accepted, refused per reason (the
  checker's reasons, plus `delivery`, `park_full` and `panic`), sheets held
  and evicted, the park, sheet fetches, the record of stamps used, and with
  `-cert` the certificates held and the packets certified or not. The
  policy, emit and usage counters are the same as version 1. In the
  per-publisher counters every refusal before policy is counted under the
  unknown publisher: a refused batch's publisher is not proven.

## The policy document

A JSON object, at most 1 MiB. Unknown fields and trailing data are refused,
so a typo cannot silently widen what a router forwards. Empty allow lists
fail closed: a policy with no topics serves none, and one with no
`inner_src` or `inner_dst` prefixes forwards nothing.

| Member | Type | Meaning |
| --- | --- | --- |
| `publisher` | `{"allow": [...], "block": [...], "any_funded": bool}` | identity keys as 66 hex characters (compressed). `block` wins; `any_funded` admits every publisher not blocked |
| `topic` | `[string]` | the topics served |
| `inner_src` | `[{"prefix": "...", "certified": bool}]` | prefixes allowed as inner source; the longest match decides; `certified` also requires a Bitcoin-Certified Address (needs `-flows`) |
| `inner_dst` | `{"prefixes": [...], "groups": [...]}` | unicast prefixes forwarded, and multicast groups allowed for re-emission (each must be a multicast prefix) |
| `proto_port` | `{"default": "allow" or "deny", "rules": [...]}` | an ordered 5-tuple filter; the first matching rule decides. A rule has `proto`, `src`, `dst`, `src_ports`, `dst_ports` (a port or `LOW-HIGH`) and a required `action`; zero or empty fields match anything, and a rule with ports never matches a packet without them |
| `rewrite` | `{"nptv6": [...], "dscp": n, "decrement_hop_limit": bool}` | NPTv6 rules `{"inside", "outside", "field": "src" or "dst"}` (two IPv6 prefixes of one length, /1 to /48); DSCP 0 to 63; the hop limit is decremented unless set `false` |
| `mtu` | integer | the largest inner packet accepted, 20 to 9000; `0` means 1280 |
| `rate` | `{"packets_per_second", "bytes_per_second", "burst_packets", "burst_bytes", "max_batch_packets"}` | a per-publisher token bucket; `0` is unlimited. A burst left at 0 is one second of the rate (at least one packet, and the MTU for bytes); an explicit burst below that is refused |
| `mode` | `{"strip_emit": bool, "beef_through": [...]}` | strip-and-emit is on unless set `false`; BEEF-through next hops (not built) |
| `mixed_families` | bool | allow a batch to mix IPv4 and IPv6 packets |
| `max_age_ms` | integer | the router's own age policy: a batch created longer ago is dropped as `late` |
| `allow_source_routed` | bool | admit packets whose header destination is not their final one (an IPv6 Routing header with segments left, an IPv4 source route); off by default |
| `funded` | `{"unknown", "credit_window_ms", "throttle"}` | gate every publisher on bflow's funded-state feed ([bflow-seam.md](bflow-seam.md)); `credit_window_ms` at most 24 h |
| `terms` | any | carried for the commercial layer; not read |

A minimal policy for the lab publisher's synthetic packets (source
`2001:db8::1`, destination `2001:db8::2`):

```json
{
  "publisher": {"any_funded": true},
  "topic": ["tm_bgw_lab"],
  "inner_src": [{"prefix": "2001:db8::/48"}],
  "inner_dst": {"prefixes": ["2001:db8::/48"]},
  "proto_port": {"default": "allow"},
  "rewrite": {"nptv6": [{"inside": "2001:db8::/48", "outside": "2001:db8:99::/48", "field": "src"}]},
  "mtu": 1500
}
```

The router's usage tap names the policy by the SHA-256 of this document.

## The headers file

One block per line, blank lines and lines starting with `#` skipped, at
most 256 MiB (a larger file is refused whole):

```text
# HEIGHT MERKLE_ROOT (64 hex, the usual reversed chainhash order)
1001 <64 hex characters>
# HEIGHT HEADER (the whole 80-byte header in wire order, 160 hex characters)
1002 <160 hex characters>
```

A whole-header line registers the header and its root. Certified addresses
need whole headers: the checker binds a certified header byte for byte to
the one this file holds at the proof's height. A second line for a height
is refused, so the file can never trust two blocks at one height. For a
regtest chain you run, `bgw-pub chain headers` writes this file
([below](#bgw-pub-chain)).

## The flow descriptor

One JSON document per file (a directory of `*.json` files makes a store of
at most 1024). Version 1 is the prototype's schema, not a frozen format:

| Member | Meaning |
| --- | --- |
| `version` | `1` |
| `publisher` | the compressed identity key, 66 hex |
| `topic` | the flow's topic |
| `trees` | the funding tree txids (at most 1024) |
| `registrations` | per registering tree (at most 8): `tx` (the raw transaction, hex), `header` (the 80-byte header of the block that mined it, hex), `bump` (its BRC-74 path in that block, hex) |
| `addresses` | per certified address: `address`, `prefix` (a /64), `registration` (the registering tree's txid), `modifier` (16 bytes, hex), `collision_count` (0 to 2), `modifier_proof` (`index`, `size`, `path`) |

Parsing is strict and bounded: unknown and duplicate keys, and keys not
spelled in lowercase ASCII letters and underscores, are refused; every list
and hex string is bounded before it is decoded. The package checks structure
and internal consistency; whether an address is certified is the router's
checker's question, asked per inner packet. A descriptor fetched as a
committed record of the publisher, through lookup, is not built.

## bgw-pub

```text
bgw-pub [flags]
```

| Flag | Default | Notes |
| --- | --- | --- |
| `-addr` | `[::1]:8725` | ingress TCP address: the plane's open port (8725) or the BEEF lane (8728) |
| `-topic` | `tm_bgw_lab` | the one topic every submission names (1 to 64 bytes) |
| `-batch-packets` | `8` | batch size in packets (maxPackets, 1 to 256); a comma list runs one phase per size, e.g. `1,8,16,64` |
| `-batch-bytes` | `983040` | batch packet-byte bound (maxBytes), 9000 to 983040 |
| `-batch-wait` | `5ms` | batch time bound from its first packet (maxWait), above 0. The publisher warns when a batch size cannot fill in time at `-rate` |
| `-packet-size` | `1280` | synthetic IPv6/UDP packet size, 56 to 9000 bytes |
| `-pcap` | none | read packets from this classic pcap file instead (pcapng is refused; reopened per phase) |
| `-tun` | none | read the packets the kernel routes into this TUN device instead (Linux, `CAP_NET_ADMIN`): a live source, unpaced, one phase, until interrupted unless `-count` is set. With `bgw-router -emit tun:` on the far side it carries a live IP path, such as a ping. Not with `-pcap` |
| `-rate` | `1000` | packets per second offered to the batcher (`0` = as fast as possible) |
| `-count` | `1000` | packets per phase (`0` = until interrupted; one phase only) |
| `-phase-gap` | `2s` | pause between phases |
| `-log` | `bgw-send.log` | send log path (`-` = stdout); appended to |
| `-mode` | `strip` | batch record mode: `strip`, `beef` or `either` |
| `-limit` | `open` | object bound: `open` (1 MiB) or `authenticated` (8 MiB) |
| `-lab-depth` | `20` | synthetic BUMP depth of the lab funding trees, 1 to 32 |
| `-tree-outputs` | `256` | funding outputs per lab tree (M), 1 to 4096 |
| `-tree-every` | `0` | also carry the tree (Atomic BEEF) in every Nth batch of a tree (`0` = the first batch only). Under `-v2`, the sheet, by stamp number |
| `-tree-listen` | none (off) | serve this publisher's own trees at `GET /tree/<txid>` (Atomic BEEF) on this address, for a router's `-tree-fetch-url`. It serves the 64 most recent trees, and keeps serving 3 s after the run. Under `-v2` it serves the sheets |
| `-identity` | `bgw-pub lab publisher` | label the lab identity key is derived from |
| `-seed` | `0` | run seed for the lab chain and funder key (`0` = random per run; the send log header records it). Two runs with the same seed and `-identity` spend the same outpoints, which a router refuses as double spends |
| `-seq-start` | `0` | first batch seq (`0` = the current unix microseconds, unique across runs) |
| `-deliver` | `false` | LAB ONLY: write each submission as the BRC-149 delivery record the plane would hand a consumer, straight to a router's `-listen` or a sink's `-addr`, with no plane in between |
| `-chain-home` | none | LAB ONLY: spend the funding trees minted on a regtest chain you run and kept in this home (`bgw-pub chain mint`) instead of minting lab trees. It never mines and never mints; with no tree left it stops. `-lab-depth`, `-tree-outputs`, `-seed` and `-identity` shape lab trees and are refused with it |
| `-v2` | off | publish record version 2: each batch on a stamp of the home's version 2 sheets (`bgw-pub chain mint -v2`), as a BEEF object a version 2 checker takes (`internal/fabric`). Needs `-chain-home`. The sheet rides in the first object of a run on it and, with `-tree-every N`, on every stamp whose number is a multiple of N; `-tree-listen` serves the sheets. `-mode` is ignored and `-src certified` is refused: a sheet carries no address, so give `-src` the station's certified address (`bgw-pub chain cert` prints it). An empty `-src` is `2001:db8::1`. A router reads these with `bgw-router -v2` |
| `-trace` | `false` | one line per published carrier to stderr: its txid, the tree output it spends, its encoding and size, and a summary of each inner packet |
| `-src` | none | the synthetic packets' IPv6 source: an address, or `certified`, the certified address of the tree each batch spends (needs `-chain-home`, where it is the default unless `-v2`; each packet's UDP checksum is recomputed). Empty in lab mode or under `-v2` is `2001:db8::1`. Not with `-pcap` or `-tun` |

The identity key for the default `-identity` is
`037c915e4692113478b55052e5c0fefdc705af5c89396b7e2ee53ce4159f5c3b35`, a lab
key derived from a public label; the router's usage tap and its metrics
(first 16 hex characters) name publishers by this key.

## bgw-pub chain

```text
bgw-pub chain init    -home DIR
bgw-pub chain fund    -home DIR -asset URL -from-wallet URL -sats N -header-source SPEC
bgw-pub chain fund    -home DIR -asset URL -take TXID -header-source SPEC
bgw-pub chain fund    -home DIR -asset URL -forget TXID
bgw-pub chain fund    -home DIR -rpc URL -asset URL -blocks N
bgw-pub chain register -home DIR -asset URL -settle arcade:URL|rpc [-rpc URL] [flags]
bgw-pub chain cert    -home DIR [-modifier N] [-count N] [-out FILE]
bgw-pub chain topic   -home DIR -out FILE [-n N]
bgw-pub chain mint    -home DIR -asset URL -settle arcade:URL|rpc [-rpc URL] [-v2 | -topic-sheet] [flags]
bgw-pub chain prove   -home DIR -asset URL [flags]
bgw-pub chain status  -home DIR [-asset URL]
bgw-pub chain headers -asset URL -from HEIGHT [-to HEIGHT] [-out FILE]
```

LAB ONLY: bgateway funding trees minted on a regtest chain you run (a
Teranode regtest node), kept in a home directory
([architecture.md](architecture.md#real-chain-trees-regtest)). No endpoint
has a default. There is no mainnet or testnet path: coin enters the pool
only through `fund`, which mines it or has a wallet on the chain pay it.

| Command | What it does |
| --- | --- |
| `init` | creates the home: a new lab identity key and an empty coin pool. The directory must not exist, or be empty and 0700; it must not be inside a repository. Prints the identity key and the funding address |
| `fund` | With `-from-wallet`: a BRC-100 wallet on the lab's chain pays `-sats` to the home's funding key and broadcasts; the payment is taken into the pool once it mines, its proof checked against `-header-source`. Nothing is mined and no node credentials are needed. Before the wallet is asked, three things must be on one chain: the node's tip and the block below it must carry the regtest target (`207fffff`), the header source must hold that block, and the wallet must say it is on a test network and answer that block's header byte for byte. A payment is written down in the home before its block is waited for; one not taken when the wait ends is named by its txid, is not paid again (a second `-from-wallet` is refused while one waits; `status` lists it), and is taken once mined with `-take TXID`. `-take` takes any mined payment to the home's funding key on that chain, once. A payment that never reached a block (the wallet's transaction was dropped, or the chain was reset) would block `-from-wallet` for good: `-forget TXID` ends the wait, and is refused while the node shows the payment mined. While a payment waits the home's state file carries version 3, which a build from before this refuses to open. The four ways (`-from-wallet`, `-take`, `-forget`, `-blocks`) do not mix: a flag of another way is an error. Without them: coinbase: only on a regtest chain you run (development and tests). Mines `-blocks` blocks through the node's `generatetoaddress`, paying the home's funding key (a testnet and regtest address, version 0x6f; a mainnet form is refused), and adds their coinbase to the pool. A coinbase is spendable once 100 blocks bury it |
| `register` | mints the station's one registration (bcommon `bca`): a transaction of its own whose output commits to `-modifiers` random modifiers for `-prefix`, locked and signed under the station's registration key. Fee from the pool, settled, its proof awaited, the block's header read from the node, the first address verified under the lab rule. A second `register` is refused. One that was settled, or whose settlement had no verdict (it may yet mine), is kept pending and finished by `prove`, which proves pending trees first so a stuck registration holds none back; `register -forget` ends one that will never mine (dropped, double-spent, or the chain reset), refused while the node shows it mined or still holds it, and returns its fee coin to the pool when the node shows that coin unspent. Every version 2 sheet minted after it carries stamps only. While the home holds it, its state file carries version 5 |
| `cert` | writes the station's certificate (bcommon `bca` encoding, magic `cac` 0x02, carrying the station's acceptance of the registration's outpoint) for modifier `-modifier` at collision count `-count`, to `-out` or as hex to stdout, and prints the address it certifies |
| `mint` | mints one funding tree: fee from the pool, settled, its proof awaited, the certified address derived from the real header and verified under the lab rule, the flow descriptor written. Prints the tree's txid, height, block, the header's leading zero bits, the certified address and the descriptor's path |
| `prove` | waits again for a tree whose mint ended after it was settled but before its proof arrived, and finishes it |
| `status` | the identity, the funding address, the pool (spendable and immature at the node's tip with `-asset`) and every tree with its reserved outputs |
| `headers` | writes whole headers for heights `-from` to `-to` as a router's `-headers` file, after checking each (its hash, its link to the next, its work against its own nBits, both ends against the heights the node names); reports the headers' nBits and leading zero bits |

| Flag | Commands | Default | Notes |
| --- | --- | --- | --- |
| `-home` | all but `headers` | none, required | the home directory |
| `-rpc` | `fund`, `mint`, `register` | none | the node's JSON-RPC URL; `mint` needs it only with `-settle rpc` |
| `-rpc-auth` | `fund`, `mint`, `register` | the home's `rpc-auth` when it exists | a file holding the node's RPC credentials as one line `user:password`, mode 0600 (a file with any group or other permission is refused). Read, never printed or logged; no credentials at all is allowed |
| `-asset` | `fund`, `mint`, `register`, `prove`, `headers`; optional for `status` | none | the node's asset API base URL |
| `-settle` | `mint`, `register` | none, required | `arcade:URL` (an ARC-compatible arcade: `POST /tx`, `GET /tx/{id}`) or `rpc` (the node's `sendrawtransaction` at `-rpc`) |
| `-from-wallet` | `fund` | none | a BRC-100 wallet that pays the home: `json+http://127.0.0.1:PORT` (a desktop wallet's JSON interface) or `http://127.0.0.1:PORT` (the wallet wire), on this host only: the gated form for a wallet on another machine is refused |
| `-take` | `fund` | none | the txid of a mined payment to the home's funding key to take into the pool; needs `-header-source` |
| `-sats` | `fund` | none, required with `-from-wallet` | satoshis the wallet pays |
| `-forget` | `fund` | none | the txid of a waiting payment that never reached a block: stop waiting for it |
| `-header-source` | `fund` | none, required with `-from-wallet` and `-take` | where the payment's proof is checked, in bcommon's header source form (a header daemon: `chaintracks:http://127.0.0.1:8090/chaintracks/v2`) |
| `-blocks` | `fund` | none; this or `-from-wallet` | coinbase: only on a regtest chain you run (development and tests). Blocks to mine, 1 to 1000 |
| `-batch` | `fund` | `30` | coinbase: only on a regtest chain you run (development and tests). Blocks per `generatetoaddress` call |
| `-outputs` | `mint` | `64` | funding outputs in the tree (M), 1 to 4096 |
| `-sats` | `mint` | `1` | satoshis in each funding output |
| `-topic` | `mint` | `tm_bgw_lab` | the topic whose flow descriptor names the tree (`flows/<topic>.json`, one per topic, naming every tree minted under it and the addresses of the 8 most recent) |
| `-prefix` | `mint`, `register` | `2001:db8:0:1::/64` | the /64 the registration names: the certified address's subnet |
| `-modifiers` | `mint`, `register` | `8` | modifiers the registration commits to, 1 to 32 |
| `-lab-bits` | `mint`, `register`, `prove` | `1` | LAB ONLY: the lab work rule the certified address is verified under against the real header. A tree whose header has fewer leading zero bits is still kept (it is mined), and the command says so and exits non-zero. A router's `-bca-lab-bits` must not ask for more than the header carries |
| `-forget` | `register` | off | end a pending registration that will never mine; needs only `-home` and `-asset` |
| `-modifier`, `-count` | `cert` | `0`, `0` | the modifier (by its place in the registration) and the collision count (0 to 2) |
| `-out` | `cert` | stdout, as hex | the certificate file, written 0600 |
| `-timeout` | `mint`, `register`, `prove` | `10m0s` | the wait for the tree's proof |
| `-poll` | `mint`, `register`, `prove` | `5s` | how often the node is asked whether the tree mined |
| `-from`, `-to` | `headers` | none, and the tip | the heights to export (at most 100,000) |
| `-out` | `headers` | `-` (stdout) | the headers file, written only when every header checks |

The fee is bcommon's `mint.LegacyFees`, 1 satoshi a byte with a 250 satoshi
floor, and the change goes back to the home's funding key. The home's
files: `identity.json` (the lab key) and `wallet.json` (the pool), both
bcommon's embedded wallet; `bgateway.json` (the trees: raw tree, BUMP,
block, whole header, the header's leading zero bits, modifiers, prefix,
address, reserved outputs); `stamps.json` (how many stamps of each
version 2 sheet are reserved, once `bgw-link` has run: the live count,
where `bgateway.json` may hold an older, lower one); `flows/`; `lock`;
and `rpc-auth` when the operator puts it there. None of it belongs in a repository.

## bgw-pub register

```text
bgw-pub register -wallet URL -dir DIR -prefix P/64 [-modifiers N]
bgw-pub register -wallet URL -dir DIR -finish -header-source SPEC [-spends SPEC] [-lab-bits N]
```

A station's certified-address registration (bcommon `bca`) paid by a
BRC-100 wallet on this host: the wallet's identity key is the station's,
the wallet signs the registration under its own registration key and asks
its user to approve the payment (one output of 1 sat into the basket
`bgateway registration`, and its fee). bgw-pub holds no key and no coin.
This is how a registration on a real chain is made; `bgw-pub chain register`
is the lab's.

The first form draws the modifiers, has the wallet sign the registration
and writes `DIR/registration.json` (the identity key, prefix and modifiers)
before the wallet is asked to pay. The txid is written the moment the
wallet names it, before anything else is read; then the transaction and the
registration's output. A wallet error does not prove nothing was paid (a
call that timed out may have been signed and broadcast): the file is kept,
and `-finish` looks for the registration in the wallet's basket by its
modifiers, prefix and identity. Only when the wallet shows no such payment
once it has settled may the file be removed. A second registration in the
same `-dir` is refused. Once the payment is mined, `-finish` checks that the
wallet is the registration's, reads the transaction and its proof from the
wallet (the proof from `-spends` when the wallet has not recorded it yet) and the block's header from `-header-source`, checks the proof
against the header, asks the chain (`-spends`, not the wallet) that the
output is unspent (a spent one has withdrawn its addresses), has the wallet
sign once for the registration's outpoint (the acceptance every certificate
carries: a copy of the lock in someone else's transaction certifies
nothing; the wallet may ask for approval), and writes a
certificate for every modifier at collision count 0 (`DIR/cert-N.bin`,
0600), each verified under the paper's rule first. It prints one line per
address: its place, the address and the certificate file.

| Flag | Default | Notes |
| --- | --- | --- |
| `-wallet` | none, required | the wallet: `json+http://127.0.0.1:PORT` (a desktop wallet's JSON interface) or `http://127.0.0.1:PORT` (the wallet wire), this host only |
| `-dir` | none, required | where the registration and its certificates are kept (created 0700) |
| `-prefix` | none, required to make one | the /64 the addresses sit in |
| `-modifiers` | `8` | modifiers committed to, one address each, 1 to 32 |
| `-finish` | off | finish a mined registration |
| `-header-source` | none, required with `-finish` | where the block's header is read, in bcommon's header source form; one that serves header fields (`woc:main`, `chaintracks:URL`), not a native source |
| `-spends` | WhatsOnChain of the header source's network, when that is `woc:main` or `woc:test`; otherwise required | with `-finish`: where the chain is asked whether the registration output is unspent, and for its proof when the wallet has none yet: `woc:main`, `woc:test` or `asset:URL` (a node's asset API) |
| `-lab-bits` | `0` (the paper's rule) | with `-finish`: check under the lab rule of this many zero bits against a regtest chain instead (tests and the lab) |

## bgw-link

```text
bgw-link -home DIR -peer HEX -headers FILE -seen FILE -listen ADDR [flags]
bgw-link -home DIR -peer HEX -headers FILE -seen FILE -dial ADDR   [flags]
```

LAB ONLY. One end of a unicast link ([link.md](link.md)). No flag but the
ones in the table has a default that reaches outside the host.

| Flag | Default | Meaning |
|---|---|---|
| `-home` | required | the lab home: this gateway's identity and its version 2 sheets (`bgw-pub chain mint -v2`). One process holds a home |
| `-peer` | required | the other gateway's identity key, 66 hex characters. It is the one publisher allowed |
| `-headers` | required | the blocks this gateway trusts ([the headers file](#the-headers-file)); it must hold the blocks of both ends' sheets |
| `-seen` | required | the record of stamps used, a file this gateway alone holds. Keep it across runs: without it a batch could be delivered twice |
| `-listen`, `-dial` | exactly one | accept the peer's stream, one at a time, or open it. The end that listens spends nothing on a stream until the peer's first offer has verified, and ends a stream that brings none within 10 s: connecting costs a stranger's target no stamp. The first offer must also have been made within the last 70 s, so an older one of the peer's shown again by someone else is not answered. Still, a stranger who holds the one stream keeps the peer out for those 10 s: listen where only the peer can reach |
| `-topic` | `tm_bgw_link` | the network's topic name; the network is its TopicID. The same at both ends. A provable name (`tm_pt_...`) needs `-topic-proof` and turns on the network's prefix ([link.md](link.md#names-and-addresses)) |
| `-topic-proof` | none | the ownership proof of a provable topic (`bgw-pub chain topic`), checked once at start against `-headers` |
| `-cert` | none | a certificate of an inner address of this gateway's (`bgw-pub chain cert -out`), shown to the peer on every stream; repeat for more, at most 16 |
| `-certified` | off | deliver a packet only from an address the peer has shown a certificate for. `-headers` must hold whole headers for the blocks of the peer's registrations |
| `-lab-bits` | `0` | LAB ONLY: check the peer's certificates under the lab work rule with this many leading zero header bits; 0 is the real rule |
| `-source` | a documentation address | with `-count`: the made packets' source address |
| `-period` | `1h` | how often a new one-time key is offered, at least 2 minutes. The same at both ends |
| `-min-value` | `1` | least face value of a stamp, in satoshis |
| `-max-age` | `144` | how many blocks below the tip a sheet may lie; 0 is any. The tip is the highest block in `-headers`. This gateway's own sheets older than that are not spent (the peer is taken to hold the same headers and limit), and the command says how many stamps that leaves unused |
| `-allow-clear` | off | deliver a batch that is not sealed |
| `-tun` | none | read packets from this TUN device and write delivered packets to it (Linux). Traffic the link cannot take is dropped, not queued. Not with `-count` |
| `-count`, `-rate`, `-packet-size` | `0`, `1000`, `1280` | with no `-tun`: make this many IPv6/UDP packets, at this many a second (0 is as fast as the link takes them) |
| `-batch-packets`, `-batch-wait` | `8`, `5ms` | packets in a batch, and the longest one waits for its batch to fill |
| `-pad` | `0` | zero bytes of padding inside each sealed body |
| `-retry` | `5s` | wait between tries to connect, at least 1 s: every stream costs the end that dials one stamp for its offer, and the end that listens one once that offer verifies. When a stream ends and the peer took no offer of ours, the end that dials says so and doubles its wait each time, up to `-period`; the end that listens does not wait at all after a stream that brought no offer |
| `-linger` | `1s` | with `-count`, how long to stay up after the last packet |
| `-stats` | `0` | write the counters to stderr this often |

On exit it writes one JSON line of counters to stdout: batches and packets
sent and delivered (`batches_sent`, `packets_sent`, `batches_delivered`,
`packets_delivered`), `stamps_left`, the offers taken and passed over, and
one count for each reason something was dropped or put off:

| Counter | Counts |
|---|---|
| `sends_without_offer` | batches from `-tun` dropped because the peer's offer was not held or no stream was up |
| `tun_dropped` | packets from `-tun` dropped because the link was slower than the traffic |
| `send_errors` | batches not sent for any other reason |
| `duplicates`, `double_use`, `stale`, `refused`, `not_allowed`, `wrong_network`, `clear_refused`, `unopened`, `bad_body`, `bad_offer` | arriving records refused, by reason ([link.md](link.md)) |
| `parked`, `park_full`, `park_aged` | carriers held for their sheet; dropped because too many were held; dropped because the sheet did not come within 30 s |
| `skipped` | frames of a kind, payload type or suite this build does not know; a certificate where none is asked for |
| `certificates_taken`, `certificates_refused`, `certificates_early` | the peer's certificates that verified; that did not, or came after the 16th; that came before its first offer and were not looked at |
| `not_ipv6`, `outside_prefix`, `forged_source` | packets dropped where sources are checked (a provable name, or `-certified`): not IPv6; source outside the network's prefix; source not certified by the peer |
| `sync_failed`, `replies_dropped`, `emit_errors` | the record of stamps used did not reach the disk; replies not written; delivered packets the device refused |

The exit status is 0 on a clean end (a signal included). It is 2 for a flag
that does not parse or a stray argument, and 1 when a flag's value is
refused, when `-listen` cannot be bound, when the home has no stamp to start
with, when the stamps run out or a reservation cannot be written to the
home, at either end and for an offer as for a batch (the command stops and
does not redial, which would only cost the peer its stamps), and when
`-count` packets were asked for and, with no signal, not all were sent.

Stamps are reserved in the home 16 at a time before any is handed out, so a
run that is killed loses up to 15 unused stamps and never repeats one. A
clean end (a signal, or `-count` done) gives the unused ones back.
The reservations are written to `stamps.json`, a small file of its own:
`bgateway.json` holds every sheet's transaction and is megabytes in a home
with many sheets. The two files belong together: a home that has used
`stamps.json` does not open without it, nor with one that holds less than
`bgateway.json`, and does not open in an older build. Copy a home whole or
not at all: an old `stamps.json` that still holds as much as
`bgateway.json` cannot be told from the true one, and stamps would repeat.

## bgw-sink

```text
bgw-sink [flags]                             listen and log (the default)
bgw-sink report -send FILE -recv FILE        join a send log and a receive log
bgw-sink relay -listen ADDR -to ADDR         loopback stand-in for the plane
```

### Listen

| Flag | Default | Notes |
| --- | --- | --- |
| `-addr` | `[::1]:9171` | listen address of the consumer's BEEF lane (the edge listener dials it) |
| `-topic` | `tm_bgw_lab` | elected topic names, comma separated |
| `-log` | `bgw-recv.log` | receive log path (`-` = stdout); appended to |
| `-verify` | `none` | `none`, or `spv-anyroot`: signatures and Merkle paths computed with every root accepted, so it measures verify cost and never trust |
| `-park-max-age` | `2s` | with `-verify`: how long a txid-only batch waits for its tree before it is logged as `tree_miss` (`0` = the default; at most `1m`) |
| `-backend` | `default` | ECDSA verifier: `default`, `decred`, or `bdk` (with `-tags bdk`) |
| `-limit` | `open` | object bound: `open` (1 MiB) or `authenticated` (8 MiB) |
| `-count` | `0` | exit after this many batches (`0` = until interrupted) |
| `-queue` | `64` | per-connection handler queue depth |
| `-idle` | `10m0s` | drop a lane connection idle this long (the edge redials) |

### report

| Flag | Default | Notes |
| --- | --- | --- |
| `-send` | `bgw-send.log` | send log (from bgw-pub) |
| `-recv` | `bgw-recv.log` | receive log (from bgw-sink) |
| `-out` | `-` | report path (`-` = stdout) |

### relay

| Flag | Default | Notes |
| --- | --- | --- |
| `-listen` | `[::1]:8725` | where bgw-pub connects |
| `-to` | `[::1]:9171` | where bgw-sink listens; one connection is dialed per publisher connection |

The relay forwards each submission record as a delivery record. It exists
to rehearse a run on one host; its numbers say nothing about the plane.

## bgw-bench

| Flag | Default | Notes |
| --- | --- | --- |
| `-backends` | `all` | comma-separated ECDSA backends, or every one compiled in |
| `-shapes` | `1x1280,16x1280,64x1280,64x64` | batch shapes COUNTxSIZE: 1 to 256 packets of 48 to 9000 bytes |
| `-cpus` | `1,2,4,8,16` | core counts (GOMAXPROCS, and one stream per core) |
| `-duration` | `10s` | measured time per phase |
| `-warmup` | `2s` | unmeasured time before each phase's measurement |
| `-runs` | `3` | times the whole sweep is repeated |
| `-tree` | `256` | funding tree outputs (records per replayed cycle) |
| `-sig-path` | `direct` | `direct` or `interpreter` |
| `-publisher` | `proc` | publisher placement: `proc` (a separate process) or `inproc` (goroutines in the router's process) |
| `-publish-to`, `-publish-file`, `-streams` | | internal: the re-executed publisher process's arguments (loopback only) |

Every result line starting with `RESULT` is key=value for scripts.

## bgw-dissect

```text
bgw-dissect -pcap FILE -topic TOPIC [flags]
```

Reads a classic pcap of a consumer's BEEF lane (or of `-deliver` traffic),
reassembles each TCP flow by sequence number, finds the delivery records by
the topic's TopicID (so the capture may start mid-connection) and prints each
one's layers: outer IPv6 and TCP, the BRC-149 delivery and submission
records, the BEEF, the carrier transaction and the tree output it spends, the
batch record, and the inner packets. It decodes only; it verifies nothing.

| Flag | Default | Notes |
| --- | --- | --- |
| `-pcap` | none, required | the capture (pcapng is refused; `editcap -F pcap` converts). Raw IP, Ethernet and Linux cooked link types |
| `-topic` | none, required | the topic whose records to show |
| `-n` | `1` | records to show (`0` = all) |
| `-inner` | none | only records carrying this inner protocol: `tcp`, `udp` or `icmp6` |
| `-match` | none | only records whose inner packets contain this text, e.g. `GET /` |
| `-redact` | `false` | print the outer addresses as `[edge]` and `[consumer lane]` |
| `-color` | `auto` | `auto` (on a terminal), `always` or `never` |

## bgw-bca-mainnet

| Flag | Default | Notes |
| --- | --- | --- |
| `-seed` | `1` | seed of the lab chain, keys, modifiers and tree |
| `-depth` | `20` | height of the synthetic block's Merkle tree (2^depth leaves) |
| `-outputs` | `16` | funding tree outputs |
| `-workers` | `0` | grind goroutines (`0` = GOMAXPROCS) |
| `-lab-bits` | `8` | leading zero bits the lab header is ground to |
| `-from` | none | take the difficulty-1 header, seed, depth and outputs from this recorded fixture instead of grinding |
| `-fixture` | none | write this run's fixture (JSON) here |
| `-header` | none | write the difficulty-1 header's 80 bytes here |

The exit status is 0 only when the address is VERIFIED under the mainnet
rule and the lab header's variant is refused for its work. The last line
starts with `RESULT` and is key=value.

## Environment

The commands read no environment variables (a node's RPC credentials come
from a file, `bgw-pub chain -rpc-auth`). Around them:

- The Makefile sets `GOWORK=off`, so a Go workspace above the checkout is
  ignored; modules come from the public Go module proxy. `FUZZTIME` sets
  `make fuzz`'s time per target; `IMAGE` and `VERSION` set the local image
  name and tag of `make docker-build`.
- `BGW_GRIND=1` makes `go test ./cmd/bgw-bca-mainnet` re-run the grind and
  require it to reproduce the recorded header.
- `scripts/docker-smoke.sh` and `bench/run.sh` read their own settings from
  the environment; each script's header lists them.

## The container image

`ghcr.io/lightwebinc/bgateway:<version>` is published by a manual workflow
for a released version (linux/amd64), so not every release has an image;
pin the exact version. `make docker-build` builds the same image
locally as `bgateway:<version>` and `bgateway:latest`.

- Every command (`bgw-router`, `bgw-pub`, `bgw-link`, `bgw-sink`,
  `bgw-dissect`, `bgw-bench`, `bgw-bca-mainnet`) is under `/usr/local/bin`, built pure Go
  (`CGO_ENABLED=0`), so `-backend bdk` is not available in the image.
- The base is distroless `static:nonroot`: the user is `nonroot` (uid
  65532) and the working directory `/home/nonroot`, so a mounted file there
  is read by its bare name and must be readable by that uid.
- There is no entrypoint and no environment default: name the command
  first, then its flags. The default command prints `bgw-router`'s usage.
- `LICENSE`, `NOTICE` and `LICENSE-THIRD-PARTY` are under
  `/usr/share/doc/bgateway/`.
- Ports 8725 (the plane ingress `bgw-pub` dials and `bgw-sink relay`
  listens on) and 9171 (`bgw-sink`'s default BEEF lane) are exposed;
  `bgw-router` has no default listener.

```sh
docker run --rm ghcr.io/lightwebinc/bgateway:<version>             # bgw-router usage
docker run --rm ghcr.io/lightwebinc/bgateway:<version> bgw-pub -h
docker run --rm -v "$PWD/policy.json:/home/nonroot/policy.json:ro" --network host \
  ghcr.io/lightwebinc/bgateway:<version> \
  bgw-router -policy policy.json -trust-any-root -listen '[::1]:8740' -metrics '[::1]:9740'
```

## Metrics

`bgw-router -metrics ADDR` serves Prometheus text at `/metrics`; `-in` mode
writes the same text to stderr at the end. Every series is `bgw_router_*`:

| Area | Series |
| --- | --- |
| Input | `records_total`, `framing_errors_total`, `connections`, `connections_refused_total`, `accept_errors_total`, `stream_timeouts_total`, `budget_refused_total`, `inflight_bytes` |
| Verify | `accepted_total`, `refused_total{reason}`, `signatures_total`, `signatures_carried_total`, `claim_key_derivations_total`, `claim_keys_limited_total`, `tree_checks_total`, `trees_verified_total`, `tree_cache_hits_total`, `tree_pending_hits_total`, `tree_refuted_hits_total`, `trees`, `trees_evicted_total`, `trees_pending`, `trees_pending_bytes`, `trees_pending_evicted_total`, `callback_panics_total` |
| Park and fetch | `parked_total`, `park_released_total{outcome}`, `park_expired_total`, `park_full_total`, `park_refused_total`, `parked`, `parked_bytes`, `parked_unknown`, `tree_fetches_total`, `tree_fetch_failures_total`, `tree_fetch_queue`, `tree_fetch_enqueued_total`, `tree_fetch_dropped_full_total`, `tree_fetch_retries_total`, `tree_fetch_abandoned_total{reason}`, `trees_fetched_total`, `tree_fetch_http_total{result}`, `tree_fetch_http_requests_total` |
| Policy and emit | `policy_allowed_packets_total`, `policy_dropped_packets_total{reason}`, `rewrite_dropped_packets_total{reason}`, `emitted_packets_total`, `emit_errors_total`, `beef_through_errors_total`, `seq_gaps_total`, `seq_regressions_total` |
| Per publisher | `publisher_batches_forwarded_total`, `publisher_packets_forwarded_total`, `publisher_bytes_forwarded_total`, `publisher_batches_refused_total`, `publisher_batch_bytes_refused_total`, `publisher_packets_refused_total`, `publisher_bytes_refused_total`, `meter_publisher_slots`, `meter_slot_promotions_total` |
| Certified addresses | `bca_certified_total`, `bca_certified_cached_total`, `bca_full_verifies_total`, `bca_cert_cache_hits_total`, `bca_refused_total{reason}`, `bca_addresses` |
| bflow seam | `usage_records_total`, `usage_records_dropped_total`, `usage_overflow_total`, `usage_keys`, `usage_ring_records`, `funded_feed_polls_total{result}`, `funded_feed_stale`, `funded_feed_age_seconds`, `funded_credit_window_seconds`, `funded_publishers{state}` |

The verify refusal reasons, in pipeline order: `delivery`, `oversize`,
`malformed`, `shape`, `tree_retired`, `tree_miss`, `park_full`,
`unproven`, `bad_proof`, `not_tree`, `wrong_publisher`, `not_funding`,
`blocked`, `double_spend`, `mineable`, `not_record`, `fee`, `signature`,
`record`, `topic`, `panic`. The policy drop reasons: `publisher`, `topic`,
`mode`, `late`, `batch_size`, `mixed_families`, `malformed`, `mtu`, `src`,
`not_certified`, `dst`, `group`, `proto_port`, `rate`, `source_route`,
`unfunded`, `unfunded_throttle`. A slot that passes to a heavier publisher
folds the lighter one's counts into `other`, so a sum over any metered
family never goes down.
