# Configuration

Every setting is a flag, so a unit file or a container command is the whole
configuration. The commands read **no environment variables**. The flag
lists below are taken from each command's `-h`; a bound given as "at most"
is enforced at startup, and a value past it is refused rather than clipped.
Every command prints its name, version, commit and Go toolchain for
`-version`: a release prints its tag, a build from source prints `dev`.

The files a router reads (the policy document, the headers file,
certificates, the funded-state feed) are described after the flags, and the
container image at the end.

**Supported networks.** bgateway is an experimental research prototype. A publisher's
sheets are minted on a regtest chain you run (`bgw-pub chain`), and
`bgw-pub -chain-home` and `bgw-link` spend their stamps. `bgw-bench` and
the tests use a synthetic lab chain built in process. Neither mainnet nor
testnet is supported: the regtest home is funded by mining coinbase or by a
wallet shown to be on that same regtest chain, to a testnet and regtest
address. A router trusts whatever its `-headers` file names.

## bgw-router

```text
bgw-router -policy FILE (-headers FILE | -trust-any-root) (-listen ADDR -stamps-log FILE | -in FILE) [flags]
```

The router refuses to start without `-policy`, without exactly one of
`-listen` and `-in`, without exactly one of `-headers` and
`-trust-any-root`, and with `-listen` but no `-stamps-log`. It has no
default listener: every address is given explicitly.

### Input

| Flag | Default | Notes |
| --- | --- | --- |
| `-listen` | none | TCP address to read delivery-record streams from (a plane consumer's BEEF lane) |
| `-in` | none | a file of back-to-back delivery records to read instead (`-` is stdin). The router drains parked batches, writes its counters to stderr and exits |
| `-limit` | `open` | the plane's object class: `open` (1 MiB) or `authenticated` (8 MiB). It bounds a delivery record and a fetched sheet's response. An object is checked only up to 1 MiB and 64 KiB (1,114,112 bytes), the most a batch record and its carrier take, whichever class is set; a larger one is refused as `oversize` |
| `-max-conns` | `64` | concurrent delivery connections; one past it is accepted and closed at once |
| `-idle-timeout` | `10m0s` | close a connection that sends no record header for this long (`0` = never) |
| `-record-timeout` | `1m0s` | close a connection that does not finish a record this long after its header (`0` = never) |
| `-max-inflight` | `67108864` (64 MiB) | bytes held by records being read or handled, across every connection (raised to one whole record) |

### Trust

| Flag | Default | Notes |
| --- | --- | --- |
| `-headers` | none | the blocks this router trusts: a file of `HEIGHT MERKLE_ROOT_HEX` or `HEIGHT HEADER_HEX` lines (see [the headers file](#the-headers-file)); whole headers are needed to check certificates |
| `-trust-any-root` | `false` | LAB MEASUREMENT ONLY: accept every Merkle root. SPV cost is paid but trust is not anchored. Exclusive with `-headers`; logs a warning |
| `-cert` | none | a certificate of an inner address of a publisher's (`bgw-pub chain cert -out`), for certified `inner_src` rules; repeat for more (at most 4096 files of at most 16 KiB). Needs `-headers` with whole headers and `-chain`. Rechecked once a minute, 16 at once, a pass ending within 50 s: one that fails or is not checked by then stops counting until a later pass verifies it (see [architecture.md](architecture.md)) |
| `-chain` | none | with `-cert`: a node's asset API (`asset:http://node:8090`) asked whether each certificate's registration is unspent, at start and once a minute after (a certificate that fails then is dropped); repeat, at least 2 (an "unspent" needs two nodes, any node's "spent" refuses). Without it `-cert` does not start |
| `-allow-one-chain` | off | with `-cert` or `-certified`: one `-chain` node's "unspent" is enough |
| `-bca-lab-bits` | `0` | LAB ONLY: check certificates under the lab proof-of-work rule with this minimum of leading zero header bits (`0` = the mainnet work rule of [BRC-285](https://github.com/lightwebinc/bsv-internet/blob/main/docs/brc-285-certified-addresses.md) section 4, 16 x (sec + 2) zero bits). Needs `-cert`; logs a warning. Refused at start unless `-headers` is a lab chain: at least one whole header, every whole header with regtest's bits `207fffff` |
| `-backend` | `default` | ECDSA backend: `default` (go-sdk), `decred`, or `bdk` (the BSV node's native secp256k1, only in a binary built with `-tags bdk` and cgo; the container image is pure Go and has no `bdk`). A binary built with `-tags bdk` links `github.com/bitcoin-sv/bdk`, which is under the Open BSV License and may be used on the BSV blockchains only; the default binaries and the image do not link it ([NOTICE](../NOTICE)) |

A policy with a `certified` inner_src rule refuses to load without `-cert`,
and says so. Each certificate is checked at start, under the registrant's
own key and the header the router holds for its block; one that does not
verify stops the router. While the router runs each is checked again once
a minute, so a registration withdrawn (its output spent) stops counting
within about a minute, and counts again only when a later pass verifies
it. The certificate files are read at start only: restart the router to
add or remove one.

### Stamps used

| Flag | Default | Notes |
| --- | --- | --- |
| `-stamps-log` | none | the file that records the stamps used, so a restart does not take a batch twice. Required with `-listen`; without it (`-in` only) the record lives in memory. One router holds the file at a time (a lock file sits beside it). The sheets held are kept in a file beside it too, `FILE.sheets` ([below](#park-and-sheet-fetch)) |
| `-stamps-max-age` | `144` | how many blocks below the tip a stamp's sheet may lie; 0 is any. Older stamps are refused, and their records are dropped from `-stamps-log` at start and every 10 minutes, so the file stays bounded; with 0 it is never pruned. A sheet of which a stamp was used counts from the block it was in when its first stamp was used: when a reorg puts it in a later block, its used stamps stay refused, and its unused ones are refused as `stale` early by the blocks it moved, all of them at once when it moved up by more than this limit. Each such sheet's height is kept in `FILE.mined` for 30 days of blocks after that; keep the file with `-stamps-log`, since losing it, or stamps pruned by v0.2.0 or earlier, leaves used stamps without this cover ([architecture.md](architecture.md)). A start that finds the file missing beside a pruned record says so on stderr. The prune counts from the lowest tip the header sources report, so one source with a high tip cannot raise the floor |
| `-stamps-sync` | `1s` | how often the record of stamps used is written through to disk. A stop that is not a clean exit forgets the stamps used since the last write: those batches could be taken once more after the restart |

The record grows by one entry (72 bytes) for every batch taken; entries for
sheets older than `-stamps-max-age` are pruned (`bgw_router_stamps_pruned_total`,
`bgw_router_stamps_prune_errors_total`). When a write to it, or to `FILE.mined`, fails, one line on stderr says so, every later batch is refused as
`unavailable` until the router is restarted, and
`bgw_router_stamps_sync_errors_total` climbs.

### Park and sheet fetch

| Flag | Default | Bound | Notes |
| --- | --- | --- | --- |
| `-park-max-age` | `2s` | at most `1m0s` | how long a batch whose sheet is not held waits for it (a batch that carries it, or a fetch) before it is refused as `sheet_miss`; sized from the measured repair tail |
| `-park-max` | `4096` | at most 1048576 | batches parked at once; past it the oldest is refused as `park_full` |
| `-park-max-bytes` | `33554432` (32 MiB) | at most 1073741824 (1 GiB) | bytes the parked batches hold |
| `-park-max-per-publisher` | `1024` | at most `-park-max` | parked batches of one publisher |
| `-park-max-per-tree` | `256` | at most `-park-max` | parked batches waiting for one sheet; past it the oldest batch of the publisher with the most of them is refused as `park_full`, a publisher without a share of its own first |
| `-tree-fetch-url` | none | | on a miss, `GET <url>/tree/<txid>` (Atomic BEEF) while the batches wait, which `bgw-pub -tree-listen` serves; the sheet gets the full check before use |
| `-tree-fetch-timeout` | `1s` | at most `1m0s` | one sheet fetch, response included |
| `-tree-fetch-attempts` | `3` | at most 16 | fetches of one sheet while its batches wait: the first, then retries of a failed one |

A bound of `0` takes the default; a negative bound, or one above its cap,
is refused.

- A batch that parks is checked again when its sheet arrives, by a fetch or
  inside a later batch (also one that is itself refused), and is refused as
  `sheet_miss` at `-park-max-age`. A batch refused before policy
  (`sheet_miss`, `park_full`, `wrong_network` and the like) leaves its stamp
  unused; a batch that passes the check and is then dropped by policy has
  used its stamp. Batches of one sheet may be emitted out of arrival order
  across a park.
- At most 8 sheets are fetched at once (built in), and at most 2 of them
  for publishers the policy does not list. One listed publisher has at most
  6, and the last free slot is only for a listed publisher that has none. A
  fetch under way holds its slot until it ends, also when the batches that
  waited for it have expired. A sheet past that waits
  its turn, those of listed publishers first, and among these the publisher
  with the fewest under way; past `-park-max` sheets in turn a new one is not
  asked for (`bgw_router_sheet_fetch_busy_total`). A fetch that fails
  is tried again after an eighth of `-park-max-age` (at least 10 ms), then
  double that, and takes no slot while it waits. One held back by a rate
  below is tried again after the first of these waits and does not count
  against `-tree-fetch-attempts`. A sheet the source does not have is not
  asked for again in that wait.
- When batches of several publishers wait for one sheet, its fetch counts
  against a listed publisher's rate, each in turn, whoever named the sheet
  first. A sheet on which none of them has a stamp is not held
  (`bgw_router_sheet_fetch_refused_total`); it is fetched again only for a
  batch that parked meanwhile.
- The HTTP fetch sends one request per txid at a time, remembers misses
  for 5 s, and is rate limited per publisher the policy lists (4 per
  second, burst 8), across all other publishers together (2 per second,
  burst 4) and globally (32 per second, burst 32); those rates are built
  in, not flags.
- Nothing is kept for a publisher that did not prove itself. When a
  batch's sheet is not held, the router first checks the publisher's two
  signatures on the batch, without the sheet: over the record, and over the
  stamp it says it spends. Only a batch that passes parks, starts a fetch,
  or has the sheet it brought held. One that fails is refused as `claim`. A
  record forged under an admitted publisher's key therefore takes none of
  that publisher's room.
- The same carrier parks once at a time. A copy that arrives while it waits
  is refused as `duplicate`.
- A publisher gets its own park share when the policy lists it or a batch
  of its passed here; all other publishers share a quarter of the park.
- A sheet needs one confirmation and a face value of at least 1 satoshi a
  stamp. The router holds at most 4096 sheets and 128 MiB of them, as they
  travel. One publisher holds at most a quarter of each, 1024 sheets and
  32 MiB: past it that publisher's own oldest sheet goes. A batch no key is
  held for brings its sheet in at that bound only in place of the same
  publisher's sheets from lower blocks, and never of those its batches
  passed on last, up to half the share. When all of them
  together pass a bound, the oldest sheet of the publisher that holds the
  most goes. Batches on a sheet that went wait for it to be shown again (in
  a batch or by a fetch), and the record of stamps used still refuses a
  second use.
- The headers file is read once, at start, and the tip a sheet's age counts
  from is its highest block. A reorg, like any new block, takes effect when
  the router is started again with a new file: every sheet kept is then
  checked against it, and one whose block left the chain is not held.
- With `-stamps-log FILE` the sheets held are written to `FILE.sheets`
  (mode 0600) once a minute when they changed, and at a clean stop, so a
  restart does not wait for them to be shown again. The file holds at most
  16 MiB, the newest sheets first, and at most a quarter of that for one
  publisher. At a start every sheet in it gets the full check, for at most
  10 seconds in all. A sheet that fails is left out, and a file that is
  missing, cut short or changed never stops the start. Removing it costs
  only the wait for the sheets.

### Policy, emit and metrics

| Flag | Default | Notes |
| --- | --- | --- |
| `-policy` | none, required | the policy B document ([below](#the-policy-document)) |
| `-emit` | `discard` | `udp:HOST:PORT` (each inner packet as one datagram's payload), `tun:NAME` (Linux; needs `CAP_NET_ADMIN` or a persistent device), or `discard` |
| `-metrics` | none (off) | address to serve Prometheus text on at `/metrics` |
| `-trace` | `false` | one line per record to stderr: each refusal with its reason, and each checked batch's carrier txid, publisher, stamp, age (router clock minus the publisher's created time) and inner packets with what became of each |
| `-meter-publishers` | `64` | publishers metered under their own label, by checked bytes; the rest are `other` (`0` = every publisher is `other`, at most 1024) |

A record names its network by TopicID. It is served when the policy's
`topic` list holds a name with that TopicID. A record carries no mode: the
policy treats every batch as one that may be stripped and emitted, and
does so when the policy's `mode` allows it.

### The bflow seam

| Flag | Default | Notes |
| --- | --- | --- |
| `-usage-listen` | none (off) | a loopback IP literal and port to serve the usage tap on: `GET /v1/usage` (JSON lines of `gateway-v1` leaves) and `/v1/bflow/usage` (bflow's tap document); anything not loopback is refused |
| `-usage-period` | `1m0s` | tap period, whole seconds, aligned to the unix epoch (match the bflow contract's `interval_sec`) |
| `-usage-ring` | `256` | tap records held (at most 65536) |
| `-usage-ring-bytes` | `16777216` (16 MiB) | bytes the tap's records may hold (the newest record is always kept) |
| `-usage-max-keys` | `2048` | (publisher, topic, destination class) keys metered per epoch (at most 2048); a batch that needs a new key past it is shed with reason `unmetered` |
| `-funded-feed` | none | bflow's funded-state feed, polled: `http://<loopback IP>:<port>/v1/funded`, or a file. Needs a policy with a `funded` rule, and a policy with one needs this flag |
| `-funded-poll` | `1s` | feed poll interval |

The contract behind these flags, the leaf and feed formats, and the
failure behavior are in [bflow-seam.md](bflow-seam.md).

## The policy document

A JSON object, at most 1 MiB. Unknown fields and trailing data are refused,
so a typo cannot silently widen what a router forwards. Empty allow lists
fail closed: a policy with no topics serves none, and one with no
`inner_src` or `inner_dst` prefixes forwards nothing.

| Member | Type | Meaning |
| --- | --- | --- |
| `publisher` | `{"allow": [...], "block": [...], "any_funded": bool}` | identity keys as 66 hex characters (compressed). `block` wins; `any_funded` admits every publisher not blocked |
| `topic` | `[string]` | the topics served |
| `inner_src` | `[{"prefix": "...", "certified": bool}]` | prefixes allowed as inner source; the longest match decides; `certified` also requires the source to be an address the batch's publisher holds a certificate for (needs `-cert`) |
| `inner_dst` | `{"prefixes": [...], "groups": [...]}` | unicast prefixes forwarded, and multicast groups allowed for re-emission (each must be a multicast prefix) |
| `proto_port` | `{"default": "allow" or "deny", "rules": [...]}` | an ordered 5-tuple filter; the first matching rule decides. A rule has `proto`, `src`, `dst`, `src_ports`, `dst_ports` (a port or `LOW-HIGH`) and a required `action`; zero or empty fields match anything, and a rule with ports never matches a packet without them |
| `rewrite` | `{"nptv6": [...], "dscp": n, "decrement_hop_limit": bool}` | NPTv6 rules `{"inside", "outside", "field": "src" or "dst"}` (two IPv6 prefixes of one length, /1 to /48); DSCP 0 to 63; the hop limit is decremented unless set `false` |
| `mtu` | integer | the largest inner packet accepted, 20 to 9000; `0` means 1280 |
| `rate` | `{"packets_per_second", "bytes_per_second", "burst_packets", "burst_bytes", "max_batch_packets"}` | a per-publisher token bucket; `0` is unlimited. A burst left at 0 is one second of the rate (at least one packet, and the MTU for bytes); an explicit burst below that is refused |
| `mode` | `{"strip_emit": bool, "beef_through": [...]}` | strip-and-emit is on unless set `false`; BEEF-through next hops (not built) |
| `mixed_families` | bool | allow a batch to mix IPv4 and IPv6 packets |
| `max_age_ms` | integer | the router's own age policy: a batch created longer ago is dropped as `late` |
| `allow_source_routed` | bool | admit packets whose header destination is not their final one (an IPv6 Routing header with segments left, an IPv4 source route); off by default |
| `funded` | `{"unknown", "credit_window_ms", "throttle", "channels"}` | gate every publisher on bflow's funded-state feed ([bflow-seam.md](bflow-seam.md)); `credit_window_ms` at most 24 h; `channels` maps a publisher key to the channel id it pays by, judged by the door ([bflow-seam.md](bflow-seam.md#channel-senders-the-door)) |
| `terms` | any | carried for the commercial layer; not read |

A minimal policy for the publisher's synthetic packets (source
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

A whole-header line registers the header and its root. Certificates need
whole headers: a certificate's header is bound byte for byte to the one
this file holds at the proof's height. A second line for a height is
refused, so the file can never trust two blocks at one height. For a
regtest chain you run, `bgw-pub chain headers` writes this file
([below](#bgw-pub-chain)).

## bgw-pub

```text
bgw-pub -chain-home DIR [flags]
```

The publisher spends the stamps of the sheets kept in a home (`bgw-pub
chain mint`), one stamp a batch. It never mines and never mints; with no
stamp left it stops.

| Flag | Default | Notes |
| --- | --- | --- |
| `-chain-home` | none, required | the home directory that holds the key and the sheets (`bgw-pub chain init`, `fund`, `mint`) |
| `-addr` | `[::1]:8725` | ingress TCP address: the plane's open port (8725) or the BEEF lane (8728) |
| `-topic` | `tm_bgw_lab` | the one topic every submission names (1 to 64 bytes); the record's network is its TopicID |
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
| `-limit` | `open` | object bound: `open` (1 MiB) or `authenticated` (8 MiB) |
| `-tree-every` | `0` | also carry the sheet (Atomic BEEF) on every stamp whose number is a multiple of N (`0` = only in the first object of a run on the sheet) |
| `-tree-listen` | none (off) | serve this publisher's own sheets at `GET /tree/<txid>` (Atomic BEEF) on this address, for a router's `-tree-fetch-url`. It keeps serving 3 s after the run |
| `-seq-start` | `0` | first batch seq (`0` = the current unix microseconds, unique across runs) |
| `-deliver` | `false` | LAB ONLY: write each submission as the BRC-149 delivery record the plane would hand a consumer, straight to a router's `-listen`, with no plane in between |
| `-src` | none | the synthetic packets' IPv6 source address (empty = `2001:db8::1`; each packet's UDP checksum is recomputed). For a certified `inner_src` rule give the station's certified address (`bgw-pub chain cert` prints it). Not with `-pcap` or `-tun` |
| `-trace` | `false` | one line per published carrier to stderr: its txid, the stamp it spends, its encoding and size, and a summary of each inner packet |

The router's usage tap and its metrics (first 16 hex characters) name a
publisher by the home's identity key, which `bgw-pub chain status` prints.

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
bgw-pub chain mint    -home DIR -asset URL -settle arcade:URL|rpc [-rpc URL] [-topic-sheet] [flags]
bgw-pub chain prove   -home DIR -asset URL [flags]
bgw-pub chain prove   -home DIR -asset URL -forget TXID [-settle arcade:URL]
bgw-pub chain status  -home DIR [-asset URL]
bgw-pub chain headers -asset URL -from HEIGHT [-to HEIGHT] [-out FILE]
```

LAB ONLY: bgateway sheets minted on a regtest chain you run (a
Teranode regtest node), kept in a home directory
([architecture.md](architecture.md#the-home-and-its-sheets)). No endpoint
has a default. There is no mainnet or testnet path: coin enters the pool
only through `fund`, which mines it or has a wallet on the chain pay it.

| Command | What it does |
| --- | --- |
| `init` | creates the home: a new lab identity key and an empty coin pool. The directory must not exist, or be empty and 0700; it must not be inside a repository. Prints the identity key and the funding address |
| `fund` | With `-from-wallet`: a BRC-100 wallet on the lab's chain pays `-sats` to the home's funding key and broadcasts; the payment is taken into the pool once it mines, its proof checked against `-header-source`. Nothing is mined and no node credentials are needed. Before the wallet is asked, three things must be on one chain: the node's tip and the block below it must carry the regtest target (`207fffff`), the header source must hold that block, and the wallet must say it is on a test network and answer that block's header byte for byte. A payment is written down in the home before its block is waited for; one not taken when the wait ends is named by its txid, is not paid again (a second `-from-wallet` is refused while one waits; `status` lists it), and is taken once mined with `-take TXID`. `-take` takes any mined payment to the home's funding key on that chain, once. A payment that never reached a block (the wallet's transaction was dropped, or the chain was reset) would block `-from-wallet` for good: `-forget TXID` ends the wait, and is refused while the node shows the payment mined. The four ways (`-from-wallet`, `-take`, `-forget`, `-blocks`) do not mix: a flag of another way is an error. Without them: coinbase: only on a regtest chain you run (development and tests). Mines `-blocks` blocks through the node's `generatetoaddress`, paying the home's funding key (a testnet and regtest address, version 0x6f; a mainnet form is refused), and adds their coinbase to the pool. A coinbase is spendable once 100 blocks bury it |
| `register` | mints the station's one registration (bcommon `bca`): a transaction of its own whose output commits to `-modifiers` random modifiers for `-prefix`, locked and signed under the station's registration key. Fee from the pool, settled, its proof awaited, the block's header read from the node, the first address verified under the lab rule. A second `register` is refused. One that was settled, or whose settlement had no verdict (it may yet mine), is kept pending and finished by `prove`, which proves pending sheets first so a stuck registration holds none back; `register -forget` ends one that will never mine (dropped, double-spent, or the chain reset), refused while the node shows it mined or still holds it, or the broadcaster given with `-settle arcade:URL` still holds it, and returns its fee coin to the pool when the node shows that coin unspent. A sheet carries stamps only: the registration is apart from every sheet |
| `cert` | writes the station's certificate (bcommon `bca` encoding, magic `cac` 0x02, carrying the station's acceptance of the registration's outpoint) for modifier `-modifier` at collision count `-count`, to `-out` or as hex to stdout, and prints the address it certifies |
| `mint` | mints one sheet of stamps under a key of its own: fee from the pool, settled, its proof awaited. Prints the sheet's txid, height, block, stamps and fee. With `-topic-sheet`, a sheet whose stamps prove topics (`chain topic`); a publishing run and the link never spend it |
| `topic` | proves topic `-n` of the home's topic sheet to the home's identity: prints its name (`tm_pt_...`) and its prefix, and writes the ownership proof to `-out` |
| `prove` | waits again for a sheet or registration whose mint ended after it was settled but before its proof arrived, and finishes it (sheets first). `prove -forget TXID` ends a pending sheet that will never mine, so another can be minted, under the same refusals as `register -forget` |
| `status` | the identity, the funding address, the pool (spendable and immature at the node's tip with `-asset`) the registration, and every sheet with its reserved stamps |
| `headers` | writes whole headers for heights `-from` to `-to` as a router's `-headers` file, after checking each (its hash, its link to the next, its work against its own nBits, both ends against the heights the node names); reports the headers' nBits and leading zero bits |

| Flag | Commands | Default | Notes |
| --- | --- | --- | --- |
| `-home` | all but `headers` | none, required | the home directory |
| `-rpc` | `fund`, `mint`, `register` | none | the node's JSON-RPC URL; `mint` needs it only with `-settle rpc` |
| `-rpc-auth` | `fund`, `mint`, `register` | the home's `rpc-auth` when it exists | a file holding the node's RPC credentials as one line `user:password`, mode 0600 (a file with any group or other permission is refused). Read, never printed or logged; no credentials at all is allowed |
| `-asset` | `fund`, `mint`, `register`, `prove`, `headers`; optional for `status` | none | the node's asset API base URL |
| `-settle` | `mint`, `register`; `prove` with `-forget` | none, required but with `-forget` | `arcade:URL` (an ARC-compatible arcade: `POST /tx`, `GET /tx/{id}`) or `rpc` (the node's `sendrawtransaction` at `-rpc`) |
| `-from-wallet` | `fund` | none | a BRC-100 wallet that pays the home: `json+http://127.0.0.1:PORT` (a desktop wallet's JSON interface) or `http://127.0.0.1:PORT` (the wallet wire), on this host only: the gated form for a wallet on another machine is refused |
| `-take` | `fund` | none | the txid of a mined payment to the home's funding key to take into the pool; needs `-header-source` |
| `-sats` | `fund` | none, required with `-from-wallet` | satoshis the wallet pays |
| `-forget` | `fund` | none | the txid of a waiting payment that never reached a block: stop waiting for it |
| `-header-source` | `fund` | none, required with `-from-wallet` and `-take` | where the payment's proof is checked, in bcommon's header source form (a header daemon: `chaintracks:http://127.0.0.1:8090/chaintracks/v2`) |
| `-blocks` | `fund` | none; this or `-from-wallet` | coinbase: only on a regtest chain you run (development and tests). Blocks to mine, 1 to 1000 |
| `-batch` | `fund` | `30` | coinbase: only on a regtest chain you run (development and tests). Blocks per `generatetoaddress` call |
| `-outputs` | `mint` | `64` | stamps in the sheet, 1 to 1023 |
| `-sats` | `mint` | `1` | satoshis in each stamp |
| `-topic` | `mint` | `tm_bgw_lab` | the topic the sheet is kept under |
| `-topic-sheet` | `mint` | off | mint a topic sheet instead |
| `-n` | `topic` | `0` | which topic of the sheet: each number is another network |
| `-prefix` | `register` | `2001:db8:0:1::/64` | the /64 the station's certified addresses sit in |
| `-modifiers` | `register` | `8` | modifiers the registration commits to, 1 to 32: one address each |
| `-lab-bits` | `register`, `prove` | `1` | LAB ONLY: the lab work rule the registration's first address is verified under against the real header. A router's `-bca-lab-bits` must not ask for more than the header carries |
| `-forget` | `register` | off | end a pending registration that will never mine; needs only `-home` and `-asset`. Give `-settle arcade:URL` too when it was settled there: the broadcaster is asked (`GET /tx/{id}`), and one that still holds it, or does not answer, keeps it. A "not found" counts only when the same address also answers `GET /policy`, so a wrong URL keeps it too. After a chain reset the broadcaster's own record may be stale: leave `-settle` out |
| `-forget` | `prove` | none | the txid of a pending sheet that will never mine: end it, as `register -forget` does |
| `-modifier`, `-count` | `cert` | `0`, `0` | the modifier (by its place in the registration) and the collision count (0 to 2) |
| `-out` | `cert`, `topic` | `cert`: stdout, as hex; `topic`: required | the certificate file, or the ownership proof (a gateway's `-topic-proof`). Both are public data and are written with mode 0644 |
| `-timeout` | `mint`, `register`, `prove`; `fund` with `-from-wallet` | `10m0s` | the wait for the proof |
| `-poll` | `mint`, `register`, `prove`; `fund` with `-from-wallet` | `5s` | how often the node is asked whether it mined |
| `-from`, `-to` | `headers` | none, and the tip | the heights to export (at most 100,000) |
| `-out` | `headers` | `-` (stdout) | the headers file, written only when every header checks |

The fee is bcommon's `mint.LegacyFees`, 1 satoshi a byte with a 250 satoshi
floor, and the change goes back to the home's funding key. The home's
files: `identity.json` (the lab key) and `wallet.json` (the pool), both
bcommon's embedded wallet; `bgateway.json` (the sheets, each with its
transaction, BUMP, block and reserved stamps, and the registration);
`stamps.json` (how many stamps of each sheet are reserved, once `bgw-link`
has run: the live count, where `bgateway.json` may hold an older, lower
one); `lock`; and `rpc-auth` when the operator puts it there. None of it
belongs in a repository.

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
0600), each verified under the mainnet work rule of BRC-285 section 4
first. It prints one line per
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
| `-lab-bits` | `0` (the mainnet work rule of BRC-285 section 4) | with `-finish`: check under the lab rule of this many zero bits against a regtest chain instead (tests and the lab) |

## bgw-link

```text
bgw-link -home DIR -peer HEX -headers FILE -seen FILE -listen ADDR [flags]
bgw-link -home DIR -peer HEX -headers FILE -seen FILE -dial ADDR   [flags]
```

LAB ONLY. One end of a unicast link ([link.md](link.md)). No flag but the
ones in the table has a default that reaches outside the host.

| Flag | Default | Meaning |
|---|---|---|
| `-home` | required | the lab home: this gateway's identity and its sheets (`bgw-pub chain mint`). One process holds a home |
| `-peer` | required | the other gateway's identity key, 66 hex characters. It is the one publisher allowed |
| `-headers` | required | the blocks this gateway trusts ([the headers file](#the-headers-file)); it must hold the blocks of both ends' sheets |
| `-seen` | required | the record of stamps used, a file this gateway alone holds. Keep it across runs: without it a batch could be delivered twice |
| `-listen`, `-dial` | exactly one | accept the peer's stream, one at a time, or open it. The end that listens spends nothing on a stream until the peer's first offer has verified, and ends a stream that brings none within 10 s: connecting costs a stranger's target no stamp. The first offer must also have been made within the last 70 s, so an older one of the peer's shown again by someone else is not answered. Still, a stranger who holds the one stream keeps the peer out for those 10 s: listen where only the peer can reach |
| `-topic` | `tm_bgw_link` | the network's topic name; the network is its TopicID. The same at both ends. A provable name (`tm_pt_...`) needs `-topic-proof` and turns on the network's prefix ([link.md](link.md#names-and-addresses)) |
| `-topic-proof` | none | the ownership proof of a provable topic (`bgw-pub chain topic`), checked once at start against `-headers` |
| `-cert` | none | a certificate of an inner address of this gateway's (`bgw-pub chain cert -out`), shown to the peer on every stream; repeat for more, at most 16 |
| `-certified` | off | deliver a packet only from an address the peer has shown a certificate for. `-headers` must hold whole headers for the blocks of the peer's registrations. Needs `-chain` |
| `-chain` | none | with `-certified`: a node's asset API (`asset:http://node:8090`) asked whether a certificate's registration is unspent, at acceptance and on each recheck; repeat, at least 2 unless `-allow-one-chain` |
| `-allow-one-chain` | off | with `-certified`: one `-chain` node's "unspent" is enough |
| `-lab-bits` | `0` | LAB ONLY: check the peer's certificates under the lab work rule with this many leading zero header bits; 0 is the real rule. Refused at start unless `-headers` is a lab chain (at least one whole header, every whole header with regtest's bits `207fffff`) |
| `-source` | a documentation address | with `-count`: the made packets' source address |
| `-period` | `1h` | how often a new one-time key is offered, at least 2 minutes. The same at both ends |
| `-min-value` | `1` | least face value of a stamp, in satoshis |
| `-max-age` | `144` | how many blocks below the tip a sheet may lie; 0 is any. The tip is the highest block in `-headers`. This gateway's own sheets older than that are not spent (the peer is taken to hold the same headers and limit), and the command says how many stamps that leaves unused. The `-seen` record drops stamps older than that at start and every 10 minutes; with 0 it is never pruned. As in `bgw-router`, `FILE.mined` beside it keeps a used stamp refused when a reorg moves its sheet to a later block, with the same exceptions. When either file cannot be written, one line on stderr says so, `sync_failed` or `stamps_prune_errors` counts it, and nothing more is taken until a restart. A prune that cannot write the shorter file counts in `stamps_prune_errors` too, but stops nothing and is tried again |
| `-allow-clear` | off | deliver a batch that is not sealed |
| `-tun` | none | read packets from this TUN device and write delivered packets to it (Linux). Traffic the link cannot take is dropped, not queued. Not with `-count` |
| `-count`, `-rate`, `-packet-size` | `0`, `1000`, `1280` | with no `-tun`: make this many IPv6/UDP packets, at this many a second (0 is as fast as the link takes them) |
| `-batch-packets`, `-batch-wait` | `8`, `5ms` | packets in a batch, and the longest one waits for its batch to fill |
| `-pad` | `0` | zero bytes of padding inside each sealed body |
| `-retry` | `5s` | wait between tries to connect, at least 1 s: every stream costs the end that dials one stamp for its offer, and the end that listens one once that offer verifies. When a stream ends and the peer took no offer of ours, the end that dials says so and doubles its wait each time, up to `-period`; the end that listens does not wait at all after a stream that brought no offer |
| `-mss` | `1220` | the stream's TCP segment size, both ways: the default crosses a path that drops ICMP "packet too big"; `0` leaves the size to path MTU discovery ([site.md](site.md#path-mtu)) |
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
| `duplicates`, `double_use`, `stale`, `refused`, `not_allowed`, `wrong_network`, `clear_refused`, `unopened`, `bad_body`, `bad_offer`, `other_offer` | arriving records refused, by reason ([link.md](link.md)) |
| `parked`, `park_full`, `park_aged` | carriers held for their sheet; dropped because too many were held; dropped because the sheet did not come within 30 s |
| `skipped` | frames of a kind, payload type or suite this build does not know; a certificate where none is asked for |
| `certificates_taken`, `certificates_refused`, `certificates_early` | the peer's certificates that verified; that did not, or came after the 16th; that came before its first offer and were not looked at |
| `not_ipv6`, `outside_prefix`, `forged_source` | packets dropped where sources are checked (a provable name, or `-certified`): not IPv6; source outside the network's prefix; source not certified by the peer |
| `sync_failed`, `replies_dropped`, `emit_errors` | the record of stamps used did not reach the disk; replies not written; delivered packets the device refused |
| `stamps_pruned`, `stamps_prune_errors` | records dropped from `-seen` as older than `-max-age`, at start and every 10 minutes; prunes that failed (each also said on stderr) |

The exit status is 0 on a clean end (a signal included). It is 2 for a flag
that does not parse or a stray argument, and 1 when a flag's value is
refused, when `-listen` cannot be bound, when the home has no stamp to start
with, when the stamps run out or a reservation cannot be written to the
home, at either end and for an offer as for a batch (the command stops and
does not redial, which would only cost the peer its stamps), and when
`-count` packets were asked for and, with no signal, not all were sent.

Stamps are reserved in the home 32 at a time before any is handed out, the
next 32 written ahead while the last are spent, so a run that is killed
loses up to 64 unused stamps and never repeats one. A
clean end (a signal, or `-count` done) gives the unused ones back.
The reservations are written to `stamps.json`, a small file of its own:
`bgateway.json` holds every sheet's transaction and is megabytes in a home
with many sheets. The two files belong together: a home that has used
`stamps.json` does not open without it, nor with one that holds less than
`bgateway.json`, and does not open in an older build. Copy a home whole or
not at all: an old `stamps.json` that still holds as much as
`bgateway.json` cannot be told from the true one, and stamps would repeat.

## bgw-bench

| Flag | Default | Notes |
| --- | --- | --- |
| `-backends` | `all` | comma-separated ECDSA backends, or every one compiled in |
| `-shapes` | `1x1280,16x1280,64x1280,64x64` | batch shapes COUNTxSIZE: 1 to 256 packets of 48 to 9000 bytes |
| `-cpus` | `1,2,4,8,16` | core counts (GOMAXPROCS, and one stream per core) |
| `-duration` | `10s` | measured time per phase |
| `-warmup` | `2s` | unmeasured time before each phase's measurement |
| `-runs` | `3` | times the whole sweep is repeated |
| `-tree` | `256` | stamps in the sheet (records per replayed cycle), at most 1023 |
| `-stamps-dir` | none | keep each cycle's record of stamps used in the router's durable log, in a fresh file under this directory (use a memory backed one); empty keeps it in memory |
| `-publisher` | `proc` | publisher placement: `proc` (a separate process) or `inproc` (goroutines in the router's process) |
| `-publish-to`, `-publish-file`, `-streams` | | internal: the re-executed publisher process's arguments (loopback only) |

It mints its sheets on a synthetic lab chain built in process, so it needs
no node. Every result line starting with `RESULT` is key=value for scripts.

## bgw-dissect

```text
bgw-dissect -pcap FILE -topic TOPIC [flags]
```

Reads a classic pcap of a consumer's BEEF lane (or of `-deliver` traffic),
reassembles each TCP flow by sequence number, finds the delivery records by
the topic's TopicID (so the capture may start mid-connection) and prints each
one's layers: outer IPv6 and TCP, the BRC-149 delivery and submission
records, the BEEF, the carrier transaction and the stamp it spends, the
batch record, and the inner packets. It decodes only; it checks nothing.

| Flag | Default | Notes |
| --- | --- | --- |
| `-pcap` | none, required | the capture (pcapng is refused; `editcap -F pcap` converts). Raw IP, Ethernet and Linux cooked link types |
| `-topic` | none, required | the topic whose records to show |
| `-n` | `1` | records to show (`0` = all) |
| `-inner` | none | only records carrying this inner protocol: `tcp`, `udp` or `icmp6` |
| `-match` | none | only records whose inner packets contain this text, e.g. `GET /` |
| `-redact` | `false` | print the outer addresses as `[edge]` and `[consumer lane]` |
| `-color` | `auto` | `auto` (on a terminal), `always` or `never` |

## bgw-site

```text
bgw-site -config FILE [-check] [-stats DURATION] [-metrics ADDR]
bgw-site grants sign   -home DIR -topic NAME -in table.json -out FILE
bgw-site grants show   -in FILE
bgw-site grants verify -in FILE -topic NAME -topic-proof FILE -headers FILE [-min-sequence N]
```

LAB ONLY. A site gateway ([site.md](site.md)). It makes devices, VRFs and
routes with `ip`, so it needs the rights for that (Linux).

| Flag | Default | Meaning |
|---|---|---|
| `-config` | required | the JSON configuration: every field is in [site.md](site.md#the-configuration-file). `link.probe` (default `30s`, 5 s to 1 h) is this gateway's probe interval; each end states its own in its offers and a link runs on the longer of the two. It sets what a quiet link costs and how soon a dead path is left: one stamp an interval at each end (17,280 a day at 5 s, 2,880 at 30 s, 24 at 1 h), and a link is moved to another locator after two intervals with nothing from the peer. A peer that states no interval is not probed and not judged. |
| `-check` | off | check the configuration and every file it names, print what the gateway would do, and open nothing |
| `-stats` | `0` | write each network's counters to stderr this often; 0 is only at the end |
| `-metrics` | none | serve the counters as Prometheus text at `/metrics` on this address; a bare port is that port on 127.0.0.1 ([site.md](site.md#the-configuration-file)). A transit station ignores it: its counters are the JSON line `-stats` writes |
| `-pprof` | none | serve Go's runtime profiles at `/debug/pprof/` on this loopback address; a bare port is that port on 127.0.0.1. For measurement; not opened with `-check` |

| `grants` subcommand | Does |
|---|---|
| `sign` | signs a table written as JSON with the home's identity, which must own `-topic`, and writes the static file |
| `show` | checks a static file's form and its signer's signature and prints the table as JSON; it does not say the signer owns the network |
| `verify` | checks a static file as a gateway does at start: signature, owner, network, times, sequence, and every route against the grants; notes grants to different members that overlap. `-min-sequence` (default `0`) refuses a file below that sequence |

The gateway exits with status 1 when a network's static file ends
([site.md](site.md#when-the-static-file-ends)).

A network reads its grants and routes from a static file (`grants`) or from
overlay hosts and the control topic while it runs (`records.hosts`,
`records.allow_one_host`, `records.every`, `records.reset_floors`):
[site.md](site.md#records).

Two networks on records whose owners peer are joined by a border gateway:
one `bgw-site` with a network block for each, and nothing else to set. A
gateway that is a member of one of the two names the other under
`records.peers` (its `topic` and `topic_proof`, and `hosts` when the
network's own hosts do not carry it):
[site.md](site.md#peering).
There is no flag for either: both are fields of the configuration.

The gateway's headers are the headers file (`headers`) or the header
daemon on this host, at a loopback address (`header_source`,
`header_network`), one of the two. The daemon is what is trusted for the
chain, so a source on another host is refused:
[site.md](site.md#the-gateways-headers).

A site is named by the `site` of each gateway's own routes, in the static
file or in its route records: no field of the configuration names it.
Every gateway of a site delivers the site's topic traffic, so a group's
receiver behind two gateways sees each datagram twice and never a gap;
`-check` prints the site:
[site.md](site.md#a-site-with-several-gateways).

The gateway announces its own topic interest when `interest.upstreams` is
set (`interest.upstreams`, `interest.key_file`, `interest.bind`,
`interest.deliver_to`, `interest.lifetime`):
[site.md](site.md#the-gateways-interest).

A network on records reads the borg group its network record names when
`members.hosts` is set (`members.hosts`, `members.allow_one_host`,
`members.chain`, `members.allow_one_chain`, `members.every`, `members.reset_floor`): a key is then a member only with a live
grant and a place in the group. Without it every key with a live grant is
a member: [site.md](site.md#members).

A network reaches gateways whose routes name via locators through the
transit stations its `transit` list names, with the hop limit `hop_limit`
(default 4). A host with a top-level `transit` block and no `networks` runs
as a transit station instead: it takes hop carriers from its neighbors,
checks them and the origin's carrier inside, and sends them on. `-stats`
writes its counters as one JSON line:
[site.md](site.md#transit). With `transit.meter` and `transit.funded` the
station meters what it carries per neighbor and network and gates each
neighbor on its channel with it, read from its bflow station's
funded-state feed. With `transit.meter` each neighbor names `networks`,
the topics of the networks its channel bills; a carrier on a network not
named for both its neighbors is refused before it is metered, and the
networks named may need at most 2,048 meter links in all (two per
neighbor and network):
[site.md](site.md#transit-paid).

Each network of a gateway that several tenants share is held to bounds of
its own (`bounds.queue`, `bounds.checks`, `bounds.deliver_queue`,
`bounds.stamps_per_second`), and what a bound refuses or delays is counted
under that network's name:

| Field | Default | Bounds | At the bound |
|---|---|---|---|
| `bounds.queue` | `1024` | packets waiting for one destination, 1 to 65,536 | dropped (`out_queue_full`) |
| `bounds.checks` | `4` | batches and records checked at once, 1 to 1,024 | waits (`check_waits`) |
| `bounds.deliver_queue` | `64` | records from the shared `plane.deliver` waiting to be checked, 1 to 4,096 | dropped (`in_queue_full`) |
| `bounds.stamps_per_second` | none | stamps spent a second, on anything | a batch waits (`stamp_waits`); an offer, a probe or a handover past a second's worth ahead is not sent (`stamp_refused`) |

A value outside its range is refused, at `-check` too. Where each default
comes from, what the networks share, and a USE table to fill for each
tenant: [site.md](site.md#a-shared-gateway).

## Environment

The commands read no environment variables (a node's RPC credentials come
from a file, `bgw-pub chain -rpc-auth`). Around them:

- The Makefile sets `GOWORK=off`, so a Go workspace above the checkout is
  ignored; modules come from the public Go module proxy. `FUZZTIME` sets
  `make fuzz`'s time per target; `IMAGE` and `VERSION` set the local image
  name and tag of `make docker-build`.
- `scripts/docker-smoke.sh` and `bench/run.sh` read their own settings from
  the environment (`DURATION`, `SHAPE` and `NAME` for the smoke test); each
  script's header lists them.

## The container image

`ghcr.io/lightwebinc/bgateway:<version>` is published by a manual workflow
for a released version (linux/amd64), so not every release has an image;
pin the exact version. `make docker-build` builds the same image
locally as `bgateway:<version>` and `bgateway:latest`.

- Every command (`bgw-router`, `bgw-pub`, `bgw-link`, `bgw-site`, `bgw-dissect`,
  `bgw-bench`) is under `/usr/local/bin`, built pure Go
  (`CGO_ENABLED=0`), so `-backend bdk` is not available in the image.
- The base is distroless `static:nonroot`: the user is `nonroot` (uid
  65532) and the working directory `/home/nonroot`, so a mounted file there
  is read by its bare name and must be readable by that uid.
- There is no entrypoint and no environment default: name the command
  first, then its flags. The default command prints `bgw-router`'s usage.
- `LICENSE`, `NOTICE` and `LICENSE-THIRD-PARTY` are under
  `/usr/share/doc/bgateway/`.
- No port is exposed by the image: no command has a default listener.

```sh
docker run --rm ghcr.io/lightwebinc/bgateway:<version>             # bgw-router usage
docker run --rm ghcr.io/lightwebinc/bgateway:<version> bgw-pub -h
docker run --rm -v "$PWD:/home/nonroot/run" --network host \
  ghcr.io/lightwebinc/bgateway:<version> \
  bgw-router -policy run/policy.json -headers run/headers.txt -stamps-log run/stamps.log \
  -listen '[::1]:8740' -metrics '[::1]:9740'
```

The mounted directory must be writable by uid 65532: the router keeps its
record of stamps used there.

## Metrics

`bgw-router -metrics ADDR` serves Prometheus text at `/metrics`; `-in` mode
writes the same text to stderr at the end. The endpoint has no
authentication, here and in `bgw-site`: on an address that is not loopback,
anyone who reaches it reads the counters. Every series is `bgw_router_*`:

| Area | Series |
| --- | --- |
| Input | `records_total`, `framing_errors_total`, `connections`, `connections_refused_total`, `accept_errors_total`, `stream_timeouts_total`, `budget_refused_total`, `inflight_bytes` |
| Check | `accepted_total`, `refused_total{reason}`, `sheets_total`, `sheets_held`, `sheets_held_bytes`, `sheets_evicted_total`, and with `-stamps-log` `sheets_loaded_total`, `sheets_load_refused_total`, `sheets_save_errors_total`; `stamps_recorded`, `stamps_sync_errors_total`, `stamps_pruned_total`, `stamps_prune_errors_total` |
| Park and fetch | `parked_total`, `park_released_total`, `park_released_refused_total`, `park_expired_total`, `park_batches`, `park_bytes`, `sheet_fetches_total`, `sheet_fetched_total`, `sheet_fetch_errors_total`, `sheet_fetch_refused_total`, `sheet_fetch_busy_total`, `tree_fetch_http_total{result}`, `tree_fetch_http_requests_total` |
| Policy and emit | `policy_allowed_packets_total`, `policy_dropped_packets_total{reason}`, `rewrite_dropped_packets_total{reason}`, `emitted_packets_total`, `emit_errors_total`, `beef_through_errors_total`, `seq_gaps_total`, `seq_regressions_total` |
| Per publisher | `publisher_batches_forwarded_total`, `publisher_packets_forwarded_total`, `publisher_bytes_forwarded_total`, `publisher_batches_refused_total`, `publisher_batch_bytes_refused_total`, `publisher_packets_refused_total`, `publisher_bytes_refused_total`, `meter_publisher_slots`, `meter_slot_promotions_total` |
| Certified addresses (with `-cert`) | `certificates`, `certificates_out`, `certificates_dropped_total`, `certified_total`, `not_certified_total` |
| bflow seam | `usage_records_total`, `usage_records_dropped_total`, `usage_overflow_total`, `usage_keys`, `usage_ring_records`, `funded_feed_polls_total{result}`, `funded_feed_stale`, `funded_feed_age_seconds`, `funded_credit_window_seconds`, `funded_publishers{state}`, `channel_publishers`, `channel_decisions_total{result}` |

The refusal reasons before policy: `delivery`, `oversize`, `malformed`,
`shape`, `claim`, `sheet_miss`, `bad_sheet`, `not_allowed`, `duplicate`,
`double_use`, `stale`, `refused`, `wrong_network`, `type`, `sealed`,
`bad_body`, `unavailable`, `no_key`, `unopened`, `closed`, `park_full`,
`panic`. The router holds no topic key and takes clear batches, so the
last three before `park_full` stay at zero there and a batch sealed to a
topic (suite 2) is refused as `sealed`; the site gateway counts them
([site.md](site.md#the-topic-is-sealed)). In the per-publisher
counters every refusal before policy is counted under the unknown
publisher: a refused batch's publisher is not proven. The policy drop
reasons: `publisher`, `topic`, `mode`, `late`, `batch_size`,
`mixed_families`, `malformed`, `mtu`, `src`, `not_certified`, `dst`,
`group`, `proto_port`, `rate`, `source_route`, `unfunded`,
`unfunded_throttle`. A slot that passes to a heavier publisher folds the
lighter one's counts into `other`, so a sum over any metered family never
goes down.
