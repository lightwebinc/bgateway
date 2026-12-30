# The unicast link

Two gateways, one stream between them, no fabric. IP packets travel in
batches; each batch is a carrier transaction on a stamp, and the receiver
delivers a batch only when its stamp checks from headers, once, and its
body opens. The stream itself is trusted for nothing.

It is a lab feature: the home is funded on a regtest chain you run, by
mining or from a wallet on that chain, and the formats may still change
before anything is published under them.

## The parts

| Part | Where | What |
|---|---|---|
| The batch record | `internal/record` (`batch.go`, `body.go`) | the record `gwr` `0x02`: network, seq, sheet key, payload type, sealing suite, key reference, body. Keys of 64 and above must be understood |
| The stamp profile | `internal/stamp` | what makes a stamp a batch stamp for bcommon `postage`: made out to no door, one stamp key per sheet |
| Sealing | `internal/seal` | suite 1: one-time keys on secp256k1, HKDF-SHA-256, AES-256-GCM. Suite 2 (`topic.go`): a sender's period key for the topic, from a random secret by HKDF-SHA-256 ([topic-sealing.md](topic-sealing.md)) |
| The link | `internal/link` | frames, offers, key life, parking, counters |
| Sheets | `internal/realtree` (`stamps.go`), `bgw-pub chain mint` | a sheet whose stamps are under a key of its own, and a source that never hands a stamp out twice across runs |
| The command | `cmd/bgw-link` | one end of a link |

On the fabric the publisher (`bgw-pub`) and the router (`bgw-router`)
speak the same record, unsealed, through one shared package
(`internal/fabric`). The router answers a certified source rule from the
publishers' certificates (`-cert`), the same certificates `bgw-link` shows
its peer.

## Frames on a link

A link is a stream of frames: a 4-byte length, a kind byte, the object
([BRC-284](https://github.com/lightwebinc/bsv-internet/blob/main/docs/brc-284-beef-over-ip.md)
section 2). A frame of a kind an end does not know is skipped and counted
(`skipped` in `bgw-link`'s summary).

| Kind | Object |
|---|---|
| 1 | a sheet |
| 2 | a carrier |
| 3 | "send me this sheet": its 32-byte txid |
| 4, 5 | a certificate of an inner address, and "show me your certificates again" ([BRC-286](https://github.com/lightwebinc/bsv-internet/blob/main/docs/brc-286-ip-over-beef.md) section 3.7) |
| 6 | reserved for a piece of a sheet: skipped |
| 7 | a beat: no object, no stamp. Each end writes one every `link.beat` (300 ms) once the opening is made, on a connection of the kernel's only (never on a stream through a transit station). `bgw-link` and `bgw-site` both beat by default ([site.md](site.md#several-locators-and-liveness)) |

## How a batch is checked

In this order, stopping at the first failure. Each failure has its own
counter. A frame that does not parse as a frame ends the stream.

| Step | Check | Counter when it fails |
|---|---|---|
| 1 | the carrier parses, within bounds | `refused` |
| 2 | the record names the peer as publisher | `not_allowed` |
| 3 | the sheet is held; if not, the carrier waits (at most 30 s, 64 at a time) and the sheet is asked for | `park_full` (too many waiting), `park_aged` (the sheet did not come) |
| 4 | bcommon `postage.Verifier.CheckOn`: cannot be mined, one canonical signature, the record's rules, the record and stamp keys derive from the publisher, face value, not used here before, the signature satisfies the stamp | `duplicates` (the same carrier again), `double_use` (another carrier on the stamp), `stale`, `refused` |
| 5 | the record is for this network | `wrong_network` |
| 6 | sealed, unless clear traffic is allowed | `clear_refused` |
| 7 | the body opens under a key agreed with one of this gateway's offers that has not ended | `unopened` |
| 8 | the opened body is 1 to 256 packets of at most 9,000 bytes, then only zero padding | `bad_body` |
| 9 | on a provable name, each packet is IPv6 with its source inside the network's prefix; with `-certified` (on any name), each packet is IPv6 and its source is an address the peer certified on this stream | per packet: `not_ipv6`, `outside_prefix`, `forged_source`. The other packets of the batch are delivered |

A sheet is checked once (`AddSheet`: its Merkle path against the headers
file, its age), then held; at most 64 sheets are held.

## Names and addresses

A lab name (`tm_bgw_link`) is a word both ends agree on. A provable name
is owned: `tm_pt_<sheet txid>_<n>` is topic n of a topic sheet, and its
owner signs an ownership proof with a stamp of that sheet (bcommon
`postage`, `MintOwner` and `ProveTopic`).

| Point | How |
|---|---|
| The name is proven once | at start, each end checks `-topic-proof` against its headers file: the sheet is mined, the owner signed for this topic, and the owner is this gateway or its peer. A proof of another topic, another owner, or none, ends the run |
| The prefix comes from the name | `fd` and the first 40 bits of the TopicID: a /48 (bcommon `bca.PrefixV1`). Nothing is configured |
| Sources inside the prefix | on a provable name, a packet whose source is outside the /48, or that is not IPv6, is dropped and counted |
| Certified sources | with `-certified`, a packet is delivered only from an address the peer has shown a certificate for. Each end shows its `-cert` files after its first offer on a stream; the other end checks each with bcommon `bca.Verify` under the peer's key (the registration is mined, the peer's registration key signed it and accepted its outpoint, the header carries the work), and that the address is inside the prefix |
| Bounded | at most 16 certificates are checked on a stream, each at most 16 KB, and none before the peer's first offer there has verified, so a stranger costs nothing. A new stream starts from none |
| Shown too early | if the peer's offer waited for its sheet, the certificates behind it were passed over; the receiver asks for them again once the offer is taken, and the sender answers once a stream |

A certificate proves the interface identifier under the peer's key. It
does not prove the /64: which station may use which subnet is the owner's
grant, which this link does not have yet.

```sh
bgw-pub chain mint  -home ~/bgw-a -asset $ASSET -settle arcade:$ARCADE -topic-sheet -outputs 4
bgw-pub chain topic -home ~/bgw-a -n 0 -out topic.proof      # prints the name and its prefix
bgw-pub chain register -home ~/bgw-a -asset $ASSET -settle arcade:$ARCADE -prefix $PREFIX_64
bgw-pub chain cert  -home ~/bgw-a -out cert-0.bin            # prints the address
bgw-link ... -topic $NAME -topic-proof topic.proof -cert cert-0.bin -certified -chain asset:http://node-a.example:8090 -chain asset:http://node-b.example:8090 -lab-bits 1
```

The headers file must hold the block of the topic sheet, and whole
headers (`bgw-pub chain headers` writes them) for the blocks of the
registrations whose certificates are checked.

## Keys

Each gateway offers a one-time key when a stream opens and every period
after. The end that opened the stream offers first; the end that accepted
it offers once that first offer has verified, so a stranger who connects
costs it no stamp, and it ends a stream that brings no offer within 10 s.
That first offer must have been made within the last 70 s: an offer names
no stream, so an older one would otherwise serve anyone who had seen it.
An offer names the gateway it is made out to, and no other gateway takes
it (`other_offer`): one read off another stream of the same publisher is
worth nothing elsewhere. An offer is itself a stamped batch record, so it
is signed like any other and costs a stamp.

The payload types of the batch record:

| Type | Body | Sealed |
|---|---|---|
| 0 | reserved: refused | |
| 1 | packets | on a link always (suite 1), unless clear traffic is allowed; on the topic under suite 2, or in the clear where the owner and the operator allow it |
| 2 | a key offer | never |
| 3 | the handover of a topic's period secret, 57 bytes: version `01`, the run id (16), the period (4), the secret (32), the period's end in Unix seconds (4). The site gateway sends and takes them ([site.md](site.md#the-topic-is-sealed)); `bgw-link` skips them | always, under suite 1: one in the clear is refused as a record, and one under another suite is skipped |
| 4 | a probe of a quiet link, or its answer: 1 to 64 bytes, the first `01` for a probe and `02` for its answer. A reader ignores the bytes after the first and skips a first byte it does not know. The site gateway sends and answers probes ([site.md](site.md#several-locators-and-liveness)); `bgw-link` does neither | always: one in the clear is refused |
| 5 | a hop carrier: one frame of an end-to-end link that crosses a transit station, with the hop limit, the origin, the destination and the station before ([site.md](site.md#transit)). The site gateway and the station send and take them; `bgw-link` skips them | always, under suite 1: one in the clear is refused as a record, and one under another suite is skipped |

A type a reader does not know is skipped and counted (`skipped`).

The record of an offer may state its sender's probe interval under key 10
of the batch record: an unsigned integer, in milliseconds. Keys 10 to 63
are ones a reader may ignore, so a gateway that does not know key 10 takes
the offer as it always did. The site gateway states its interval in every
offer and goes by the longer of the two ends'; a peer that states none, or
one outside 5 s to 1 h, gets no probe and is not judged by its silence.
`bgw-link` states none.

An offer whose stamp was taken and that could then not be signed or
written is not made again at the next turn: the next try waits one probe
interval (30 s where the link has none), so a write that keeps failing
costs one stamp an interval and not one a second.

The sealing suites of the batch record:

| Suite | Key reference | Where |
|---|---|---|
| 0 | none | in the clear |
| 1 | 49 bytes: the sender's one-time key and the offer it answers | a link |
| 2 | 20 bytes: the sender's run id (16) and the period (4, 1 or more) | the topic. On a link the site gateway drops it before its stamp is looked at |

A handover the link takes is counted by what its taker said: `handovers`
(a new key), `handover_kept` (already held), `handover_late` (the period
has ended), `handover_conflict` (the period is held with another secret),
`bad_handover` (it does not parse, or it ends too far ahead), `skipped`
(the taker holds no topic keys). A handover is sent on a proven stream
only, and once a stream for each period. One whose stamp was taken and
that could then not be signed or written waits one probe interval before
it is tried again, as an offer does.

The offer is the body of payload type 2, 87 bytes:

| Offset | Bytes | Field |
|---|---|---|
| 0 | 1 | version, `02` |
| 1 | 33 | the one-time key, compressed |
| 34 | 33 | the receiver: the identity key of the gateway the offer is made out to |
| 67 | 16 | the offer this one answers: the reference (as in a sealed record's key reference) of the receiver's one-time key that the sender had taken on this stream when it made this offer, or zero |
| 83 | 4 | the end of the offer, Unix seconds, big-endian |

An end holds proof that the peer is there, now, once the peer has sent an
offer that answers one this end made on the stream, or a sealed batch that
opens under one. `bgw-link` does not ask for that proof; the site gateway
([site.md](site.md)) carries nothing on a link without it. The sender makes a one-time key of its own for
each offer; its public half rides in every sealed record. Neither private
half is ever written to disk.

| Event | What happens |
|---|---|
| A newer offer arrives | the sender destroys its one-time key and the key for the older offer |
| An offer ends (two periods) | the receiver destroys its one-time key and every key agreed under it |
| A stream opens | both ends start clean and offer again |
| The process stops | nothing on disk opens anything that was sent |

What this does not hide: how much traffic flows and when, and from the
other end of the link, anything.

## Running one

Both ends need a home with a sheet, and the headers of the
blocks that mined both sheets. With a regtest node (`$RPC`, `$ASSET`,
`$ARCADE` are yours; a home can also be funded by a wallet on the chain,
`chain fund -from-wallet`, see [configuration.md](configuration.md)):

```sh
for end in a b; do
  bgw-pub chain init -home ~/bgw-$end
  bgw-pub chain fund -home ~/bgw-$end -rpc $RPC -asset $ASSET -blocks 101
  bgw-pub chain mint -home ~/bgw-$end -asset $ASSET -settle arcade:$ARCADE -outputs 1023 -topic tm_bgw_link
done
bgw-pub chain status -home ~/bgw-a     # its first lines give the identity key
bgw-pub chain headers -asset $ASSET -from HEIGHT -out headers.txt
```

Then, with `$A` and `$B` the two identity keys:

```sh
bgw-link -home ~/bgw-b -peer $A -headers headers.txt -seen ~/bgw-b.seen -listen 127.0.0.1:8750 &
bgw-link -home ~/bgw-a -peer $B -headers headers.txt -seen ~/bgw-a.seen -dial 127.0.0.1:8750 -count 1000
```

The listen address must be one only the peer can reach: the link serves one
stream at a time, and whoever holds it keeps the peer out, if only for the
10 s a silent stream is given.

The sender prints its counters and exits; the receiver prints its own when
it is stopped. `packets_delivered` at the receiver equals `packets_sent`
at the sender, and every drop counter is zero.

With `-tun` at both ends in place of `-count`, the link carries what the
kernel routes into the device, both ways.

## Limits today

| Limit | Why |
|---|---|
| One peer for a link | the list of publishers allowed is the one key |
| Age is measured against the headers file | `-max-age` counts from the highest block in the file, which does not move while the gateway runs |
| A fresh offer of the peer's, made out to this end, can be shown by someone else | an offer made within the last 70 s that this end has not recorded (a stream that died before this end read it) makes this end answer: one stamp, and the stream held. Nothing sealed can be read or forged that way, and `bgw-link` has one peer and takes one stream at a time |
| An end spends its oldest sheet first | and passes over sheets older than its own `-max-age`, taking the peer to hold the same headers and limit; with different ones the peer counts `stale` and the sender is not told |
| The stream's TCP segments are 1,220 bytes at most, both ways (`-mss`) | so the stream crosses a path that drops ICMP "packet too big"; `-mss 0` leaves the size to path MTU discovery ([site.md](site.md#path-mtu)) |
| A killed run loses at most 64 stamps | stamps are reserved in the home 32 at a time, the next 32 written ahead; a clean end gives the unused ones back |
| The headers file is read once at start | a sheet mined later is refused as unknown until the file is extended and the gateway restarted |
| The record of stamps used reaches the disk every 100 ms | packets are not held for it; after a crash a batch from the last 100 ms may be delivered once more |
| No grants | a certificate proves the interface identifier, not the /64; any station the peer key names may use any subnet of the network. One end of the link must be the topic's owner |
| Certificates are checked when shown, and again once a minute | a registration spent later (withdrawn) stops certifying its addresses at the next check, as the `-chain` nodes report it; until then its packets are still delivered |
| The sender does not check its own sources | a packet the peer will refuse still costs its batch a stamp; the receiver's counters say so |
| Not measured | no throughput figure exists for the link yet |
