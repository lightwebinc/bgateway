# The unicast link

Two gateways, one stream between them, no fabric. IP packets travel in
batches; each batch is a carrier transaction on a stamp, and the receiver
delivers a batch only when its stamp checks from headers, once, and its
body opens. The stream itself is trusted for nothing.

This is the first step of the BEEF over IP work. It is a lab feature: the
home is funded by mining on a chain you run, and the formats may still
change before anything is published under them.

## What is new here

| Part | Where | What |
|---|---|---|
| Record version 2 | `internal/record` (`batch.go`, `body.go`) | the batch record `gwr` `0x02`: network, seq, sheet key, payload type, sealing suite, key reference, body. Keys of 64 and above must be understood |
| The stamp profile | `internal/stamp` | what makes a stamp a batch stamp for bcommon `postage`: made out to no door, one stamp key per sheet |
| Sealing | `internal/seal` | suite 1: one-time keys on secp256k1, HKDF-SHA-256, AES-256-GCM |
| The link | `internal/link` | frames, offers, key life, parking, counters |
| Version 2 sheets | `internal/realtree` (`stamps.go`), `bgw-pub chain mint -v2` | a sheet whose stamps are under a key of its own, and a source that never hands a stamp out twice across runs |
| The command | `cmd/bgw-link` | one end of a link |

The router (`bgw-router`) and the publisher (`bgw-pub`) still speak record
version 1 on the fabric. A version 1 router does not take a version 2
sheet, and `bgw-link` does not take a version 1 tree.

## How a batch is checked

In this order, stopping at the first failure. Each failure has its own
counter.

| Step | Check | Counter when it fails |
|---|---|---|
| 1 | the frame and the carrier parse, within bounds | `refused` |
| 2 | the record names the peer as publisher | `not_allowed` |
| 3 | the sheet is held; if not, the carrier waits (at most 30 s, 64 at a time) and the sheet is asked for | `park_full` |
| 4 | bcommon `postage.Verifier.CheckOn`: cannot be mined, one canonical signature, the record's rules, the record and stamp keys derive from the publisher, face value, not used here before, the signature satisfies the stamp | `duplicates` (the same carrier again), `double_use` (another carrier on the stamp), `stale`, `refused` |
| 5 | the record is for this network | `wrong_network` |
| 6 | sealed, unless clear traffic is allowed | `clear_refused` |
| 7 | the body opens under a key agreed with one of this gateway's offers that has not ended | `unopened` |
| 8 | the opened body is 1 to 256 packets of at most 9,000 bytes, then only zero padding | `bad_body` |

A sheet is checked once (`AddSheet`: its Merkle path against the headers
file, its age), then held; at most 64 sheets are held.

## Keys

Each gateway offers a one-time key when a stream opens and every period
after. An offer is itself a stamped batch record, so it is signed like any
other and costs a stamp. The sender makes a one-time key of its own for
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

Both ends need a home with a version 2 sheet, and the headers of the
blocks that mined both sheets. With a regtest node (`$RPC`, `$ASSET`,
`$ARCADE` are yours):

```sh
for end in a b; do
  bgw-pub chain init -home ~/bgw-$end
  bgw-pub chain fund -home ~/bgw-$end -rpc $RPC -asset $ASSET -blocks 101
  bgw-pub chain mint -home ~/bgw-$end -asset $ASSET -settle arcade:$ARCADE -v2 -outputs 1023 -topic tm_bgw_link
done
bgw-pub chain status -home ~/bgw-a     # its first lines give the identity key
bgw-pub chain headers -asset $ASSET -from HEIGHT -out headers.txt
```

Then, with `$A` and `$B` the two identity keys:

```sh
bgw-link -home ~/bgw-b -peer $A -headers headers.txt -seen ~/bgw-b.seen -listen 127.0.0.1:8750 &
bgw-link -home ~/bgw-a -peer $B -headers headers.txt -seen ~/bgw-a.seen -dial 127.0.0.1:8750 -count 1000
```

The sender prints its counters and exits; the receiver prints its own when
it is stopped. `packets_delivered` at the receiver equals `packets_sent`
at the sender, and every drop counter is zero.

With `-tun` at both ends in place of `-count`, the link carries what the
kernel routes into the device, both ways.

## Limits today

| Limit | Why |
|---|---|
| One peer for a link | the list of publishers allowed is the one key |
| The headers file is read once at start | a sheet mined later is refused as unknown until the file is extended and the gateway restarted |
| The record of stamps used reaches the disk every 100 ms | packets are not held for it; after a crash a batch from the last 100 ms may be delivered once more |
| No certified source addresses on the link | the registration output is on the sheet, but the link does not check inner sources yet |
| Not measured | no throughput figure exists for the link yet |
