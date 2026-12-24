# Sealing to the topic: construction (suite 2)

This note fixes how a site gateway seals a network's one-to-many traffic:
the suite, the sender's period keys, the handover and the checks at the
receiver. Nothing is frozen: the wire formats in section 12 freeze at first
publish.

All integers are big-endian. Keys are the 33-byte compressed form. HKDF is
RFC 5869 with SHA-256. `|` joins bytes.

## 1. As it was before

Every row was read in the code named, at commit `a8ec59d`, the last one
before this construction was built.

| # | Fact | Where |
|---|---|---|
| A1 | Suite 1 is the only suite. Its salt is `bgateway seal v1`; the key is one HKDF-Expand block over suite, both one-time keys, both identities and the network | `internal/seal/seal.go:25`, `:28`, `:143`, `:148-155` |
| A2 | The cipher is AES-256-GCM with the standard 12-byte nonce and 16-byte tag | `internal/seal/seal.go:161-166`, `internal/record/batch.go:60` |
| A3 | The nonce is 4 zero bytes, then `seq` as 8 bytes | `internal/seal/seal.go:187-191` |
| A4 | The associated data is magic, publisher, network, payload type, suite, key reference. `seq` is not in it: it is the nonce | `internal/seal/seal.go:178-185` |
| A5 | A key cannot be cleared: `Forget` drops the cipher and leaves its copy of the key to the collector. `Zero` on a scalar is best effort | `internal/seal/seal.go:66-73`, `:172-174` |
| A6 | The batch record has suite (0 to 255), key reference (0 to 64 bytes) and `seq` (1 or more; 0 is refused) | `internal/record/batch.go:19-25`, `:55`, `:111` |
| A7 | A record of a suite the reader does not know still decodes: the suite switch has no default | `internal/record/batch.go:123-138` |
| A8 | Payload type 3 is kept for the handover and has no code. Type 4 is the probe. An offer is never sealed, a probe always | `internal/record/batch.go:68-70`, `:139-144` |
| A9 | A site gateway has one `seq` count for a network. Every link and the topic's publisher draw from it with an atomic add | `internal/site/site.go:384`, `:571`, `:601`; `internal/link/link.go:1019-1022`; `internal/pubsink/publisher.go:207-209` |
| A10 | The count lives in memory in the `Network` value and starts at 0 with it. It is never written to disk, so `seq` starts again at 1 after every start | `internal/site/site.go:384`, `:513` |
| A11 | The publisher is used from one goroutine (`topicLoop`); it takes one `seq` for one batch | `internal/pubsink/publisher.go:109`, `internal/site/site.go:1616-1636` |
| A12 | On a link the stamp is recorded as used first; the body is opened after. A body that does not open is `unopened`, and its stamp is used | `internal/link/link.go:1325-1332`, `:1336-1355`, `:1493-1497` |
| A13 | On the topic the record is judged before the stamp: network, payload type, suite and, for a clear body, the packets. Each of those refusals leaves the stamp unused | `internal/fabric/fabric.go:345-360`, stamp at `:395` |
| A14 | On the topic any suite but 0 is refused as `sealed`, and any payload type but 1 as `type`, both before the stamp | `internal/fabric/fabric.go:352-355` |
| A15 | The topic's checker and publisher are made only when the operator allows clear traffic | `internal/site/site.go:542-544` |
| A16 | A topic batch is admitted on the grant first (claimed key, before any signature), then stamped, then judged by the group (`topic_not_member`) | `internal/site/site.go:557`, `:1767-1774` |
| A17 | `Member` is a live grant and, when the group is read, the group. `Members` lists them | `internal/site/site.go:677-691` |
| A18 | A group state is used for at most one period after the read that proved it began | `internal/members/members.go:221-228`, `cmd/bgw-site/main.go:848` |
| A19 | A link is made to a gateway of another site that has a route with a locator of transport `link`, and only while this gateway holds a grant. Gateways of this gateway's own site get no link. The group is not asked | `internal/fwd/fwd.go:220`, `:232-243`, `:276-280`; `docs/site.md:582` |
| A20 | A link carries a batch only when it is proven on the running stream | `internal/site/site.go:359-361`, `internal/link/link.go:668-672` |
| A21 | A link takes carriers from its peer only | `internal/link/link.go:1288-1291` |
| A22 | Before a link's verifier sees a carrier, the site screens it: another network's, or packets in the clear, are dropped with the stamp untouched. Packets under any other suite pass | `internal/site/site.go:1129-1142` |
| A23 | On a link a payload type that is not known is `skipped`, after its stamp was recorded | `internal/link/link.go:1346-1355` |
| A24 | An offer lasts two periods; its private key is held until it ends. The sender's own one-time key for a peer's offer is held until a later offer is taken or the offer ends | `internal/link/link.go:1035`, `:869-879`, `:233`, `:1454-1455` |
| A25 | Every batch written to a link moves the time of the last write. A probe is sent only when nothing was written for one probe interval (30 s by default) | `internal/link/link.go:940`, `:731`, `:68` |
| A26 | A sealed batch that opens under a key of this gateway's is a sign of life | `internal/link/link.go:1543-1549` |
| A27 | The link's clock allowance is one minute; its housekeeping runs every second; a period under two minutes is refused | `internal/link/link.go:36`, `:61`; `internal/site/site.go:636` |
| A28 | A new period from the network record holds on a link from that link's next offer | `internal/link/link.go:424-428`, `internal/site/site.go:651-668` |
| A29 | The control topic's records are handed to their taker before any check of the data topic | `internal/site/site.go:1746-1754` |
| A30 | The meter counts the inner packets of link batches. Topic deliveries are counted on no link | `internal/site/site.go:1604`, `:1775`, `:1833` |
| A31 | Topic batches are built with no padding | `internal/fabric/fabric.go:442` |
| A32 | The suite 1 vector comes from a Python script that shares no code with the package | `internal/seal/testdata/vector.py:1-3`, `internal/seal/seal_test.go:20-27` |
| A33 | The static file vector comes from a second CBOR encoder written by hand in the test | `internal/grants/grants_test.go:45` |
| A34 | A stamp is recorded when it is taken and reaches the disk every 100 ms; packets are not held for it | `internal/link/link.go:57`, `internal/fabric/fabric.go:414-416` |
| A35 | An offer's `not after` is 4 bytes of Unix seconds. The records of bvpc `vrec` hold their expiry as a CBOR unsigned integer of Unix seconds, with no fixed width | `internal/record/body.go:83`, `:110`; bvpc `vrec/vrec.go:214` |
| A36 | bvpc `vrec` takes a network record's period from 1 to 4,294,967,295 seconds | bvpc `vrec/vrec.go:112`, `vrec/decode.go:406` |
| A37 | A gateway's home is locked against a second process on the same host | `internal/realtree/lock_unix.go:20-23` |

## 2. The suite

| Item | Value |
|---|---|
| Suite number | `2` |
| Used on | the topic only, with payload type 1 (packets) only |
| Key reference | 20 bytes: run id (16), then period number (4) |
| Run id | 16 random bytes, drawn when a sender starts to seal. It names one run of one sender on one network |
| Period number | 1 to 4,294,967,295; 0 is refused |
| Body | the packets body of payload type 1 (the array, then zero padding), sealed whole: its length plus 16 |

Rules the record's own check adds:

| Record | Rule | Refused as |
|---|---|---|
| Suite 2 | the key reference is exactly 20 bytes, its last 4 are not zero, and the body is longer than 16 bytes | a bad field, at decode |
| Payload type 3 | is never suite 0 | a bad field, at decode |

Suite 2 with a payload type other than 1 decodes. The topic refuses it as
`type` and a link skips it. A handover under a suite the link does not know
(any but 1) is skipped and counted (`skipped`).

## 3. The sending keys

There is no chain. A sender draws a fresh secret for every period.

### 3.1 Derivation

```text
ctx(p)  = suite (1 byte, 0x02) | publisher (33) | network (32) | run id (16) | p (4)      86 bytes
H(p)    = 32 bytes from the system's random source
K(p)    = HKDF-Expand(PRK = H(p), info = "bgateway topic seal v1" | ctx(p), 32)
```

| Name | What it is | Who ever holds it |
|---|---|---|
| `H(p)` | the hand secret of period `p`: what a handover carries | the sender and each member handed it |
| `K(p)` | the AES-256-GCM key of period `p` | the same |
| `publisher` | the sender's identity key, as in the record | public |
| `network` | the network's TopicID, as in the record | public |

| Point | Value |
|---|---|
| Label | ASCII, 22 bytes, no terminator: `bgateway topic seal v1` |
| `info` | always 108 bytes: the label, then `ctx` |
| Expand | one block: `HMAC-SHA-256(PRK, info | 0x01)`. No Extract step: the PRK is 32 uniform bytes (RFC 5869 section 3.3) |
| Run id | drawn apart from every `H`: 16 more random bytes. Nothing public is computed from a secret |

| Property | Why it holds |
|---|---|
| No period's key gives another's | every `H` is drawn on its own |
| No two runs, senders or networks share a key | each `H` is random, and `ctx` holds the sender, the network and the run id |
| A hand secret shown under another sender's name gives another key | the receiver derives `K(p)` itself, with the publisher the carrier's signature proved |

### 3.2 What the sender holds, and destroys

While period `p` runs the sender holds `H(p)` and `K(p)`. Inside the lead
time of the next period (section 4) it also holds `H(p+1)` and `K(p+1)`.
Nothing else, and nothing of a later period exists yet.

| Moment | Done, in this order |
|---|---|
| The sender starts to seal | draw the run id and `H(1)`; derive `K(1)` |
| The lead time of period `p+1` is reached | draw `H(p+1)`; derive `K(p+1)` |
| Period `p+1` begins | destroy `H(p)` and `K(p)` |
| The network stops, or the process ends | destroy all it holds |

| Point | Rule |
|---|---|
| Where secrets live | memory only. No `H` or `K` is written to a file, a log, a metric or an error text |
| Destroy | overwrite the bytes, drop the cipher. Go may have copied the bytes, and the cipher's own copy cannot be cleared (A5) |
| A restart | a new run: a new run id and a new `H(1)` |
| When a run starts | when the network runs in sealed mode with somewhere to publish, or the moment it turns from clear to sealed (section 9) |
| When a run is replaced while running | `seq` would wrap or a key's block count is spent (section 5), the period number would pass its maximum, or the sender's clock lost the schedule (section 4) |

## 4. Periods

A period number belongs to one run. It is a count, not a time: a receiver
finds a key by its reference and never by its own clock.

| Point | Rule |
|---|---|
| The network record's period | 2 minutes to 24 hours at a gateway (`Settings.Check`). One outside that cannot be run by. bvpc `vrec` takes more (A36) |
| Clock | the sender's own wall clock, the one the link uses |
| `L(p)`, the length of period `p` | the network record's period in force at the sender when `H(p)` is drawn |
| `T(1)` | when the run starts |
| `T(p+1)` | `T(p) + L(p)`: the end of period `p` and the start of `p+1` |
| Which key seals | `K(p)` for a batch built at `T(p)` or later and before `T(p+1)` |
| `Lead(p)` | `min(120 s, L(p) / 2)`: how far ahead of `T(p+1)` the secret of `p+1` is drawn and first handed |
| `not after` of period `p` | `T(p+1)` in Unix seconds, rounded up. It is fixed with `L(p)` and never changes |
| Overlap | 120 s: a receiver destroys the key of period `p` when its own clock passes `not after + 120 s` |
| A batch in flight across a change | sealed under `K(p)` before `T(p+1)`, it opens at any receiver for 120 s more by that receiver's clock |
| Clock difference allowed for | 60 s, as on a link (A27). The other 60 s of the overlap is for the batch's travel and its repair |
| The network record changes the period | the new length is `L` of the first period whose secret is not yet drawn: it starts at most two periods later. Periods already drawn keep their end. The run goes on |
| The sender's clock is at or past the end of the period after the current one when it comes to step | the schedule is lost: the run is destroyed and a new one started |
| The sender's clock goes back by more than 60 s | the same |
| A receiver whose clock is more than 60 s ahead | may destroy a key before its batches stop coming: they are then `no_key` |

A receiver holds, for one run, at most the keys of three periods: the one
before (for 120 s), the current and the next.

## 5. Cipher, nonce and associated data

| Item | Value |
|---|---|
| Cipher | AES-256-GCM, 12-byte nonce, 16-byte tag |
| Key | `K(p)` |
| Nonce | 4 zero bytes, then the record's `seq` as 8 bytes: the bytes of suite 1 (A3) |
| Associated data | `gwr` `0x02` (4), publisher (33), network (32), payload type (1 byte, `0x01`), suite (1 byte, `0x02`), key reference (20): 91 bytes, the layout of suite 1 (A4) |
| Sealed | the whole body |
| Most sealed under one `K(p)` | 2^48 blocks of 16 bytes, counted by the sealer over the bodies it seals. A body is at most 1 MiB, so that is at least 2^32 batches. When the next body would pass it, the run is replaced |
| Longest life of one `K(p)` | 24 hours, the longest period (section 4) |

| Record field | How it is bound |
|---|---|
| Network, sender, payload type, suite, key reference | in the associated data, and in the key through `ctx` (all but the payload type) |
| `seq` | it is the nonce: a body opens only under the `seq` it was sealed with |
| Sheet key, `created`, keys 10 to 63 | not by the cipher. The carrier's signature covers the whole record |

**Why a (key, nonce) pair never repeats.**

| Step | Fact or rule |
|---|---|
| 1 | One count numbers every batch of a gateway on a network, links and topic alike, by an atomic add (A9) |
| 2 | The topic's sealer holds that count. Sealing a body draws the `seq` from it, once, uses it as the nonce and returns it for the record: no caller passes a `seq` in. A sealer cannot be made without the count |
| 3 | `K(p)` belongs to one run and one period. A run lives in one `Network` value, with the count. Within that life the count only rises, so no `seq` comes twice under any `K(p)` |
| 4 | After a restart the count starts again at 1 (A10). The run is new, so every `K` is new: an old `seq` meets a new key |
| 5 | Wrap: the count is 64 bits. If the add returns 0 nothing is sealed, the run is destroyed and a new one started before the next batch. At a million batches a second that is 584,000 years away; the rule costs one comparison |
| 6 | Two processes run with one identity on one network (a fault, section 7): each has its own random secrets, so their keys differ |
| 7 | Suite 1 keys draw from the same count. They are other keys, so a shared number is no repeat |
| 8 | A member that is handed `H(p)` gets a key that only opens: the type it is given has no way to seal. It seals its own traffic under its own run |

Every member holds `K(p)`, so the cipher's tag proves only that some holder
sealed the body. Who sent it is proved by the carrier's signature, as for
every batch.

## 6. The handover

### 6.1 Body

Payload type 3, suite 1, on the link with the member. The body before
sealing is exactly 57 bytes:

| Offset | Bytes | Field | Rule |
|---|---|---|---|
| 0 | 1 | version | `0x01` |
| 1 | 16 | run id | |
| 17 | 4 | period | 1 or more |
| 21 | 32 | hand secret | `H(period)` |
| 53 | 4 | not after | Unix seconds: `T(period+1)`, rounded up |

`not after` has the width and unit of the offer's `not after`, the other
fixed-layout body of this record (A35).

One body carries one period's secret. On the wire the body is 73 bytes (the
tag), under a 49-byte suite 1 key reference. The body names no network and
no receiver: the record names the network under the sender's signature, and
the suite 1 key and its associated data bind sender, receiver, network and
payload type (A1, A4). A second copy inside the body could only disagree.

### 6.2 When, and to whom

One rule, run at every turn of one second:

```text
if this gateway is a member, is in sealed mode and has a run:
  for each gateway the table links to (A19) whose link is proven (A20)
      and for which Member(key, now) is true (A17):
    hand H(p)    if not yet handed on this stream and T(p+1) - now > 60 s
    hand H(p+1)  if it is drawn (now >= T(p+1) - Lead(p)) and not yet handed on this stream
```

| Event | What the rule does |
|---|---|
| The lead time of the next period is reached | `H(p+1)` is drawn and goes to every member with a proven link |
| A link comes up, or a new stream replaces one | the marks are per stream, so `H(p)` goes within a second, and `H(p+1)` when it is drawn. A receiver that restarted and lost its keys has them again |
| A key becomes a member | its link, if proven, is handed `H(p)` at the next turn |
| A key stops being a member | it is handed nothing more |
| No good offer of the peer's to seal to | nothing is spent; tried again at the next turn |
| No stamp to be had | the network stops, as for any batch |

| Who | Handed keys? |
|---|---|
| A member of another site with a route and a `link` locator | yes: the gateways a sender links to (A19) |
| A member with no route, or with no `link` locator | no: no link exists. It receives no sealed topic traffic |
| A gateway with a grant and a route that is not in the group | no: the link exists (A19), the handover asks `Member` |
| A gateway of the sender's own site | no (section 9) |
| A host that elects the topic and holds no grant | no |

A handover is sent only on a proven stream, so only to the holder of the
peer's key reading that stream now.

### 6.3 A member removed

The sender does not step early. Let `D` be the moment `Member` first answers
no at the sender, in period `p`.

| When | Last key the removed member holds | It opens nothing sealed from |
|---|---|---|
| `D` before `T(p+1) - Lead(p)` | `K(p)` | `T(p+1)`: the next period |
| `D` inside the lead time | `K(p+1)`, already handed | `T(p+2)`: the period after next |

So a removed member reads on for less than `L + Lead` after `D`: one hour
and two minutes at a one hour period.

| From the owner's action to `D` | Time |
|---|---|
| The grant is withdrawn | until the record arrives at the sender |
| Only the group changes | until the sender's next read of the group: one read interval (`members.every` and the read's own time) |
| Only the group changes, and the sender's reads fail | the old state is used for up to one period more (A18) |

The full bound, from the owner's action to the cut-off, is under
`2 L + Lead` and one group read interval.

### 6.4 The receiver of a handover

The link's checks run first, as for any carrier (A12, A21, A22): screened,
parsed, from the peer, stamped, for this network. Then:

| Step | Check | Counted as |
|---|---|---|
| 1 | the suite is 1 | `skipped` |
| 2 | the body opens under one of this gateway's offers | `unopened` |
| 3 | the body is 57 bytes, version 1, period 1 or more | `bad_handover` |
| 4 | `not after` is no more than 48 hours ahead of now: twice the longest period | `bad_handover` |
| 5 | `not after` is later than now | `handover_late` |
| 6 | derive `K` from the hand secret, with the peer as publisher; destroy the hand secret | |
| 7 | a key is held for this sender, run and period, and it is this `K` with this `not after` | `handover_kept`: nothing changes |
| 8 | a key is held for this sender, run and period, and either differs | `handover_conflict`: the key held stays, the new one is destroyed |
| 9 | store `K` with its `not after`. What is stored opens and cannot seal | `handovers` |

| Case | Outcome |
|---|---|
| From a gateway that is no link peer | cannot arrive: a link takes its peer's carriers only (A21) |
| From a link peer that is not in the group | taken. The group is asked for every batch on the topic (A16), not here, so two gateways whose views of the group differ for a moment lose nothing. Its batches are refused as `topic_not_member` |
| For another network | refused before this table: screened, or `wrong_network`. The body names none |
| For a past period | step 5 |
| The same handover on a new stream | step 7 |
| The same carrier shown again | refused by its stamp (`duplicates`) before step 1 |
| A member hands on another sender's secret as its own | the key it gives is another (section 3.1): the other sender's batches do not open under it, and the member's own would only open if it sealed with that same derived key |
| A handover that opens is | a sign of life on the link (A26) |

| Bound | Value |
|---|---|
| Keys held for one sender | 8. When a ninth comes, the key with the earliest `not after` goes (then the lowest run id, then the lowest period) |
| Senders | the gateways the table links to: keys are held per link peer |
| A key is destroyed | at `not after + 120 s`; when the table no longer names the sender; when the network stops. Its bytes are overwritten |
| A key is not destroyed | when a stream ends: the topic goes on while a link reconnects |

### 6.5 Stamps

A handover is a batch and costs a stamp. With `N` members, each a gateway
of another site with a route, each sender hands `N - 1` keys a period.

| Members | One sender, an hour | One sender, a day | The network, an hour | The network, a day |
|---|---|---|---|---|
| 4 | 3 | 72 | 12 | 288 |
| 16 | 15 | 360 | 240 | 5,760 |
| 64 | 63 | 1,512 | 4,032 | 96,768 |

At the lab's mint fee of 49.2 sat a stamp (`docs/measurements.md` section
18; the 1 sat face is swept back) a day costs one sender about 3,500,
17,700 and 74,400 sat.

| Point | Value |
|---|---|
| Against what a link costs today | the same again as its offers: each end of a link already spends one stamp a period on its offer |
| On a quiet link | a handover is a write, so it puts off the next probe by one interval (A25): about no stamp more. To be measured |
| A new stream | one handover more, two inside the lead time |
| A sender that never uses the topic | pays all the same: the run starts with the network so the first datagram is not lost |

**Two periods in one handover?** No.

| | Next period only | Next two periods |
|---|---|---|
| Stamps | `N - 1` a period | the same, with a longer body |
| A link down across a period change | that member misses the sender's topic traffic until the link is back | covered for one period more |
| A removed member reads on | less than `L + Lead` | less than `2 L + Lead` |
| A member's memory opens | one period ahead | two periods ahead |

Topic traffic has no promise of delivery, and the link that carries the
handover is the same one known unicast needs. The cut-off promise is worth
more than one more period of cover. The version byte leaves room for
another body.

## 7. What is claimed

"Captured" means the attacker recorded every batch, on the topic and on the
links, at any time. `Lmax` is the longest period in force during the two
periods before `T`.

**The claim.** Memory taken at time `T` opens nothing of a period that
ended more than `2 Lmax` before `T`: periods that ended more than two
periods earlier stay closed.

| An attacker takes | Learns |
|---|---|
| (a) A member's memory at time `T` | for each sender it links to: the keys it holds (the current period, the next once handed, the one before for 120 s). Its own link offers that have not ended (two periods, A24): those open the handovers it was sent in that time, back to the bound of the claim. Its own sending keys, as in (b): a member is a sender too. And the identity key, if the process holds it: with it the attacker can pose as the member and be handed later keys for as long as the member stays one |
| (b) A sender's memory at time `T`, in period `p` | `H(p)` and `K(p)`, and inside the lead time `H(p+1)` and `K(p+1)`: its topic traffic of those periods. Nothing of a later period: its secret is not yet drawn. From the link keys it holds (A24), the handovers it sent within the last two periods, back to the bound of the claim |
| (c) A removed member's last keys | the periods up to the last one it was handed (section 6.3), which it could read anyway. Nothing later |
| (d) The disk, at any time | nothing that was sent: no hand secret, period key or one-time key is ever written. The identity key on disk signs; it opens nothing that was sent. It does let its holder pose as the gateway from then on |

Not claimed:

| Not claimed | Note |
|---|---|
| Secrecy toward a member | every member reads, and can pass on, what it is handed. The period bounds it |
| Proof of the sender from the cipher | any member holds `K(p)`. The signature names the sender |
| Memory that reaches disk | swap, a core file or hibernation would write keys. Clearing is best effort (A5) |
| Noticing a cloned home | two processes with one identity each seal under their own run, and receivers hold both: sealing shows nothing. What shows it: both spend the same sheet's stamps, so receivers count `double_use`; on one host the home's lock refuses the second process (A37) |
| Hiding who sends, how much and when | below |

Still shown by every sealed batch on the topic:

| Shown | Tells |
|---|---|
| Publisher, network, sheet and stamp | who sent, on which network, and which batches are one sender's |
| `seq` | the sender's count of all its batches. The gaps between topic batches are its batches on links |
| Run id | when the sender restarted |
| Period number | how long the run has gone, and when its periods change |
| Size, `created`, arrival time | the size and timing of traffic. Padding inside the seal exists in the format and is not used (A31) |

On a link, payload type 3 is in the clear part of the record: who is handed
a key, and when, shows to whoever watches the link.

## 8. The receiver's path on the topic

The checker's order for a batch on the topic, with the new steps in bold:

| Step | Check | Refused as | Stamp |
|---|---|---|---|
| 1 | the delivery record parses and names this network's carry name | `topic_framing`, `topic_wrong_net` | untouched |
| 2 | bound, BEEF, a carrier, a version 2 record | `oversize`, `malformed`, `shape` | untouched |
| 3 | the claimed publisher holds a live grant, is not this gateway, and is not a gateway of this gateway's own site | `not_allowed` (the last also `topic_own_site`) | untouched |
| 4 | the record decodes, is for this network, and is packets | `shape`, `wrong_network`, `type` | untouched |
| **5** | suite 0: clear traffic is allowed here by owner and operator. Suite 2: go on. Any other suite | `topic_closed`; `sealed` | untouched |
| **6** | suite 2: a key is held for (publisher, key reference). One map lookup on 53 bytes | `no_key` | untouched |
| 7 | suite 0: the body is packets | `bad_body` | untouched |
| 8 | the sheet is held or came along and checks | `sheet_miss`, `bad_sheet`, `stale` | untouched |
| 9 | postage: signature, stamp, one use | `duplicate`, `double_use`, `stale`, `refused` | recorded |
| **10** | suite 2: the body opens under the key found at step 6 | `unopened` | used |
| **11** | suite 2: the opened body is packets | `bad_body` | used |
| 12 | the signer is a member | `topic_not_member` | used |
| 13 | no gateway of the site that ranks lower for the batch has said it can open it ([site.md](site.md#what-a-gateway-can-open)) | `topic_not_forwarder`, in packets, which are kept for a while | used |
| 14 | each packet's own checks | per packet | used |

**The one rule.** What can be judged from the record's clear fields and
from what this gateway holds is judged before the stamp, as the clear path
does (A13). A sealed body is opened only after the stamp, as on a link
(A12). Whether a key is held is read from the key reference, a clear field,
so `no_key` comes before the stamp and leaves it unused.

| Case | Outcome |
|---|---|
| A batch whose key is not held | `no_key`. No signature is checked and the stamp is not recorded. If the key arrives while the batch is shown again, it is delivered then, once |
| A batch whose key is not held and that carries its sender's sheet | `no_key` all the same, and the sheet is taken: checked on its own Merkle proof, once, and held. Nothing about a bad sheet is counted against the batch. See "The sheet and the handover" in section 9 |
| A sealed batch shown again after it was delivered | `duplicate` at step 9 |
| The exception to "once" | the one every batch has: a stamp reaches the disk within 100 ms (A34). A gateway that crashes inside that time has no record of the stamp when it starts again. If the same batch is shown again after its key was handed again, and before the key ends, it is delivered once more |
| A sealed batch shown again after `unopened` | `duplicate`: its stamp was used |
| A sealed batch for another network, under this carry name | `wrong_network` at step 4. Were its record signed again for this network, the key and the associated data both hold the network, and it would not open |
| A member's batch under another sender's key reference | step 6 looks up by publisher: `no_key` |
| Repair brings a batch after its key was destroyed | `no_key`: it is lost |
| A link batch (suite 1) shown on the topic | `sealed`, stamp untouched |
| A sealed topic batch shown on a link | screened, stamp untouched: the screen of A22 drops packets under any suite but 1. Without that the link would record the stamp and the topic's own copy would be a `duplicate` |
| A handover shown on the topic | `type`, stamp untouched |
| A suite 2 batch on a link past the screen (another payload type) | `skipped` (A23) |

## 9. Other parts

| Part | Rule |
|---|---|
| Sealed is the default | the topic's checker and publisher are made whenever the plane is set and the carry name is known, no longer only with `allow_clear_topic` (A15) |
| Clear mode | a network at a gateway is in clear mode only while the owner's network record and the operator's `allow_clear_topic` both allow it. Otherwise it is in sealed mode |
| Sending | clear mode: suite 0, no run, no handover, no stamp for either. Sealed mode: suite 2 |
| Receiving | suite 2 is taken in either mode, and handovers too. Suite 0 is taken in clear mode only |
| The owner closes the clear topic while running | holds from the next packet. The run starts at that moment and is handed at the next turn; a batch sealed before a member holds the key is `no_key` there |
| Gateways that differ in `allow_clear_topic` | the one in clear mode sends suite 0, which the other refuses. Operators of one network set it alike |
| This gateway is not a member | it sends nothing to the topic and hands nothing |
| This gateway has nowhere to write a topic batch (no `plane.submit` and no `plane.copies`) | it sends nothing to the topic, so it starts no run and hands nothing. It still takes handovers and opens what the others send |
| A network with no carry name (`plane.topic` unset and a name over 64 bytes) | does not use its topic: no checker, no run, and it hands nothing. A handover a peer sends it is not taken: it has nothing to open and nothing that would destroy a key on schedule. The link counts it (`link_skipped`) |
| A network whose topic is not a provable name, whole (`tm_pt_<sheet txid>_<n>`) | does not use its topic at `bgw-site`, whatever the plane says: the start says so, and a configuration that asks for the topic there is refused |
| The sheet and the handover | at a fresh start the batch that carries a sender's sheet can reach a member before the handover does. The receiver takes the sheet from a `no_key` batch, so the batches after the handover do not wait up to `sheet_every` batches for the next sheet. This was chosen over sending the sheet again after each handover: the sender cannot know when a handover was taken, so that rule still loses the race it is meant to win. It adds no work a stranger could cause: the sheet check already ran before the signature for every batch that passes the grant check, clear or sealed with a key held, it runs once a sheet, and a sheet refused is remembered and not checked again for a while |
| A handover that cannot be signed or written | is counted (`handover_errors`), and that peer is not tried again for one probe interval (30 s where the link has none): the same wait a failed offer has. A stream that is not proven, or has no offer of the peer's to seal to, costs nothing and is asked again at the next turn |
| Proof and the stream | the link checks that the stream is proven under the lock that reads the stream it seals for, so a stream that replaced a proven one is never handed on the old one's proof |
| Copies of secrets in memory | a member's key holds the cipher and the SHA-256 of `K`, which is all that telling two keys apart needs. A sender's `H` is copied once for a handover, into bytes that are cleared when the turn ends. The cipher's own copy of `K` cannot be cleared in Go and is left to the collector |
| Gateways of the sender's own site | are handed no key. Those that count for the site's forwarder have a link that carries no packets, only what each can open (payload type 5) ([site.md](site.md#one-forwarder-for-topic-traffic)), and no handover goes on it; one that comes on it all the same is not held (`link_skipped`). A batch signed by a gateway of the receiver's own site is dropped (`topic_own_site`) at step 3, on the signer it names, before step 6: no key is needed, and the stamp is not recorded |
| A gateway that is not its site's forwarder | is a member of another site than the sender, so it holds the key like any member. It runs every step to step 12, so the stamp is recorded, and at step 13 it delivers nothing (`topic_not_forwarder`) and keeps the packets until the forwarder has said again that it can open them; it delivers them if that does not come. It stands back only for a gateway that has said, on the link between them, that it is receiving this sender's batches and holds its key and sheet |
| "Period" in the forwarder rule | is not this note's period number, which each run counts for itself. It is the time the batch was made, in Unix seconds, divided by the network's period in seconds, rounded down: a number every gateway of a site gets from the batch alone |
| The control topic | untouched: its records are taken before any of section 8 (A29) and stay readable. No key and no handover ever rides a topic |
| The meter | a handover holds no packets and adds to no leaf (A30). It costs a stamp and shows in the counters below. Topic traffic is metered on no link, sealed or clear |
| Counters | topic: `topic_refused_no_key`, `topic_refused_unopened`. Link: `link_handovers`, `link_handover_kept`, `link_handover_late`, `link_handover_conflict`, `link_bad_handover`. Network: `handovers_sent`, `handover_errors`, `topic_keys` (held now), `topic_keys_dropped`, `runs_started` |

Where the code is:

| Package | Holds |
|---|---|
| `internal/seal` | the derivation, the sender's keys and its sealer, the open-only key |
| `internal/record` | suite 2 and payload type 3: constants, the record's rules, the handover body |
| `internal/link` | sending and taking payload type 3 |
| `internal/fabric` | steps 5, 6, 10 and 11 |
| `internal/site` | the schedule, the key store, the modes, the wider screen |

## 10. Vectors

The generator is `internal/seal/testdata/vector2.py`: Python 3 with the
`cryptography` library for the key agreement and AES-GCM, the standard
`hmac` and `hashlib` for the rest, and CBOR written by hand for the two
whole records. It shares no code with the package (A32, A33). Run it as
`python3 -I internal/seal/testdata/vector2.py`; its output is
`internal/seal/testdata/suite2.txt`, which the package's test reads.

Fixed inputs:

| Input | Value |
|---|---|
| Sender identity `S` | the key of the private scalar `0x51` repeated 32 times: `03baf7689c0a3558fb604589036a8d1e4b685d909f6e0e2c6018a14049ae64ec26` |
| Network `N` | SHA-256 of `tm_lab_net`: `7e3167ad582c6e3d1d5379995311559ab2511a88f2104ac032d830b739b2ae23` |
| Run id | `c0c1c2c3c4c5c6c7c8c9cacbcccdcecf` |
| `H(1)` | `71a438c248b47899979f707a93cb1da87382fa72556cc3c6b6b4ad6e63597ae1` |
| `H(2)` | `b99f67e132f1eb4fc384af0a208719c3dbb713bf4e606e0fed14fb4c638b5b8d` |
| Plain body | `8141450000` (one packet of one byte, two bytes of padding) |
| Sheet key, `created` (V8, V9) | 16 zero bytes; 1 |

For V7 the handover is sealed on a link from `S` to a receiver `R`, under
suite 1, built as follows:

| Item | Value |
|---|---|
| Receiver identity `R` | scalar `0x52` repeated: `029c1f585aa80762f9f4458f6806978b7befb46c7b68af82d399630793ff1a2b50` |
| The sender's one-time key `e` | scalar `0x11` repeated: `034f355bdcb7cc0af728ef3cceb9615d90684bb5b2ca5f859ab0f0b704075871aa` |
| The receiver's one-time key `r` (its offer) | scalar `0x22` repeated: `02466d7fcae563e5cb09a0d1870bb580344804617879a14949cf22285f1bae3f27` |
| Shared point | ECDH on secp256k1 of `e` private and `r` public; `x` is its 32-byte x coordinate |
| PRK | `HKDF-Extract(salt = "bgateway seal v1", input = x)`, which is `HMAC-SHA-256(key = salt, message = x)` |
| `info` | `0x01 | e public | r public | S | R | N`, 165 bytes |
| Suite 1 key | `HMAC-SHA-256(PRK, info | 0x01)`: `15c3a8766895154bfef8aab235ac0a8f37ed9496970e4ac1b4a6df7683a20cf1` |
| Suite 1 key reference | `e public | first 16 bytes of SHA-256(r public)`: `034f355bdcb7cc0af728ef3cceb9615d90684bb5b2ca5f859ab0f0b704075871aa4c98afd617dc61c12995e7cd96067f2c` |
| Associated data | `67777202 | S | N | 03 | 01 | key reference`, 120 bytes |
| Nonce | `seq` 8: `000000000000000000000008` |

| # | Vector | Value |
|---|---|---|
| V2 | `K(1)` | `c795901a10708eabcdd328ddc665cd5a30a9cb048165c4f72c7b8037eb5986d2` |
| V2 | `K(2)` | `771578a373d391cc1f32ea9dbeea39333697813379aadc543e3b60267bbabbcb` |
| V3 | key reference, period 1 | `c0c1c2c3c4c5c6c7c8c9cacbcccdcecf00000001` |
| V3 | nonce, `seq` 7 | `000000000000000000000007` |
| V3 | nonce, `seq` `0x0102030405060708` | `000000000102030405060708` |
| V4 | associated data, 91 bytes | `67777202 | S | N | 01 | 02 | c0c1c2c3c4c5c6c7c8c9cacbcccdcecf00000001` |
| V5 | sealed body, `K(1)`, `seq` 7 | `72bc7c2f52b0c59133d1de016635a41de039f822c3` |
| V5 | sealed body, `K(1)`, the long `seq` | `d035204b7289b4a44ce9f49f38df067f0d943feb59` |
| V6 | handover body, period 2, `not after` 1798765432 | `01c0c1c2c3c4c5c6c7c8c9cacbcccdcecf00000002b99f67e132f1eb4fc384af0a208719c3dbb713bf4e606e0fed14fb4c638b5b8d6b36fb78` |
| V7 | V6 sealed as above | `d526457d262fab1ec8be8cc51a541962b8e25b4b785aed350af61c1161f5fbd4e850fa0b7ead68bf53ac9c3a05a2129b6ea9ef14e38654f605f9437e1879f025f981d49cee5b99b70b` |
| V8 | the whole batch record of V5 (`seq` 7, payload type 1, suite 2), 149 bytes | `aa00446777720201582103baf7689c0a3558fb604589036a8d1e4b685d909f6e0e2c6018a14049ae64ec260258207e3167ad582c6e3d1d5379995311559ab2511a88f2104ac032d830b739b2ae230307045000000000000000000000000000000000050106020754c0c1c2c3c4c5c6c7c8c9cacbcccdcecf00000001085572bc7c2f52b0c59133d1de016635a41de039f822c30901` |
| V9 | the whole batch record of V7 (`seq` 8, payload type 3, suite 1), 232 bytes | `aa00446777720201582103baf7689c0a3558fb604589036a8d1e4b685d909f6e0e2c6018a14049ae64ec260258207e3167ad582c6e3d1d5379995311559ab2511a88f2104ac032d830b739b2ae23030804500000000000000000000000000000000005030601075831034f355bdcb7cc0af728ef3cceb9615d90684bb5b2ca5f859ab0f0b704075871aa4c98afd617dc61c12995e7cd96067f2c085849d526457d262fab1ec8be8cc51a541962b8e25b4b785aed350af61c1161f5fbd4e850fa0b7ead68bf53ac9c3a05a2129b6ea9ef14e38654f605f9437e1879f025f981d49cee5b99b70b0901` |

There is no V1: it was the chain's step, and there is no chain. Every value
was computed twice from this note, with Python (`cryptography`, and CBOR by
hand) and with Go's standard library (and CBOR by hand), and the two agree.
The suite 1 key was taken from the Python run and equals the one the
suite 1 vector already fixes. The package's own encoder is a third.

## 11. Tests

Mapped to the acceptance lines of build item 7.

| Acceptance line | Test | Mutations it must kill |
|---|---|---|
| A vector from an independent generator | package test against V2 to V9 | the label changed; a field of `ctx` dropped, reordered or of another width; period as 8 bytes or little-endian; `K` taken as `H`; the nonce's zero bytes moved; a field of the associated data dropped; suite byte 1 in place of 2 |
| | package test: each of sender, network, run id and period changes `K`; `K(p)` from a receiver that names another publisher differs (M cannot hand as S) | the receiver skipping its own derivation; `ctx` without the sender or the network |
| | package test of the sender: no sealer without the shared count; the sealer returns the `seq` it drew and the count moved by one; the add returning 0 seals nothing; the block count refuses the body that would pass it; a destroyed key's bytes are zero; two runs never share an id or a key | a sealer with a count of its own; the old secret kept |
| | record tests and a fuzz target: suite 2 with a 19 or 21 byte reference, period 0, a 16 byte body; payload type 3 under suite 0; the 57 byte body with 56, 58, version 0 and 2, period 0 | each bound off by one |
| A group's datagrams cross sealed and are delivered once | site test: three gateways, sealed by default, a group sender at one; sent, received and distinct counts equal at the others; every topic record is suite 2 and holds no packet's bytes; the same object delivered twice gives one delivery and one `duplicate` | sending clear in sealed mode; `no_key` recording the stamp (the test shows a batch before its handover, then again after: it must be delivered) |
| Nonce uniqueness across link and topic | site test: one gateway sends on a link and on the sealed topic; every `seq` seen on either is distinct and none is above the network's count | a second source of `seq` for the topic |
| A host that elects the topic and is no member opens nothing | site test: one listener with no grant, one with a grant and a route outside the group. Neither is sent a handover; both count `no_key`; neither delivers a packet. A third case: a gateway with a grant that has no link yet | the handover not asking `Member` |
| A member removed opens nothing after the next period, tested with the last key it held | site test with a set clock: the removed gateway's keys are kept by the test; batches sealed after the cut-off of section 6.3 are tried with each: none opens, and one from its last period does | the next key handed after removal; a period's key reused for the next |
| After a stop nothing on disk opens a captured batch | site test: run sealed traffic with real state directories, stop, then search every file under them for each `H` and `K` the run used (read out by a test hook) | a secret written to the state or a log |
| A sealed batch for another network is refused | fabric and site tests: the object under another network's carry name is `wrong_network` with the stamp unused; a gateway on two networks has two runs with different keys; a body sealed for one network does not open with the other's associated data | the network left out of `ctx` or of the associated data |
| Handover handling (section 6.4) | link and site tests for each row: wrong length, too far ahead, late, kept, conflict, the ninth key, a handover from a peer outside the group, a replayed carrier, a sealed topic batch shown on a link (screened, stamp unused), a link batch shown on the topic | a conflict replacing the key held; no bound; the screen left as it was (A22) |
| The sheet and the handover (section 9) | fabric test with distinct objects: a batch with the sheet and no key is `no_key` and its sheet is held; after the key, a later batch without the sheet, and the two refused before, are delivered | the sheet left untaken; a bad sheet counted against a `no_key` batch |
| No topic, no handover; failed handovers; the end (section 9) | site tests: a network with no carry name skips a handover and holds no key; a handover that fails is counted once and sent an interval later; clear mode keeps no run; the keys go when the run ends and at close, each on its own. Link test: nothing handed on a stream that is not proven | the checker not asked; the retry at every turn; the run kept in clear mode |
| Period handling (section 4) | site test with a set clock: a key opens 119 s after `not after` and not at 121 s; a period change in the network record moves no end already drawn; a clock jump past the next period starts a new run; a period over 24 h is refused | overlap 0; the new length applied to a drawn period |
| USE table against the clear topic run; the handover's cost at 4, 16 and 64 members | lab, on the run of `docs/measurements.md` section 18: CPU a batch at sender and receiver, sealed against clear, one change at a time; stamps a period counted at 4, 16 and 64 members against the table of section 6.5, on busy and on quiet links | none: a measurement |
| TPNIL plan `BEEF-OVER-IP-VNET-SEALED` | the lab cases above, with evidence kept | |

## 12. What freezes

| Freezes at first publish | Does not freeze |
|---|---|
| Suite number 2 and its 20-byte key reference | how a sender makes `H(p)`: only the sender ever does, so no receiver can tell |
| `K(p)` from `H(p)`: the label and `ctx` | the lead time, the overlap, the bound of 8 keys, the 48 hour limit, the counters' names |
| The nonce and the associated data | when a run starts or is replaced |
| Payload type 3 and its 57-byte version 1 body | |

Dropping the chain changed no byte on the wire. A receiver never saw the
chain: it is handed `H(p)` and derives `K(p)` from it exactly as before.
V2 to V7 are the values they were with the chain; only `H(1)` and `H(2)`
moved from results to inputs.

## 13. Decisions

| # | Choice | Why |
|---|---|---|
| 1 | Suite 2; key reference of run id (16) and period (4) | the next number of the reserved range; 20 bytes name a key in one lookup |
| 2 | The period number is the run's own count, not a time | a receiver needs no clock to find a key, and a change of the period length renumbers nothing |
| 3 | The receiver derives `K` from `H` with the proven publisher | a hand secret passed on under another name must not give the same cipher key, where two senders' `seq` would then collide |
| 4 | HKDF-Expand alone, one block, a 22-byte label, an 86-byte `ctx` of fixed widths that starts with the suite number | every input has one length, so no two inputs encode alike; the PRK is already uniform |
| 5 | No chain: a fresh random `H(p)` for every period, drawn at its lead time | every period's secret is handed out pairwise anyway, so a chain saved nothing. Fresh secrets also close the future: a sender's memory holds no later period |
| 6 | The run id is random and drawn apart from every `H` | a restart can never land on an old key reference, and nothing public depends on a secret |
| 7 | The run shares the life of the `seq` count, and the sealer draws `seq` itself | it is the whole of the nonce argument (section 5); no caller can pass a number twice |
| 8 | Nonce and associated data exactly as suite 1 | one construction to review; `seq` is bound as the nonce |
| 9 | One period's secret in a handover; next period only | section 6.5: the cut-off promise |
| 10 | Lead of `min(120 s, L / 2)` | long enough for a dead link to be found (two probe intervals) and opened again; short, because a removal inside it slips one period |
| 11 | Overlap of 120 s | 60 s of clock difference, as on a link, and 60 s of travel and repair |
| 12 | The sender never steps early on a removal | the design: cut off at the next period. An early step would cost every member a handover for each removal |
| 13 | A handover from a link peer is taken whatever the group says | membership of what arrives is judged in one place, for each batch; no loss while two views of the group differ |
| 14 | `no_key` comes before the stamp and does not record it | section 8, the one rule; a batch that beats its handover can still be delivered |
| 15 | The body is opened after the stamp | as on a link; cipher work is done only for a batch its sender paid for and signed |
| 16 | The period is at most 24 hours; `not after` at most 48 hours ahead; 2^48 blocks a key; 8 keys a sender, earliest end first out | a fixed limit holds while a period change spreads, where one tied to the receiver's period would refuse good keys; the counts bound a key's use and the memory |
| 17 | A conflict keeps the key held | batches under the first key are already in flight |
| 18 | The run starts with the network, not at the first topic packet | the first datagram is not lost; the cost is in section 6.5 |
| 19 | A period keeps the length it had when its secret was drawn | its `not after` is already at every member |
| 20 | A lost schedule, a wrapped `seq` or a spent key starts a new run | one answer for every fault: new keys |
| 21 | Suite 2 on the topic only, payload type 3 on a link only, enforced before the stamp or by the record | a copy shown on the other path must not use up a stamp |
| 22 | A key made from a handover can open and cannot seal | a receiver has no code path that seals under another sender's key |
| 23 | `not after` stays 4 bytes of Unix seconds | the width and unit of the offer's, the other fixed body of this record (A35) |

## 14. Open risks, ranked

| # | Risk | Could not be closed because |
|---|---|---|
| 1 | Memory reaches back two periods, not one. A link offer's private key lives two periods (A24) and opens the handovers sealed to it, so the claim is bounded by `2 Lmax`, not by the 120 s overlap | it is suite 1's offer life. Shorter needs a change to the link |
| 2 | Keys cannot be cleared for certain in Go (A5), and memory can reach disk through swap or a core file | the runtime; an operator's host settings |
| 3 | An identity key taken from memory or disk lets its holder pose as the member and be handed every later key until the owner removes the member | sealing rests on the identity for who is handed a key |
| 4 | A member whose link to a sender is down across a period change, or at a sender's restart, misses that sender's topic traffic until the link is proven again | keys travel only on the link, by design |
| 5 | The cut-off slips: by one period for a removal inside the lead time, and by up to one more while the group cannot be read (A18) | the lead time is needed; the group's bound is build item 5's |
| 6 | An unkeyed batch can be shown again and again at the cost of a decode and a lookup each, with no stamp recorded | the price of decision 14. Every refusal before the stamp is the same |
| 7 | Handovers grow with members times senders, and are paid by senders that never use the topic | the design accepts it to hundreds of members; starting the run on first use would trade it for a lost first datagram |
| 8 | `seq`, the run id and the period number show a sender's link volume, restarts and period changes to whoever elects the topic | `seq` is the nonce and is one count by design |
| 9 | Gateways whose operators set `allow_clear_topic` differently hear each other one way only | an operator's choice is local by design |
| 10 | bvpc `vrec` takes a period up to 4,294,967,295 s (A36); a gateway refuses one over 24 hours and keeps its earlier period | the bound belongs in `vrec` too, which this work does not change |

## 15. Lines of the design documents to change

Replacement text for the design documents in 1bsv-ops, row for row.

### `docs/design/service/bvpc.md`

| Where | Now | Replace with |
|---|---|---|
| 6.2, row "A member removed" | ...Every sender stops handing it keys at its next period (section 6.4) | `\| A member removed \| the owner withdraws its grant, which takes effect at each gateway when the record arrives; the group's epoch change follows. Every sender hands it no further key from the moment it sees the removal. It reads on to the end of the last period it was handed: the current one, or the next when the removal falls inside that period's lead time (two minutes at most) \|` |
| 6.4, row "Chain" | each sender holds, in memory only, a secret per network that it steps forward with a one-way function every period, destroying the old one | `\| Period secret \| each sender draws, in memory only, a fresh random secret per network for every period, shortly before the period begins, and destroys the old one when it ends. No secret is derived from another \|` |
| 6.4, row "Period key" | what seals: derived from the chain secret for one period... | `\| Period key \| what seals: derived from the period's secret, the sender, the network and the period. It gives no other period's key, so a member that stops being handed keys stops reading (Q7) \|` |
| 6.4, row "Who is handed a key" | every member (section 6.2) of another site that has a route record in force... | `\| Who is handed a key \| every member (section 6.2) of another site that has a route record in force with a locator a link can use: the gateways a sender links to. The link itself does not ask the group, so the handover does (Q9) \|` |
| 6.4, row "Key reference" | names the sender's chain and the period... | `\| Key reference \| names the sender's run and the period, so a receiver finds the key with one lookup \|` |
| 6.4, row "A receiver" | keeps a sender's current and next period keys, and drops a key a short overlap after its period | `\| A receiver \| keeps a sender's current and next period keys, and drops a key two minutes after its period. The pairwise link's own keys live two periods and open the handovers sent in that time \|` |
| 6.4, row "A batch whose key is not held" | dropped and counted; repair may bring it again after the key is gone, and it is then lost | `\| A batch whose key is not held \| dropped and counted before its stamp is looked at, so the stamp stays unused; repair may bring it again after the key is gone, and it is then lost \|` |
| 6.5, row "Rule" | for each network and period, the forwarder of a site is the gateway with the lowest hash of gateway key and period number... | `\| Rule \| for each network and period, the forwarder of a site is the gateway with the lowest hash of gateway key and period number among the site's live gateways (design section 10). The period number here is Unix time in seconds divided by the network record's period, rounded down. It is not the period number of a key reference, which each sender counts for itself \|` |
| 6.5, row "A gateway that is not the forwarder" | checks topic batches as before, so the stamp is recorded, and delivers none of their packets to the site | `\| A gateway that is not the forwarder \| checks topic batches as before, so the stamp of every batch whose key it holds is recorded, and delivers none of their packets to the site \|` |
| 8, row "A key taken later" | chain secrets and period keys are in memory only and destroyed behind; earlier periods stay closed | `\| A key taken later \| period secrets and keys are in memory only and destroyed behind. Memory taken at one moment opens nothing of a period that ended more than two periods earlier, and nothing of a period whose secret was not yet drawn \|` |
| 9, Q7, answer | suite 2; the chain secret never leaves the sender; what is handed over is a key for one period derived from it; the handover is payload type 3, sealed under suite 1; ... | `suite 2; no chain: a fresh random secret for each period, handed over as payload type 3, sealed under suite 1; the receiver derives the period key from it with the sender's proven key; the code sits in bgateway \`internal/seal\` beside suite 1 and moves to bcommon with it by step S8` |
| 9, Q9, answer | every member of another site that has a route record in force. A locator exists only in a route record... | `every member of another site that has a route record in force with a locator of the link transport. A locator exists only in a route record, and a route record names at least one prefix, so a member without one is linked to by nobody and receives no sealed topic traffic. A link is made on the grant and the route alone, so the sender asks the group before each handover` |
| 11, row "The sealing suite, its derivation strings and key reference" | suite 2 (Q7) | `\| The sealing suite, its derivation string and key reference \| suite 2: \`bgateway topic seal v1\`; run id (16 bytes) and period (4 bytes) (Q7) \|` |

### `docs/design/service/ip-over-beef.md` (document E)

| Where | Now | Replace with |
|---|---|---|
| 3.3, after row 2 | 3 to 15 reserved | `\| 3 \| a handover of a topic's period secret, 57 bytes; never suite 0; sent on a link only \|` and `\| 5 to 15 \| reserved for this document \|` (4 is the probe) |
| 3.4, after row 1 | 2 to 15 reserved | `\| 2 \| a period key handed out pairwise, HKDF-SHA-256, AES-256-GCM; the key reference is 20 bytes: run id, then a period number that is not zero; the body is longer than the 16-byte tag; on the topic only \|` and `\| 3 to 15 \| reserved for this document \|` |
| 4.2, row "Sealing" | none. A sealed batch on the topic is refused. A gateway uses the topic only where its configuration allows clear traffic for that network (default off) | `\| Sealing \| suite 2 by default: each sender seals under a key for one period that it hands to every member over its link with that member. A batch under any other suite is refused. Clear batches are sent and taken only where the network's owner and the gateway's configuration both allow clear traffic (default off) \|` |
| 6.2, step 6 | it is for this network, is packets, and is not sealed: `wrong_network`, `type`, `sealed` | `\| 6 \| it is for this network and is packets; a clear batch is allowed here; a sealed one is suite 2 and its key is held \| \`wrong_network\`, \`type\`, \`topic_closed\`, \`sealed\`, \`no_key\` \|` and, after step 9: `\| 9a \| a sealed body opens under the key found at step 6, and is 1 to 256 packets, then only zero padding \| \`unopened\`, \`bad_body\` \|` |
| 10, row "Eavesdropping on the topic" | not answered: the topic is clear, and off by default | `\| Eavesdropping on the topic \| sealing to period keys handed out pairwise. A disk taken later opens nothing; memory taken while a gateway runs opens nothing of a period that ended more than two periods earlier. A member reads what it is handed. Clear traffic stays a network's choice, off by default \|` |

### `docs/design/service/beef-over-ip.md`

| Where | Now | Replace with |
|---|---|---|
| 11, row "To the topic (one-to-many)", keys | each sender has a sending key it steps forward by a one-way function every period and destroys behind it. What it hands to each member ... is a key for one period, derived from the stepped secret, which never leaves the sender; a period key does not give the next | `each sender draws a fresh random secret every period and destroys the old one. It hands each period's secret to each member over the pairwise sessions above; no secret gives another` |
| 18, D14 | sending keys stepped each period and handed out pairwise (section 11); tree keys stay a seam | `a fresh sending key each period, handed out pairwise (section 11); tree keys stay a seam` |
