# Sealing to the topic: construction (suite 2)

This note fixes how a site gateway seals a network's one-to-many traffic:
the suite, the sender's chain, the period keys, the handover and the checks
at the receiver. It is written before any code. Nothing here is built and
nothing is frozen. The wire formats in section 12 freeze at first publish.

All integers are big-endian. Keys are the 33-byte compressed form. HKDF is
RFC 5869 with SHA-256. `|` joins bytes. Line numbers are those of this
repository at the commit this note was added on.

## 1. As built

Every row was read in the code named.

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

## 2. The suite

| Item | Value |
|---|---|
| Suite number | `2` |
| Used on | the topic only, with payload type 1 (packets) only |
| Key reference | 20 bytes: chain id (16), then period number (4) |
| Chain id | 16 random bytes, drawn when the chain is made. It names one chain of one sender on one network |
| Period number | 1 to 4,294,967,295; 0 is refused |
| Body | the packets body of payload type 1 (the array, then zero padding), sealed whole: its length plus 16 |

Rules the record's own check adds:

| Record | Rule | Refused as |
|---|---|---|
| Suite 2 | the key reference is exactly 20 bytes, its last 4 are not zero, and the body is longer than 16 bytes | a bad field, at decode |
| Payload type 3 | the suite is 1 | a bad field, at decode |

Suite 2 with a payload type other than 1 decodes. The topic refuses it as
`type` and a link skips it.

## 3. The chain

One chain exists for one sender on one network in one run. It is a field of
the same `Network` value that holds the `seq` count (A9, A10), is made with
it and dies with it.

### 3.1 Derivations

```text
ctx(p)  = 0x02 | publisher (33) | network (32) | chain id (16) | p (4)      86 bytes
S(1)    = 32 bytes from the system's random source
S(p+1)  = HKDF-Expand(PRK = S(p), info = "bgateway topic step v1" | ctx(p+1), 32)
H(p)    = HKDF-Expand(PRK = S(p), info = "bgateway topic hand v1" | ctx(p),   32)
K(p)    = HKDF-Expand(PRK = H(p), info = "bgateway topic seal v1" | ctx(p),   32)
```

| Name | What it is | Who ever holds it |
|---|---|---|
| `S(p)` | the chain secret of period `p` | the sender |
| `H(p)` | the hand secret of period `p`: what a handover carries | the sender and each member handed it |
| `K(p)` | the AES-256-GCM key of period `p` | the same |
| `publisher` | the sender's identity key, as in the record | public |
| `network` | the network's TopicID, as in the record | public |

| Point | Value |
|---|---|
| Labels | ASCII, 22 bytes each, no terminator: `bgateway topic step v1`, `bgateway topic hand v1`, `bgateway topic seal v1` |
| `info` | always 108 bytes: label, then `ctx` |
| Expand | one block: `HMAC-SHA-256(PRK, info | 0x01)`. No Extract step: each PRK is 32 uniform bytes (RFC 5869 section 3.3) |
| Chain id | drawn apart from `S(1)`: 16 more random bytes. Nothing public is computed from a secret |

| Property | Why it holds |
|---|---|
| `K(p)` and `H(p)` give no `S` | HMAC is one-way in its key |
| `K(p)` and `H(p)` give no other period's key | every other key needs an `S` |
| `S(p+1)` gives no `S(p)`, so no `H(p)` or `K(p)` | the step is one-way |
| No two chains share a key | `ctx` holds the sender, the network and the chain id, and `S(1)` is random |
| A hand secret shown under another sender's name gives another key | the receiver derives `K(p)` itself, with the publisher the carrier's signature proved |

### 3.2 What the sender holds, and destroys

While period `p` runs the sender holds exactly `K(p)`, `H(p)`, `K(p+1)`,
`H(p+1)` and `S(p+1)`.

| Moment | Done, in this order |
|---|---|
| The chain is made | draw the chain id and `S(1)`; derive `H(1)`, `K(1)`, `S(2)`, `H(2)`, `K(2)`; destroy `S(1)` |
| Period `p+1` begins | derive `S(p+2)`, `H(p+2)`, `K(p+2)` from `S(p+1)`; destroy `S(p+1)`, `H(p)`, `K(p)` |
| The network stops, or the process ends | destroy all five |

| Point | Rule |
|---|---|
| Where secrets live | memory only. No `S`, `H` or `K` is written to a file, a log, a metric or an error text |
| Destroy | overwrite the bytes, drop the cipher. Go may have copied the bytes, and the cipher's own copy cannot be cleared (A5) |
| A restart | a new chain: a new chain id and a new `S(1)`. Nothing of the old chain can be made again |
| When a chain is made | when the network starts in sealed mode with somewhere to publish, or the moment it turns from clear to sealed (section 9) |
| When a chain is replaced while running | `seq` would wrap (section 5), the period number would pass its maximum, or the sender's clock lost the schedule (section 4) |

## 4. Periods

A period number belongs to one chain. It is a count, not a time: a receiver
finds a key by its reference and never by its own clock.

| Point | Rule |
|---|---|
| Clock | the sender's own wall clock, the one the link uses |
| `L(p)`, the length of period `p` | the network record's period in force at the sender at `T(p) - Lead(p-1)`, the moment the handover of `p` falls due; for period 1, when the chain is made |
| `T(1)` | when the chain is made |
| `T(p+1)` | `T(p) + L(p)`: the end of period `p` and the start of `p+1` |
| Which key seals | `K(p)` for a batch built at `T(p)` or later and before `T(p+1)` |
| `Lead(p)` | `min(120 s, L(p) / 2)`: how far ahead of `T(p+1)` the key of `p+1` is first handed |
| `not after` of period `p` | `T(p+1)` in Unix seconds, rounded up. It is fixed with `L(p)` and never changes |
| Overlap | 120 s: a receiver destroys the key of period `p` when its own clock passes `not after + 120 s` |
| A batch in flight across a change | sealed under `K(p)` before `T(p+1)`, it opens at any receiver for 120 s more by that receiver's clock |
| Clock difference allowed for | 60 s, as on a link (A27). The other 60 s of the overlap is for the batch's travel and its repair |
| The network record changes the period | the new length is `L` of the first period whose handover has not yet fallen due: it starts at most two periods later. Periods whose handover fell due keep their end. The chain goes on |
| The sender's clock is at or past `T(p+2)` when it comes to step | the schedule is lost: the chain is destroyed and a new one made |
| The sender's clock goes back by more than 60 s | the same |
| A receiver whose clock is more than 60 s ahead | may destroy a key before its batches stop coming: they are then `no_key` |

A receiver holds, for one chain, at most the keys of three periods: the one
before (for 120 s), the current and the next.

## 5. Cipher, nonce and associated data

| Item | Value |
|---|---|
| Cipher | AES-256-GCM, 12-byte nonce, 16-byte tag |
| Key | `K(p)` |
| Nonce | 4 zero bytes, then the record's `seq` as 8 bytes: the bytes of suite 1 (A3) |
| Associated data | `gwr` `0x02` (4), publisher (33), network (32), payload type (1 byte, `0x01`), suite (1 byte, `0x02`), key reference (20): 91 bytes, the layout of suite 1 (A4) |
| Sealed | the whole body |

| Record field | How it is bound |
|---|---|
| Network, sender, payload type, suite, key reference | in the associated data, and in the key through `ctx` (all but the payload type) |
| `seq` | it is the nonce: a body opens only under the `seq` it was sealed with |
| Sheet key, `created`, keys 10 to 63 | not by the cipher. The carrier's signature covers the whole record |

**Why a (key, nonce) pair never repeats.**

| Step | Fact or rule |
|---|---|
| 1 | One count numbers every batch of a gateway on a network, links and topic alike, by an atomic add (A9). Verified: no other count is used once `Seq` is set |
| 2 | The topic's sealer takes the `seq` for a batch from that count, once, and uses that number both in the record and as the nonce. It must refuse to be made without the shared count |
| 3 | `K(p)` belongs to one chain and one period. A chain lives in one `Network` value, with the count (section 3). Within that life the count only rises, so no `seq` comes twice under any `K(p)` |
| 4 | After a restart the count starts again at 1 (A10). The chain is new, so every `K` is new: an old `seq` meets a new key |
| 5 | Wrap: the count is 64 bits. If the add returns 0 the batch is not built, the chain is destroyed and a new one made before the next batch. At a million batches a second that is 584,000 years away; the rule costs one comparison |
| 6 | Two processes run with one identity on one network (a fault): each has its own random chain, so their keys differ |
| 7 | Suite 1 keys draw from the same count. They are other keys, so a shared number is no repeat |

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
| 1 | 16 | chain id | |
| 17 | 4 | period | 1 or more |
| 21 | 32 | hand secret | `H(period)` |
| 53 | 4 | not after | Unix seconds: `T(period+1)`, rounded up |

One body carries one period's secret. On the wire the body is 73 bytes (the
tag), under a 49-byte suite 1 key reference. The body names no network and
no receiver: the record names the network under the sender's signature, and
the suite 1 key and its associated data bind sender, receiver, network and
payload type (A1, A4). A second copy inside the body could only disagree.

### 6.2 When, and to whom

One rule, run at every housekeeping turn (1 s) and when a link is proven:

```text
if this gateway is a member, is in sealed mode and has a chain:
  for each gateway the table links to (A19) whose link is proven (A20)
      and for which Member(key, now) is true (A17):
    hand H(p)    if not yet handed on this stream and T(p+1) - now > 60 s
    hand H(p+1)  if not yet handed on this stream and now >= T(p+1) - Lead(p)
```

| Event | What the rule does |
|---|---|
| The lead time of the next period is reached | `H(p+1)` goes to every member with a proven link |
| A link comes up, or a new stream replaces one | the marks are per stream, so `H(p)` goes at once, and `H(p+1)` when its lead time has come. A receiver that restarted and lost its keys has them again |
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
and two minutes at a one hour period. `D` itself follows the owner's
action: a grant's withdrawal counts when its record arrives; a change of the
group alone counts at the next read of the group, and while reads fail the
old state is used for up to one period more (A18).

### 6.4 The receiver of a handover

The link's checks run first, as for any carrier (A12, A21, A22): screened,
parsed, from the peer, stamped, for this network. Then:

| Step | Check | Counted as |
|---|---|---|
| 1 | the suite is 1 and the body opens under one of this gateway's offers | `unopened` |
| 2 | the body is 57 bytes, version 1, period 1 or more | `bad_handover` |
| 3 | `not after` is later than now | `handover_late` |
| 4 | derive `K` from the hand secret, with the peer as publisher; destroy the hand secret | |
| 5 | a key is held for this sender, chain and period, and it is this `K` with this `not after` | `handover_kept`: nothing changes |
| 6 | a key is held for this sender, chain and period, and either differs | `handover_conflict`: the key held stays, the new one is destroyed |
| 7 | store `K` with its `not after` | `handovers` |

| Case | Outcome |
|---|---|
| From a gateway that is no link peer | cannot arrive: a link takes its peer's carriers only (A21) |
| From a link peer that is not in the group | taken. The group is asked for every batch on the topic (A16), not here, so two gateways whose views of the group differ for a moment lose nothing |
| For another network | refused before this table: screened, or `wrong_network`. The body names none |
| For a past period | step 3 |
| The same handover on a new stream | step 5 |
| The same carrier shown again | refused by its stamp (`duplicates`) before step 1 |
| A handover that opens is | a sign of life on the link (A26) |

| Bound | Value |
|---|---|
| Keys held for one sender | 8. When a ninth comes, the key with the earliest `not after` goes (then the lowest chain id, then the lowest period) |
| Senders | the gateways the table links to: keys are held per link peer |
| A key is destroyed | at `not after + 120 s`; when the table no longer names the sender; when the network stops |
| A key is not destroyed | when a stream ends: the topic goes on while a link reconnects |
| Upper limit on `not after` | none. A late end keeps only the sender's own traffic open for longer, and the count above bounds the memory |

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
| A sender that never uses the topic | pays all the same: the chain is made at start so the first datagram is not lost |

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

`L` is the period. "Captured" means the attacker recorded every batch, on
the topic and on the links, at any time.

| An attacker takes | Learns |
|---|---|
| (a) A member's memory at time `T` | for each sender it links to: the keys it holds (the current period, the next once handed, the one before for 120 s). Also its own link offers that have not ended (two periods, A24): those open the handovers it was sent in that time. Together: nothing of a period that ended more than `2 L` before `T`, and nothing after the last period it was handed |
| (b) A sender's memory at time `T`, in period `p` | `K(p)`, `K(p+1)` and `S(p+1)`: its own topic traffic from `T(p)` on, for as long as the chain lives. From the chain, nothing before `T(p)`. From the link keys it holds (A24), the handovers it sent within the last two periods. Together: nothing of a period that ended more than `2 L` before `T` |
| (c) A removed member's last keys | the periods up to the last one it was handed (section 6.3), which it could read anyway. Nothing later |
| (d) The disk, at any time | nothing: no chain secret, hand secret, period key or one-time key is ever written. The identity key on disk signs; it opens nothing that was sent. It does let its holder pose as the gateway from then on |

Not claimed:

| Not claimed | Note |
|---|---|
| Recovery after a sender's memory leaks | whoever holds `S(p+1)` derives every later key of that chain. It ends when the sender restarts or the chain is replaced, and not before |
| Secrecy toward a member | every member reads, and can pass on, what it is handed. The period bounds it |
| Proof of the sender from the cipher | any member can seal under `K(p)`. The signature names the sender |
| Memory that reaches disk | swap, a core file or hibernation would write keys. Clearing is best effort (A5) |
| Hiding who sends, how much and when | below |

Still shown by every sealed batch on the topic:

| Shown | Tells |
|---|---|
| Publisher, network, sheet and stamp | who sent, on which network, and which batches are one sender's |
| `seq` | the sender's count of all its batches. The gaps between topic batches are its batches on links |
| Chain id | when the sender restarted |
| Period number | how long the chain has run, and when its periods change |
| Size, `created`, arrival time | the size and timing of traffic. Padding inside the seal exists in the format and is not used (A31) |

On a link, payload type 3 is in the clear part of the record: who is handed
a key, and when, shows to whoever watches the link.

## 8. The receiver's path on the topic

The checker's order for a batch on the topic, with the new steps in bold:

| Step | Check | Refused as | Stamp |
|---|---|---|---|
| 1 | the delivery record parses and names this network's carry name | `topic_framing`, `topic_wrong_net` | untouched |
| 2 | bound, BEEF, a carrier, a version 2 record | `oversize`, `malformed`, `shape` | untouched |
| 3 | the claimed publisher holds a live grant and is not this gateway | `not_allowed` | untouched |
| 4 | the record decodes, is for this network, and is packets | `shape`, `wrong_network`, `type` | untouched |
| **5** | suite 0: clear traffic is allowed here by owner and operator. Suite 2: go on. Any other suite | `topic_closed`; `sealed` | untouched |
| **6** | suite 2: a key is held for (publisher, key reference). One map lookup on 53 bytes | `no_key` | untouched |
| 7 | suite 0: the body is packets | `bad_body` | untouched |
| 8 | the sheet is held or came along and checks | `sheet_miss`, `bad_sheet`, `stale` | untouched |
| 9 | postage: signature, stamp, one use | `duplicate`, `double_use`, `stale`, `refused` | recorded |
| **10** | suite 2: the body opens under the key found at step 6 | `unopened` | used |
| **11** | suite 2: the opened body is packets | `bad_body` | used |
| 12 | the signer is a member | `topic_not_member` | used |
| 13 | each packet's own checks | per packet | used |

**The one rule.** What can be judged from the record's clear fields and
from what this gateway holds is judged before the stamp, as the clear path
does today (A13). A sealed body is opened only after the stamp, as on a
link (A12). Whether a key is held is read from the key reference, a clear
field, so `no_key` comes before the stamp and leaves it unused.

| Case | Outcome |
|---|---|
| A batch whose key is not held | `no_key`. No signature is checked and the stamp is not recorded. If the key arrives while the batch is shown again, it is delivered then, once |
| A sealed batch shown again after it was delivered | `duplicate` at step 9 |
| A sealed batch shown again after `unopened` | `duplicate`: its stamp was used |
| A sealed batch for another network, under this carry name | `wrong_network` at step 4. Were its record signed again for this network, the key and the associated data both hold the network, and it would not open |
| A member's batch under another sender's key reference | step 6 looks up by publisher: `no_key`. If that member was handed the same hand secret by mistake or malice, its `K` differs (section 3.1) |
| Repair brings a batch after its key was destroyed | `no_key`: it is lost |
| A link batch (suite 1) shown on the topic | `sealed`, stamp untouched, as today |
| A sealed topic batch shown on a link | must be screened, stamp untouched: the screen of A22 is widened to drop packets under any suite but 1. Without that the link would record the stamp and the topic's own copy would be a `duplicate` |
| A handover shown on the topic | `type`, stamp untouched |
| A suite 2 batch on a link past the screen (another payload type) | `skipped` (A23) |

## 9. Other parts

| Part | Rule |
|---|---|
| Sealed is the default | the topic's checker and publisher are made whenever a plane is configured, no longer only with `allow_clear_topic` (A15) |
| Clear mode | a network at a gateway is in clear mode only while the owner's network record and the operator's `allow_clear_topic` both allow it. Otherwise it is in sealed mode |
| Sending | clear mode: suite 0, no chain, no handover, no stamp for either. Sealed mode: suite 2 |
| Receiving | suite 2 is taken in either mode, and handovers too. Suite 0 is taken in clear mode only |
| The owner closes the clear topic while running | holds from the next packet, as today. The chain is made at that moment and handed at the next turn; a batch sealed before a member holds the key is `no_key` there |
| Gateways that differ in `allow_clear_topic` | the one in clear mode sends suite 0, which the other refuses. Operators of one network set it alike |
| This gateway is not a member | it sends nothing to the topic, as today, and hands nothing |
| Gateways of the sender's own site | are handed no key. They have no link today (A19). When build item 8 gives them a link that carries no packets, no handover goes on it: a batch signed by a gateway of the receiver's own site is dropped, and that drop must come before step 6, so no key is needed |
| A gateway that is not its site's forwarder (item 8) | is a member of another site than the sender, so it holds the key like any member. What it does after step 9 is item 8's to say |
| "Period" in the forwarder rule (item 8) | is not this note's period number, which each chain counts for itself. Item 8 needs a number every gateway agrees on |
| The control topic | untouched: its records are taken before any of section 8 (A29) and stay readable. No key and no handover ever rides a topic |
| The meter | a handover holds no packets and adds to no leaf (A30). It costs a stamp and shows in the counters below. Topic traffic is metered on no link, sealed or clear |
| Counters, proposed | topic: `topic_refused_no_key`, `topic_refused_unopened`. Link: `link_handovers`, `link_handover_kept`, `link_handover_late`, `link_handover_conflict`, `link_bad_handover`. Network: `handovers_sent`, `topic_keys` (held now), `topic_keys_dropped`, `chains_made` |

Where the code goes:

| Package | Holds |
|---|---|
| `internal/seal` | the chain, the three derivations, suite 2 seal and open |
| `internal/record` | suite 2 and payload type 3: constants, the record's rules, the handover body |
| `internal/link` | sending and taking payload type 3 |
| `internal/fabric` | steps 5, 6, 10 and 11 |
| `internal/site` | the schedule, the key store, the modes, the wider screen |

## 10. Vectors

The generator is `internal/seal/testdata/vector.py`, extended: Python 3
with the `cryptography` library for AES-GCM and the standard `hmac` and
`hashlib` for the rest, run as `python3 -I internal/seal/testdata/vector.py`.
It shares no code with the package (A32). For the two whole records it
writes CBOR by hand, as the static file's second encoder does (A33).

Fixed inputs:

| Input | Value |
|---|---|
| Publisher | the key of the private scalar `0x51` repeated 32 times: `03baf7689c0a3558fb604589036a8d1e4b685d909f6e0e2c6018a14049ae64ec26` |
| Network | SHA-256 of `tm_lab_net`: `7e3167ad582c6e3d1d5379995311559ab2511a88f2104ac032d830b739b2ae23` |
| Chain id | `c0c1c2c3c4c5c6c7c8c9cacbcccdcecf` |
| `S(1)` | `a0a1a2 ... bf` (32 bytes counting up from `a0`) |
| Plain body | `8141450000` (one packet of one byte, two bytes of padding) |
| Link keys, for V7 | those of the suite 1 vector: one-time scalars `0x11` and `0x22`, receiver identity `0x52` |

| # | Vector | Value |
|---|---|---|
| V1 | `S(2)` | `0f29eb2abbb1f17c1b34f0e440c06d180650fb9751802cc21594d8474cc26ced` |
| V1 | `S(3)` | `495e78a6a8dd27f06de19f98c0a46fae7ec3188bf09c4631eeaf49a982e855a2` |
| V2 | `H(1)` | `71a438c248b47899979f707a93cb1da87382fa72556cc3c6b6b4ad6e63597ae1` |
| V2 | `K(1)` | `c795901a10708eabcdd328ddc665cd5a30a9cb048165c4f72c7b8037eb5986d2` |
| V2 | `H(2)` | `b99f67e132f1eb4fc384af0a208719c3dbb713bf4e606e0fed14fb4c638b5b8d` |
| V2 | `K(2)` | `771578a373d391cc1f32ea9dbeea39333697813379aadc543e3b60267bbabbcb` |
| V3 | key reference, period 1 | `c0c1c2c3c4c5c6c7c8c9cacbcccdcecf00000001` |
| V3 | nonce, `seq` 7 | `000000000000000000000007` |
| V3 | nonce, `seq` `0x0102030405060708` | `000000000102030405060708` |
| V4 | associated data, 91 bytes | `67777202` then the publisher, the network, `0102`, the key reference |
| V5 | sealed body, `K(1)`, `seq` 7 | `72bc7c2f52b0c59133d1de016635a41de039f822c3` |
| V5 | sealed body, `K(1)`, the long `seq` | `d035204b7289b4a44ce9f49f38df067f0d943feb59` |
| V6 | handover body, period 2, `not after` 1798765432 | `01c0c1c2c3c4c5c6c7c8c9cacbcccdcecf00000002b99f67e132f1eb4fc384af0a208719c3dbb713bf4e606e0fed14fb4c638b5b8d6b36fb78` |
| V7 | V6 sealed under the suite 1 vector's key, `seq` 8, payload type 3 | `d526457d262fab1ec8be8cc51a541962b8e25b4b785aed350af61c1161f5fbd4e850fa0b7ead68bf53ac9c3a05a2129b6ea9ef14e38654f605f9437e1879f025f981d49cee5b99b70b` |
| V8 | the whole batch record of V5 (`seq` 7), CBOR | from the generator |
| V9 | the whole batch record of V7, CBOR | from the generator |

V1 to V7 were computed from this note twice, with Python `cryptography`
and with Go's standard library, and agree. The generator committed with the
code must print the same values. V8 and V9 fix a sheet key of 16 zero bytes
and `created` 1.

## 11. Tests

Mapped to the acceptance lines of build item 7.

| Acceptance line | Test | Mutations it must kill |
|---|---|---|
| A vector from an independent generator | package test against V1 to V9 | a label changed or shared between two derivations; a field of `ctx` dropped, reordered or of another width; period as 8 bytes or little-endian; `K` taken as `H`; the nonce's zero bytes moved; a field of the associated data dropped; suite byte 1 in place of 2 |
| | package test: each of sender, network, chain id and period changes `S`, `H` and `K`; `K(p)` from a receiver that names another publisher differs | the receiver skipping its own derivation; `ctx` without the sender or the network |
| | package test of the chain's state: after a step the old `S`, `H`, `K` are zero and unreachable from the chain; a chain cannot be made without the shared count; two chains never share an id or a key; the add returning 0 replaces the chain and builds no batch | the old secret kept; the step done without destroying; a chain reused by a new `Network`; a sealer with a count of its own |
| | record tests: suite 2 with a 19 or 21 byte reference, period 0, a 16 byte body; payload type 3 under suite 0 and 2; the 57 byte body with 56, 58, version 0 and 2, period 0 | each bound off by one |
| A group's datagrams cross sealed and are delivered once | namespace test and lab: three sites, sealed by default, a group sender at one; sent, received and distinct counts equal at each other site; the capture holds suite 2 only and no packet's bytes; the same object delivered twice gives one delivery and one `duplicate` | sending clear in sealed mode; opening before the stamp is recorded so a duplicate is delivered; `no_key` recording the stamp (the test shows a batch before its handover, then again after: it must be delivered) |
| A host that elects the topic and is no member opens nothing | namespace test: one listener with no grant, one with a grant and a route outside the group. Neither is sent a handover (`handovers_sent` by peer); both count `no_key`; neither delivers a packet | the handover not asking `Member`; a handover sent on a link that is not proven |
| A member removed opens nothing after the next period, tested with the last key it held | the removed gateway's last hand secret is read out by a test hook; batches captured after the cut-off of section 6.3 are tried with it and with the `K` it gives: none opens, and one from its last period does. Run twice: removed before the lead time, and inside it | the next key handed after removal; the hand secret being the chain secret; `K(p+1)` derivable from `H(p)`; a step that is not one-way (the test tries `H(p)` and `K(p)` as PRK of every label) |
| After a stop nothing on disk opens a captured batch | lab: capture, stop the gateway (once by signal, once by kill), then search the home, the state directory and every file the process wrote for the chain's secrets (read out before the stop by the hook) and for any 32 bytes that open a captured batch as `H` or `K`; start again and check the chain id is new and `seq` 1 seals under another key | a secret in a log line, a metric or the state; a chain id kept across starts |
| A sealed batch for another network is refused | fabric test: the object under another network's carry name is `wrong_network` with the stamp unused; a gateway on two networks has two chains with different keys; a body sealed for one network does not open with the other's associated data | the network left out of `ctx` or of the associated data |
| Handover handling (section 6.4) | link test for each row: wrong length, late, kept, conflict, the ninth key, a handover from a peer outside the group, a sealed topic batch shown on a link (screened, stamp unused), a link batch shown on the topic | a conflict replacing the key held; no bound; the screen left as it is (A22) |
| Period handling (section 4) | site test with a set clock: a batch sealed just before `T(p+1)` opens 119 s after `not after` and not at 121 s; a period change in the network record moves no end already handed; a clock jump past `T(p+2)` makes a new chain | overlap 0; the new length applied to a handed period |
| USE table against the clear topic run; the handover's cost at 4, 16 and 64 members | lab, on the run of `docs/measurements.md` section 18: CPU a batch at sender and receiver, sealed against clear, one change at a time; stamps a period counted at 4, 16 and 64 members against the table of section 6.5, on busy and on quiet links | none: a measurement |
| TPNIL plan `BEEF-OVER-IP-VNET-SEALED` | the lab cases above, with evidence kept | |

## 12. What freezes

| Freezes at first publish | Does not freeze |
|---|---|
| Suite number 2 and its 20-byte key reference | the step from `S(p)` to `S(p+1)` and the derivation of `H(p)`: only the sender ever computes them, so they can change without any receiver knowing |
| `K(p)` from `H(p)`: the label and `ctx` | the lead time, the overlap, the bound of 8 keys, the counters' names |
| The nonce and the associated data | when a chain is made or replaced |
| Payload type 3 and its 57-byte version 1 body | |

## 13. Decisions

| # | Choice | Why |
|---|---|---|
| 1 | Suite 2; key reference of chain id (16) and period (4) | the next number of the reserved range; 20 bytes name a key in one lookup |
| 2 | The period number is the chain's own count, not a time | a receiver needs no clock to find a key, and a change of the period length renumbers nothing |
| 3 | Three derivations: step, hand, seal. The receiver derives `K` from `H` with the proven publisher | a hand secret passed on under another name must not give the same cipher key, where two senders' `seq` would then collide |
| 4 | HKDF-Expand alone, one block, 22-byte labels, an 86-byte `ctx` of fixed widths | every input has one length, so no two inputs encode alike; each PRK is already uniform |
| 5 | The chain is a pure chain: no fresh randomness after `S(1)` | it is what the design rules, and every later value has a vector. The step is private to the sender (section 12), so this can change later without a new format |
| 6 | The chain id is random and drawn apart from `S(1)` | a restart can never land on an old key, and nothing public depends on a secret |
| 7 | The chain shares the life of the `seq` count | it is the whole of the nonce argument (section 5) |
| 8 | Nonce and associated data exactly as suite 1 | one construction to review; `seq` is bound as the nonce |
| 9 | One period's secret in a handover; next period only | section 6.5: the cut-off promise |
| 10 | Lead of `min(120 s, L / 2)` | long enough for a dead link to be found (two probe intervals) and opened again; short, because a removal inside it slips one period |
| 11 | Overlap of 120 s | 60 s of clock difference, as on a link, and 60 s of travel and repair |
| 12 | The sender never steps early on a removal | the design: cut off at the next period. An early step would cost every member a handover for each removal |
| 13 | A handover from a link peer is taken whatever the group says | membership of what arrives is judged in one place, for each batch; no loss while two views of the group differ |
| 14 | `no_key` comes before the stamp and does not record it | section 8, the one rule; a batch that beats its handover can still be delivered |
| 15 | The body is opened after the stamp | as on a link; cipher work is done only for a batch its sender paid for and signed |
| 16 | No upper limit on `not after`; 8 keys a sender, earliest end first out | a limit tied to the receiver's period would refuse good keys while a period change spreads; the count bounds memory either way |
| 17 | A conflict keeps the key held | batches under the first key are already in flight |
| 18 | The chain is made at start, not at the first topic packet | the first datagram is not lost; the cost is in section 6.5 |
| 19 | A period keeps the length it had when its handover fell due | its `not after` is already at every member |
| 20 | A lost schedule or a wrapped `seq` makes a new chain | one answer for every fault: new keys |
| 21 | Suite 2 on the topic only, payload type 3 on a link only, enforced before the stamp or by the record | a copy shown on the other path must not use up a stamp |

## 14. Open risks, ranked

| # | Risk | Could not be closed because |
|---|---|---|
| 1 | Memory reaches back two periods, not one. A link offer's private key lives two periods (A24) and opens the handovers sealed to it, so claims (a) and (b) are bounded by `2 L`, not by the 120 s overlap | it is suite 1's offer life. Shorter needs a change to the link |
| 2 | Keys cannot be cleared for certain in Go (A5), and memory can reach disk through swap or a core file | the runtime; an operator's host settings |
| 3 | A sender's leaked chain secret opens all its later periods until it restarts. Since every period's secret is handed out pairwise anyway, a fresh random secret each period would close this at no cost in stamps | the design rules a chain (decision 5). It can change later without a new format |
| 4 | A member whose link to a sender is down across a period change, or at a sender's restart, misses that sender's topic traffic until the link is proven again | keys travel only on the link, by design |
| 5 | The cut-off slips: by one period for a removal inside the lead time, and by up to one more while the group cannot be read (A18) | the lead time is needed; the group's bound is build item 5's |
| 6 | An unkeyed batch can be shown again and again at the cost of a decode and a lookup each, with no stamp recorded | the price of decision 14. Every refusal before the stamp is the same today |
| 7 | Handovers grow with members times senders, and are paid by senders that never use the topic | the design accepts it to hundreds of members; making the chain on first use would trade it for a lost first datagram |
| 8 | `seq`, the chain id and the period number show a sender's link volume, restarts and period changes to whoever elects the topic | `seq` is the nonce and is one count by design |
| 9 | Gateways whose operators set `allow_clear_topic` differently hear each other one way only | an operator's choice is local by design |
| 10 | The nonce argument rests on one code path: every sealed topic batch takes its `seq` from the shared count. A second publisher path with its own count would break it silently | it is a rule for the code and its tests, not something the format can enforce |
