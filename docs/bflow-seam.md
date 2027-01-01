# The bflow seam

[bflow](https://github.com/lightwebinc/bflow) is a pay-per-flow proof of
concept; its channel is specified in
[BRC-287](https://github.com/lightwebinc/bsv-internet/blob/main/docs/brc-287-payment-channel.md). A publisher pays the router for
forwarding through a pay-per-flow channel whose leaf schema is `gateway-v1`. The router
touches that channel at two points, and both are HTTP/JSON documents on
loopback:

- **the usage tap**: the router's own exact counters of what it forwarded,
  read by bflow's meter;
- **the funded-state feed**: bflow's gate, read by the router's `funded`
  policy rule.

Two site gateways on a link pay each other for what the link carries,
both ways and netted (two stations on a link, BRC-287 section 5). Each meters both directions of every link with
[the link meter](#the-link-meter-flow5-v1), in bflow's `flow5-v1` leaves.

bgateway does not import bflow. `go.mod` is unchanged, and the documents
below are the whole contract. Both sides are proof of concept: every
throttle rate, window and period here is a labeled example, not a
commercial term.

## The usage tap

```text
bgw-router ... -usage-listen 127.0.0.1:9741 -usage-period 60s
```

The tap is off unless `-usage-listen` names a loopback IP literal. It carries
billing evidence and never leaves the host.

| Flag | Default | Meaning |
| --- | --- | --- |
| `-usage-listen` | off | loopback address of the tap's own listener |
| `-usage-period` | 60s | period, whole seconds, aligned to the unix epoch; set it to the contract's `interval_sec` |
| `-usage-ring` | 256 | period records held (at most 65,536) |
| `-usage-ring-bytes` | 16 MiB | bytes the records may hold; the newest record is always kept |
| `-usage-max-keys` | 2,048 | keys metered per epoch (at most 2,048, bflow's leaves per record) |

What is counted: every inner packet the router forwarded. Bytes are the inner packet
bytes as the publisher sent them, before any rewrite. The key is (publisher,
topic, destination class). The class is the one the router's metrics use:
the longest `inner_dst` prefix or group that contains the destination, or a
coarse class (`ipv6_multicast`, `ipv6_unicast`, `ipv4_multicast`,
`ipv4_unicast`, `unparsed`). A batch counts once in every class it forwarded
a packet to. Refused traffic is never counted.

The router makes one record when a period closes (at the first read, tick or
batch after its end). A period with no forwarded traffic makes no record.
Each record holds one canonical `gateway-v1` leaf per key that forwarded in the
period, sorted by publisher, topic and class:

```json
{"batches":2,"batches_cumulative":7,"bytes":2560,"bytes_cumulative":9000,
 "dst_class":"2001:db8::/64","packets":2,"packets_cumulative":7,
 "period_end":"2026-09-28T00:01:00Z","period_start":"2026-09-28T00:00:00Z",
 "policy":"<64 hex: SHA-256 of the policy document>",
 "publisher":"<66 hex: the batch's checked publisher key>",
 "schema":"gateway-v1","topic":"tm_bgw_lab"}
```

(values are examples; a real leaf is one line). Deltas are the period's.
Cumulatives run from the router's start, its **epoch** (unix seconds). A
restart is a new epoch, and bflow's meter treats it as a counter reset.
Leaves are canonical JSON, as bflow's `core/canon` defines it: members in
key order, integers only, and strings that escape only `"`, `\` and the
controls below 0x20.

Two read-only endpoints serve the same ring:

```text
GET /v1/usage?since=<seq>&limit=<1..256>
    JSON lines, one leaf per line; headers Bgw-Usage-Epoch and Bgw-Usage-Cursor
GET /v1/bflow/usage?since=<seq>&limit=<1..256>
    bflow's tap document v 1 (bflow internal/meter bgw.go):
    {"cursor":n,"epoch":n,"records":[{"leaves":[...],"period_end":"...",
     "period_start":"...","seq":n}],"v":1}
```

`seq` starts at 1 in each epoch. The cursor is the last record returned, so
a reader resumes with `since=<cursor>`. A reader that fell behind the ring
sees a gap in `seq` and heals from the next record's cumulatives. One
response holds at most 4 MiB of leaves (bflow reads at most 8 MiB), and
always at least one record. bflow daemons read the tap with
`-meter bgw-tap:http://127.0.0.1:9741`.

The tap holds at most `-usage-max-keys` (publisher, topic, destination
class) keys in an epoch. The router reserves a batch's keys before it
forwards the batch. A batch that needs a new key past the bound is shed,
not forwarded: its packets are refused with stage `forward`, reason
`unmetered`. Traffic the tap cannot bill is never carried free. Keys are
held for the whole epoch, because an evicted key would restart its
cumulative below the value bflow's meter holds, and a later cumulative that
passed the old one would be undercounted.

Periods only move forward. The clock is read under the tap's lock, and a
time before the end of the last closed period, such as a clock stepped
back, is counted in the open period. A closed period is never reopened.

Metrics: `bgw_router_usage_records_total`,
`bgw_router_usage_records_dropped_total`, `bgw_router_usage_overflow_total`
(batches shed because their keys did not fit the key bound),
`bgw_router_usage_keys`, `bgw_router_usage_ring_records`.

## The link meter (`flow5-v1`)

```text
bgw-site -config site.json      with  "meter": {"listen": "127.0.0.1:9751", "period": "60s"}
```

Each site gateway counts what each of its sealed links carried, in each
direction, for each network, and serves the counts on a loopback listener
as bflow `flow5-v1` leaves. Both gateways of a link run it, so each
direction is metered twice: by the gateway that sent and by the gateway
that received. A bflow station on each side reads its own gateway's meter,
and bflow's reconciliation settles the lower of the two.

| Setting | Default | Meaning |
| --- | --- | --- |
| `meter.listen` | off | loopback IP literal and port of the meter's own listener |
| `meter.period` | `60s` | period, whole seconds from 1s to 24h, aligned to the unix epoch; set it to the contract's `interval_sec` |
| `meter.ring` | 256 | period records held (at most 65,536); they hold at most 16 MiB, and the newest record is always kept |

**What is a link.** A link here has a direction: (network, sending
gateway, receiving gateway). Its id is the leaf's `link`, the subject a
contract names:

```text
link id = "gw-" + hex(first 16 bytes of SHA-256("ip gateway site link v1" || TopicID || sender key || receiver key))
```

Both ends compute it from what both hold, so the two meters of one
direction write the same leaf key. Two networks over the same pair of
gateways are different links. `bgw-site -check` names both ids of each
link (`meter: out <id>, in <id>`), and so does the gateway's log at start.

**What is counted.** The inner packets of each batch, their bytes and
their count. The sender counts a batch when the link's send succeeds: the
sealed frame is written to the stream. A batch the sender could not send
(no offer, the link down) is counted by neither side. The receiver counts,
packet by packet, only what passes its checks: a well-formed IPv6 packet
within the inner size limit, not source routed, from a source the signing
gateway holds a grant for, and to a group or an address this gateway holds
a grant for. It counts such a packet whether or not its device then takes
it. Topic traffic is not counted: it is the plane's carriage, not a
link's.

Some of what the sender counts is counted only by the sender:

- packets the receiver refuses (`in_malformed`, `in_not_ipv6`,
  `in_oversize`, `in_source_routed`, `in_source`, `in_not_ours`);
- batches lost after the send succeeded: the stream drops, the receiver
  has no room to hold a batch while it asks for the batch's sheet
  (`link_park_full`), the sheet never comes (`link_park_aged`), or the
  receiver's check refuses the batch (a stale stamp, for one).

The lower of the two meters settles, so a sender cannot bill for junk and
the payer never pays for what did not arrive, but bflow sees the gap as
divergence between the two meters. Two ends that hold different grant
tables (one has a newer static file) refuse different packets, and that
shows as divergence too.

A gateway that stops cleanly closes its open period first, so its last
record and its exit line hold everything it counted. A gateway that
crashes loses the open period: that side counts less than the other for
it, and the lower settles.

**A hop link.** A gateway that reaches others through a transit station
also meters its link with the station, for each network, under the ids
`LinkID(network, gateway, station)` and `LinkID(network, station, gateway)`.
The station meters the same two ([below](#a-transit-stations-channels)), so
the payer of the gateway's channel reads the gateway's own meter, and the
lower of the two settles. What is counted here is what the station bills:
each whole carrier of the end-to-end links, its bytes, and one "packet" a
carrier, offers and probes included. A sheet, and a request for one, is not
counted on either side.

- Out is counted when the hop link took the carrier. What the station then
  refuses (its door, a send cap, a stamp) only the gateway counts: that
  shows as divergence, and the station's lower count settles.
- In is counted when the end-to-end link has verified the carrier. What the
  station made up, bent or sent twice is not counted, so it is not paid for.

The station's gate still runs on the station's own meter. The payer pays
what the two meters agree on and some headroom, so whatever the station
counted in and the gateway did not stays owed there, and adds up. The gate
does not simply follow the lower count: a neighbor whose meter says little
or nothing would then be carried for free, with no end. A gap
past the headroom slows the neighbor and then stops it, though the lower
count is what settles. Other than loss, a gap comes from carriers that pass
the station and that this gateway drops: a sender the station funds can
make some. `send_cap` bounds how much a period. Watch `link_screened`,
`transit_stream`, `transit_queue_full` and `transit_unverified`: when they
rise with the divergence, that is the cause, and the sender is the
station operator's to stop.

**The leaf.** One leaf stands for the whole directed link, not for one
flow: `src` and `dst` are `::`, ports and protocol 0, meaning every inner
packet. `a` is always the sender, so `bytes_ab` and `packets_ab` carry the
link's volume and `bytes_ba` and `packets_ba` are 0. The other direction is
a link of its own. bflow's sovereign station is two half-channels, one for
the carriage each station receives, and each half names the link ids of
the direction it pays for. The two halves run `prepay`, each with its own
deposit, or `net-settle`, one net transaction per period and no deposit. A
contract that names both ids of a link pays for both directions.

```json
{"bytes_ab":1000,"bytes_ab_cumulative":1000,"bytes_ba":0,"bytes_ba_cumulative":0,
 "dport":0,"dst":"::","first_seen":1797984005,"last_seen":1797984005,
 "link":"gw-7ebe7cbf613f6549f0e4c611ec9938fa","packets_ab":10,
 "packets_ab_cumulative":10,"packets_ba":0,"packets_ba_cumulative":0,
 "proto":0,"schema":"flow5-v1","sport":0,"src":"::"}
```

(values are examples; a real leaf is one line). Deltas are the period's.
Cumulatives run from the gateway's start, its epoch: an opaque number
(unix nanoseconds at the start, never the same for two starts) that a
reader only compares; a restart is a new epoch. `first_seen` and `last_seen` are the unix seconds of the first and
last batch in the epoch. The encoding is canonical JSON as for `gateway-v1`,
and `internal/flowtap` checks it against bflow's own golden leaf
(`internal/leaf/testdata/flow5-v1.json`, copied into
`internal/flowtap/testdata/bflow-flow5-v1.json`).

**Records.** A period's record is made when the period closes: on the
first count or read after its end, or on the gateway's own timer (a
quarter of the period), so closing a period is off the packet path. A
period starts at a unix second that is a multiple of its length. A period
in which no link carried anything makes no record. A record holds a leaf
for every link that has carried anything in the epoch, with a zero delta
when it was quiet, so both sides report the same keys. The meter holds at
most 2,048 links (bflow reads at most 2,048 leaves a record); a gateway
whose networks' links would pass that does not start, and `bgw-site
-check` refuses it. Periods only move forward, as
in the router's tap.

The same two endpoints as the router's tap serve the ring:

```text
GET /v1/bflow/usage?since=<seq>&limit=<1..256>    bflow's tap document v 1, flow5-v1 leaves
GET /v1/usage?since=<seq>&limit=<1..256>          JSON lines; headers Bgw-Usage-Epoch, Bgw-Usage-Cursor
```

The JSON lines carry no period bounds: a reader that needs them reads the
tap document.

**The bflow side.** bflow's tap reader (`meter.BgwTap`) reads this meter
under a `flow5-v1` contract with `-meter flow5-tap:<url>`, for example
`-meter flow5-tap:http://127.0.0.1:9751`. It reads the same tap document
as the router's tap. A `flow5-v1` leaf carries no period, so the reader
takes the period from the record.

**Agreement.** `internal/site` `TestMetersAgree` runs three gateways
(site b has two) with a meter each: under every link id, the sender's leaf
equals the receiver's, and both equal the gateways' own counters
(`out_unicast`, `in_packets`). `cmd/bgw-site` `TestMeter` runs two
gateway commands and reads both meters over HTTP. The namespace test runs
the meter on every gateway and checks, from the lines each writes on exit,
that the two meters of each direction of one link agree.

On exit the gateway writes one more JSON line per link the meter holds:
`{"meter_link":"<id>","on":"<network>","from":"<key>","to":"<key>","bytes":n,"packets":n,"epoch":n}`.

Metrics (no label): `bgw_site_meter_links`, `bgw_site_meter_ring_records`,
`bgw_site_meter_records_total`, `bgw_site_meter_records_dropped_total`.

## The funded-state feed and the `funded` rule

```text
bgw-router ... -funded-feed http://127.0.0.1:9602/v1/funded -funded-poll 1s
```

`-funded-feed` names bflow's feed: a plain `http` URL on a loopback IP
literal (a `bflow-payee` or `bflow-agent`, `GET /v1/funded`), or a file that
bflow writes atomically (`-feed-file`). The policy must carry a `funded`
rule, and a policy that carries one needs `-funded-feed`:

```json
"funded": {
  "unknown": "dropped",
  "credit_window_ms": 0,
  "throttle": {"bytes_per_second": 1280, "packets_per_second": 1}
}
```

| Member | Default | Meaning |
| --- | --- | --- |
| `unknown` | `dropped` | state of a publisher the feed does not list (no channel): `dropped`, `throttled` or `funded` |
| `credit_window_ms` | 0 | how long the last feed holds while the feed is stale or unreachable; 0 takes the feed's `credit_window_ms`, else one minute |
| `throttle` | one MTU and one packet per second | the token bucket before the first feed arrives, and the floor of the bucket once the feed is stale; a fresh feed's own `throttle` replaces it |

The router reads these members of the feed (its test document,
`internal/policy/testdata/bflow-feed-v1.json`, has the form of bflow's own
`internal/enforce/testdata/feed-v1.json`; the two files are not the same
byte for byte):

- `v` must be 1;
- `generated_at` is whole-second UTC;
- `credit_window_ms`;
- `throttle`: `bytes_per_second` and `packets_per_second`;
- `publishers`: each publisher's `state`, which is `funded`, `throttled` or
  `dropped`.

bflow's gate already maps its channel states to these actions. A lapsed
channel is `throttled` (the contract's `lapse_action`), and a delinquent one
is `dropped` when its `delinquency_action` is `suspend` or `close`. The
router applies them after the check and after the publisher and topic
rules, against the batch's checked publisher key. A batch that waited in
the park for its sheet (`-park-max-age`) is decided when the park
releases it, on the same path as a batch checked at once: policy B with
the `funded` rule, then the usage tap's key reservation, then emit, then
the tap's count of what was forwarded. A parked batch is never metered or
forwarded before its policy decision.

| Feed state | Router |
| --- | --- |
| `funded` | forwards under the rest of policy B |
| `throttled` | forwards what the feed's token bucket allows per publisher; each packet over it is refused with reason `unfunded_throttle`. In BEEF-through mode the object is forwarded whole or not at all: the bucket is spent for the whole object before the decision (it may borrow below zero, so an object larger than the burst still passes at the average rate), and an object the bucket cannot pass is refused whole with the same reason. The `rate` rule works the same way there. |
| `dropped` | refuses the batch with reason `unfunded` |

**Fail functional.** A failed poll changes nothing, and so does a document
that does not parse, one generated more than one second in the future of
the router's clock (counted as `refused`), one older than a feed held that
is still fresh, or one generated longer than the credit window ago.
Freshness is always measured from the feed's own `generated_at`, never from
when it was read, so a file whose writer died keeps parsing but never keeps
the state fresh. The last applied state holds for the credit window plus
one second (the whole-second rounding of `generated_at`). Past it every
publisher that was funded or throttled is throttled, under a bucket no
smaller than the rule's own `throttle` in each field: a funded publisher is
never cut off by an outage alone. A publisher the last fresh feed dropped
(listed `dropped`, or unlisted under `unknown: dropped`) stays dropped:
staleness only prevents new stops and throttles, it never lifts a stop,
which holds until a fresh feed shows the publisher funded. A held feed
that is more than one second ahead of the router's clock (the clock stepped
back) counts as stale, and an older genuine feed is then accepted, so no
single document can pin the state. Before the first feed arrives every
publisher is throttled under the rule's own throttle. The first good feed
restores the listed states at once.

Input bounds: the document is read to at most 8 MiB before it is parsed.
Then a token scan bounds the depth to 4 and the members to 262,144, and
refuses duplicate keys (keys equal under `encoding/json`'s Unicode case
folding count as duplicates, because it would merge them: `ſtate` with a
long s folds to `state`), non-integer numbers and trailing
data. Only then is the document decoded. Each publisher key must be 66
lowercase hex characters, and the strict secp256k1 parser must accept it. It
refuses x >= p, which go-sdk through v1.7.6 let through. At most 65,536 publishers
are read.

Metrics: `bgw_router_policy_dropped_packets_total{reason="unfunded"}` and
`{reason="unfunded_throttle"}`, the same reasons per publisher and class in
`bgw_router_publisher_packets_refused_total`,
`bgw_router_funded_feed_polls_total{result="ok|error|refused|stale"}`,
`bgw_router_funded_feed_stale`, `bgw_router_funded_feed_age_seconds` (from
the held feed's `generated_at`),
`bgw_router_funded_credit_window_seconds`, and
`bgw_router_funded_publishers{state=...}`.

## Channel senders: the door

A publisher may instead pay by a channel it presents to the router's door:
the channel as a proof kind beside the stamp. The
router keeps its batches' stamp checks as before; the channel decides
whether it carries them. The funded rule registers the publisher's channel:

```json
"funded": {
  "credit_window_ms": 0,
  "channels": {"<publisher key, 66 hex>": "<channel id, 64 hex>"}
}
```

The publisher key is the channel's payer key: one registration (the
interest key and the payer key are one). A
registered publisher is judged by bcommon's `door` on proof kind 2, the
channel id (`door.AdmitChannel`). The door asks its channel source, which
is the feed's `channels` member as last applied: the registered channel's
own `state`, `payer` and `schema`, never the payer's aggregate in `payers`
(which an open second channel would lift over a closed one). The schema
must be `gateway-v1`, the router's leaves: a channel of another schema pays for
something else and admits nothing here. The answer stands for
the credit window times the entry's `stale_windows` (the contract's term, 1
to 4; an entry that names none, or a whole number outside that range, holds one
window; an entry whose `stale_windows` is not a whole number of 0 or more
is left out, so its channel reads as not listed), from the feed's `generated_at` plus one second of rounding, and
the door refuses an answer past it. A publisher the rule registers no
channel for holds one credit window. While a channel is held past the
first window the router's feed status reads stale, and a lapsed channel is
slowed under the stale bucket (the larger of the rule's and the feed's).
Channels kept from an earlier feed, when a later one lists too many to
read, age under the credit window of the feed they came from.

| Feed: `channels.<registered id>` | Door | Router |
| --- | --- | --- |
| `funded`, payer the publisher | OK | forwards under the rest of policy B |
| `throttled` (bflow: a lapsed channel) | admitted, slow | slows: the feed's token bucket, reason `unfunded_throttle` |
| `dropped` (bflow: delinquent or closed) | refused | stops: reason `unfunded` |
| absent, another payer's, or another schema | refused | stops: reason `unfunded` |
| no feed, or none within the channel's hold | refused for now (stale) | slows a sender the last fresh feed showed funded or lapsed; a sender it stopped (or did not list) stays stopped; before any feed, slows |

So an unpaid sender is slowed, then stopped, as bflow's gate moves its
channel from lapsed to delinquent, and is forwarded again on its first
batch after a fresh feed shows the channel funded. A stop is never lifted
by staleness. bflow lists a closed channel for a grace
(one hour by default) and then leaves it out, which reads the same:
stopped. For a registered publisher the feed's `publishers` member is not
read. A publisher the rule does not register is judged by `publishers` as
above.

The `channels` member is read entry by entry. An entry whose id is not 64
lowercase hex characters, whose payer key fails the strict parser, whose
`state` is not one of the three above, or that does not decode, is left
out (read as not listed); it never refuses the document, which would make
the feed stale for every publisher. Of a feed with more than 16,384
entries the router cannot vouch for any channel: it keeps the channels of
the last feed it could read, aging from that feed's `generated_at`, so they
go stale as in an outage (a stop holds, a funded sender is slowed after the
window); the rest of the document applies. The
feed's `payers` member is not read. A rule registers at most 65,536
channels; a key or an id that does not parse refuses the policy.

Metrics: `bgw_router_channel_publishers` (registrations) and
`bgw_router_channel_decisions_total{result="funded|slow|stopped|stale"}`,
one per batch of a registered publisher.

`cmd/bgw-router/channel_test.go` runs it over TCP with a fake feed: funded,
lapsed (slowed), delinquent (stopped), paid again (resumed), and an outage
held for the credit window and then slowed, and a hold of several windows
(`TestChannelJudgeStaleWindows`).

## A transit station's channels

A transit station (`bgw-site` with a `transit` block) meters each directed
link it carries on, per network, with the link meter's tap and leaf
(`flow5-v1`, link ids `LinkID(network, from, to)`), and gates each
neighbor on the one channel the neighbor pays it on, read from the
`channels` member of its bflow station's feed (`bflow-station` `http`)
for a channel of schema `flow5-v1` whose payer is the neighbor's key. The
verdicts are the door's above; the station asks for both the neighbor a
batch came from and the one it goes to. It carries only the networks
each neighbor's `networks` names, so every link it meters is on a
network a contract bills, and it takes links only for verified carriers. `bflow-station` feeds each
channel with a neighbor from that neighbor's `meter` (`flow5-tap:` and the
station's tap URL), so one tap serves every neighbor and each channel
keeps only its contract's link ids: [site.md](site.md#transit-paid).

A payer may read its own gateway's meter in place of the station's. Choose
when the channel is opened: a payer moved to another meter later reads that
meter's whole history as one period's use. The lower of the two counts
settles, so it is not billed, but the period is flagged.

## Running it over loopback

`bgw-pub -deliver` writes each submission as the delivery record the plane
would hand a consumer, straight to a router's `-listen` (no plane: lab
only). With the publisher's home on a regtest chain you run and that
chain's headers on the router, the whole loop runs on one host
([examples.md](examples.md#the-bflow-seam)).

`cmd/bgw-router/seam_test.go` runs the router over TCP with a fake feed
and the tap: funded, throttled, dropped, an outage held for the credit
window and then throttled, and recovered. It also checks that the tap's
leaves account for every forwarded byte.

## Left to a commercial implementation

- the throttle rates and credit windows;
- whether a publisher without a channel is refused, throttled or carried;
- one feed per router versus an operator-wide funded evaluation;
- per-topic or per-class pricing of the leaves;
- evicting idle usage keys within an epoch (it needs a reset signal per key
  that bflow's meter honors), rather than holding them to the key bound and
  shedding past it;
- a tap reader that is not on the router's host (the tap is loopback only
  here);
- per-flow detail on a link (one `flow5-v1` leaf per inner 5-tuple), which
  needs a bound on flows per epoch that both meters of a link apply alike;
- the session between the two stations of a link (BRC-103 and BRC-104).
