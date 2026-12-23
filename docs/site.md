# The site gateway

`bgw-site` joins a site to one or more networks. For each network it holds
one routing domain on the host (a Linux VRF), reads the site's packets from
it, and sends them in batches: to the gateway that holds a route for the
destination, over a sealed link ([link.md](link.md)), or to the network's
topic when no gateway does. What arrives is checked the same way on either
path, and a stamp is taken once across both.

It is a lab feature, like the link it is built on: homes are funded on a
regtest chain you run, and the formats may still change before anything is
published under them. IPv6 is the only family carried.

## The parts

| Part | What it does | Package |
|---|---|---|
| Static file | The network owner's signed list of grants and routes | `internal/grants` |
| Forwarding table | Longest prefix, preference, flow hash, the source check, the "packet too big" answer | `internal/fwd` |
| Attachments | The VRF, the data device, VLAN sub-interfaces, the routes | `internal/attach` |
| One network at a gateway | Links to the other gateways, the topic, the checks at both doors | `internal/site` |

A network is named by a provable topic (`tm_pt_<sheet txid>_<n>`); its
owner is the identity the topic proof names, and only that identity's
signature makes a static file good.

## Tenancy

Each network of the configuration gets its own VRF, table, data device,
home, static file and record of stamps used. An interface is bound to
exactly one network: a VRF name, table number, device name, VLAN (parent
and number) or home named by two networks is refused before anything is
opened. Two networks may therefore use the same inner prefix on one
gateway; a packet never leaves the table of the network it arrived in.

## Attachments

The kind is a field of the configuration, not a different gateway.

| Kind | What it is | Fields |
|---|---|---|
| `tun` | The network's data device itself is the attachment: the host, or anything routed to it, reaches the network through the VRF. `addresses` are put on the data device | `addresses` |
| `vlan` | An 802.1Q sub-interface of `parent` with number `vlan` (1 to 4094), made by the gateway, placed in the VRF. `addresses` are the gateway's addresses on that segment. The host must forward IPv6 (`net.ipv6.conf.all.forwarding`); the gateway warns when it does not and never sets it | `parent`, `vlan`, `interface` (default `parent.vlan`), `addresses` |

A VLAN sub-interface that already exists is refused, not adopted. A VRF
that already exists with the same table is adopted and left in place at the
end; one with another table is refused.

## Routes and the loop rule

The gateway installs, in the network's table only, one route per prefix
that another site's gateway holds in the static file, toward the data
device, marked with the gateway's route protocol number (default 197). It
removes them when they expire and when it stops. It never reads the table:
it keeps what it installed and changes only that.

Three rules keep a packet from circling:

| Rule | Effect |
|---|---|
| The table ends in an unreachable default route | a packet with no route in the network is answered "unreachable" there and never falls through to the host's main table |
| A prefix of this gateway's own site is never routed to the data device | a packet for the site itself that reaches the device is dropped and counted (`out_local`) |
| A packet from the network is delivered only to a destination inside this gateway's own grant (or to a multicast group) | a gateway is never a transit hop for another site (`in_not_ours`) |

The inner size limit is `mtu`, 1280 by default and never less. A larger
packet from the site is answered with ICMPv6 "packet too big" (type 2)
carrying the limit, from the gateway's `address`, at most 100 a second; a
larger packet from the network is dropped (`in_oversize`).

## Two gateways, one site

Routes that carry the same `site` value belong to one site. A sender
chooses among the gateways that hold the longest matching prefix: those
with the highest `preference` whose link is up, then one of them by a hash
of the flow (source, destination, next header, ports, flow label), so a
flow stays on one gateway and flows spread over all. When a gateway's link
goes down its flows move to the others. Gateways of the same site do not
link to each other.

Both gateways of a site deliver what the topic brings: there is no
election between them yet.

## Forwarding

| The destination | Goes |
|---|---|
| inside a route of another site, a gateway of it up | to that gateway, sealed, on its link |
| inside a route, no gateway of it up | nowhere (`out_no_path`) |
| inside no route, or a multicast group | to the topic, when `allow_clear_topic` is set; otherwise nowhere (`out_no_route`) |

Nothing on the topic is sealed, so it is used only when the configuration
asks for it. A provable topic name is longer than a submission record may
name, so the plane carries the network under `plane.topic`, a shorter
name; the network a batch belongs to is the one its signed record names.

One verifier and one record of stamps used serve every link and the topic
of a network: a batch that arrives on both paths is delivered once.

## The configuration file

`bgw-site -config FILE`. JSON; an unknown field is refused. Paths are taken
from the file's own directory.

| Field | Default | Meaning |
|---|---|---|
| `headers` | required | the blocks this gateway trusts (the headers file of [configuration.md](configuration.md#the-headers-file)) |
| `min_value` | `1` | least face value of a stamp, in satoshis |
| `max_age` | `144` | how many blocks below the tip a sheet may lie; 0 is any |
| `networks` | required | 1 to 64 networks |

Each network:

| Field | Default | Meaning |
|---|---|---|
| `name` | required | a label for messages and counters |
| `topic` | required | the network's provable topic name |
| `topic_proof` | required | its ownership proof (`bgw-pub chain topic`) |
| `grants` | required | the static file |
| `home` | required | this gateway's identity and sheets for the network. One network holds a home |
| `state` | required | a directory this gateway alone holds: the highest static file sequence seen and the record of stamps used. Keep it across runs |
| `vrf`, `table` | required | the VRF's name and table number (not 0 or 253 to 255) |
| `device` | required | the data device, a TUN the gateway makes |
| `mtu` | `1280` | the inner size limit |
| `device_mtu` | `mtu` | the data device's MTU. With the default the host's own stack answers an oversize packet; set it higher and the gateway does |
| `address` | required | the gateway's address in the network, inside its grant: the source of its "packet too big" answers |
| `route_protocol` | `197` | the mark on the routes it installs |
| `attachments` | none | see [Attachments](#attachments) |
| `link.listen` | none | where gateways with a lower identity key open their links. Of two gateways, the lower key dials |
| `link.period`, `link.retry` | `1h`, `5s` | how often a new one-time key is offered; how long before a failed dial is tried again |
| `allow_clear_topic` | `false` | carry packets on the topic, unsealed |
| `plane.topic` | none | the name the plane carries the network under, at most 64 bytes; required with any other `plane` field |
| `plane.submit` | none | the plane's ingress: submission records are written here |
| `plane.deliver` | none | accept delivery records here |
| `plane.copies` | none | other gateways' `plane.deliver` addresses: each topic batch is also written to each (a lab without a plane) |
| `batch_packets`, `batch_wait` | `8`, `5ms` | packets in a batch, and the longest one waits |
| `sheet_every` | `16` | every this many topic batches carry the sheet's proof |

`-check` reads and checks everything and opens nothing. `-stats 10s` writes
the counters to stderr that often; they are always written once at the end.

## The static file

A signed envelope around a table of grants and routes. Everything is
deterministic CBOR (bcommon `cbor`): maps with integer keys in order, the
shortest form of every number, no indefinite lengths. A file is at most
1 MiB.

**Numbered fields.** Every field named "kind", "role", "family" or
"transport" is one byte:

| Range | Use |
|---|---|
| 0, 255 | reserved |
| 1 to 127 | assigned by this document |
| 128 to 191 | first come, first served |
| 192 to 254 | private and experimental |

A value above 255 is refused. A value in range that this gateway does not
know is kept and grants or reaches nothing.

**Unknown keys.** A map key above the last one listed and below 64 is kept
out of the way; 64 and above is refused. Every list is in ascending order
of its elements' encodings, with no element twice.

Envelope:

| Key | Field | Form |
|---|---|---|
| 0 | magic | `67 77 66 01` |
| 1 | kind | 1 table, 2 one grant, 3 one route. Only 1 is read today |
| 2 | body | bytes: the encoding below |
| 3 | signer | 33-byte compressed key |
| 4 | signature | DER, 8 to 72 bytes, low S |

The signature is over SHA-256 of the envelope magic, the kind as two
bytes, and the body. The key is the signer's, derived for protocol
`[1, "bgateway"]`, key ID `grants`, counterparty anyone.

Table (kind 1):

| Key | Field | Form |
|---|---|---|
| 0 | magic | `67 77 74 01` |
| 1 | network | 32 bytes, the TopicID |
| 2 | sequence | 1 or more; a gateway refuses a file below the highest it has seen |
| 3 | issued | Unix seconds |
| 4 | expiry | Unix seconds, after issued |
| 5 | grants | list, at most 1024 |
| 6 | routes | list, at most 1024 |

Grant:

| Key | Field | Form |
|---|---|---|
| 0 | magic | `67 77 67 01` |
| 1 | network | 32 bytes |
| 2 | member | 33-byte key |
| 3 | prefixes | list of 1 to 64, each a map: 1 family (1 IPv4, 2 IPv6), 2 address bytes (only the bytes the length needs), 3 length, 4 max length |
| 4 | role | 1 gateway |
| 5 | evidence kind | 1 the owner's grant, 2 an RPKI attestation, 3 a ROA agreement |
| 6 | evidence | bytes, at most 4096 |
| 7 | AS number | optional |
| 8 | expiry | Unix seconds |
| 9 | sequence | number |

Route:

| Key | Field | Form |
|---|---|---|
| 0 | magic | `67 77 6f 01` |
| 1 | network | 32 bytes |
| 2 | gateway | 33-byte key |
| 3 | prefixes | list of 1 to 64, each a map: 1 family, 2 address bytes, 3 length |
| 4 | locators | list of 1 to 16, each a map: 1 family, 2 address, 3 port, 4 priority (lower first), 5 weight, 6 transport (1 the link over TCP) |
| 5 | origin AS | optional |
| 6 | site | optional, 1 to 32 bytes: gateways with the same value serve one site |
| 7 | preference | default 100, higher wins |
| 8 | tags | list of at most 32, each 1 to 32 bytes |
| 9 | authority | list of 1 to 8, each a map: 1 evidence kind, 2 evidence bytes |
| 10 | terms | optional map: 1 door (bytes, at most 1024), 2 endpoint (text, at most 255) |
| 11 | expiry | Unix seconds |
| 12 | sequence | number |

A file is good when, in this order: it fits; the envelope parses; the
signature is the signer's; the signer is the topic's owner; the kind is 1;
the table parses; it names this network; the time is between issued and
expiry (five minutes of slack); the sequence is not below the floor; and
every prefix of every route lies inside a grant of the owner's (evidence
kind 1, role gateway, no longer than its max length) to that route's
gateway. Anything else refuses the whole file.

### Making one

The owner writes the table as JSON and signs it with the home that owns the
topic:

```sh
bgw-site grants sign   -home owner-home -topic tm_pt_..._0 -in table.json -out network.grants
bgw-site grants show   -in network.grants
bgw-site grants verify -in network.grants -topic tm_pt_..._0 -topic-proof topic.proof -headers headers.txt
```

`show` prints the table and checks nothing; `verify` runs the checks above.

## What is refused, and the counters

One JSON line per network. Each counter is one cause.

| Counter | A packet or batch that |
|---|---|
| `out_source` | came from the site with a source outside this gateway's grant |
| `out_scope` | is link-local or narrower: never carried |
| `out_source_routed` | carries a routing header with segments left |
| `out_too_big`, `out_too_big_quiet` | is over the limit: answered, or not (rate, or a packet that must not be answered) |
| `out_local` | is for this site's own routes |
| `out_no_route`, `out_no_path` | has no route and no topic; has routes and no gateway of them up |
| `out_malformed`, `out_not_ipv6` | is not a whole IPv6 packet |
| `out_queue_full`, `out_no_offer`, `out_send_errors`, `topic_write_errs` | could not be sent |
| `in_source` | arrived with a source outside the grant of the gateway that signed its batch |
| `in_not_ours` | arrived for a destination outside this gateway's grant |
| `in_oversize`, `in_source_routed`, `in_malformed`, `in_not_ipv6` | arrived over the limit, source routed, or not IPv6 |
| `link_strangers`, `link_busy` | a stream that named no gateway this one answers, or one whose link is up |
| `link_screened` | a carrier on a link for another network, or packets in the clear: dropped before its stamp is looked at |
| `link_double_use`, `topic_refused_double_use` | a stamp used before, on either path |
| `link_*`, `topic_refused_*` | the link's and the topic checker's own refusals, summed over the network's links |
| `topic_wrong_net`, `topic_framing` | a delivery record under another name, or one that did not parse |
| `route_errors` | the table could not be set |

`out_unicast`, `out_topic`, `in_packets`, `in_delivered`, `links`,
`links_up` and `stamps_left` count what went well.

## Limits today

| Limit | Why |
|---|---|
| The static file is read once at start | a new file needs a restart; the sequence floor in `state` then refuses an older one |
| The owner signs the whole table | envelope kinds 2 and 3 (one grant, one route signed on its own) are named and not read |
| Only evidence kind 1 gives anything | kinds 2 and 3 are carried in the format and checked by nothing |
| IPv6 only | an IPv4 prefix is good in the file and carries nothing |
| The topic is not sealed | hence `allow_clear_topic` |
| A topic batch whose sheet is not held is dropped | it is not parked; `sheet_every` bounds the wait |
| Two gateways of one site both deliver topic traffic | a group's receiver behind both sees a datagram twice |
| A stranger can hold a place at `link.listen` for 10 s | as on the link: nothing is spent on a stream until its first offer verifies |
| The headers file is read once at start | as on the link |
| The gateway runs `ip` | it needs the rights to make devices, VRFs and routes |
| Not measured | no throughput figure exists yet |
