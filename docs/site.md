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
| Static file | The network owner's signed list of grants and routes, read at start | `internal/grants` |
| Records | The same grants and routes as single signed records, read from overlay hosts and from the control topic while the gateway runs | `internal/records`, on bvpc `vrec` and `vlook` |
| Interest | The gateway's own signed topic interest in its networks' data and control topics | `internal/announce`, on shard-common `interest` and bcommon `interestsig` |
| Headers | The gateway's own headers: a file, or sources that follow the chain | `internal/chain`, on bcommon `headers` and `headerwork` |
| Members | Who is a member of a network: a key with a live grant that is also in the group the network record names, read with borg's `reader` | `internal/members`, on borg `reader`, `hostclient` and `nodespend`; asked in `internal/site` |
| Forwarding table | Longest prefix, preference, flow hash, the source check, the peerings in force, the "packet too big" and "hop limit exceeded" answers | `internal/fwd` |
| Peering | A border gateway: a packet crosses between two networks of one gateway whose owners peer | `internal/site` (`border.go`), `internal/records` (`peering.go`) |
| Attachments | The VRF, the data device, VLAN sub-interfaces, the routes | `internal/attach` |
| One network at a gateway | Links to the other gateways, the topic, the checks at both doors | `internal/site` |
| Link meter | What each link carried, both ways, as bflow `flow5-v1` leaves on loopback | `internal/flowtap` |

A network is named by a provable topic (`tm_pt_<sheet txid>_<n>`); its
owner is the identity the topic proof names, and only that identity's
signature makes a static file or a grant good.

A network's grants and routes come from one of two sources, chosen in the
configuration: a [static file](#the-static-file) the owner signs whole, or
[records](#records) that overlay hosts hold. One network uses one source.

## Tenancy

Each network of the configuration gets its own VRF, table, data device,
home, source of grants and routes, and record of stamps used. An interface is bound to
exactly one network: a VRF name, table number, device name, VLAN (parent
and number) or home named by two networks is refused before anything is
opened. Two networks may therefore use the same inner prefix on one
gateway; a packet never leaves the table of the network it arrived in.

What the networks of one gateway share, and what each is held to, is in
[A shared gateway](#a-shared-gateway).

## A shared gateway

One `bgw-site` process may serve networks that belong to different owners:
tenants. Each tenant's owner grants the operator's gateway key in that
tenant's network, and the operator owns none of them. What follows is what
a network uses inside the process, what bounds it, and what one tenant can
and cannot do to another.

### What a network uses

File and line are where the resource is made or bounded.

What each network has for itself:

| Resource | Bound today | Where |
|---|---|---|
| Home, wallet and stamps | one home a network, refused when two networks name one; stamps are handed out under the home's own lock, and a reservation of 32 is written ahead | `cmd/bgw-site/main.go:927`, `internal/realtree/stamps.go:156` |
| Verifier and record of stamps used | one a network, with one lock a network; about 150 bytes a stamp taken in memory, forgotten at start by `max_age` | `cmd/bgw-site/main.go:1319`, `:1352`, `internal/fabric/fabric.go:205` |
| Forwarding table and links | one table a network, swapped whole; read on the packet path with no lock | `internal/site/site.go:2172` |
| Packets queued to send | `bounds.queue` (1,024) for each gateway the network has a link with, and as many for the topic; one more is dropped | `internal/site/site.go:745`, `:737`, `:2229` |
| Send loops | one goroutine a link and one for the topic; each mints one stamp a batch, one batch at a time | `internal/site/site.go:1824`, `:1861` |
| Stamps spent | `bounds.stamps_per_second`, on batches, offers, probes, handovers and site statements together; none by default | `internal/site/bounds.go:177`, `:132` |
| Streams awaited at `link.listen` | 16, and 2 from one source | `internal/site/site.go:1308` |
| Openings checked at once | 4, with 64 more waiting up to 2 s; the rest are ended unchecked | `internal/site/site.go:1524` |
| Batches and records checked at once | `bounds.checks` (4), over the carriers that arrive on the network's links, its topic batches and its control records. Each is checked where it is read: on its link's one read loop, on its delivery connection's goroutine, or on the network's one worker for the shared listener | `internal/site/bounds.go:201`, `internal/link/link.go:1666`, `internal/site/site.go:2019` |
| Connections at the network's own `plane.deliver` | `plane.max_connections` (256), a quarter from one source | `internal/site/lane.go:48` |
| Delivery records handed over by the shared listener | `bounds.deliver_queue` (64) topic batches and as many control records wait to be checked; one more is dropped | `internal/site/lane.go:180`, `internal/site/bounds.go:225` |
| Sheets held | 4,096 for the topic, the oldest out first, and 4,096 refused ones remembered; on each link 64 of the peer's, 64 of its own and 64 carriers parked for a sheet | `internal/fabric/fabric.go:124`, `:317`, `internal/link/link.go:50` |
| Packets kept for the site's forwarder | `bounds.standby_bytes` (none unless set), the newest kept; held only by a gateway that stands back for another of its site | `internal/site/standby.go:28`, `:356` |
| Topic keys of other senders | 8 a sender | `internal/site/sealed.go:30` |
| Records, their hosts, the group | 8,192 record names, 16 hosts; each has its own files under `state` | `internal/records/records.go:65` |
| Links | one for each gateway the table names. No bound of its own: the table is as large as the tenant's records make it. A link is one connection, a queue, a send loop and a read loop | `internal/site/site.go:743` |
| VRF, table, device, routes | one each a network; the routes are set again every 10 s | `internal/attach` |
| Counters and usage leaves | the counters are the network's own; a leaf is named by the network, the sender and the receiver | `internal/site/counters.go:39`, `internal/flowtap/flowtap.go:100` |

What the networks of a gateway share:

| Resource | Bound today | Between tenants | Where |
|---|---|---|---|
| The shared `plane.deliver` | `plane.max_connections` (256) connections, a quarter from one source; one read loop a connection | the read loop hands a record to its network's line and reads on: it checks nothing and waits for no network. Making room closes the connection that has been silent longest, whoever it serves | `internal/site/lane.go:155`, `:48` |
| Headers | a file read at start, or one header daemon on this host asked over loopback: 5 s a question, and the roots of 10,000 heights kept for 10 minutes | asked once a sheet, never for a packet. When the kept roots are full they are all dropped: a tenant that shows sheets at 10,000 heights makes the next sheet of every tenant cost one more question | `internal/chain/chain.go:91`, bcommon `headers/chaintracker.go` (`rootCacheMax`) |
| Link meter | 2,048 directed links for all networks together; one lock | the lock is taken once a batch, each way, by every network: the one lock on the packet path that networks share. The 2,048 places are first come, first served | `internal/flowtap/flowtap.go:78`, `:334` |
| Interest | one announcer, two topics a network | none | `internal/announce` |
| Log and metrics | one stderr, one metrics listener | a line is written when a link or a record changes, never for a packet | `cmd/bgw-site/metrics.go` |
| CPU, memory, disk, descriptors | the process's and the host's | no share is set per network; see the table below | |

There is no sheet cache that networks share. Sheets are held by each
network's own checker and each link, so one tenant's sheets never push out
another's. The one cache they share is the header roots above.

What a network can take of the shared host at its bounds:

| Of | At the bounds | Held down by |
|---|---|---|
| CPU to send | one send loop a link; a stamp costs about 1.1 ms of one core to mint (0.87 to 0.99 of a core at 800 to 880 batches a second, [measurements.md](measurements.md) section 20.5) | `bounds.stamps_per_second`: 1,000 stamps a second is about one core |
| CPU to check | `bounds.checks` cores, and 4 more for openings; a check costs about 0.7 ms (0.57 to 0.61 of a core at the same rate, section 20.5) | `bounds.checks` |
| Memory, queued packets | `bounds.queue` times the size limit for each link and the topic: 1.25 MiB each at 1,280 bytes, 8.8 MiB at 9,000 | `bounds.queue`, and the number of links |
| Memory, kept for a forwarder | `bounds.standby_bytes`: none unless it is set | `bounds.standby_bytes` |
| Memory, delivery records waiting | twice `bounds.deliver_queue` records; a record of 8 packets of 1,280 bytes is a little over 10 KiB, and the largest a plane may bring is about 1.1 MiB | `bounds.deliver_queue` |
| Memory, sheets | a parsed sheet of 1,023 stamps is about 80 KB (section 22.1): 4,096 of them are about 330 MB for a topic that shows that many | the 4,096 |
| Memory, stamps used | about 150 bytes a stamp taken, for `max_age` blocks | `max_age`, and the peers' own stamps |
| Descriptors | one a link, one a stream awaited (16), one a delivery connection (`plane.max_connections`), one a `plane.copies` address and one for `plane.submit`, the device, two listeners | those bounds; the process's limit is not shared out, and a gateway out of descriptors waits and tries again for every network |
| Disk | the record of stamps used and the stamp reservations, each network in its own files on one disk (up to 27 % busy for one stream, section 20.4) | `bounds.stamps_per_second` for what is sent; nothing for what arrives |

### The bounds

Set per network, under `bounds`. What a bound refuses or delays is counted
in that network's own counters, so a USE table can be made for each tenant.

| Bound | Default | At the bound | Counted |
|---|---|---|---|
| `bounds.queue`: packets waiting for one destination | 1,024 | one more packet is dropped | `out_queue_full`; now: `out_queued`, `out_queued_max` |
| `bounds.checks`: batches and records checked at once | 4 | one more waits its turn; the link or the delivery connection it came on is not read meanwhile | `check_waits`, `check_wait_millis`; now: `checks_busy` |
| openings checked at once (not set here) | 4, and 64 waiting | one more is ended unchecked | `link_check_busy`; now: `openings_busy` |
| `bounds.deliver_queue`: records from the shared `plane.deliver` waiting to be checked | 64 batches and 64 control records | one more is dropped | `in_queue_full`; now: `in_queued` |
| `bounds.standby_bytes`: packets kept of batches left to the site's forwarder | 0: standing back is off | the oldest is delivered early | `standby_forced`; now: `standby_bytes` |
| `bounds.stamps_per_second`: stamps spent, on anything | none | a batch waits for its stamp, the packets behind it wait in the queue, and what does not fit is dropped there. An offer, a probe, a handover or a site statement (what a gateway tells the others of its site it can open) does not wait: it may spend up to a second's worth ahead, and past that it is not sent and is tried again an interval later | `stamp_waits`, `stamp_wait_millis`, `out_queue_full`, `stamp_refused`; spent: `stamps_spent` |

The stamp bound is a bucket that fills at the rate set and holds a
second's worth, at least one stamp. Batches take only what it holds.
Offers, probes, handovers and site statements may also take what it does not hold yet, up to
a second's worth, and the batches then wait until that is paid back: a
flood of packets from a tenant's site cannot keep that tenant's own links
from being kept up. Over any time the network spends no more than the rate
times that time, and two seconds' worth.

Where each default comes from:

| Default | From |
|---|---|
| `bounds.queue` 1,024 | the queue length of each link and of the topic in every measured run. The steady runs of [measurements.md](measurements.md) section 20 are with it: a full queue is about 130 ms of packets at 8,000 a second |
| `bounds.checks` 4 | the number openings are held to (`MaxChecks`). No measured run comes near it: a link has one check in flight (0.75 to 0.79 of a core for the whole read loop at 62 to 69 Mbit/s, section 20.5), the lab's networks have two links, and the shared listener has one connection (section 20.6) |
| `bounds.deliver_queue` 64 | the number of openings that may wait for a check (`MaxChecksWaiting`). At 0.7 ms a check a full line is checked in about 45 ms; section 20.6 brought 200 records a second for each network |
| `bounds.standby_bytes` 0 | standing back is off until an operator turns it on ([Known limits of standing back](#known-limits-of-standing-back)). A first figure to set is 3,932,160: three times what one queue holds at the least size limit, 3 x 1,024 packets x 1,280 bytes (`DefaultStandby`) |
| `bounds.stamps_per_second` none | no figure is known. A steady stream on one link spends 799 to 881 stamps a second (section 20.3), so any figure under that lowers a measured rate, and no run says what a tenant should be held to. The operator sets it from what the tenant pays for |

None of these figures was tuned. The run that sets them, with one tenant
past its bounds beside another's steady stream, is still to be made.

### Between tenants

What one tenant can do to another through what they share:

| Point | State | Where |
|---|---|---|
| A network that checks slowly on the shared `plane.deliver` (a new sheet may wait up to 5 s for the header source) | holds up no other network: the read loop hands a record to its network's line and reads on, and each network has one worker that checks its own records in order | `internal/site/lane.go:155`, `internal/site/bounds.go:225` |
| A network with no stamp to be had | stops at once, whichever of its loops found out, and alone | `internal/site/site.go:1064` |
| One tenant's sheets | never push out another's: no sheet is held for more than one network | `internal/fabric/fabric.go:309` |
| Making room at the shared `plane.deliver` | open. The connection that has been silent longest is closed, and a source holds a quarter of the places: one tenant's senders, from enough addresses, can have another tenant's quiet connection closed. The sender opens a new one; a record written into the closed one is lost. A connection belongs to no tenant until its records are read | `internal/site/lane.go:58` |
| The link meter's 2,048 directed links | open. They are for all networks together, with no share a network: a tenant whose records name many gateways can take them all, and another tenant's next new link is then not made (`link_errors`) | `internal/flowtap/flowtap.go:299` |
| The link meter's lock | open. It is taken once a batch by every network. No profile shows a wait on it ([measurements.md](measurements.md) section 20.5, one network sending); it is to be read again with several tenants under load | `internal/flowtap/flowtap.go:334` |
| A network's links | open. A network has as many as its table names, each with a queue, a send loop and a connection: `bounds.queue` is for each link, so a tenant's queued packets grow with its links, and nothing bounds the links but the 8,192 record names | `internal/site/site.go:743` |
| The header roots kept | open, and small. They are dropped whole when 10,000 heights are held, which costs every tenant one more question to this host's header daemon for each sheet height | bcommon `headers/chaintracker.go` (`rootCacheMax`) |
| A sheet's own check on a link (its Merkle proof and one question to the headers) | open. It is not held to `bounds.checks`: a link has one in flight, and a sheet is checked once | `internal/link/link.go:1586` |
| CPU, memory, descriptors and disk | open. No share is set a network: each is held down only through the bounds above | |

### One tenant fails alone

A network that cannot go on stops by itself: its links and listeners
close, its routes, attachments and device are removed, its topic keys are
destroyed, and the shared `plane.deliver` counts what still comes for it
(`deliver_stopped`) and shows it to no one. The others run on, and the
gateway ends when none is left.

| What fails | That network | The others |
|---|---|---|
| Its static file, or its own grant in it, ends | stops (`ErrExpired`) | run on |
| Its home has no stamp left, or can no longer be written | stops at once, on the first stamp it cannot have | run on |
| Its device fails | stops | run on |
| Its records expire | runs on with a table that names no one: packets from its site are counted (`out_source`) and not sent, until newer records come | run on |
| Its group cannot be read | no key is a member once the last proven state of the group is a period old: nothing goes to or comes from its topic (`out_not_member`, `topic_not_member`); its links carry on | run on |
| It is sent more than it can check, or its site sends more than its bounds | loses packets of its own, counted under its name | lose nothing to that bound |

### A USE table for each tenant

Read every row before, during and after a run, for each network. Every
metric is `bgw_site_<name>{network="<name>"}`; a counter ends in `_total`
and is read as a rate over the window.

| Resource | Utilization | Saturation | Errors | Before | During | After |
|---|---|---|---|---|---|---|
| Packets queued | `out_queued_max` / `bound_queue`; `out_queued` | `out_queue_full_total` | `out_send_errors_total`, `out_no_offer_total`, `topic_write_errs_total` | | | |
| Stamps | `stamps_spent_total` a second / `bound_stamps_per_second`; `stamps_left` | `stamp_waits_total`, `stamp_wait_millis_total` | `stamp_refused_total` | | | |
| Checks at once | `checks_busy` / `bound_checks` | `check_waits_total`, `check_wait_millis_total` | `topic_refused_unavailable_total`, `link_refused_total` | | | |
| Openings | `openings_busy` / `bound_openings` | `link_check_busy_total`, `link_evicted_total` | `link_strangers_total` | | | |
| Records from the shared listener | `in_queued` / (2 x `bound_deliver_queue`) | `in_queue_full_total` | `topic_framing_total`, `topic_refused_malformed_total` | | | |
| Its own delivery connections | `topic_conns` / `plane.max_connections` | `topic_evicted_total` | `topic_framing_total` | | | |
| Links | `links_up` / `links` | `links_held_total` | `links_dead_total`, `link_errors_total` | | | |
| Usage leaves | sum of the network's leaves against `out_unicast_total` (and what arrived on links) | | `meter_records_dropped_total` (the gateway's) | | | |

And once for the gateway, the same for every tenant:

| Resource | Utilization | Saturation | Errors | Before | During | After |
|---|---|---|---|---|---|---|
| Shared `plane.deliver` | `bgw_site_deliver_conns` / `plane.max_connections`; `bgw_site_deliver_records_total` | `bgw_site_deliver_evicted_total` | `bgw_site_deliver_framing_total`, `bgw_site_deliver_unknown_topic_total`, `bgw_site_deliver_stopped_total` | | | |
| Link meter | `bgw_site_meter_links` / 2,048; `bgw_site_meter_ring_records` | | `bgw_site_meter_records_dropped_total` | | | |
| CPU | the process and each core, each second (`pidstat -u -t`, `mpstat -P ALL`) | run queue, PSI CPU | | | | |
| Memory | resident memory, live heap (`-pprof`) | PSI memory | | | | |
| Descriptors | `/proc/<pid>/fd` against the limit | | | | | |
| Disk | busy %, writes a second (`iostat -x`) | PSI I/O, queue | | | | |
| Header source | questions a second at the daemon | the daemon's own latency | `topic_refused_unavailable_total` in every network at once | | | |

One tenant has starved another when the second's saturation or error
columns move while only the first's load changed.

## Attachments

The kind is a field of the configuration, not a different gateway.

| Kind | What it is | Fields |
|---|---|---|
| `tun` | The network's data device itself is the attachment: the host, or anything routed to it, reaches the network through the VRF. `addresses` are put on the data device | `addresses` |
| `vlan` | An 802.1Q sub-interface of `parent` with number `vlan` (1 to 4094), made by the gateway, placed in the VRF. `addresses` are the gateway's addresses on that segment. The host must forward IPv6 (`net.ipv6.conf.all.forwarding`); the gateway warns when it does not and never sets it | `parent`, `vlan`, `interface` (default `parent.vlan`), `addresses` |

A network needs at least one attachment.

The gateway marks each VLAN sub-interface it makes with the alias
`bgw-site:<parent>.<vlan>`. A sub-interface of that name that already
exists is refused, unless it carries that mark for the same parent and
number: that one is what a killed gateway left, and it is removed and made
again. A VRF that already exists with the same table is used as found and
left in place at the end, with its closing routes; one with another table
is refused. After a kill the gateway's own VRF is such a one, so it stays
until an operator removes it.

A tenant does not reach the gateway host through its attachment: with the
host's default settings (`net.ipv4.tcp_l3mdev_accept` and
`net.ipv4.udp_l3mdev_accept` at 0, which also govern IPv6) an address of
the host outside the VRF answers no echo from a tenant, and a TCP
connection to a service there, the gateway's own listeners included, is
reset. A host that sets either to 1 opens its unbound services to every
tenant; the gateway does not change or check them.

## Routes and the loop rule

The gateway installs, in the network's table only, one route per prefix
that another site's gateway holds in the static file, toward the data
device, marked with the gateway's route protocol number (default 201). It
removes them when they expire and when it stops, before it closes the
device they point at. It never reads the table: it keeps what it installed
and changes only that.

The mark must be a number no routing daemon on the host calls its own. A
daemon treats routes under its own number as its own: with FRR on the
host, routes marked 197 show as OpenFabric routes, `redistribute kernel`
exports none of them, and a restart of FRR leaves them in place. The
gateway refuses at start every number in this table:

| Numbers | Whose |
|---|---|
| 0 to 4 | the kernel's (unspec, redirect, kernel, boot, static) |
| 8 to 18, 42, 84, 99 | named by iproute2 and the Linux headers: gated, ra, mrt, zebra, bird, dnrouted, xorp, ntk, dhcp, mrouted, keepalived, babel, ovn, openr |
| 186 to 198 | FRR's daemons: bgp, isis, ospf, rip, ripng, nhrp, eigrp, ldp, sharp, pbr, static, openfabric, srte |

BIRD marks its routes 12. A host with another daemon may name more in
`/etc/iproute2/rt_protos.d/`; check there before choosing a number.

A site's routing daemon carries the routes on by redistributing the
kernel routes of the network's table. That table also holds the route that
closes it, an unreachable default, and `redistribute kernel` sees that one
too: filter it out. In FRR, for a network in VRF `blue`:

```text
ipv6 prefix-list SITE-NODEFAULT seq 5 deny ::/0
ipv6 prefix-list SITE-NODEFAULT seq 10 permit ::/0 le 128
route-map SITE-GATEWAY permit 10
 match ipv6 address prefix-list SITE-NODEFAULT
exit
router ospf6 vrf blue
 redistribute kernel route-map SITE-GATEWAY
exit
```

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
of the flow (source, destination, upper-layer protocol and, except for
fragments, ports; the flow label is not read), so a flow stays on one
gateway and flows spread over all. When a gateway's link goes down, or a
write to it is not taken within 5 s, its flows move to the others. A
gateway of the same site is never a next hop: what is for the site stays
in the site (`out_local`).

### One forwarder for topic traffic

Standing back is off by default. With no `bounds.standby_bytes` every
gateway of a site delivers every topic batch: a group's receiver behind two
gateways sees each datagram twice and misses none, the gateways of a site
hold no link with each other, and no stamp is spent on one. What follows in
this section, from the forwarder to what is kept for it, runs only at a
gateway whose `bounds.standby_bytes` is above 0. Two things hold either
way: a batch signed by a gateway of this gateway's own site is dropped
(`topic_own_site`), and the rank and its test vector are as given.

#### Known limits of standing back

| Limit | What it means |
|---|---|
| It can lose a batch | a gateway destroys the copy it kept when the forwarder's next statement still names the sender. That statement is about the sender, its sheet and its key, not about the batch: a forwarder that delivered one batch of a sender and missed the next still confirms both |
| It duplicates busy traffic | what is kept between two statements is bounded by `bounds.standby_bytes`, and what does not fit is delivered early. A site whose topic traffic is above about `bounds.standby_bytes` per probe interval (about 1 Mbit/s at 3,932,160 bytes and 30 s) sees the excess twice |
| Not for production use | until a statement confirms batches one by one. Leave `bounds.standby_bytes` out, and let receivers drop duplicates |

With standing back on, every gateway of a site hears the network's topic. One of them, the
forwarder, delivers a topic batch's packets to the site; the others check
the batch and keep its packets for a while in place of delivering them, so
a group's receiver behind two gateways sees each datagram once. A gateway
stands back only for one that has told it, on the link between them, that
it can open that sender's batches now. Known unicast is not part of this:
the sender chose one gateway.

| Point | Rule |
|---|---|
| The forwarder | for each topic batch, the gateway with the lowest rank for the batch's period among this gateway itself and the site's live gateways that have said they can open the batch ([What a gateway can open](#what-a-gateway-can-open)). Each gateway works it out alone and always counts itself. A gateway that has said nothing, or nothing fresh, is not stood back for: when in doubt a gateway delivers |
| The period number | the time the batch was made (the `created` field of its signed record, in whole Unix seconds) divided by the network's period in seconds, rounded down. It is not the period number of a sealing key, which each sender counts for itself |
| The rank | SHA-256 over 99 bytes: the 26 ASCII bytes `bgateway site forwarder v1`, the network's 32-byte id, the gateway's 33-byte key, and the period number as 8 bytes, big-endian. Ranks are compared byte by byte, lowest first |
| Why the batch's own time | every gateway of the site gives one batch the same period whatever its own clock reads and whenever the batch arrives. A period's turn therefore loses nothing and doubles nothing, and clocks that differ between the site's gateways do not matter. A sender chooses that time, and no bound is put on it here: a sender can so choose which of a site's gateways forwards its own batch, and nothing else. Every gateway of the site reads the same time from the batch, so they still agree, and no gap or duplicate follows |
| Live | another gateway of the site is live while all of these hold: the table counts it for the site (below), the link with it is proven up, and it is a [member](#members) |
| The link between a site's gateways | a link like any other ([Links](#links)), made the same way from the locators in the route records, that carries no packets: no packet is ever queued for it, no topic key is handed on it, and it is not metered. It carries what each end can open (payload type 5), and nothing else. Packets that arrive on it are dropped (`site_link_packets`), and a key handed on it is not held (`link_skipped`). It shows in `site_links` and `site_links_up`, apart from `links` |
| What the link costs | at each end its offers (one stamp a period, and the stream's opening) and, since it is always quiet, one statement of what it can open a little before every probe interval, which stands in for the probe: about 3,090 stamps a day at the default `link.probe` of 30 s, and at most as many again for changes in what it can open ([What a gateway can open](#what-a-gateway-can-open)) |
| A gateway that is not the forwarder | checks every topic batch as before, so the stamp is recorded and the batch is a duplicate if shown again, and delivers none of its packets (`topic_not_forwarder`, in packets): it keeps them ([What is kept for the forwarder](#what-is-kept-for-the-forwarder)). It is handed the keys of other sites' senders like any member, so it can take over at once |
| The forwarder stops | the others see the link go down and the next lowest forwards from the next batch, without waiting for the period. A gateway that stops, or whose host closes the connection, is seen at once; a path that goes silent is seen after two probe intervals, when the forwarder's last statement is that old. What the others left to it and it has not since confirmed they kept, and they deliver it then: nothing is lost, and what the forwarder did deliver of that is seen twice ([What is kept for the forwarder](#what-is-kept-for-the-forwarder)) |
| Two gateways that cannot reach each other | both forward: a receiver behind both sees duplicates and misses nothing |
| A site with one gateway | it is the forwarder. It has no such link and pays nothing for one |
| A batch signed by a gateway of this gateway's own site | dropped and counted (`topic_own_site`): a site carries its own traffic. It is dropped on the signer the batch names, before the signature and the stamp are looked at, so it costs one lookup. The stamp is not recorded: that would need the signature checked, and the batch is never delivered here by any path while its signer is of this site. What follows: once the signer is no longer of this site (its route ended, or names another site), a batch of its that was dropped here can be shown again and is then checked as new, and delivered if its stamp, its key and its sheet are still good. It is a batch the signer really made, delivered late, once. The count is of batches that name such a signer, proven or not, and is also part of `topic_refused_not_allowed` |

A test vector. The network id is the SHA-256 of `tm_site_forwarder`,
`b9031d4c3b4e74b92087385f7ce02c15a0a9b0eaf89f1602da905e4979fb2c84`. Key 1
is `02` followed by 32 bytes `11`; key 2 is `03` followed by 32 bytes
`22`.

| Period number | Rank of key 1 | Rank of key 2 | Forwarder |
|---|---|---|---|
| 0 | `553e511e7633c717129faabe7840aa4d4a833df770ec1bdca29433c131a54e12` | `53ad4f0f17a6630dff1f9ed9e80b9c9a56c29d487b6182b360fe7e97e1723ce4` | key 2 |
| 491520 | `a5e2deee0eb5787c2402e39f63d16fab481f7e39a82b7d0f415e878c5c02dd2b` | `c109e4e024990afd35ff5726a4b2023e5d46af68a9fe27ed83176ae95bc07e0d` | key 1 |
| 491521 | `592983d506213c456c7b3a9d020337d7d324e0ae0eed31fd884eabd169b4bb0a` | `63e0754a432210c533383622861a78cd7876028d6b991f895e9f48e4137d1f2e` | key 1 |

With a period of 3,600 s, Unix second 1769472000 is in period 491520, and
so is 1769475599; 1769475600 is in period 491521.

#### What a gateway can open

A forwarder that could not open a sender's batches would drop them while
the others left them to it. So each gateway of a site tells the others
what it can open, and a gateway stands back for a batch only in favor of
one that has said it can open that batch.

| Point | Rule |
|---|---|
| The statement | a batch record of payload type 5, always sealed (suite 1), sent only on the link between two gateways of one site and heard only there. On any other link it is skipped (`link_skipped`), and on the topic it is refused like every type the topic does not take |
| Its body | version `01`; the period length the gateway runs the network under, in seconds, 4 bytes, big-endian, not 0; then tags of 16 bytes each, in strictly rising order, at most 2,048. There is no count: the tags run to the end of the body. A body of another version, with a period of 0, with part of a tag, with too many tags, or with tags out of order is refused (`link_bad_site_state`) |
| A tag | the first 16 bytes of SHA-256 over 139 bytes: the 22 ASCII bytes `bgateway site state v1`, the network's 32-byte id, the sender's 33-byte key, the 32-byte id of the sender's stamp sheet as the batch record carries it, and the batch's 20-byte key reference (20 zero bytes for a batch in the clear). It names one sender, one sheet and one key, and no period |
| When a gateway says a tag | when all of these hold: a topic batch of that sender on that sheet arrived here, checked (signature and stamp) and was delivered to the site here within the last three agreed probe intervals: every packet of it that was due was taken by the device. A batch it only kept for another gateway does not count: with three gateways, the third must not destroy its copy on the word of a second that is itself only waiting on the first; the sender is a [member](#members); it holds the sheet; and it holds the sender's period key under that reference and the key has not ended (or the network runs in the clear, for the zero reference). A tag so says "I am receiving this sender's batches and can open them", not only "I could". Nothing is said of a sender on the word of a batch that did not check, and a batch refused for want of a key (`topic_refused_no_key`) teaches nothing. Eight sheets are remembered for each sender, so a sender that goes round a few sheets changes nothing |
| A gateway that is not hearing its topic | names nothing. That is a turn (a second) in which a delivery record was dropped for want of room (`in_queue_full` moved), a delivery connection was closed to make room (`topic_evicted` or `deliver_evicted` moved), or the gateway listens for delivery records and no connection is there (`site_state_deaf` counts those turns). The others of its site then deliver, and deliver what they had kept for it. Once it hears again it names its tags again |
| A sender that goes quiet | drops out of the statement three probe intervals after its last batch. Its next batch is delivered by every gateway of the site until the statements are in again: duplicates, never a gap |
| A period turns | the gateway that now ranks lowest has delivered nothing lately and names nothing, so it and the one before both deliver until its statement is in, a second or so: duplicates at each turn, never a gap |
| When it is sent | on a new stream; a little before each probe interval the link agreed, so the link is never quiet long enough to probe; and when the set of tags or the period length changes, within a second, but changes cause at most four statements at once and after those one a probe interval. A change that has to wait is said with the next statement. While it waits the others deliver more than they need (a tag not yet named), or go on keeping what they leave (a tag not yet taken back). A gateway that was not hearing while a statement of its waited says nothing but an empty statement next, whatever it hears by then. A statement is a sign of life like any sealed batch |
| What it costs | one stamp each. A link whose ends have nothing new to say costs each end one stamp per probe interval, as probes did: about 3,090 a day at 30 s. Changes add at most one more per probe interval after the first four, so a link costs an end at most about 6,000 stamps a day at 30 s however fast the senders, their keys and their sheets change |
| Fresh | a statement is believed from when it arrives until two agreed probe intervals later, and each new one replaces the last. It is dropped when the stream ends. A statement made too long ago to count as a sign of life is not taken (`link_late`), so an old one cannot be shown again; the same one twice is a duplicate (`link_duplicates`). One sealed to an offer of an earlier stream, or made no later than the last one taken on the stream (by the `created` time of its record, then by its sequence), is refused (`link_old_site_state`): an older statement cannot put back what a newer one took back |
| Another period length | a statement that gives another period length than this gateway runs is kept and not believed for any batch: two gateways that would count periods differently do not stand back for each other, and both deliver until they agree |
| The first batch of a sender | is delivered by every gateway of the site that can open it, since none has yet said so. So are the batches after a sender's new key, a new sheet, or three probe intervals of quiet, until the statements that follow are in: one second or so, longer when the changes come faster than statements may. Duplicates, and nothing missed |
| More than 2,048 tags | the lowest 2,048 are said and the rest are not (`site_state_over`, once each second while it is so): for those every gateway that can open them delivers |

Why 16 bytes and not 8. A wrong match makes a gateway stand back for a
batch the forwarder cannot open, which loses it. By chance that needs a
batch's tag to equal one of at most 2,048 tags said: 2,048 in 2^64 with
8-byte tags, about 1 in 10^16 for each sender, sheet and key, and with
8,192 members under three keys each about 3 in 10^12 over the whole
network; with 16-byte tags, 2,048 in 2^128. Chance alone would allow 8.
But a sender picks its own run id, which is in the key reference, so a
member could search for a tag of its own that equals a tag of another
member the forwarder cannot open, and have that member's traffic dropped
at the site. At 8 bytes that search is about 2^64 hashes, less with many
targets; at 16 bytes it is out of reach. The cost is 16 KiB more in the
largest statement.

A test vector, with the network id above. The sender's key is `02`
followed by 32 bytes `11`, the sheet id is 32 bytes `33`.

| Key reference | Tag |
|---|---|
| 16 bytes `44`, then `00000007` | `4835d4530f84f04648d2de1588687857` |
| 20 zero bytes (in the clear) | `a81db9491a3d18a156a756c1a9d72524` |

A statement of period length 3,600 s with those two tags, in rising
order, is the 37 bytes
`0100000e104835d4530f84f04648d2de1588687857a81db9491a3d18a156a756c1a9d72524`.

#### What is kept for the forwarder

A gateway that stands back keeps the packets it did not deliver, in
memory only, until the forwarder has said again that it can open them. A
kept batch is delivered unless that is shown; it is never dropped on the
strength of the statement it was left under.

| Point | Rule |
|---|---|
| Destroyed | only when a gateway that delivers says so: a statement that names the batch's tag, from the forwarder it was left to or from any other gateway of the site that ranks below this one for the batch, whose record that gateway made (its `created` time) after the batch arrived here, and that itself arrived after. A statement names only what its gateway delivered. The bytes are overwritten with zeros. With statements a probe interval apart, a batch is kept for about that long |
| Delivered, at once | when the forwarder's stream ends, however it ends; when its last statement is two probe intervals old; when a newer statement of its no longer names the tag, or gives another period length; when it is no longer of the site |
| Delivered, at the end | when three agreed probe intervals and 2 s have passed and nothing above happened |
| How much | `bounds.standby_bytes` for each network; 3,932,160 is three times what a link's queue holds (1,024 packets of 1,280 bytes). When more arrives the oldest is delivered at once to make room, since nothing said the forwarder delivered it, and the newest stays (`standby_forced`, in packets): duplicates, never a gap. A batch larger than the whole bound is not left to the forwarder at all: this gateway delivers it |
| Counted | `standby_delivered`, and in `in_delivered` with everything else delivered; `standby_bytes` shows what is held now |
| Duplicates | whatever the forwarder did deliver of what is delivered here is seen twice by the site, late and after newer traffic: up to a probe interval of the site's topic traffic when the forwarder stops or its stream ends, up to two when it goes silent. A receiver that cannot take duplicates must drop them itself |
| At a stop | when the gateway stops, cannot go on, or a fault stops the network, everything kept is delivered before the device is closed, and nothing more is kept |

What can still be lost, and no more:

| Case | What is lost |
|---|---|
| Neither gateway receives a batch | the batch. Nothing here asks the plane for it again |
| The forwarder stops receiving and cannot tell | its connection is up, no record was dropped that it counted, and nothing arrives. It goes on naming a sender for three probe intervals after that sender's last batch reached it, and the others take those statements as proof. They lose what arrived at them in those three intervals; after that they deliver |
| The forwarder says it can open a batch, takes it and fails to deliver it | a key pushed out or a sheet lost between two statements, or its device refuses the packets: its next statement may still name the tag |

Which site a gateway is of, and who counts for its forwarder:

| Case | Rule |
|---|---|
| A gateway's site | the one `site` value its route records give. A route that names none is at the site its gateway's other routes name |
| A gateway whose routes name no site | has no site. It has no link of a site, forwards everything the topic brings, as before, and says so in its log. Two such gateways behind one receiver deliver a datagram twice |
| A gateway whose routes name two sites | every route of its is left out of the table, at every gateway alike, so nothing is sent to it and it is of no site. It is counted (`routes_two_sites`) and logged until its operator publishes routes that agree |
| Who names a site | the gateway itself: `site` is a field of the route record, which the gateway signs. The owner's grant does not say which site a key serves |
| Who counts for the forwarder | a gateway that names this gateway's site in a live route and holds a live grant for a prefix that overlaps a prefix this gateway is granted: one is inside the other, either way round. The grant is the owner's word, so a site's forwarder is chosen only among keys the owner gave a share of the same addresses |
| A gateway that names this site and holds no such grant | gets no link here, is never a next hop, does not count for the forwarder (`site_unbound`, and a line in the log), and its own topic batches are dropped here as `topic_own_site`. Naming a site costs the gateway that does it and nobody else |
| Gateways of one site with grants that do not overlap | do not count each other, so each forwards: duplicates, and nothing missed. An owner who wants one forwarder grants the site's gateways a common prefix |

A member that names another site as its own could otherwise join that
site's choice of forwarder, win it for about half the periods, and drop
what it should deliver. The overlap rule closes that for every member the
owner has not granted any of the site's own addresses. It does not close
it for a member whose grant overlaps the site's from either side: one that
holds a grant covering the site's prefix, such as a whole network's range,
and equally one that was granted a smaller prefix inside the site's, such
as a customer given a /56 out of the site's /48. Either can name the site
and be counted. Closing it fully needs the site in the owner's grant
([Limits today](#limits-today)).

## Forwarding

| The destination | Goes |
|---|---|
| inside a route of another site, a gateway of it up | to that gateway, sealed, on its link |
| inside a live route, no gateway of it up | nowhere (`out_no_path`) |
| inside a route that has ended, or inside any other member's grant | nowhere (`out_no_path`): what the static file names is never sent in the clear |
| inside this gateway's own grant | nowhere (`out_local`) |
| inside no route and no grant, or a multicast group | to the topic, sealed to the members; nowhere (`out_no_route`) when the network has no carry name or nowhere to write a topic batch |

### The topic is sealed

A batch on the topic is sealed under a key only the members hold, unless
the owner and the operator both ask for clear traffic.
[topic-sealing.md](topic-sealing.md) gives the construction, what it
claims and what it does not.

| Point | What happens |
|---|---|
| The key | each sending gateway seals under a key of its own that it changes every period (the network record's period, or `link.period`; 2 minutes to 24 hours). A period's secret is drawn fresh, not worked out from the one before |
| Handing it to members | the secret goes to each [member](#members) on another site over the sealed link with that gateway (payload type 3), and never to a gateway of the sender's own site, which takes none of its topic batches ([One forwarder for topic traffic](#one-forwarder-for-topic-traffic)): when the link comes up, when a gateway becomes a member, and for the next period at the lead time, 2 minutes before the period ends or half the period when that is shorter. A gateway that is not a member itself hands nothing |
| A member that is removed | is handed no further secret. It opens what is sealed until the last period it was handed ends: at most two periods, the lead, and one read of the group after the owner's change |
| A gateway that holds no key | refuses the batch before its stamp is looked at (`topic_refused_no_key`), so the same batch is taken once the key arrives. A sheet that rides such a batch is taken all the same, so the batches after the handover do not wait for the next sheet |
| A network that does not use its topic | has no carry name, or a topic that is not a provable name, whole: it sends nothing to the topic, takes nothing from it, and takes no handover (`link_skipped` counts one that comes). `bgw-site` says at start when the name is the reason, and refuses a configuration that sets `plane.topic`, `plane.submit`, `plane.copies` or `allow_clear_topic` for such a name |
| Keys held | for each sender at most 8, each until 2 minutes after its period ended; then the bytes are overwritten. Keys live in memory only: nothing of them is written to disk or logged, and a stop destroys them. After a restart a gateway sends under a new run and is handed the other senders' keys again when its links come up |
| On a link | a topic batch shown on a link is dropped at the link's screen before its stamp is looked at (`link_screened`) |
| Clear mode | with `allow_clear_topic` set here and allowed by the owner, this gateway sends topic batches in the clear and takes clear ones. In sealed mode a clear batch is refused (`topic_closed`). A sealed batch is taken in either mode. Gateways of one network set it alike: one in clear mode is not heard by one in sealed mode |

The plane names a topic in at most 64 bytes, and a provable topic name is
longer. A network on the topic is therefore carried under a carry name,
`plane.topic`, of at most 64 bytes: that is how a network uses the plane,
and the plane's limit stays as it is. The carry name only brings a record
to the gateway and proves nothing; the network a batch belongs to is the
one its signed record names, and a record for another network under the
same carry name is refused (`topic_refused_wrong_network`). Every gateway
of a network uses the same carry name, and two networks of one gateway
cannot share one.

One verifier and one record of stamps used serve every link and the topic
of a network: a batch that arrives on both paths is delivered once. One
count numbers a gateway's batches on every link and on the topic, so a
number, which is also the seal's nonce, is never used twice.

## Links

Of two gateways, the one with the lower identity key opens the link and
the other answers. A gateway holds a link with every gateway of another
site that has a route, which carries packets, and with the gateways of its
own site that count for its forwarder, which carries none ([One forwarder
for topic traffic](#one-forwarder-for-topic-traffic)). A link is a stream
of [link.md](link.md) with three rules added:

| Rule | Why |
|---|---|
| A stream takes a link only after its opening frames (sheets, then one carrier) have verified: the peer's signature, a stamp not used before, and an offer made out to this gateway within the last 70 s | until then a stream touches no link, so a stranger can neither hold a peer's link nor keep the peer from it. Everything is read before anything is checked: a stream that stops short costs no check |
| A stream that verifies takes the link from the stream that had it, at most once in 5 s, or in `link.retry` when that is shorter | a peer that restarted is back at once (`link_displaced`); a second change inside that time is refused (`link_too_soon`) and the peer tries again after `link.retry`, so a link cannot be made to flap and a peer's own next try is not refused for its last |
| A link carries traffic only once the peer has answered an offer made on that stream | an offer of the peer's proves nothing by itself: someone who read one can show it. The end that opens offers a second time, naming the answering end's offer, so both ends hold the proof |

A stream costs the end that opens it one stamp when it is cut before the
answer, and two otherwise (its offer, and the one that confirms); it costs
the end that answers one. The end that opens must pay first: the end that
answers spends nothing until that offer has verified.

The end that opens makes its offer before it connects, so sheet and offer
leave with the connection. A try that does not connect costs nothing more:
the offer made for it is kept for the next try for 30 s, and none is made
ahead again until a connection has opened. Such a try comes `link.retry`
after the last, and up to a quarter more, at random.

A stream that opened and brought no offer of the peer's back has cost its
stamp, whether the peer closed it or said nothing for 10 s (the end that
opens waits no longer for an answer, and starts its next try at another
locator). The first three such streams in a row are tried again after
`link.retry`, so a stream lost to a flood costs no wait. From the fourth the
wait doubles each time, up to 5 minutes, and a stream that is answered,
lives two probe intervals and does not end dead sets it back. A peer that takes every stream and answers none, as one still
on an older static file does, costs about 300 stamps a day.

The end that answers bounds what it does for streams it does not know yet:

| Bound | What happens past it |
|---|---|
| 16 streams waited on at once for their opening frames, each for at most 10 s | one more ends one of them, chosen at random (`link_evicted`) |
| 2 of those from one source: an IPv4 address, or an IPv6 /64 | one more from that source ends one of that source's own |
| 4 openings verified at once, 64 more in line for at most 2 s | the stream is ended unchecked and its stamp is not used (`link_check_busy`); only a stream that names a gateway this one answers gets in line |

### Several locators, and liveness

A route record may name several locators for its gateway. The end that
opens the link picks one for each new stream, and both ends watch the
stream for signs of life.

| Point | Rule |
|---|---|
| Priority | of the locators that are not in a wait, those with the lowest priority number are used |
| Weight | among those, one is drawn at random, each with a chance in proportion to its weight. A link is one stream, so the share shows over many link starts, not within one link. A locator of weight 0 is drawn only when every locator of that priority has weight 0; they then share alike |
| The draw | comes from a generator seeded from the system's random source when the gateway starts. Nothing a peer or anyone else sends enters it, so nobody can tell or steer which locator comes next. A gateway sets its own shares by the weights in its own signed route record, and by nothing else |
| A locator that does not connect | is passed over and the next one tried in the same turn. It costs no stamp |
| A sign of life | a checked record of the peer's that only the peer could have made for this gateway (an offer made out to it, or anything sealed that opens under one of its keys), made within the last probe interval and one minute. An older one counts `link_late` and is no sign: someone who held it back could show it now |
| Liveness, from traffic | a link with a sign of life in the last two probe intervals is live. Batches that carry packets are signs of life, so a busy link needs nothing more |
| The interval in force | each end states its `link.probe` in every offer it makes, and both ends go by the longer of the two, for sending and for judging. So two gateways set differently agree without being told, and the gateway that wants the lower cost decides. A peer whose offers state no interval (a gateway without probes, or [`bgw-link`](link.md)) gets no probe, and silence never ends the link with it: this is logged once for the link and counted (`link_no_probe`). An interval outside 5 s to 1 h is taken as none stated (`link_probe_bad`), and logged once for the link. When the peer's interval is the longer one, so that a dead path is noticed later than this gateway's own `link.probe` says, that is logged once for the link too, with both intervals and the time after which a dead path is noticed. When an offer first states an interval on a stream that had none, silence is counted from that offer |
| Liveness, by probe | an end that has sent no batch for one interval sends a probe: a sealed batch of a payload type of its own (4), which costs a stamp like any batch. The other end answers when it has sent nothing for an interval either. When it has, its own batches are the sign of life and it sends no answer. An answer is never answered, and an answer that was not sent because this end was busy is not sent later. A probe whose stamp was taken and that could not be sent is tried again an interval later, not sooner |
| What a quiet link costs | each end spends at most one stamp an interval on probes and answers together: either needs an interval of silence first, and either ends that silence. A link with nothing else on it costs two stamps an interval, one at each end ([the table below](#what-probes-cost)). A link that is busy both ways costs none. However many probes a peer sends, it is answered once an interval |
| A dead link | no sign of life for two probe intervals ends the stream at the end that opened it, and for three at the end that answers (`links_dead` at each), noticed within a second more. The end that answers waits longer so that the end that opens, which is the one that can move the link, sees a stream that died and not one its peer closed. One interval cannot tell a peer that is late from one that is gone, since a quiet peer speaks once an interval. At the default a cut path is noticed 60 to 61 s after the last sign of life |
| The move | the end that opens tries another locator at once (`failovers`), though never sooner than `link.retry` after the dead stream opened. Only the first death since the link was last sound moves at once (sound: a stream that was answered and did not end dead, or one that lived 5 minutes). After a second death in a row the link waits as it does after a stream left unanswered. So a peer that goes silent again and again costs this gateway no more stamps than one that answers no stream |
| The dead locator | is passed over for twice `link.retry`, and for twice as long again after each further stream there that fails, up to 5 minutes. A stream fails when it ends dead, is left unanswered, or is answered and then ends before it has lived two probe intervals: such a stream costs the end that opens two stamps, so a peer that answers and closes, or someone who can reset the connection, is waited on like a peer that does not answer. A stream that lived two intervals and did not end dead, or one that lived 5 minutes, starts the count again. When every locator is in its wait, the one whose wait ends first is tried |
| The table's wait | is apart. A move is not a link the table ended: the wait of [the table swap](#the-table-swap) (`links_held`) does not hold a move back, and a move does not shorten that wait |

#### What probes cost

A link with no other traffic, by the interval in force. A link busy both
ways costs nothing; a link busy one way costs the quiet end its column and
the busy end nothing.

| Interval | Stamps a day at each end | Stamps a day for the link | A dead path is left after |
|---|---|---|---|
| 5 s | 17,280 | 34,560 | 10 to 11 s |
| 30 s (default) | 2,880 | 5,760 | 60 to 61 s |
| 1 min | 1,440 | 2,880 | 2 min |
| 5 min | 288 | 576 | 10 min |
| 1 h | 24 | 48 | 2 h |

A sign of life counts only when the peer made it on this stream: an offer
that answers one this gateway made on the stream, or a batch sealed to
one.

A probe is held to what every batch on a link is held to. One signed by
anyone but the peer is refused before it is opened (`link_not_allowed`);
the same one shown twice is a duplicate (`link_duplicates`); one that no
key of this gateway's opens counts `link_unopened`. A probe is never handed
to the device, whatever it holds, and the topic takes no batch of its
payload type.

A gateway with several networks on one plane connection sets
`plane.deliver` once, at the top of the configuration, in place of one in
each network. Every network with a carry name takes its records
from it; a network may still have a `plane.deliver` of its own beside it.
A record under a name no network of the gateway is carried under is
counted once, for the gateway (`deliver_unknown_topic`), and shown to no
network. Two networks carried under one name cannot share the listener:
the gateway does not start. The name only chooses which network looks:
each network still holds the signed record to itself. The shared listener
was run in the lab with both networks' topics arriving at once: each
network received only its own, and refusals were counted only in the
network named ([measurements.md](measurements.md), section 20.6).

The shared listener checks nothing itself. It puts each record in its
network's line (`bounds.deliver_queue`) and reads the next; each network
checks its own line, one record at a time and in order, control records
first. A network that checks more slowly than its records come loses
records of its own (`in_queue_full`) and delays no other network's
([A shared gateway](#a-shared-gateway)).

`plane.deliver` is counted apart from `link.listen`: nothing that connects
to one closes or refuses a connection to the other. It holds at most
`plane.max_connections`, and of those at most a quarter (and at least 4)
from one source, an IPv4 address or an IPv6 /64. One more closes the
connection that has been silent longest, of that source's own when it is
the source that is full (`topic_evicted`).

## The configuration file

`bgw-site -config FILE`. JSON; an unknown field is refused. Paths are taken
from the file's own directory.

| Field | Default | Meaning |
|---|---|---|
| `headers` | one of the two | the blocks this gateway trusts, as a headers file read once at start ([configuration.md](configuration.md#the-headers-file)). One of `headers` and `header_source` is required, and not both |
| `header_source` | one of the two | the header daemon on this host, which follows the chain: one source, at a loopback address, for example `"chaintracks:http://127.0.0.1:8090/chaintracks/v2"`. A source on another host is refused ([The gateway's headers](#the-gateways-headers)) |
| `header_network` | `main` | the network whose floor a served header's target is checked against: `main`, `test` or `regtest`. Only with `header_source` |
| `min_value` | `1` | least face value of a stamp, in satoshis |
| `max_age` | `144` | how many blocks below the tip a sheet may lie; 0 is any. At start the record of stamps used forgets stamps older than this, so it stays bounded; with 0 it is never pruned |
| `networks` | required | 1 to 64 networks |
| `plane.deliver` | none | one delivery listener for the whole gateway: each record goes to the network whose `plane.topic` (or `topic`) it names, or whose control topic it names. For a plane that brings every topic down one connection |
| `plane.max_connections` | `256` | connections held at the gateway's `plane.deliver`, 1 to 4096, with the same share for one source as a network's own |
| `meter.listen` | none | the link meter's loopback address (an IP literal and a port): what each link carried, both ways, per network, as bflow `flow5-v1` leaves ([bflow-seam.md](bflow-seam.md#the-link-meter-flow5-v1)) |
| `meter.period` | `60s` | the meter's period, whole seconds from 1s to 24h, aligned to the unix epoch: the contract's `interval_sec` |
| `interest.upstreams` | none | where the gateway announces its own topic interest, each an IP address and a port, 1 to 8: an interest relay or the delivery edge. Without it nothing is announced ([The gateway's interest](#the-gateways-interest)) |
| `interest.key_file` | required with `interest.upstreams` | the file of the interest key: the private key as 64 hex characters, mode `0600`. A file that is not there is made with a new key at the first start. `-check` reads the file as a start would (its mode, that it is one key) and never makes it; it says so when there is none yet. A path that is not absolute is beside the configuration |
| `interest.bind` | any | the local address and port the interest is sent from, and answered at |
| `interest.deliver_to` | none | where the hop above should send each topic's delivery records, as it reaches this gateway: the address and port of `plane.deliver`. The gateway warns at start and at `-check` when it names a place where no `plane.deliver` listens (another port, or another address than a listener bound to one address); it does not refuse, since the address may be mapped on the way |
| `interest.lifetime` | the hop's own | the lifetime asked for, up to `24h` |
| `meter.ring` | `256` | period records the meter holds, 1 to 65,536 |

Each network:

| Field | Default | Meaning |
|---|---|---|
| `name` | required | a label for messages and counters |
| `topic` | required | the network's provable topic name |
| `topic_proof` | required | its ownership proof (`bgw-pub chain topic`) |
| `grants` | one of the two | the static file. One of `grants` and `records.hosts` is required, and not both |
| `records.hosts` | one of the two | the base URLs of the overlay hosts that hold the network's records, for example `["https://overlay-a.example", "https://overlay-b.example"]`: 2 to 16, from operators that are independent where there are any ([Records](#records)) |
| `records.allow_one_host` | `false` | let `records.hosts` name one host. That host can then withhold a newer record for as long as the older one lives |
| `records.every` | `30s` | how often the hosts are asked again for what changed, at least `1s` |
| `records.reset_floors` | `false` | start once with no floor after `state/records/` was lost: set it for one start, then remove it ([What is kept on disk](#what-is-kept-on-disk)) |
| `records.peers` | none | the networks this one peers with that are not networks of this gateway, at most 16, each `{"topic": ..., "topic_proof": ...}`: the peer's provable topic name and its ownership proof. The gateway reads that owner's peering record about this network and checks it under that proof ([Peering](#peering)). `hosts` names the overlay hosts asked for it, by the rule of `records.hosts`; without it the network's own hosts are asked, which must then carry both networks. `reset_floors` is the peer's own, for one start after `state/peers/<TopicID>/records/` was lost. A peer that is a network of this gateway is refused here: its records are read where they are |
| `home` | required | this gateway's identity and sheets for the network. One network holds a home |
| `members.hosts` | none | the base URLs of the borg hosts that hold the records of the network's group: 2 to 16, from operators that are independent where there are any. With it the gateway reads the group; without it the group is not read and every key with a live grant is a member ([Members](#members)). Only on a network on records |
| `members.allow_one_host` | `false` | let `members.hosts` name one host. That host can then keep the gateway from reading the group at all |
| `members.chain` | required with `members.hosts` | the nodes asked which transaction spent an output, each one node's asset API, for example `["asset:http://node-a.example:8090", "asset:http://node-b.example:8090"]`: 2 to 16, from operators that are independent where there are any. An "unspent" is taken only when two of them answer |
| `members.allow_one_chain` | `false` | let one node of `members.chain` be enough: `members.chain` may then name one node, and an "unspent" is taken on one node's word. That node can then show an older state of the group as the current one ([Members](#members)) |
| `members.every` | `30s` | how often the group is read again, at least `1s`. With a read's own time (up to 60 s) it must be shorter than the network record's period, or the network does not start ([Members](#members)) |
| `members.reset_floor` | `false` | start once with no floor after `state/members.seen` was lost: set it for one start, then remove it ([Members](#members)) |
| `state` | required | a directory this gateway alone holds: the highest static file sequence seen, or under `records/` the floor of every record name and the records in force (with `records.kept` beside it, which says floors were kept), `members.seen` (what the gateway has seen of the network's group, with `members.kept` beside it, which says it was kept), under `peers/` what is kept for each network of `records.peers` ([Peering](#what-is-kept-for-a-peer)), and the record of stamps used. Keep it across runs |
| `vrf`, `table` | required | the VRF's name and table number (not 0 or 253 to 255) |
| `device` | required | the data device, a TUN the gateway makes |
| `mtu` | `1280` | the inner size limit. On records the network record's size limit is used |
| `device_mtu` | `mtu` | the data device's MTU. With the default the host's own stack answers an oversize packet; set it higher and the gateway does |
| `address` | required | the gateway's address in the network, inside its grant: the source of its "packet too big" answers |
| `route_protocol` | `201` | the mark on the routes it installs; a number a routing daemon holds is refused ([the table above](#routes-and-the-loop-rule)) |
| `attachments` | required | at least one; see [Attachments](#attachments) |
| `link.listen` | none | where gateways with a lower identity key open their links. Of two gateways, the lower key dials |
| `link.period`, `link.retry` | `1h`, `5s` | the period, 2 minutes to 24 h (a value outside is refused, at `-check` too): how often a new one-time key is offered and how long one topic key is sealed under (on records the network record's period is used); how long before a failed dial is tried again |
| `link.probe` | `30s` | this gateway's probe interval, 5 s to 1 h. A link runs on the longer of its two ends' intervals: how long an end may send nothing before it sends a probe, and two of them with no sign of life end the link ([Several locators, and liveness](#several-locators-and-liveness)). A shorter interval moves a link off a dead path sooner and costs more ([What probes cost](#what-probes-cost)) |
| `allow_clear_topic` | `false` | send and take packets on the topic in the clear, where the default is sealed ([The topic is sealed](#the-topic-is-sealed)). On records the network record must allow it too |
| `plane.topic` | none | the carry name: the name the plane carries the network under, 1 to 64 bytes, the same at every gateway of the network. Required to use the topic when `topic` is longer than 64 bytes, as a provable name is; a longer carry name is refused. A network with no carry name does not use its topic |
| `plane.submit` | none | the plane's ingress: submission records are written here |
| `plane.deliver` | none | accept delivery records here. A network on records may set it without a carry name: it then takes the signed records of the control topic only, and no packet |
| `plane.max_connections` | `256` | connections held at `plane.deliver`, 1 to 4096; one source holds at most a quarter of them, and at least 4 |
| `plane.copies` | none | other gateways' `plane.deliver` addresses: each topic batch is also written to each (a lab without a plane) |
| `batch_packets`, `batch_wait` | `8`, `5ms` | packets in a batch (1 to 64), and the longest one waits. A batch takes one stamp, so 64 cuts stamps and the record of stamps used by 8 and raised the rate 6.5 times on loopback ([measurements.md](measurements.md) section 22). The setting serves links and the topic alike, and on the topic a larger batch is lost whole more often under loss (sections 11 and 11.4), so 64 suits a site whose traffic is mostly to known gateways |
| `sheet_every` | `16` | every this many topic batches carry the sheet's proof |
| `bounds.queue` | `1024` | packets that wait for one destination (each gateway the network has a link with, and the topic), 1 to 65,536; one more is dropped (`out_queue_full`) ([A shared gateway](#the-bounds)) |
| `bounds.checks` | `4` | batches and records of this network checked at once, 1 to 1,024; one more waits (`check_waits`) |
| `bounds.deliver_queue` | `64` | delivery records the gateway's shared `plane.deliver` has read for this network and that wait to be checked, 1 to 4,096, counted apart for topic batches and control records; one more is dropped (`in_queue_full`) |
| `bounds.standby_bytes` | `0` | `0`, or nothing, is off: the network makes no link with the other gateways of its site, spends no stamp on one, and delivers every topic batch itself, so a site with two gateways sees every datagram of a group twice and misses none. Above 0 (to 1,073,741,824) turns standing back on and is the bytes of packets kept of batches left to the site's forwarder; when more arrives the oldest is delivered early (`standby_forced`). Read [Known limits of standing back](#known-limits-of-standing-back) first. Every gateway of a site must set it for any to stand back |
| `bounds.stamps_per_second` | none | stamps this network spends a second, on batches, offers, probes, handovers and site statements together; a fraction is taken (`0.5` is one every 2 s). Batches wait for a stamp (`stamp_waits`) and packets are dropped at `bounds.queue`; an offer, a probe or a handover is sent ahead of the batches, up to a second's worth, and then not at all (`stamp_refused`). 0, or nothing, is no bound |

`-check` reads and checks everything and opens nothing. For a network on
records it asks the hosts, as a start does, and writes nothing. `-stats 10s` writes
the counters to stderr that often; they are always written once at the end.

`-metrics ADDR` serves the same counters as Prometheus text at `/metrics`.
A bare port is that port on 127.0.0.1; it is off by default. Every counter
of [the table below](#what-is-refused-and-the-counters) is
`bgw_site_<name>_total{network="<name>"}`; the gauges are `bgw_site_links`,
`bgw_site_links_up`, `bgw_site_stamps_left`, what a network's
[bounds](#the-bounds) hold now (`bgw_site_out_queued`,
`bgw_site_out_queued_max`, `bgw_site_in_queued`, `bgw_site_checks_busy`,
`bgw_site_openings_busy`, `bgw_site_topic_conns`) and the bounds themselves
(`bgw_site_bound_queue`, `bgw_site_bound_checks`, `bgw_site_bound_openings`,
`bgw_site_bound_deliver_queue`, `bgw_site_bound_standby_bytes`, `bgw_site_bound_stamps_per_second`, 0 for
none), `bgw_site_table_sequence` (a
static file's), `bgw_site_table_expiry_seconds` (seconds until this
gateway's own grant ends) and `bgw_site_network_up` (1 for a network that
runs, 0 for one that was skipped at start or has stopped). A network on
records adds the gauges of [its own table](#records):
`bgw_site_records_generation`, `bgw_site_records_last_answer`,
`bgw_site_records_floors`, `bgw_site_records_unwritten`, the records in
force by kind, and `bgw_site_peerings` (the [peerings](#peering) the table
acts on). A network that reads its group adds the gauges of
[the group](#members): `bgw_site_members_epoch`, `bgw_site_members_record`,
`bgw_site_members_keys`, `bgw_site_members_proven_at` and
`bgw_site_members_in_use`. A network that is not up has no other series.

With `meter.listen` set, `-check` names the meter's two ids of each link
(`meter: out <id>, in <id>`): the subjects a contract for that direction
names. The meter's own gauges and counters, `bgw_site_meter_*`, carry no
label, and on exit the gateway writes one more JSON line per link it
metered ([bflow-seam.md](bflow-seam.md#the-link-meter-flow5-v1)).

`-pprof ADDR` serves Go's runtime profiles (heap, CPU, goroutines, trace) at
`/debug/pprof/`, for measurement. It takes a loopback address only (a bare
port is that port on 127.0.0.1) and is off by default.

## The gateway's headers

Everything the gateway checks a proof against uses one set of headers: a
topic's ownership, every stamp, every record, and a network's group. They
come from one of two places, and never from both.

| Source | What it is |
|---|---|
| `headers` | a file, read once at start. The gateway knows no block mined after the file was written, so a stamp from a newer sheet, a newer record and a change of a group are not proven until it is started again with a newer file. It suits tests and a network on a static file |
| `header_source` | the header daemon on this host, which follows the chain. A new block is known within moments where the daemon has a tip stream, and within 30 s otherwise |

**The header daemon is what is trusted for the chain.** Every host runs a
header daemon. It follows several upstreams and does the chain tracking:
which block is at a height, and what the tip is. The gateway asks that
daemon, on a loopback address, and believes what it says. It names exactly
one source and does not combine several.

**Why a source on another host is refused.** The gateway can check little
of a header it is served: that its fields hash to its hash, under its own
target and at or above the floor of `header_network`. That catches a
mangled answer. It does not show that the header is on the chain, or at
the height asked for. So whoever answers the gateway's header questions
decides which proofs pass, and that must be the operator's own process on
the operator's own host, not a service across a network. A `header_source`
that is not a loopback IP literal (`127.0.0.1`, `[::1]`; not a host name)
is refused when the configuration is read, at start and at `-check`, and
the error says to run the header daemon on the host.

| Point | What happens |
|---|---|
| How it is named | as bcommon's `headers` package names a source, for example `chaintracks:http://127.0.0.1:8090/chaintracks/v2`. A bare URL names a header daemon's own routes, which serve no header fields: it answers roots and the tip and no block hash, so a network that reads its group cannot use it |
| Redirects | not followed. The daemon cannot hand a question to another host, and the gateway's client connects to no address that is not loopback |
| Time | each question has 5 s. The daemon answers from memory on the same host, and a read of a group (30 s in all) asks several |
| The tip | the daemon is asked its tip every 30 s and told of a new block by its stream. The answer is kept and used for up to 90 s without asking again; it stays fresh for as long as the daemon answers, and when it stops answering the gateway asks each time and gets the error |
| No answer | what asked fails closed: a stamp or a record is not taken, a group is not read |
| At start | the daemon must answer with a tip above 0, or the gateway does not start |

## The gateway's interest

With `interest.upstreams` set the gateway tells the multicast network
itself which topics it wants (BRC-223 topic interest, signed mode). The
protocol is shard-common's `interest` client and the signature bcommon's
`interestsig`; `internal/announce` keeps the key and names the topics.

| Point | What happens |
|---|---|
| Which topics | for each network that runs: its data topic, under the name the plane carries it by (`plane.topic`, or the topic's own name when that fits in 64 bytes); and its control topic, when the network is on records |
| The key | every message is signed with the interest key of `interest.key_file`. It is a key of its own, not the gateway's identity. The gateway logs its public half at start, which the operator of the hop above lists for this gateway. The private key is never logged |
| Where records arrive | with `interest.deliver_to`, each topic names that address as where its delivery records should go, as a TCP stream of delivery records: what `plane.deliver` accepts. A hop that does not distribute holds the topic and delivers as it was set up to |
| A network stops | its topics are withdrawn; the others stay |
| The gateway stops | everything is withdrawn with one message to each hop, so delivery ends at once and not when the lifetime runs out |
| The hop does not answer, or refuses | the gateway goes on announcing and logs each topic that is not served, with the hop's reason. A key the hop does not list is refused there |

Without `interest.upstreams` the gateway announces nothing, and its topics
arrive only because the consumer it reads from (`plane.deliver`) was set
up to take them.

## When the static file ends

A network stops at a gateway when its static file ends, or when the
gateway's own grant in it does, whichever is first. The gateway says so on
stderr one hour and five minutes ahead.

Each network of a gateway stands alone:

| When | What happens |
|---|---|
| At start, a network's files do not check (the file has ended, a proof or signature does not verify, the home has no stamps) | that network is skipped (`NETWORK <name> IS SKIPPED AND DOES NOT START` on stderr) and the others start. `-check` exits with status 1 |
| At start, a network cannot be opened (its state directory, its record of stamps used, its device, its attachments, its bounds) | that network is skipped the same way (`NETWORK <name> IS SKIPPED AND DOES NOT START`, `bgw_site_network_up` 0), what it had opened is closed, and the others start. When no network at all can be opened the gateway exits with status 1 |
| A network ends, or cannot go on (stamps spent, device failed) | that network stops (`NETWORK <name> HAS STOPPED`): links and listeners closed, attachments and routes removed, and at an end unused stamps given back. The others run on |
| A fault in the gateway's own code while it works for one network (a panic) | that network stops like one that cannot go on, with the fault and where it happened in the log (`PANIC`) and counted (`panics`). The others run on. This covers what a network does on its own: its links and what they run for a stream, its listeners, its device, its checks, its schedule, its timers, the reading of its records and its group, and a record the shared listener hands it. A lock the fault left held is never given back: the network is marked dead, its counters are no longer read (`bgw_site_network_up` 0), its close waits for nothing, and its run is given 5 s to end and is then left. One closing of a connection the shared accept loop does is not covered |
| No network is left | the gateway exits with status 1, so that a supervisor starts it again |

A new file is read at start only: there is no reload. A network that was
skipped or has stopped starts again with the gateway.

`state/grants.seq` holds the highest sequence taken and the hash of that
table, written durably. A file below that sequence is refused, and so is a
different table under the same sequence.

## Records

With `records.hosts` a network's grants and routes are single signed
records: a grant signed by the owner, a route record signed by the gateway
it names. Each travels as a carrier on one of its signer's stamps. Overlay
hosts that carry the network's control topic hold them and answer for them
(the lookup service `ls_bvpc`), and the multicast network delivers the
control topic to every gateway that takes it.

Every record, wherever it comes from, goes through one check, the one an
overlay host runs: bvpc's `vrec.CheckCarrier`. The gateway has no record
check of its own. The check proves the stamp on its sheet against the
gateway's own headers, the signature, that the signer may sign that kind
(the owner the topic's proof names for a grant, the gateway itself for its
route record), the sequence against what the gateway holds, and that every
prefix of a route lies inside a live grant to its gateway or, for a route
by [peering](#peering), inside the import list of a peering in force. A
host cannot forge a record. It can only withhold one.

| When | What the gateway does |
|---|---|
| At start | asks every host of `records.hosts` for all the network's records, checks each, and builds the forwarding table from the grants and routes in force. For each record name the highest sequence any host gives wins, so a host that serves old records does not hold the gateway back when another serves new ones. The hosts are asked at the same time, each with 30 s of its own to answer in, so a host that takes the question and never answers costs its own answer and no other host's. The answers are taken in the order the hosts are named |
| At start, and no host answers | starts on the records it kept in `state/records/` that are still in force, and says `NO HOST ANSWERED` on stderr. With none in force the network is skipped |
| At start, and no grant to this gateway is in force | the network is skipped |
| While running, a record arrives on the control topic | checks it and, when it changes what is in force, swaps in a new table. The control topic comes in at `plane.deliver`, the network's own or the gateway's, under the name `tm_bvpc_` and the first 56 hex characters of the network's TopicID |
| While running, every `records.every` | asks each host for what changed since its last whole answer, to mend a record the topic did not bring. As at start, every host is asked at the same time and has 30 s of its own |
| A record reaches its own expiry | drops it then, waiting for nothing: its routes and its link go. Expiry runs on its own timer and does not wait for a host that is slow to answer. A record is used no longer than its expiry, so a host that withholds a newer record holds a gateway back only that long |
| A record expired | asks every host from the start the next time, not only for what changed. The gateway's clock decides an expiry, and a clock that ran ahead drops records that are still good; when the clock is right again they come back with the next answer. A record the gateway already holds costs it one comparison then, and no check |
| A record it already holds arrives again | drops it before the check: the same carrier as the one kept, or the record a floor names once that record has expired. Showing a gateway old records over and over costs it a parse each |
| No host answers while running | runs on the records it holds until each expires |

A record is replaced by one of a higher sequence under the same name (the
member for a grant, the gateway for a route record, the gateway and the
peer for a route record by peering, the peer for a peering record) and
withdrawn by one of a higher sequence that has already expired.

### The table swap

A change builds a whole new forwarding table and puts it in force at once:
every packet is judged by one table, never by parts of two. A flow keeps
its gateway across a swap.

A change that takes something away is put in force at once: a record that
was withdrawn, replaced or has expired, and a new network record. A change
that only adds records waits until the table in force is 5 s old, and the
additions that came by then go into one table. A member that withdraws its
route and announces it again, over and over, makes the other gateways
build a table for each withdrawal and at most one more every 5 s.

| Gateway | Its link |
|---|---|
| named by the old table and the new | not touched: the same stream, the same keys, no packet lost. A record that was only issued again, with a new sequence and expiry, changes nothing on the link. New locators are used the next time the link is opened |
| named by the new table only | a link is made (`links_added`) |
| named by the new table only, and its last link ended less than `link.retry` ago | no link yet (`links_held`): one is made when `link.retry` has passed since the old link ended. Until then nothing is sent to it (`out_no_path`) and a stream it opens is a stranger's. A link costs the end that opens it a stamp, so a route that goes and comes back costs each gateway at most one stamp a `link.retry`, however often it does |
| named by the old table only (withdrawn or expired) | its link ends, its keys are destroyed and its routes leave the routing table (`links_removed`) |
| named by both, and moved to this gateway's site or away from it | the link of the old kind ends (`links_removed`) and one of the new kind is made when `link.retry` has passed (`links_held`): a link that carries packets is never used as one that carries none, or the other way round |
| named by both, with fewer routes in the new one | the link stays. Packets that were waiting on it for a route it no longer holds are dropped, not sent (`out_route_ended`) |

A gateway whose own grant ends keeps running and carries nothing until a
newer grant arrives. Its links end with the grant.

### What is kept on disk

`state/records/` holds one file a record name: the highest sequence taken
for the name and the hash of that record, and the record's carrier while it
is in force. A lower sequence is refused, and so is a different record
under the sequence held, across restarts. Two different records under one
name and one sequence can only come from their signer: the one seen first
is kept, the other is refused, and the gateway says `CONFLICT` on stderr
(`records_conflicts`). A file that does not read stops the network from
starting until an operator has looked.

A floor or a record that cannot be written (`records_disk_errors`) is
written again every second and before every round of asking the hosts,
until it is on disk. `records_unwritten` is how many names wait; the
gateway says `NOT WRITTEN` on stderr for each. While a name waits the
running gateway is right: it goes by what it holds in memory. What is at
risk is a restart before the write succeeds: if no host answers then, the
gateway runs on what the disk holds, which can be a record that was
withdrawn or replaced since, for as long as that record has not expired.
Do not restart a gateway whose `records_unwritten` is not 0 before its
disk is fixed, or make sure a host answers when you do.

The first time a floor is kept, the gateway writes `state/records.kept`.
A start that finds that file and no floor in `state/records/` does not go
on: the directory was lost, and without the floors a record that was
withdrawn or replaced could be taken again. Put the directory back from a
copy. If there is none, set `"records.reset_floors": true` for that
network for one start, which begins with no floor, and then remove it: a
later start that finds it set while floors are on disk does not go on. The
file tells of a directory that is gone or empty, not of single files
deleted from it.

Floors are never removed. A record's expiry does not make its floor safe
to forget: a record of a lower sequence can have a later expiry (a
withdrawal is a higher sequence that has already expired), and nothing in
a record bounds how long an older one stays good. So a gateway holds a
name for every member that was ever granted and every gateway that ever
announced a route, up to 8,192 names for one network. Past that a record
under a new name is refused (`records_refused_<source>_full`) while the
names held go on working. `records_names` counts the names held and
`records_floors` those that are a floor alone. The only way to drop
floors is to move `state/records/` away and start once with
`records.reset_floors`, which gives up what they protect.

### The network record

On records, what every gateway of the network agrees on comes from the
network record in force, signed by the network's owner.

| Field | What the gateway does with it |
|---|---|
| Size limit | the inner size limit. It replaces `mtu`. When `device_mtu` is not set the data device takes this size at start |
| Period | how often a new one-time key is offered, and how long one topic key is sealed under. It replaces `link.period` |
| Clear topic | the owner's permission for packets in the clear on the topic. The operator's is `allow_clear_topic`. Packets travel on the topic in the clear, out or in, only when both allow it. With either one off the topic is sealed, and a clear batch that arrives is refused and counted (`topic_closed`) |

When the configuration also sets `mtu` or `link.period` and the value is
not the record's, the gateway says so once at start and uses the record's.

A network on records does not start with no network record in force. When
the network record expires while the gateway runs and no newer one has
come, the gateway logs it, ends its links and carries nothing; it carries
again when the owner's next network record arrives.

A newer network record is put in force while the gateway runs, and no link
ends:

| Setting | When it holds |
|---|---|
| Size limit | from the next packet. It changes how packets are checked, and nothing about a link |
| Period | on each link from that link's next offer. A key already offered keeps its end, so no link is cut inside a period. Gateways take a new record within one `records.every` of each other; until both have, a gateway still on a shorter period refuses an offer made by a longer one |
| Clear topic | from the next packet |

The data device's MTU is set once, at start. A newer record whose size
limit is above it, or whose period is under 2 minutes or over 24 hours,
cannot be run by: the gateway logs it and keeps the earlier size limit and
period. One thing in such a record is still taken: when it says the owner
does not allow packets in the clear on the topic, the topic is sealed from
the next packet. A record that cannot be run by never opens the topic.
The topic's own key keeps the length it was drawn with: a new period holds
from the next key drawn. Set `device_mtu` to the
largest size limit the network may come to use.

### Members

A member of a network is a key that holds a live grant and is in the
current epoch of the group the network record names. The grant says which
prefixes the key may use; the group says which keys are members. A key
needs both. One function answers who is a member (`Member` and `Members`
of `internal/site`), and everything that needs to know asks it.

What membership decides today:

| Direction | Rule |
|---|---|
| A batch that arrives on the topic | refused whole and counted (`topic_not_member`) when it checks and its signer holds a live grant but is not a member |
| A packet this gateway would send on the topic | not sent, and counted (`out_not_member`), while this gateway is not a member itself: every other gateway would refuse the batch, and its stamp would be spent for nothing |
| A batch on a link | not judged by the group: a link is made only with a gateway that holds a grant and a route |

A batch on the topic is judged in this order. First the key the batch
names, before anything is verified: a gateway of this gateway's own site
is dropped there (`topic_own_site`), and a key with no live grant is
refused there, under the checker's own count (`topic_refused_*`). Then,
for a sealed batch, whether its key is held (`topic_refused_no_key`). Then
the signature and the stamp, and the sealed body is opened
(`topic_refused_unopened`). Then the group, and last whether this gateway
is its site's forwarder for the batch (`topic_not_forwarder`). Nothing about who forwards is
decided from a batch before its signature and stamp have checked. The stamp is checked before the
group on purpose: `topic_not_member` then counts only batches a granted key
really signed, so nobody can raise it by naming someone else's key, and the
stamp is recorded as used, so the same batch cannot be shown again once the
key has joined the group. The cost is one stamp check for each such batch,
and only a key the owner granted can cause it.

The group is a borg group, named in the network record by its hall, its
organization's origin and its group id. With `members.hosts` set the
gateway reads it with borg's own `reader`:

| Step | What happens |
|---|---|
| The walk | the organization is followed from its origin, spend by spend, to its newest state. Each spend is answered by a node of `members.chain`, and every transaction on the way is checked against the gateway's own headers |
| The records | the group's records are asked of the borg hosts and checked from their bytes against what the organization's newest state commits. Every record of the group is needed: with one missing, the group does not read |
| What a host can do | withhold. A host cannot make an older state of the group read as the current one, because the newest state comes from the walk and not from the host |
| The hosts | every host is asked at the same time for the organization's chain, each with 30 s of its own, so a host that never answers costs its own answer and no other host's. A host that did not answer is asked nothing more in that read. The rest of the read has 30 s |
| The nodes | each node of `members.chain` is asked in turn which transaction spent an output. A "spent" counts only with the spending transaction and its Merkle proof, which the gateway checks against its headers, and the first such answer wins. So when one node says "unspent" and another proves the spend, the spend is believed, in whichever order they are named. With no proven spend, the "unspent" as of the highest block is taken, and only when at least two nodes stand behind it (one, with `members.allow_one_chain`): each said "unspent" as of a block at most 3 blocks below the one taken. A node that lags further, or fails, or answers "spent" with no proof, does not count. The answer taken must itself be at most 3 blocks below the gateway's header tip. A node has 10 s for a question; one that does not answer in time is passed over for 30 s, and the next is asked |
| How often | at start, and every `members.every` after |
| A change of the network record | when a newer network record names another group, the state held of the first is dropped at once and the new group is read at the next read |

**What one node that lies can do.** A "spent" comes with its proof, so no
node can make up a change of the group. An "unspent" has no proof: it is
the node's word that nothing newer exists. A node that hides a spend
therefore shows an older state of the group as the current one, in which a
key that was removed is still a member.

| Nodes | What a lying node can and cannot do |
|---|---|
| Two or more, one lies, another answers honestly | nothing: the honest node proves the spend and the spend wins, in whichever order they are named |
| Two or more, one lies, no other answers or keeps within 3 blocks | nothing for long: one node's "unspent" is not taken, so the read fails, the state in use is not renewed, and after one period no key is a member |
| Every node that answers lies | the older state is shown. A gateway that already saw the newer state refuses it (below); a gateway that never did cannot tell. Name nodes of operators that are independent |
| One node, with `members.allow_one_chain` | the same as every node lying: that node alone decides how new the group is, down to the floor the gateway keeps |

**How often against the period.** A proven state is used for one period
from the start of the read that proved it. The next read starts
`members.every` later and may take 60 s (30 s for the hosts' first
answers, 30 s for the rest). So `members.every` plus 60 s must be less
than the network record's period, or the state in use would run out
between two good reads and nobody would be a member for a moment. A
network whose configuration does not fit does not start, and `-check`
says so. The default `30s` fits every period the gateway runs by (2
minutes at least). When a
newer network record shortens the period below what fits while the gateway
runs, the gateway does not stop: it logs `THE NETWORK'S PERIOD ... IS TOO
SHORT FOR READING THE GROUP EVERY ...` and reads at once, and from then on at half of what
the period leaves after a read's own time, and no more often than every
1 s.
The gateway runs by no period under 2 minutes, so there is always such an
interval.

**A network whose group is not read.** Without `members.hosts`, and on a
static file (which has no network record and so names no group), every key
with a live grant is a member. A network on records says so once at start.

**An older state is not believed.** The gateway keeps, in
`state/members.seen`, the walk it last accepted for the organization and
the highest record number and epoch it has seen of the group. A read that
ends before the state already seen (`members_read_rollback`), or that gives
the group at a lower record number or epoch (`members_read_behind`), is a
failed read: the state in use stays. The file is written before the read
that changed it is used, and is read at start, so the same holds after a
restart. A file that does not read stops the network from starting.

Before the file is first written the gateway writes `state/members.kept`.
A start that finds that file and no `state/members.seen` does not go on:
the network is skipped and the error says why. Put the file back from a
copy. If there is none, set `"members.reset_floor": true` for that network
for one start: the gateway then starts with no floor, says so on stderr,
and depends on its nodes alone not to answer from an older chain until a
newer state is read. Remove the setting afterwards: a start that finds it
set while the file is there is refused, since left on it would wave the
next loss through unseen.

**When the group cannot be read.** The last state that was proven goes on
being used, for at most one period of the network record counted from the
start of the read that proved it. After that no key is a member, and every
batch on the topic is refused (`topic_not_member`), until a read proves the
group again. The bound is the period because the period is the time within
which a key removed from the group must be cut off: a state older than
that can no longer keep that promise. The gateway logs `THE GROUP COULD NOT
BE READ` when reads start to fail and `the group is proven` when they work
again. At start nothing is proven until the first read works, so a gateway
that starts while no borg host or node answers takes nothing from the
topic.

**The headers must follow the chain.** A node's answer "unspent" counts
only as of a block that is in the gateway's headers and at most 3 blocks
below their tip, and a transaction counts only when its block is in them.
A network that reads its group therefore needs `header_source`
([The gateway's headers](#the-gateways-headers)). On a headers file, once a
node's chain is past the last block of the file its answers name blocks
the gateway does not have, and no read works: the state proven before goes
on being used for one period, and then no key is a member.

**Removing a member.** The owner withdraws the key's grant, which takes
effect at each gateway when the record arrives, and then takes the key out
of the group under a new epoch. A gateway cuts the key off at the first of
the two it learns: the grant's withdrawal, or the read that proves the new
epoch.

The group's counters are `members_reads`, `members_read_errors` (a read
that failed for any other reason), `members_read_rollback`,
`members_read_behind` and `members_host_errors` (a borg host that did not
answer). Its gauges describe the state in use and are 0 when none is:
`members_epoch`, `members_record` (the group's newest record number),
`members_keys` (keys in the group), `members_proven_at` (when it was
proven, in unix seconds) and `members_in_use` (1 while a proven state is
in use). `members_in_use` at 0 on a network that carries topic traffic
needs an operator.

## Peering

Two networks peer when each owner signs a peering record that names the
other network, the prefixes of the other it accepts (its import list), and
the border gateways. Only a network on [records](#records) peers: a static
file has no peering record, and its reader gives a grant with the role
border nothing.

### One border gateway

A border gateway is one `bgw-site` process with a network block for each
of the two networks: a home, an identity key, a table, a device and a
VRF for each, as for any two networks of a gateway. Nothing in the
configuration says "border". The records do:

| What the records must say | Where |
|---|---|
| the gateway's key in each network holds a grant with the role border (2) | each owner's grant |
| both keys are among the border gateways | both peering records. The gateway has one key in each network, so each record names two keys for it |
| the gateway reaches the peer's imported prefixes | a route record by peering (authority kind 4, carrying the peer's TopicID) that the gateway signs in each network: `bvpc route publish -peer` |

A gateway that is a member of only one of the two networks names the
other under `records.peers`, with its ownership proof. It then holds both
records too, and so can check a border's routes and sources for itself.
Without that entry it uses no route by peering and takes no imported
source: it can reach its own network and nothing else.

### When a peering is in force

| Condition | Checked by |
|---|---|
| this network's own peering record for the peer is held and has not ended | bvpc `vrec.Authorized` for each route, and the gateway for each pair |
| the peer's record about this network is held and has not ended. It was checked under the peer's own topic proof and owner, by this gateway: in the records of the other network block, or in those kept for `records.peers` | the same |
| at least one key is named as a border by both | the gateway |
| the prefixes do not clash | the gateway (below) |

A route by peering is used only under a peering in force, when both
records name its gateway, the gateway holds a live grant with the role
border, and the prefix lies inside this network's import list. It ends
with the first of the route, the two peering records and that grant.
Until then it is kept and counted as waiting (`records_routes_waiting`).

A change of this network's own record builds a new table at once. A
change of the peer's record tells this network's records, which work out
again what is in force with no wait: in the package test a route by
peering was in the table, and out of it again, within the 10 ms the test
can tell apart.

### Clashing prefixes

A peering is not acted on while a prefix this network imports under it
overlaps a prefix this network has granted, a prefix the peer imports from
this network under the same peering, or a prefix this network imports from
another peer. Nothing is translated at a border. Such a peering gives no
route and carries nothing; the gateway says `PEERING NOT ACTED ON, THE
PREFIXES CLASH` with the two prefixes, counts it in
`records_peerings_clash`, and a border counts each packet it refuses for
it (`cross_clash`). It is acted on again as soon as a record changes so
that nothing overlaps.

### A packet that crosses

A packet from a member of network X for an address that X imports from Y
goes, by X's table, to a border gateway's key in X over a sealed link, as
to any gateway. The border checks and opens the batch as always. Then,
for each packet whose destination is not its own site's:

| Step | Check | Counted when it fails |
|---|---|---|
| 1 | the destination is inside the import list of a peering record X holds this moment, with a network this gateway also runs | `in_not_ours`: the packet is X's alone |
| 2 | both peering records are held this moment and neither has ended; both name this gateway's key in X and its key in Y; it holds a live grant with the role border in both | `cross_no_peering` |
| 3 | the peering does not clash, in either table | `cross_clash` |
| 4 | the source is inside a grant of X to the gateway that signed the batch (never a prefix X itself imports), and inside the prefixes Y imports from X | `cross_source` |
| 5 | the hop limit is above 1. The crossing is a routed hop and takes one | `cross_hop_limit`, answered with ICMPv6 "hop limit exceeded" |
| 6 | the packet is within Y's inner size limit | `cross_too_big`, answered with ICMPv6 "packet too big" naming Y's limit |
| 7 | the destination is not inside a prefix Y imports under any peering record of its own, in force or not, clashing or not: it is Y's own, not a third network's | `cross_transit` |
| 8 | a gateway of Y for the destination is up, or the destination is this gateway's own site in Y | `cross_no_path`. Nothing that crossed goes to a topic |

A packet that passes waits in Y's queue for its gateway and leaves in a
new batch that the border signs with its own stamp in Y. The first
sender's proof ends at the border, and the border answers for what it
passes. Steps 1 and 2 read the records as they are held when the packet
arrives, not the table: a record withdrawn or ended stops the crossing
with the next packet, before any table is built. What takes time is the
record reaching the border: in the command test, with no control topic
and the hosts asked every second, traffic stopped 1.0 s after the
withdrawal was on the hosts. Where the control topic brings the
withdrawal, nothing waits for a host.

The two answers of steps 5 and 6 come from the border's address in X and
travel back through X's table to the gateway the source is behind, in a
batch of the border's in X. They share the rate of the "packet too big"
answers.

A packet from the border gateway's own site in X crosses by the same
steps, with the gateway itself as the signer, and one for its own site in
Y is written to Y's device (`cross_delivered`). The gateway installs the
prefixes it reaches by peering in each network's routing table, as it
does the routes of other sites.

### The source rule on the far side

A gateway of Y takes a packet whose source is not inside its signer's
grant only when all of this holds: the batch came on a link; a peering in
force names the signer as a border; the signer holds a live grant with
the role border; and the source is inside the prefixes Y imports under
that peering. Otherwise `in_source`, as before.

A border gateway signs for an imported source only what came out of the
other network's table. A host of its own site in Y that sends from the
imported range is refused like any source outside the gateway's grant
(`out_source`).

### What does not cross

| Traffic | Why |
|---|---|
| A third network's | no record names it: no route toward it exists, and its batches are another network's at every door (`topic_wrong_net`, `link_screened`, `topic_refused_wrong_network`) |
| What came in by one peering, out by another | peering is not transitive: steps 4 and 7, at every border, whatever the owners list |
| Topic traffic | a batch of the topic is delivered or dropped, and never crosses. A group's packets stay in their network. Nothing that crossed is sent to a topic |
| Anything while a border's network is stopped | a network block that stopped answers for no peering: the other's routes by peering go, and what would cross is refused (`cross_no_peering`) |

### What a peering does not limit

| Point | What follows |
|---|---|
| There is no export list | a peering record says which of the peer's prefixes this network accepts as sources and routes toward. It never says which of this network's own destinations the peer may reach. Every source the far side imports can reach every host in a prefix the far network has granted and the near network imports. An owner who wants less grants less, imports less, or filters at the site |
| The import list is read as held, the clash check as built | steps 1, 2 and 4 read the peering records as they are held when the packet arrives. The clash check (step 3) and the far network's routes follow the table, which is built again when a record changes. Between a record's arrival and the table built from it, the import list is the new one and the clash verdict the old |
| A border's route can attract what the border then refuses | a gateway in one network uses a border's route by peering on what its own network's records say. It cannot see the far network's grants, its table, or whether the border holds its role there. So a member can send toward a border that drops the packet, and no ICMP answer says so: `cross_no_peering`, `cross_clash`, `cross_source`, `cross_transit` and `cross_no_path` are silent. Watch those five at every border gateway; a count that rises while members still send is traffic lost at the border |
| A gateway in one network hears of a withdrawal late | it learns the peer's record from the hosts, every `records.every` (30 s by default), and its own network's record from its control topic at once. For up to that long after the peer's owner withdraws, it still routes toward the border, which already refuses (`cross_no_peering`) |

### Bounds and the meter

Crossing traffic is the far network's own load at the border gateway. It
waits in that network's queues (`bounds.queue`; one more is dropped and
counted there as `out_queue_full`), and each batch takes a stamp from
that network's home, within its `bounds.stamps_per_second`. The near
network pays the check of the batch it arrived in, within its own
`bounds.checks`.

The [link meter](bflow-seam.md#the-link-meter-flow5-v1) counts a packet
that crosses in each network, as that network's link traffic of the
border gateway:

| Leaf | Counts |
|---|---|
| network X, the member's key to the border's key in X | the packet as it arrived, when it was handed to Y's table |
| network Y, the border's key in Y to the gateway it left for | the packet as it left, in the border's batch |

A packet that crossed from or to the border gateway's own site has no
link in that network, and so no leaf there. No leaf names both networks.

`cross_out` counts the packets a network handed to a peer's table and
`cross_in` those it took from one; over a gateway's two networks they are
equal. `peerings` is how many peerings the table acts on, and
`records_peerings_in_force` the same as the records worked it out.

### What is kept for a peer

For each network under `records.peers` the gateway asks the hosts for that
network's changes, as it does for its own, and keeps one record: that
owner's peering record about this network, with its floor, in
`state/peers/<the peer's TopicID>/records/`. Every other record of the
peer is dropped unchecked (`records_skipped`, in the peer's own source,
which has no counters line of its own). It does not listen to the peer's
control topic: a change reaches it when the hosts are next asked
(`records.every`). The border gateway itself runs both networks, and
hears both control topics.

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

A value above 255 is refused. A role, evidence kind or transport in range
that this gateway does not know is kept and grants or reaches nothing. A
family other than 1 or 2 refuses the file, and so does an envelope kind
other than 1.

**Unknown keys.** Inside the signed body, a map key above the last one
listed and below 64 is kept out of the way; 64 and above is refused. The
envelope takes no key but the five listed: the signature covers the kind
and the body only. Every list is in ascending order of its elements'
encodings, with no element twice.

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
| 3 | prefixes | list of 1 to 64, each a map: 1 family (1 IPv4, 2 IPv6), 2 address bytes (only the bytes the length needs), 3 length, 4 max length. An IPv4-mapped address under family 2 is refused |
| 4 | role | 1 gateway |
| 5 | evidence kind | 1 the owner's grant, 2 an RPKI attestation, 3 a ROA agreement |
| 6 | evidence | bytes, at most 4096; empty for kind 1 |
| 7 | AS number | optional |
| 8 | expiry | Unix seconds, 1 or more |
| 9 | sequence | 1 or more |

Route:

| Key | Field | Form |
|---|---|---|
| 0 | magic | `67 77 6f 01` |
| 1 | network | 32 bytes |
| 2 | gateway | 33-byte key |
| 3 | prefixes | list of 1 to 64, each a map: 1 family, 2 address bytes, 3 length |
| 4 | locators | list of 1 to 16, each a map: 1 family, 2 address, 3 port, 4 priority (lower first), 5 weight, 6 transport (1 the link over TCP) |
| 5 | origin AS | optional |
| 6 | site | optional, 1 to 32 bytes: gateways with the same value serve one site. A gateway's routes name one site ([One forwarder for topic traffic](#one-forwarder-for-topic-traffic)) |
| 7 | preference | required, 0 to 2^32 - 1, higher wins. `grants sign` writes 100 when the JSON gives none |
| 8 | tags | list of at most 32, each 1 to 32 bytes |
| 9 | authority | list of 1 to 8, each a map: 1 evidence kind, 2 evidence bytes |
| 10 | terms | optional map: 1 door (bytes, at most 1024), 2 endpoint (text, at most 255) |
| 11 | expiry | Unix seconds, 1 or more |
| 12 | sequence | 1 or more |

A file is good when, in this order: it fits; the envelope parses; the
signature is the signer's; the signer is the topic's owner; the kind is 1;
the table parses; it names this network; it was issued no more than five
minutes ahead of the clock and has not expired (the expiry has no slack);
the sequence is not below the floor; no grant of evidence kind 1 carries
evidence bytes; and every prefix of every route lies inside a grant of the
owner's (evidence kind 1, role gateway, no longer than its max length) to
that route's gateway. Anything else refuses the whole file.

### Making one

The owner writes the table as JSON and signs it with the home that owns the
topic:

```sh
bgw-site grants sign   -home owner-home -topic tm_pt_..._0 -in table.json -out network.grants
bgw-site grants show   -in network.grants
bgw-site grants verify -in network.grants -topic tm_pt_..._0 -topic-proof topic.proof -headers headers.txt
```

`show` checks the file's form and the signer's signature and prints the
table; it does not say the signer owns the network. `verify` runs every
check above, and adds a `note:` line for each pair of grants to different
members that overlap (two gateways of one site, or a mistake).

## What is refused, and the counters

One JSON line per network. Each counter is one cause.

| Counter | A packet or batch that |
|---|---|
| `out_source` | came from the site with a source outside this gateway's grant |
| `out_scope` | is link-local or narrower: never carried |
| `out_source_routed` | carries a routing header with segments left |
| `out_too_big`, `out_too_big_quiet` | is over the limit: answered, or not (rate, or a packet that must not be answered) |
| `out_local` | is for this site's own routes |
| `out_no_route`, `out_no_path` | is named by nothing in the file and the network does not use its topic; is named by the file and has no sealed path now |
| `out_malformed`, `out_not_ipv6` | is not a whole IPv6 packet |
| `out_queue_full`, `out_no_offer`, `out_send_errors`, `topic_write_errs` | could not be sent |
| `out_route_ended` | was waiting on a link for a route that a new table took from that gateway |
| `in_source` | arrived with a source outside the grant of the gateway that signed its batch, and not one a border gateway may sign for ([Peering](#the-source-rule-on-the-far-side)) |
| `in_not_ours` | arrived for a destination outside this gateway's grant, and not one that crosses to a peer network here |
| `cross_no_peering` | would cross to a peer network and the two peering records are not both in force naming this gateway's two keys, or it holds no live grant as a border in both ([Peering](#a-packet-that-crosses)) |
| `cross_clash` | would cross under a peering whose prefixes clash |
| `cross_source` | would cross with a source that is not its signer's own in this network, or that the peer does not import |
| `cross_transit` | would cross to a destination the peer network itself reaches by peering: a third network's |
| `cross_no_path` | would cross and the peer network has no gateway up for it |
| `cross_hop_limit`, `cross_too_big` | would cross with its hop limit run out, or over the peer network's size limit: answered |
| `in_oversize`, `in_source_routed`, `in_malformed`, `in_not_ipv6` | arrived over the limit, source routed, or not IPv6 |
| `link_strangers` | a stream that did not open with a good offer, made out to this gateway, of a gateway it answers |
| `link_displaced`, `link_evicted` | a stream ended because the peer opened a newer one that verified; a stream still waited on, ended to make room |
| `link_too_soon` | a verified stream refused: the link had changed streams less than 5 s before |
| `link_check_busy` | a stream ended unchecked: too many openings were being verified |
| `topic_evicted` | a `plane.deliver` connection closed to make room: the one silent longest |
| `deliver_records`, `deliver_unknown_topic`, `deliver_stopped`, `deliver_framing`, `deliver_evicted` | the gateway's shared `plane.deliver`, in a line of its own (`bgw_site_deliver_<name>_total`, no label): records read, records under a name no network has, records for a network that has stopped, connections ended on a record that did not parse, connections closed to make room |
| `link_other_offer` | an offer made out to another gateway |
| `link_screened` | a carrier on a link for another network, or packets not sealed to the link (in the clear, or a topic batch): dropped before its stamp is looked at |
| `link_double_use`, `topic_refused_double_use` | a stamp used before, on either path |
| `link_*`, `topic_refused_*` | the link's and the topic checker's own refusals, summed over the network's links |
| `topic_wrong_net`, `topic_framing` | a delivery record under another name, or one that did not parse |
| `topic_closed` | a batch in the clear on the topic while the owner or this gateway's `allow_clear_topic` does not allow clear traffic |
| `topic_refused_no_key`, `topic_refused_unopened` | a sealed batch whose period key is not held, refused before its stamp; one whose stamp was good and whose body the key held does not open |
| `handovers_sent`, `link_handovers`, `link_handover_kept` | period secrets handed to members, one a member and stream; taken from a peer; shown again and already held |
| `handover_errors` | a handover that could not be signed or written: that gateway is tried again one probe interval later (30 s where the link has none), so a write that keeps failing costs one stamp an interval |
| `link_handover_late`, `link_handover_conflict`, `link_bad_handover` | a peer's handover for a period that has ended; one that names a period already held with another secret or end (the key held stays); one that does not parse or ends more than 48 hours ahead |
| `topic_keys`, `topic_keys_dropped`, `runs_started` | period keys of other senders held now; keys destroyed (ended, pushed out by the bound of 8, or their sender's link gone); sending runs started: the first, and one more each time the clock lost the schedule, a key was spent, or the topic went from clear back to sealed |
| `topic_not_member` | a batch on the topic that checked (signature and stamp) and whose signer holds a live grant but is not a [member](#members): the key is outside the group, or no state of the group is proven. A key with no live grant never gets this far: it is refused before the signature is checked, under `topic_refused_*` |
| `out_not_member` | packets for the topic that were not sent because this gateway is not a [member](#members) now |
| `topic_own_site` | a batch on the topic that names a gateway of this gateway's own site as its signer: dropped before anything is checked, its stamp not recorded. Also part of `topic_refused_not_allowed` |
| `topic_not_forwarder` | packets of checked topic batches that were not delivered because another gateway of the site is the forwarder for them |
| `site_link_packets` | packets that arrived on the link with a gateway of this gateway's own site: dropped |
| `site_states_sent`, `link_site_states` | statements of what this gateway can open sent to gateways of its site; statements taken from them |
| `site_state_errors` | a statement that could not be signed or written: that gateway is tried again one probe interval later |
| `site_states_held` | turns (seconds) in which a changed statement waited, because changes had caused four statements and less than a probe interval had passed |
| `site_state_deaf` | turns (seconds) in which this gateway named nothing because it was not hearing its topic |
| `link_old_site_state` | a statement sealed to an offer of an earlier stream, or made no later than one already taken: refused |
| `site_state_over` | this gateway had more than 2,048 tags to say, counted once a second while it is so: the rest are left out |
| `link_bad_site_state` | a statement whose body does not parse |
| `standby_forced`, `standby_delivered` | packets kept for a forwarder and delivered early because the byte bound was reached; packets kept and then delivered because nothing a gateway said since showed it delivered them |
| `route_errors` | the table could not be set |
| `panics` | faults in the gateway's own code while it worked for this network: the network stopped, and the log says where |
| `records_refused_host_<reason>`, `records_refused_topic_<reason>`, `records_refused_disk_<reason>` | a record refused, by where it came from and why. The reasons are the check's own: `lower_sequence`, `different_record`, `bad_signature`, `wrong_signer`, `not_owner`, `no_authority`, `no_peering`, `other_network`, `signer_mismatch`, `unknown_kind`, `form`, `invalid_field`, `unavailable`, and `stamp_<reason>` for a stamp the verifier refuses. A host that is behind another shows as `records_refused_host_lower_sequence` |
| `records_conflicts` | two different records under one name and one sequence |
| `records_host_errors`, `records_disk_errors` | a host that did not answer, or not to the end; a try to write a floor or a record that failed (each new try counts) |
| `link_errors` | a link a new table named that could not be made |
| `links_held` | a link a new table named that waits: the same gateway's last link ended less than `link.retry` ago |
| `links_dead` | a stream ended because the peer gave no sign of life for two probe intervals (three at the end that answers), counted at each end |
| `failovers` | a link opened again at once at another locator after such an end |
| `link_late` | a checked record made too long ago, or ahead of the clock, to count as a sign of life. It is still acted on as what it is |
| `stamps_spent` | a stamp taken from the home, for a batch, an offer, a probe or a handover: what `stamps_left` fell by |
| `stamp_waits`, `stamp_wait_millis` | a batch that waited for a stamp because the network's `bounds.stamps_per_second` were spent, and how long such batches waited in all. The packets behind it wait in the queue and are counted in `out_queue_full` when it is full |
| `stamp_refused` | an offer, a probe, a handover or a site statement not sent: the network had spent a second's worth of stamps ahead of its bound. No stamp was taken, and it is tried again one probe interval later |
| `check_waits`, `check_wait_millis` | a batch or a record that waited to be checked because `bounds.checks` of this network's were being checked, and how long they waited in all |
| `in_queue_full` | a delivery record the shared `plane.deliver` read for this network and dropped: `bounds.deliver_queue` of its records were waiting to be checked |

`link_no_probe` counts the streams on which the peer's offer stated no
probe interval this gateway takes, and `link_probe_bad` the offers that
stated one outside 5 s to 1 h. Like every `link_` counter they are summed
over the network's links, written with the network's counters and served
at `-metrics`.

`link_probes_sent` and `link_answers_sent` count the probes and answers a
network's links sent, and `link_probes_taken` and `link_probes_answered`
the probes and answers they took from their peers.

`out_queued` and `out_queued_max` are the packets waiting to be sent now,
in all and in the fullest queue; `in_queued` the delivery records of the
shared `plane.deliver` waiting to be checked; `checks_busy` and
`openings_busy` the checks in flight; `topic_conns` the connections at the
network's own `plane.deliver`. `deliver_conns` is the same for the shared
one, in its line.

`out_unicast`, `out_topic`, `in_packets`, `in_delivered`, `cross_out`,
`cross_in`, `cross_delivered`, `links`, `links_up` and `stamps_left` count
what went well. `links` and `links_up`
are the links that carry packets. The links with gateways of this
gateway's own site are `site_links` and `site_links_up`; `forwarder` is 1
while this gateway has the lowest rank of its site's live gateways for a
batch made now, and 0 while another has (it says nothing of what each can
open). `standby_bytes` is what is kept for a forwarder now. `site_unbound` is how many gateways name this site and
hold no grant that overlaps this gateway's, and `routes_two_sites` how
many gateways had their routes left out for naming two sites. The `link_`
counters are summed over both kinds of link.

A network on records also counts `records_taken_<source>` and
`records_same_<source>` (records taken, and records it already held, by
`host`, `topic` and `disk`), `records_withdrawn`, `records_expired`,
`records_polls`, `control_records` (delivery records of the control topic),
`table_swaps`, `links_added` and `links_removed`. Its gauges are
`records_generation` (the number of tables built: it goes up by one at each
swap), `records_last_answer` (when a host last answered, in unix seconds; 0
is never), and the records in force by kind: `records_grants`,
`records_routes` (by a grant), `records_routes_waiting` (a route whose grant
or peering is not in force), `records_routes_by_peering` (in force by
peering), `records_network`, `records_peerings` (this network's own
peering records), `records_peerings_in_force` (peerings both owners'
records hold and the table acts on), `records_peerings_clash` (those not
acted on because the prefixes clash; anything but 0 needs the owners),
`records_names` (names held, floors included), `records_floors` (names
held as a floor alone: withdrawn or expired) and `records_unwritten` (names
whose last write to disk failed; anything but 0 needs an operator).

## Limits today

| Limit | Why |
|---|---|
| The static file is read once at start | a new file needs a restart; a network stops itself when its file or the gateway's grant ends. A network on [records](#records) follows them while it runs |
| A network on records that is not granted at start is skipped | it starts again only with the gateway, on a restart |
| The gateway announces interest and receives nothing from the multicast network itself | it sends topic interest, and takes delivery records on `plane.deliver`. Something above it must turn the network's frames into delivery records for that address: a relay that distributes, or the consumer it reads from today |
| A network that reads its group needs `header_source` | on a headers file the group stops reading when the chain moves past the file and, one period later, nobody is a member ([Members](#members)) |
| A network on records holds at most 8,192 record names, and never forgets one | no rule makes a floor safe to forget ([What is kept on disk](#what-is-kept-on-disk)); past the bound a new name is refused |
| A host that never answers delays each round of asking by up to 30 s | every host is asked at once, but the answers are taken in the order the hosts are named, so the hosts after a stalled one wait for its time to run out. Nothing is lost, and expiry does not wait |
| A link past the meter's bound is not made | with `meter.listen`, a gateway a new table names gets no link when the meter already holds its most (`link_errors`) |
| A network that cannot be attached at start ends the gateway | only files that do not check are skipped; a device, VRF or listener that cannot be opened is an error for the whole start |
| Topic traffic does not cross a border | only unicast crosses between peered networks; a group stays in its network |
| Nothing is translated at a border | two networks whose prefixes clash do not peer ([Clashing prefixes](#clashing-prefixes)) |
| A network on a static file does not peer | a peering needs the records |
| A member gateway learns of the peer's record from hosts only | it asks every `records.every`; only the border gateway hears both control topics. Until it has asked, a member may still send toward a border that already refuses |
| A network that stopped alone stays down | it starts again only with the gateway, on a restart |
| The bounds of a shared gateway are not measured yet | `bounds.checks` and `bounds.deliver_queue` take the numbers openings are held to, and `bounds.stamps_per_second` is off until set: the run with one tenant past its bounds beside another's steady stream is still to be made ([A shared gateway](#the-bounds)) |
| A network's links are not bounded | a tenant's table has as many gateways as its records name, and each link has its own queue, send loop and connection; the meter's 2,048 directed links are shared by all networks, first come, first served ([A shared gateway](#between-tenants)) |
| The shared `plane.deliver` makes room without regard to tenant | the connection that has been silent longest is closed, whoever's records it brought |
| CPU, memory, descriptors and disk are not shared out by network | a network is held down only by its bounds |
| The line of openings to verify is not shared out by source | one source that knows the name of a gateway this one answers can fill the 64 places, and others are then ended unchecked until it empties (`link_check_busy`) |
| A plane that delivers from one address is held to a quarter of `plane.max_connections` | raise `plane.max_connections` for a plane that opens more |
| A flood from many addresses can cost a peer a try | a peer's opening leaves with its connection, so it is seldom still waited on when a stream is chosen to make room; when it is, the peer tries again after `link.retry`, at one stamp |
| A flood from a peer's own address, or IPv6 /64, shares its two places | gateways behind one address with a flooding host can lose tries to it |
| The first stream after a peer could not be reached for 30 s is slower to speak | its offer is made after the connection opens, not before, so it is waited on for longer |
| A stream cut on its way can be shown once | an offer made out to this gateway within the last 70 s that it never read takes the link's stream from the peer until the peer opens the next one (`link.retry`); it carries no traffic meanwhile, and costs this gateway one stamp |
| The probe interval is not in the network record | each gateway sets its own and a link runs on the longer of its two ends', so one gateway set to 1 h makes every link with it slow to leave a dead path |
| A link with a gateway that states no probe interval is never judged dead | it is not probed either; it ends as it did before probes, when the stream fails or a batch cannot be written |
| A path that fails one way only is left more slowly | when only the end that answers hears nothing, it ends the stream after three intervals and the end that opens sees a stream that closed: it tries the same locator after `link.retry`, and moves on when that stream goes unanswered |
| A link does not move back by itself | a link that moved to a locator of a higher priority number stays there while its stream lives. The lower number is used again at the next link start after its wait |
| A gateway is reached over one stream | several streams at once to one gateway, which would share load inside one link, are not built |
| The end that opens pays for every stream | one stamp for each stream that connects and is not answered: three at `link.retry`, then at a wait that doubles up to 5 minutes, about 300 a day; two for a stream that is answered |
| A silent `plane.deliver` connection is closed after 10 minutes | the sender opens a new one; this gateway's own `plane.copies` do so before they write |
| A killed gateway leaves its VRF and, until it starts again, its VLAN sub-interface | the next start takes both over; the VRF then stays after a clean stop |
| In a static file the owner signs the whole table | single grants and route records are read by a network on [records](#records) only |
| Only evidence kind 1 gives anything | kinds 2 and 3 are carried in the format and checked by nothing |
| A group sent by a host behind a VLAN sub-interface does not reach the network | the kernel forwards a group only where multicast routing is set up between the sub-interface and the data device, and the gateway sets none up. Hosts on the TUN attachment send groups; a site that needs groups from a VLAN runs its own multicast routing there |
| IPv6 only | an IPv4 prefix is good in the file and carries nothing |
| A sealed topic hides packets from the fabric, not who sends | the publisher, the network, the sizes and the times of topic batches are in the clear; a member can read every other member's topic traffic, and a removed member reads on for up to two periods ([topic-sealing.md](topic-sealing.md)) |
| A gateway that restarts cannot open topic batches until its links are up | keys are held in memory only, and each sender hands them again when its link comes up |
| A topic batch whose sheet is not held is dropped | it is not parked; `sheet_every` bounds the wait |
| The owner's grant does not name a site | a site's name is the word of each gateway's own route record. The forwarder is therefore chosen only among gateways whose grants overlap, which leaves one case open: a member whose grant overlaps a site's, by covering the site's prefix or by lying inside it, can name that site, say it can open what it is asked to, be counted for its forwarder, and drop the topic traffic it then should deliver. To close it the grant would carry the site (the same 1 to 32 bytes as the route record's `site`), a route record would be refused when its `site` differs from its grant's, and only gateways whose grants name this site would count |
| A forwarder on a path that goes silent is replaced after two probe intervals | 60 s at the default `link.probe`. What the others kept for it is delivered then, late and after newer traffic, and what it had delivered of that is seen twice. Traffic past the byte bound in that time is delivered early (`standby_forced`) |
| A forwarder that is stopped | the others deliver everything they kept for it and it had not confirmed: up to a probe interval of the site's topic traffic is seen twice. Nothing asks a stopping gateway to say what it delivered |
| A sender's first batch is delivered by every gateway of the site | and so are the batches after its new key or sheet, or after three probe intervals of quiet, until the statements are in. A site's receivers must take duplicates there |
| A forwarder that stops receiving and cannot tell loses up to three probe intervals | its delivery connection is up and brings nothing. It names a sender for three probe intervals after the last batch it got, and the others destroy what they kept on that word ([What is kept for the forwarder](#what-is-kept-for-the-forwarder)). A forwarder that can tell (no connection, a record dropped, a connection closed for room) names nothing, and nothing is lost |
| A gateway with no delivery connection names nothing | the gateway closes a delivery connection that has been silent, so after a quiet time the first batches are delivered by every gateway of the site |
| Standing back can lose a batch and duplicates busy traffic | it is off by default, and not for production use: [Known limits of standing back](#known-limits-of-standing-back) |
| What is kept for a forwarder has one bound for the network | `bounds.standby_bytes`, for every publisher and every forwarder together |
| A site's gateways that read the group differently may both forward | each counts another only while it holds it a member, and always counts itself: while they differ, a receiver behind both can see duplicates, and misses nothing for that reason |
| The link between a site's gateways costs a stamp a probe interval at each end, and one for each change | it carries only statements. `link.probe` sets it for every link of the network at once; a longer interval costs less, replaces a silent forwarder later and keeps more for it |
| A stranger can hold a place at `link.listen` for 10 s | as on the link: nothing is spent on a stream until its first offer verifies |
| A headers file is read once at start | as on the link; `header_source` follows the chain |
| The gateway runs `ip` | it needs the rights to make devices, VRFs and routes |
| One send loop a peer link | a link carries 62 to 69 Mbit/s of TCP on the lab hosts, in 8-packet batches; the loop mints a stamp for each batch and writes a reservation of stamps to disk every 16, and a stream past that rate fills the link's queue (`bounds.queue`, 1,024 packets) and loses what does not fit (`out_queue_full`). More streams to the same peer carry no more ([measurements.md](measurements.md), section 20) |
