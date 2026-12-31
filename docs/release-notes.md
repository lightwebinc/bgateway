# Release notes

Changes that alter what an operator sees, newest first.

## v0.3.0

Since v0.2.0.

| Command | Change |
| --- | --- |
| `bgw-site` | A paid transit station bounds what it sends each neighbor in a meter period. **A `transit` block with `funded` now needs `send_cap` for every neighbor** (bytes a period, or `"unlimited"` for the earlier behavior) and is refused without it. `sender_share` (default 50) is the percent of the cap any one sender may use. What is past either is refused before its stamp is used and is not billed (`transit_refused_cap`) ([site.md](site.md#transit-paid)) |

## v0.2.0

Since v0.1.15.

| Command | Change |
| --- | --- |
| new: `bgw-link` | One end of a sealed unicast link between two gateways: batches on stamps checked from headers, one-time keys, provable network names, certified sources ([link.md](link.md)) |
| new: `bgw-site` | The site gateway: a VRF for each network, TUN and 802.1Q attachments, grants and routes from a signed static file or from records, links, the sealed topic, members, peering, an Internet border, a link meter. With a `transit` block it is a transit station, which can be paid by channel ([site.md](site.md)) |
| removed: `bgw-sink`, `bgw-bca-mainnet` | Both commands are gone: the measurement sink of the first fabric runs, and the certified-address demonstration on a synthetic chain |
| all | The batch record is version 2 (`gwr` `0x02`), on the fabric and on a link; version 1 is removed. A sheet now carries stamps only and a station registers once, in a transaction of its own (`bgw-pub chain register`, `chain cert`) |
| `bgw-pub` | The home is funded by a wallet on the chain (`chain fund -from-wallet`) as well as by mined coinbase; stamps are reserved in a file of their own, 32 at a time; `chain topic` proves a topic of a topic sheet; `bgw-pub register` has a BRC-100 wallet pay a registration |
| `bgw-router` | A publisher that pays by a registered channel is judged on that channel's own state, read from the feed's `channels` member ([bflow-seam.md](bflow-seam.md)). Certificates are checked again once a minute (`bgw_router_certificates_out`, `bgw_router_certificates_dropped_total`) |
| `bgw-link`, `bgw-site` | Every link, hop link and topic plane socket holds its TCP segment size to 1220 by default, so a stream crosses a path that drops ICMP "packet too big" (`bgw-link -mss`, `link.mss`, `transit.mss`; 0 is no clamp) ([site.md](site.md#path-mtu)) |
| `bgw-site` | `failovers` counts every link opened again at another locator after its path failed. A gateway that was killed removes and makes again the VRFs and VLAN sub-interfaces it left, at its next start |
| `bgw-site` | Links beat (kind 7, no stamp; BRC-284 reserves kind 6) every `link.beat` (300 ms) once the opening is made, on kernel connections only (never through a transit station), and are dead after `link.beat_mult` (3) intervals with nothing heard while the read loop waits, never less than as many retransmission timeouts (3 s where those cannot be read): a cut path is left in about a second, not 60 s, and a busy gateway is not taken for a dead one. A stream that is reset, times out in the kernel or fails a write also moves to another locator at once (a write timeout does not: that is the peer not reading), though a reset moves at once only after a sound stream; the tries to a peer's locators race (250 ms apart, 3 s connect timeout); a turn that connected nowhere is tried again after 1 s, not `link.retry`. Silence counts data the kernel took from the peer as well as what was read, so a lossy path is not taken for a cut one. Link and topic sockets get TCP keepalives and a TCP_USER_TIMEOUT of 5 s or eight retransmission timeouts (12 s for an opening not yet answered). Topic records not acknowledged when a carrier's connection fails are written again on the next (`topic_resent`, `topic_relinks`); the old connection is closed gracefully, so a record can arrive twice and is refused by its stamp (`topic_refused_duplicate`). Each carrier has its own writer and queue, bounded at 64 MiB. The shared `plane.deliver` holds a connection back (up to 250 ms a record, `in_queue_waits`) when a network's line is full, rather than drop at once; a network that stays full is dropped at once for 5 s. A peer without beats is judged by probes as before ([site.md](site.md#several-locators-and-liveness)) |
| `bgw-link` | Beats as `bgw-site` does, by default: every 300 ms once the opening is made, dead after 3 intervals with nothing heard while it reads. A peer that does not know beats skips them; a `bgw-link` that meets one that sends none is judged as before |
| `bgw-router` | Refuses stamps on sheets more than 144 blocks below the tip by default (`-stamps-max-age`, `0` = any age, the earlier behavior). Their records are pruned from `-stamps-log` at start and every 10 minutes (`bgw_router_stamps_pruned_total`, `bgw_router_stamps_prune_errors_total`). A pruned stamp is refused for good. Set `-stamps-max-age 0` to accept old sheets as before |
| `bgw-link`, `bgw-site` | The record of stamps used is pruned every 10 minutes as well as at start. Counted in `stamps_pruned` and `stamps_prune_errors` (the `bgw-link` summary and the `bgw-site` station line) and `bgw_site_stamps_pruned_total`, `bgw_site_stamps_prune_errors_total` (`bgw-site`); a periodic prune says nothing unless it fails |
| `bgw-site` | New option `certified` (off by default), with `certs` and `lab_bits`: the gateway takes the certificates its peers show on their links, checked by the same code as `bgw-link -certified`, and refuses a packet from a source its signer holds under its own grant and has shown no certificate for (`in_not_certified`, `bgw_site_in_not_certified_total`). Off, nothing changes ([site.md](site.md#certified-sources-an-option)) |
| all three | The prune counts from the lowest tip the header sources report, so one source reporting a high tip cannot raise the floor |
| all | Every command prints its name, version, commit and Go toolchain for `-version`: a release prints its tag, a build from source prints `dev`. A published image prints its tag and `commit unknown` |
| `bgw-site` | A sealed topic judges group membership once per turn and again before each peer, so a peer removed from the group is not handed the topic secret on a stale reading. A peer removed during one handover can still receive up to two period keys (current and next) |
| `bgw-site` | Five series that hold a level are gauges and lost the `_total` suffix: `bgw_site_topic_keys`, `bgw_site_site_unbound`, `bgw_site_routes_two_sites`, `bgw_site_hop_links`, `bgw_site_hop_links_up`; a dashboard or an alert on the old names needs the new ones. A network's `certs` and a file given as `transit.funded.feed` are taken from the configuration file's own directory, as every other path. A stuck opening on a hop link is told at 8 s, as on a site link |
