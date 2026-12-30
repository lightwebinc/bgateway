# Release notes

Changes that alter what an operator sees, newest first. Tagged releases
stop at v0.1.15; these are on `main`.

## Unreleased

| Command | Change |
| --- | --- |
| `bgw-site` | Links beat (kind 6, no stamp) every `link.beat` (300 ms) and are dead after `link.beat_mult` (3) intervals with nothing read, never less than as many retransmission timeouts: a cut path is left in about a second, not 60 s. A stream that is reset, times out in the kernel or fails a write also moves to another locator at once, and the tries to a peer's locators race (250 ms apart, 3 s connect timeout); a turn that connected nowhere is tried again after 1 s, not `link.retry`. Silence counts what the kernel took from the peer as well as what was read, so a lossy path is not taken for a cut one. Link and topic sockets get TCP keepalives and a 5 s TCP_USER_TIMEOUT. Topic records not acknowledged when a carrier's connection fails are written again on the next (`topic_resent`, `topic_relinks`), and each carrier has its own writer and queue. The shared `plane.deliver` holds a connection back (up to 250 ms a record, `in_queue_waits`) when a network's line is full, rather than drop at once; a network that stays full is dropped at once for 5 s. A peer without beats is judged by probes as before ([site.md](site.md#several-locators-and-liveness)) |
| `bgw-router` | Refuses stamps on sheets more than 144 blocks below the tip by default (`-stamps-max-age`, `0` = any age, the earlier behavior). Their records are pruned from `-stamps-log` at start and every 10 minutes (`bgw_router_stamps_pruned_total`, `bgw_router_stamps_prune_errors_total`). A pruned stamp is refused for good. Set `-stamps-max-age 0` to accept old sheets as before |
| `bgw-link`, `bgw-site` | The record of stamps used is pruned every 10 minutes as well as at start. Counted in `stamps_pruned` and `stamps_prune_errors` (the `bgw-link` summary and the `bgw-site` station line) and `bgw_site_stamps_pruned_total`, `bgw_site_stamps_prune_errors_total` (`bgw-site`); a periodic prune says nothing unless it fails |
| `bgw-site` | New option `certified` (off by default), with `certs` and `lab_bits`: the gateway takes the certificates its peers show on their links, checked by the same code as `bgw-link -certified`, and refuses a packet from a source its signer holds under its own grant and has shown no certificate for (`in_not_certified`, `bgw_site_in_not_certified_total`). Off, nothing changes ([site.md](site.md#certified-sources-an-option)) |
| all three | The prune counts from the lowest tip the header sources report, so one source reporting a high tip cannot raise the floor |
