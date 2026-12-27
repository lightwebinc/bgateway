# Release notes

Changes that alter what an operator sees, newest first. Tagged releases
stop at v0.1.15; these are on `main`.

## Unreleased

| Command | Change |
| --- | --- |
| `bgw-router` | Refuses stamps on sheets more than 144 blocks below the tip by default (`-stamps-max-age`, `0` = any age, the earlier behavior). Their records are pruned from `-stamps-log` at start and every 10 minutes (`bgw_router_stamps_pruned_total`, `bgw_router_stamps_prune_errors_total`). A pruned stamp is refused for good. Set `-stamps-max-age 0` to accept old sheets as before |
| `bgw-link`, `bgw-site` | The record of stamps used is pruned every 10 minutes as well as at start. Counted in `stamps_pruned` and `stamps_prune_errors` (the `bgw-link` summary and the `bgw-site` station line) and `bgw_site_stamps_pruned_total`, `bgw_site_stamps_prune_errors_total` (`bgw-site`); a periodic prune says nothing unless it fails |
| `bgw-site` | New option `certified` (off by default), with `certs` and `lab_bits`: the gateway takes the certificates its peers show on their links, checked by the same code as `bgw-link -certified`, and refuses a packet from a source its signer holds under its own grant and has shown no certificate for (`in_not_certified`, `bgw_site_in_not_certified_total`). Off, nothing changes ([site.md](site.md#certified-sources-an-option)) |
| all three | The prune counts from the lowest tip the header sources report, so one source reporting a high tip cannot raise the floor |
