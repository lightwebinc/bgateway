# A channel sender on the lab chain (2026-12-23)

The raw of `docs/measurements.md` section 21, with lab addresses replaced by
documentation addresses and paths by `HOMES`, `RUN` and `LAB`. Transactions
are on the lab chain only.

The recorded outputs (logs, `proposal.json`, `policy.json`) predate the wire rename and show the old names (`bgw-v1`); `run.sh` and `mkcontract.py` use the new ones (`gateway-v1`).

| File | What |
|---|---|
| `run.sh` | the run: USE collectors, router, payee, agent, payer, `bgw-pub`, phases, close |
| `mkcontract.py`, `policy.json`, `proposal.json` | the channel's proposal and the router's policy |
| `sample.py`, `timeline.tsv`, `condense.py`, `timeline-condensed.md` | the one-second sample of the agent's channel entry and the router's counters, and its condensed form |
| `phases.log` | the phase marks |
| `router.log`, `router-final.prom` | the router's log and last counters |
| `pub.log` | the publisher's log |
| `payer-1.events.log`, `payer-2.events.log`, `payee.events.log` | bflow event lines (period summaries left out) |
| `spvcheck.txt` | the SPV check of every transaction |
| `use.py`, `USE-table.md` | the host's USE readings per phase |
