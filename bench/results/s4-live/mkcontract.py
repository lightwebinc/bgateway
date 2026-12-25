#!/usr/bin/env python3
# mkcontract.py PUB < bflow-sim contract output > proposal: a gateway-v1 bound-mode channel the publisher
# PUB pays for itself (payer key = publisher key), 10 s periods, delinquent after 2 unsettled periods,
# a 2,000 sat prepay cap. Canonical JSON (sorted keys, no spaces). LABELED EXAMPLE values.
import json, sys
pub = sys.argv[1]
c = json.load(sys.stdin)
c["arrangement"]["mode"] = "bound"
c["parties"]["payer"]["identity_key"] = pub
c["parties"]["payer"]["role"] = "publisher"
c["parties"]["payee"]["role"] = "router"
c["settlement"]["max_unsettled_periods"] = 2
c["settlement"]["prepay_cap_sat"] = 2000
sys.stdout.write(json.dumps(c, sort_keys=True, separators=(",", ":")))
