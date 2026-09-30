# Examples

Runnable walkthroughs, all on one host over loopback (`::1` and
`127.0.0.1`), with the output each gave when these docs were written.
Numbers such as seeds, latencies and timestamps differ run to run. The
publisher's funding trees are on a synthetic lab chain, so every router
below runs with `-trust-any-root`: SPV cost is paid, trust is not anchored
([configuration.md](configuration.md#trust)).

Each section starts from the repository root in a fresh shell, with the
setup below.

## Build and check

```sh
export GOWORK=off GOPROXY=off GOFLAGS=-mod=mod   # the Makefile exports the same
make vet
make test
CGO_ENABLED=0 go build -o bin/ ./cmd/...         # every command into bin/ (gitignored)
export BGW=$PWD/bin
```

The other checks:

```sh
make test-race                                   # go test -race ./...
make test-bdk                                    # the native secp256k1 backend (cgo, -tags bdk)
make fuzz FUZZTIME=3s                            # every Fuzz target, FUZZTIME each (default 30s)
STAGES=planeb OUT=bench/out/planeb bench/run.sh -quick
```

`bench/run.sh` runs every benchmark and the end-to-end loop (full mode, about
2 hours on the reference host, or `-quick`) into `bench/out/` (gitignored
scratch), and `bench/summarize.py DIR` turns a run into `DIR/summary.md`.
`STAGES` picks stages, `OUT` the directory. The recorded runs the documents
cite are tracked in `bench/results/`, and the drivers of the runs made
outside `bench/run.sh` are `bench/router-driver.sh` and
`bench/trusted-driver.sh`. The golden record vector is regenerated with
`go test ./internal/record -run TestGolden -update`.

## A publisher, the plane stand-in, and a verifying sink

`bgw-pub` writes submission records to what would be the plane's ingress;
`bgw-sink relay` stands in for the plane and hands each one on as a
delivery record; `bgw-sink` receives, verifies (`spv-anyroot`) and logs.
The report joins the two logs.

```sh
cd "$(mktemp -d)"
$BGW/bgw-sink -addr '[::1]:9171' -verify spv-anyroot -count 125 -log recv.log & SINK=$!
$BGW/bgw-sink relay -listen '[::1]:8725' -to '[::1]:9171' & RELAY=$!
$BGW/bgw-pub -addr '[::1]:8725' -batch-packets 8 -batch-wait 20ms -count 1000 -log send.log
wait $SINK
$BGW/bgw-sink report -send send.log -recv recv.log
kill $RELAY
```

```text
bgw-sink: listening [::1]:9171 for delivery records, topics [tm_bgw_lab]
bgw-sink: relay [::1]:8725 -> [::1]:9171 (loopback stand-in, not the plane)
bgw-pub: phase 1: 8-packet batches, 1000 packets at 1000 pps to [::1]:8725 topic tm_bgw_lab
bgw-pub: done: batches 125, packets 1000, packet bytes 1280000, submission bytes 1336797, trees 1, build failures 0, dropped packets 0, rewrites 0
bgw-sink: relayed 125 records
bgw-sink: stopped: {Conns:1 Records:125 Batches:125 ParseErrors:0 FramingDrops:0 Panics:0 VerifyOK:125 VerifyFail:0}
bgateway R1 plane measurement
...
batches sent 125, receive lines 125, matched 125
lost 0 (0.000%), duplicates 0, reordered 0, unknown 0
verify ok 125, fail 0, skipped 0
delivered and verified 125; lost or refused 0 (0.000%): lost 0, refused 0
verify cost (passed verifies only, n=125) p50 1305us p90 2002us p99 3903us p99.9 4730us max 4730us
...
latency by encoding
  atomic n=1 p50 2701us p99 2701us max 2701us
  v2     n=124 p50 1333us p99 3723us max 4446us
```

One batch was Atomic BEEF (the tree's first, carrying the tree and its BUMP)
and 124 were BEEF V2 with the tree txid-only. `-batch-packets 1,8,16,64`
runs one phase per size, and the report breaks latency down by size. For a
run across hosts, the plane in place of the relay, and the repair counters,
see [r1.1-runbook.md](r1.1-runbook.md).

## The router, with a policy and a UDP emitter

`bgw-pub -deliver` writes the delivery records a plane consumer would
receive straight to the router (lab only). The policy admits any publisher
on `tm_bgw_lab`, allows the synthetic packets' documentation-range source
and destination, and translates the source prefix with NPTv6. `-emit udp:`
sends each emitted inner packet as one datagram, which a small Python
counter receives.

```sh
cd "$(mktemp -d)"
cat > policy.json <<'EOF'
{
  "publisher": {"any_funded": true},
  "topic": ["tm_bgw_lab"],
  "inner_src": [{"prefix": "2001:db8::/48"}],
  "inner_dst": {"prefixes": ["2001:db8::/48"]},
  "proto_port": {"default": "allow"},
  "rewrite": {"nptv6": [{"inside": "2001:db8::/48", "outside": "2001:db8:99::/48", "field": "src"}]},
  "mtu": 1500
}
EOF
cat > udpcount.py <<'EOF'
import socket, sys
s = socket.socket(socket.AF_INET6, socket.SOCK_DGRAM)
s.bind(("::1", int(sys.argv[1])))
s.settimeout(3)
n = b = 0
first = None
try:
    while True:
        d = s.recv(65535)
        first = first or d
        n += 1; b += len(d)
except socket.timeout:
    pass
print(f"received {n} datagrams, {b} bytes")
if first:
    print("first inner packet: src", socket.inet_ntop(socket.AF_INET6, first[8:24]),
          "dst", socket.inet_ntop(socket.AF_INET6, first[24:40]), "hop limit", first[7])
EOF
python3 udpcount.py 9000 & UDP=$!
$BGW/bgw-router -policy policy.json -trust-any-root -listen '[::1]:8740' \
  -emit 'udp:[::1]:9000' -metrics '[::1]:9740' & ROUTER=$!
sleep 1
$BGW/bgw-pub -deliver -addr '[::1]:8740' -batch-packets 8 -batch-wait 20ms -count 1000 -log send.log
sleep 1
curl -s 'http://[::1]:9740/metrics' | grep -v '^#' | grep -v ' 0$'
kill $ROUTER; wait $UDP
```

```text
bgw_router_records_total 125
bgw_router_accepted_total 125
bgw_router_signatures_total 125
bgw_router_trees_verified_total 1
bgw_router_tree_checks_total 1
bgw_router_tree_cache_hits_total 124
bgw_router_trees 1
bgw_router_policy_allowed_packets_total 1000
bgw_router_emitted_packets_total 1000
bgw_router_publisher_batches_forwarded_total{publisher="037c915e46921134"} 125
bgw_router_publisher_packets_forwarded_total{publisher="037c915e46921134",dst_class="2001:db8::/48"} 1000
bgw_router_publisher_bytes_forwarded_total{publisher="037c915e46921134",dst_class="2001:db8::/48"} 1280000
bgw_router_meter_publisher_slots 64
received 1000 datagrams, 1280000 bytes
first inner packet: src 2001:db8:99:ff66::1 dst 2001:db8::2 hop limit 63
```

One tree check served all 125 batches, and every batch cost one signature.
The emitted packets carry the translated source (RFC 6296 adjusts the
subnet word so the checksum is unchanged) and a hop limit one lower. To
admit only named publishers, replace `any_funded` with an allow list of
identity keys; the lab publisher's key is in
[configuration.md](configuration.md#bgw-pub). `-emit tun:NAME` writes the
same packets into a Linux TUN device instead, and needs `CAP_NET_ADMIN`.

## Parking and tree fetch

A txid-only batch whose tree the router has not seen waits in the park
while the router fetches the tree. To force the miss, a small proxy drops
the first delivery record, the one that carries the tree; the publisher
serves its trees with `-tree-listen`, and the router fetches from there with
`-tree-fetch-url`.

```sh
cd "$(mktemp -d)"
cat > policy.json <<'EOF'
{
  "publisher": {"any_funded": true},
  "topic": ["tm_bgw_lab"],
  "inner_src": [{"prefix": "2001:db8::/48"}],
  "inner_dst": {"prefixes": ["2001:db8::/48"]}
}
EOF
cat > drop-first.py <<'EOF'
# drop-first.py LISTEN_PORT TO_PORT: forward BRC-149 delivery records from
# [::1]:LISTEN_PORT to [::1]:TO_PORT, dropping the first one (the batch that
# carries the funding tree), so every later batch arrives txid-only.
import socket, struct, sys
ln = socket.create_server(("::1", int(sys.argv[1])), family=socket.AF_INET6)
src, _ = ln.accept()
dst = socket.create_connection(("::1", int(sys.argv[2])))
def read(n):
    b = b""
    while len(b) < n:
        c = src.recv(n - len(b))
        if not c:
            return None
        b += c
    return b
n = 0
while (hdr := read(36)) is not None:
    body = read(struct.unpack(">I", hdr[32:])[0])
    n += 1
    if n > 1:
        dst.sendall(hdr + body)
print(f"forwarded {n - 1} records, dropped 1")
EOF
$BGW/bgw-router -policy policy.json -trust-any-root -listen '[::1]:8740' -metrics '[::1]:9740' \
  -tree-fetch-url 'http://[::1]:9750' & ROUTER=$!
python3 drop-first.py 8741 8740 & PROXY=$!
sleep 1
$BGW/bgw-pub -deliver -addr '[::1]:8741' -tree-listen '[::1]:9750' \
  -batch-packets 8 -batch-wait 20ms -count 400 -log send.log
wait $PROXY
curl -s 'http://[::1]:9740/metrics' | grep -E '^bgw_router_(records|accepted|parked|park_released|park_expired|tree_fetch_http|emitted_packets)_total'
kill $ROUTER
```

```text
bgw-pub: serving trees at http://[::1]:9750/tree/<txid>
bgw-pub: WARNING: -deliver writes delivery records straight to [::1]:8741: no plane, lab only
bgw-pub: done: batches 50, packets 400, packet bytes 512000, submission bytes 542870, trees 1, build failures 0, dropped packets 0, rewrites 0
bgw-pub: serving trees 3s more for late fetches
forwarded 49 records, dropped 1
bgw_router_records_total 49
bgw_router_accepted_total 49
bgw_router_parked_total 3
bgw_router_park_released_total{outcome="verified"} 3
bgw_router_park_released_total{outcome="refused"} 0
bgw_router_park_expired_total 0
bgw_router_emitted_packets_total 392
bgw_router_tree_fetch_http_total{result="found"} 1
bgw_router_tree_fetch_http_total{result="miss"} 0
...
```

Every one of the 49 batches that arrived was accepted: the first few parked
while one fetch brought the tree (three in this run; how many depends on how
fast the fetch answers), and the rest found it held. Each parked batch was
checked before it parked, its one signature included, under its claimed
publisher's flow key, and that check stood on release
(`bgw_router_signatures_carried_total`), so every batch still cost one
signature. Had the fetch failed, it would have been tried up to
`-tree-fetch-attempts` times in all (3: the first and two retries) while the
batches waited; with every fetch slot busy it would have queued
(`-tree-fetch-queue`, 64). Run the same thing
without `-tree-fetch-url` and every batch parks, waits out `-park-max-age`
(2 s) and is refused:

```text
bgw_router_records_total 49
bgw_router_accepted_total 0
bgw_router_refused_total{reason="tree_miss"} 49
bgw_router_parked_total 49
bgw_router_park_expired_total 49
```

`bgw-pub -tree-every N` is the publisher-side remedy: it carries the tree
again in every Nth batch. The measured parked waits on devnet are in
[measurements.md](measurements.md) sections 11.3 and 11.4.

## Certified sources and flow descriptors

A policy `inner_src` rule marked `certified` makes the router require each
inner source to be a Bitcoin-Certified Address named by its publisher's flow
descriptor. The router refuses a configuration that could not check that:

```sh
cd "$(mktemp -d)"
cat > certified.json <<'EOF'
{
  "publisher": {"any_funded": true},
  "topic": ["tm_bgw_lab"],
  "inner_src": [{"prefix": "2001:db8:0:42::/64", "certified": true}],
  "inner_dst": {"prefixes": ["2001:db8::/48"]}
}
EOF
mkdir flows
$BGW/bgw-router -policy certified.json -trust-any-root -in /dev/null
$BGW/bgw-router -policy certified.json -trust-any-root -flows flows -in /dev/null
```

```text
bgw-router: WARNING: -trust-any-root accepts every Merkle root; for lab measurement only
bgw-router: policy certified.json has a certified inner_src rule, which needs -flows (the publishers' flow descriptors, with -headers) to check inner sources against: policy: inner_src 2001:db8:0:42::/64 requires certification but no checker is configured
bgw-router: WARNING: -trust-any-root accepts every Merkle root; for lab measurement only
bgw-router: -flows needs -headers: a certified address's header is checked against the headers this router trusts, which -trust-any-root does not hold
```

A working run needs a descriptor whose registering tree is mined on a chain
the router's `-headers` holds as whole headers, and inner packets sourced
from the certified address. In lab mode `bgw-pub` mints no certified
sources (its synthetic packets come from `2001:db8::1`); with `-chain-home`
it does, on a real lab node's chain ([the next section](#real-chain-trees-on-a-lab-node)).
On one host the end-to-end path is driven by the router's tests: the first
five build two publishers on a lab chain, write their descriptors and a
whole-header `-headers` file, and run the router with `-flows` and
`-bca-lab-bits`; `TestRealChainTrees` runs the real-chain path against an
in-process node that mines real headers:

```sh
go test -count=1 -run 'Certified|HeadersFileWholeHeaders|RealChain' -v ./cmd/bgw-router
```

```text
=== RUN   TestCertifiedSourcesTCP
--- PASS: TestCertifiedSourcesTCP (0.32s)
=== RUN   TestCertifiedRunFlags
--- PASS: TestCertifiedRunFlags (0.31s)
=== RUN   TestCertifiedNeedsWholeHeaders
--- PASS: TestCertifiedNeedsWholeHeaders (0.32s)
=== RUN   TestCertifiedPolicyNeedsFlows
--- PASS: TestCertifiedPolicyNeedsFlows (0.01s)
=== RUN   TestHeadersFileWholeHeaders
--- PASS: TestHeadersFileWholeHeaders (0.02s)
=== RUN   TestRealChainTrees
--- PASS: TestRealChainTrees (0.60s)
PASS
```

`TestCertifiedSourcesTCP` sends, over loopback TCP, a batch whose source is
the publisher's certified address (emitted, bytes compared on a UDP
socket), one from another address in the same /64 (refused), and a second
publisher's batch claiming the first one's address (refused).
`TestCertifiedRunFlags` drives the same check through the command's flags
with `-flows` naming one descriptor file. The descriptor's schema is in
[configuration.md](configuration.md#the-flow-descriptor).

## Real-chain trees on a lab node

`bgw-pub chain` mints bgateway's funding trees on a real lab node's chain (a
Teranode devnet or regtest; never mainnet) and keeps them in a home
directory outside any repository; `bgw-pub -chain-home` then spends them. It
needs the node's JSON-RPC and asset API, and an arcade (or the node's
`sendrawtransaction`) to settle through. The endpoints below are
placeholders, and the output is from the devnet run of
[measurements.md](measurements.md) section 13 with txids, block hashes,
heights and the addresses' interface identifiers elided.

```sh
RPC=http://node.example:21292/ ASSET=http://node.example:20090 ARCADE=http://arcade.example:8080
LABHOME=$HOME/.bgw-lab                             # outside any repository
$BGW/bgw-pub chain init -home $LABHOME
( umask 077; echo "$RPC_USER:$RPC_PASS" > $LABHOME/rpc-auth )   # the node's RPC credentials, never printed
$BGW/bgw-pub chain fund -home $LABHOME -rpc $RPC -asset $ASSET -blocks 1
```

```text
created /home/you/.bgw-lab
identity key 02...
fund address m...
mined 1 block(s), tip H -> H+1, coinbase outputs added 1
  block <block hash>
pool: 1 output(s), 456845 sat, spendable 0 sat, immature 1 (next matures at height H+101)
```

The funding address is the testnet and regtest form (starting with `m` or
`n`); a mainnet form is refused before anything is mined. The coinbase is
what the block collected (on devnet, its fees alone) and is spendable once
100 blocks bury it: on a chain that mines on its own, wait; otherwise mine
them too (`-blocks 101` in the first place). Once it matures, mint a tree:

```sh
$BGW/bgw-pub chain mint -home $LABHOME -asset $ASSET -settle arcade:$ARCADE -outputs 256
```

```text
bgw-pub: funding tree <txid>: 256 outputs of 1 sat, registration for 2001:db8:0:1::/64, fee 12864 sat, 12862 bytes
bgw-pub: funding tree <txid>: settling via arcade:http://arcade.example:8080 (12862 bytes)
bgw-pub: funding tree <txid>: mined at height T
bgw-pub: funding tree <txid>: mined at height T in block <block hash> (header hash 2 leading zero bits); certified address 2001:db8:0:1:<iid>
tree <txid>
  height T, block <block hash>
  header hash leading zero bits 2
  outputs 256 x 1 sat, fee 12864 sat
  certified address 2001:db8:0:1:<iid> (prefix 2001:db8:0:1::/64, topic tm_bgw_lab)
  flow descriptor /home/you/.bgw-lab/flows/tm_bgw_lab.json
```

The fee came from the pool and the change went back to it (`chain status`
shows both). The router trusts exactly the headers it is given: export the
whole headers of the trees' blocks (and whatever else it should trust), and
read the leading zero bits the export reports, the most `-bca-lab-bits` may
ask for:

```sh
$BGW/bgw-pub chain headers -asset $ASSET -from $((T - 8)) -out headers.txt
```

```text
bgw-pub: exported 10 whole headers, heights T-8 to T+1; nBits 207fffff; header hash leading zero bits min 1, max 3 (bits:headers 1:3 2:5 3:2); a router's -bca-lab-bits at most 1 certifies under every one
```

The router, with a policy that requires certified sources in the
registered /64, the home's flow descriptors, and the lab rule at 1 bit; the
publisher writes straight to it (`-deliver`, no plane), each batch's packets
from the certified address of the tree it spends (`-src certified`, the
default with `-chain-home`). `udpcount.py` is the counter from
[the router example](#the-router-with-a-policy-and-a-udp-emitter).

```sh
PUB=$($BGW/bgw-pub chain status -home $LABHOME | awk '/^identity key/ {print $3}')
printf '{"publisher": {"allow": ["%s"]}, "topic": ["tm_bgw_lab"],
 "inner_src": [{"prefix": "2001:db8:0:1::/64", "certified": true}],
 "inner_dst": {"prefixes": ["2001:db8::/48"]}, "mtu": 1500}\n' "$PUB" > policy.json
python3 udpcount.py 9000 & UDP=$!
$BGW/bgw-router -policy policy.json -headers headers.txt -flows $LABHOME/flows -bca-lab-bits 1 \
  -listen '[::1]:8740' -emit 'udp:[::1]:9000' -metrics '[::1]:9740' & ROUTER=$!
sleep 1
$BGW/bgw-pub -chain-home $LABHOME -deliver -addr '[::1]:8740' -batch-packets 8 -batch-wait 20ms -count 2400 -log send.log
curl -s 'http://[::1]:9740/metrics' | grep -v '^#' | grep -v ' 0$' | grep -E 'records|accepted|tree|bca|emitted'
```

```text
bgw-pub: real-chain trees from /home/you/.bgw-lab, publisher 02...
bgw-pub: done: batches 300, packets 2400, packet bytes 3072000, submission bytes 3196035, trees 2, build failures 0, dropped packets 0, rewrites 0
bgw_router_records_total 300
bgw_router_accepted_total 300
bgw_router_trees_verified_total 2
bgw_router_tree_checks_total 2
bgw_router_tree_cache_hits_total 298
bgw_router_trees 2
bgw_router_emitted_packets_total 2400
bgw_router_bca_certified_total 2400
bgw_router_bca_certified_cached_total 2398
bgw_router_bca_full_verifies_total 2
bgw_router_bca_addresses 2
```

That run spent all 256 outputs of one tree and 44 of a second, each batch's
packets from its own tree's address. The same publisher with `-src` set to
another address in the /64 has every batch verified and every packet
refused:

```sh
$BGW/bgw-pub -chain-home $LABHOME -src 2001:db8:0:1:<another iid> -deliver -addr '[::1]:8740' \
  -batch-packets 8 -batch-wait 20ms -count 80 -log send.log
curl -s 'http://[::1]:9740/metrics' | grep -E '^bgw_router_(accepted_total|emitted_packets_total|policy_dropped_packets_total\{reason="not_certified"\}|bca_refused_total\{reason="unregistered"\})'
kill $ROUTER
```

```text
bgw_router_accepted_total 310
bgw_router_policy_dropped_packets_total{reason="not_certified"} 80
bgw_router_emitted_packets_total 2400
bgw_router_bca_refused_total{reason="unregistered"} 80
```

Each run starts at the first output no earlier run took (they are reserved
in the home 16 at a time), so a router never sees one output spent twice.
The publisher never mines or mints: with no tree left it stops, and
`bgw-pub chain mint` makes the next.

## The BCA mainnet demo

`bgw-bca-mainnet` verifies a certified address under the paper's exact work
rule on a lab chain whose block carries real difficulty-1 work. From the
recorded fixture it takes well under a second:

```sh
$BGW/bgw-bca-mainnet -from cmd/bgw-bca-mainnet/testdata/difficulty1.json
```

```text
bgw-bca-mainnet: BCA under the paper's mainnet rule on a synthetic difficulty-1 chain
...
nBits          0x1d00ffff (header recorded in cmd/bgw-bca-mainnet/testdata/difficulty1.json)
target         00000000ffff0000000000000000000000000000000000000000000000000000
difficulty     1
sec            0 (floor(log2(difficulty)/16)); Mainnet requires 16*(sec+2) = 32 leading zero bits
header hash    00000000220cf8d2a5dde442daf7521220ec6f5ceaa4c36855b7d927b493c247
zero bits      34 (meets the nBits target: true)
grind          skipped; the recorded grind's first match was at search index 91218123 (timestamp 1790001200, nonce 91218122)
address        2001:db8:0:1:18f8:ceec:526f:710c (sec 0 from the address)
Mainnet        VERIFIED
Mainnet+chain  VERIFIED
...
same address, lab header, Mainnet  REFUSED (bca: header hash has too few leading zero bits: header hash has 10 leading zero bits, sec 0 needs 32)
...
RESULT seed=1 nbits=0x1d00ffff difficulty=1 sec=0 required_zero_bits=32 ... address=2001:db8:0:1:18f8:ceec:526f:710c mainnet=verified lab_header_mainnet=refused_work ok=true
```

Without `-from` it grinds the header on every core: about 2^32 double
SHA-256 hashes expected, seconds to minutes on one host. Seed 1 is lucky
(its match comes at about 2 % of that):

```sh
$BGW/bgw-bca-mainnet -seed 1
```

The recorded grinds of four seeds, and what the run does and does not
prove, are in [measurements.md](measurements.md) section 12.

## The bflow seam

The router's usage tap serves what it forwarded as `bgw-v1` leaves on
loopback, and its `funded` policy rule reads bflow's funded-state feed. The
tap also names the full publisher key, which the funded feed below needs.

```sh
cd "$(mktemp -d)"
cat > policy.json <<'EOF'
{
  "publisher": {"any_funded": true},
  "topic": ["tm_bgw_lab"],
  "inner_src": [{"prefix": "2001:db8::/48"}],
  "inner_dst": {"prefixes": ["2001:db8::/48"]}
}
EOF
$BGW/bgw-router -policy policy.json -trust-any-root -listen '[::1]:8740' \
  -usage-listen 127.0.0.1:9741 -usage-period 1s & ROUTER=$!
sleep 1
$BGW/bgw-pub -deliver -addr '[::1]:8740' -batch-packets 8 -batch-wait 20ms -count 400 -log send.log
sleep 2
curl -si 'http://127.0.0.1:9741/v1/usage'
kill $ROUTER
```

```text
bgw-router: usage tap on http://127.0.0.1:9741/v1/usage (period 1s)
HTTP/1.1 200 OK
Bgw-Usage-Cursor: 1
Bgw-Usage-Epoch: 1790701021
Cache-Control: no-store
Content-Type: application/x-ndjson
Content-Length: 417

{"batches":50,"batches_cumulative":50,"bytes":512000,"bytes_cumulative":512000,"dst_class":"2001:db8::/48","packets":400,"packets_cumulative":400,"period_end":"2026-09-29T16:57:03Z","period_start":"2026-09-29T16:57:02Z","policy":"cb28fb0c8180f0f88683b4819de3bfb78149aa7f9b244b9c240ecb66e729257c","publisher":"037c915e4692113478b55052e5c0fefdc705af5c89396b7e2ee53ce4159f5c3b35","schema":"bgw-v1","topic":"tm_bgw_lab"}
```

This run's 400 packets fell in one period, so the tap holds one record; a
longer run makes one record per period, each with the period's deltas and
the cumulatives since the router started. `/v1/bflow/usage` serves the same
ring as bflow's tap document. Now gate
the publisher on a funded-state feed. The feed is a file here (bflow writes
one atomically with `-feed-file`, or serves `GET /v1/funded`); the router
polls it and reads each publisher's `state`. The same run twice, once with
the publisher `funded` and once `dropped`:

```sh
cd "$(mktemp -d)"
PUB=037c915e4692113478b55052e5c0fefdc705af5c89396b7e2ee53ce4159f5c3b35
cat > policy.json <<EOF
{
  "publisher": {"allow": ["$PUB"]},
  "topic": ["tm_bgw_lab"],
  "inner_src": [{"prefix": "2001:db8::/48"}],
  "inner_dst": {"prefixes": ["2001:db8::/48"]},
  "funded": {"unknown": "dropped", "credit_window_ms": 60000}
}
EOF
for state in funded dropped; do
  now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  cat > feed.json <<EOF
{"credit_window_ms":60000,"generated_at":"$now","payers":{},"publishers":{"$PUB":{"since":"$now","state":"$state"}},"subjects":{},"throttle":{"bytes_per_second":0,"packets_per_second":0},"v":1}
EOF
  $BGW/bgw-router -policy policy.json -trust-any-root -listen '[::1]:8740' -metrics '[::1]:9740' \
    -funded-feed feed.json -funded-poll 1s & ROUTER=$!
  sleep 1
  $BGW/bgw-pub -deliver -addr '[::1]:8740' -batch-packets 8 -batch-wait 20ms -count 400 -log send.log 2>/dev/null
  echo "== feed state $state"
  curl -s 'http://[::1]:9740/metrics' | grep -E '^bgw_router_(emitted_packets_total|policy_dropped_packets_total\{reason="unfunded"\}|funded_publishers)'
  kill $ROUTER; wait $ROUTER
done
```

```text
== feed state funded
bgw_router_policy_dropped_packets_total{reason="unfunded"} 0
bgw_router_emitted_packets_total 400
bgw_router_funded_publishers{state="funded"} 1
bgw_router_funded_publishers{state="throttled"} 0
bgw_router_funded_publishers{state="dropped"} 0
== feed state dropped
bgw_router_policy_dropped_packets_total{reason="unfunded"} 400
bgw_router_emitted_packets_total 0
bgw_router_funded_publishers{state="funded"} 0
bgw_router_funded_publishers{state="throttled"} 0
bgw_router_funded_publishers{state="dropped"} 1
```

The feed's freshness is measured from its own `generated_at`: a file whose
writer stopped goes stale after the credit window, and every publisher is
then throttled. The full contract, and the test that runs this repository's
binaries against a real bflow payee and agent, are in
[bflow-seam.md](bflow-seam.md).

## A live path: ping and a web page, both ways

Two gateways, one per side, each with a TUN pair: `bgw-pub -tun` reads what
the kernel routes towards the other side, and `bgw-router -emit tun:` writes
what arrives. A ping, or any TCP connection, then crosses as one signed
carrier transaction per packet, each way. Here the two sides are network
namespaces and a veth stands in for the plane (`-deliver`); it needs root
for the namespaces and TUN devices.

```sh
BGW=$PWD/bin; cd "$(mktemp -d)"; chmod 755 .
cat > policy.json <<'EOF'
{
  "publisher": {"any_funded": true},
  "topic": ["tm_bgw_lab"],
  "inner_src": [{"prefix": "2001:db8::/32"}],
  "inner_dst": {"prefixes": ["2001:db8::/32"]},
  "proto_port": {"default": "allow"},
  "mtu": 1500
}
EOF
mkdir www; echo 'Hello from side B, carried in BEEF transactions' > www/index.html
# Two sides joined by a veth that stands in for the plane.
sudo ip netns add bgwA; sudo ip netns add bgwB
sudo ip link add vA netns bgwA type veth peer name vB netns bgwB
sudo ip -n bgwA addr add 2001:db8:ffff::a/64 dev vA nodad; sudo ip -n bgwA link set vA up
sudo ip -n bgwB addr add 2001:db8:ffff::b/64 dev vB nodad; sudo ip -n bgwB link set vB up
# side NAME ADDRESS PEER_PREFIX PEER_ROUTER: one gateway in its namespace.
side() {
  sudo ip -n "$1" link set lo up
  sudo ip -n "$1" addr add "$2/128" dev lo
  sudo ip -n "$1" tuntap add bgwin mode tun; sudo ip -n "$1" tuntap add bgwout mode tun
  sudo ip -n "$1" link set bgwin up; sudo ip -n "$1" link set bgwout up
  sudo ip -n "$1" route add "$3" dev bgwin
  sudo ip netns exec "$1" $BGW/bgw-router -policy policy.json -trust-any-root \
    -listen '[::]:8740' -emit tun:bgwout -trace 2>"$1-router.log" &
  sleep 0.5
  sudo ip netns exec "$1" $BGW/bgw-pub -tun bgwin -deliver -addr "$4" \
    -batch-packets 1 -batch-wait 1ms -identity "lab side $1" -trace -log "$1-send.log" 2>"$1-pub.log" &
}
side bgwA 2001:db8:a::1 2001:db8:b::/48 '[2001:db8:ffff::b]:8740'
side bgwB 2001:db8:b::1 2001:db8:a::/48 '[2001:db8:ffff::a]:8740'
sudo ip netns exec bgwB python3 -m http.server -d www --bind 2001:db8:b::1 8080 >/dev/null 2>&1 &
sudo ip netns exec bgwB timeout 6 tcpdump -i vB -w plane.pcap 'tcp port 8740' 2>/dev/null &
sleep 1
sudo ip netns exec bgwA ping -c 3 -I 2001:db8:a::1 2001:db8:b::1
sudo ip netns exec bgwA curl -s 'http://[2001:db8:b::1]:8080/'
```

```text
PING 2001:db8:b::1 (2001:db8:b::1) from 2001:db8:a::1 : 56 data bytes
64 bytes from 2001:db8:b::1: icmp_seq=1 ttl=63 time=4.20 ms
64 bytes from 2001:db8:b::1: icmp_seq=2 ttl=63 time=3.82 ms
64 bytes from 2001:db8:b::1: icmp_seq=3 ttl=63 time=7.22 ms
Hello from side B, carried in BEEF transactions
```

`-trace` shows each crossing. Side A's publisher signs a carrier for the
echo request; side B's router verifies that txid and emits the packet; the
reply comes back in a carrier of side B's own:

```text
bgw-pub: 04:16:16.101 publish carrier a8142b25e6991b830a134eaa6e0bf49db42fd89e908b69d0cd2f5e5af511d25e spends tree 2be04630dd5a451e:1, v2 424 bytes, seq 1790741774492045
    ICMPv6 echo-request 2001:db8:a::1 > 2001:db8:b::1 id=39766 seq=1
04:16:16.102 verified carrier a8142b25e6991b830a134eaa6e0bf49db42fd89e908b69d0cd2f5e5af511d25e from publisher 02fabbe6e4bde429, tree 2be04630dd5a451e:1, seq 1790741774492045, age 2.1ms, strip_emit
    ICMPv6 echo-request 2001:db8:a::1 > 2001:db8:b::1 id=39766 seq=1: emitted
04:16:16.104 verified carrier 708ff8c884127822d9e964b260c55c82862bcf1ba4910597d2a3340f96089a60 from publisher 03505382bb01c734, tree 4eeb34b9374cc853:1, seq 1790741775133702, age 1.6ms, strip_emit
    ICMPv6 echo-reply 2001:db8:b::1 > 2001:db8:a::1 id=39766 seq=1: emitted
```

The kernel's own router solicitation from the new TUN crosses too, and side
B's policy refuses it (`refused src`: its link-local source is outside
`inner_src`). `bgw-dissect` takes the capture of the stand-in plane apart,
layer by layer; `-match` picks the record whose inner packet holds the HTTP
request:

```sh
$BGW/bgw-dissect -pcap plane.pcap -topic tm_bgw_lab -match 'GET /'
```

```text
━━ record 1, captured 2026-09-30 04:16:18.162537 UTC ━━
└─ IPv6  2001:db8:ffff::a → 2001:db8:ffff::b  hop limit 64
  └─ TCP  54860 → 8740  seq 454053678  flags [PSH ACK]  1 segment(s), 513 record bytes
    └─ BRC-149 delivery record  TopicID b593720db2557019…  payload 477 bytes
      └─ BRC-149 submission record  tag 0xBEEF  version 1  topic "tm_bgw_lab"
        └─ BEEF  BEEF V2 (BRC-96)  magic 0200beef  458 bytes  2 transaction(s)  0 BUMP(s)
            · tree 2be04630dd5a451ee7130f5b811299c20fbbf2801c257b95be626122014d4ab9  (txid only: the router holds it)
          └─ BSV transaction (carrier)  txid 55cdafea4f2922c97c822a5c5bb7e1c6a3547a94fd40ca03c0d2a031c0b923a7
              version 1  locktime 4102444800  1 input  1 output  418 bytes
              input 0   spends 2be04630dd5a451ee7130f5b811299c20fbbf2801c257b95be626122014d4ab9:6  nSequence 0
                        unlocking: ECDSA signature 30440220755a5fab…65e341
              output 0  1 sat  PushDrop: <pubkey 030618174ca3…> OP_CHECKSIG <246-byte batch record> OP_DROP
            └─ bgateway batch record  publisher 02fabbe6e4bde429…  seq 1790741774492050  created 04:16:18.161326  1 packet(s)
              └─ inner IPv6  2001:db8:a::1 → 2001:db8:b::1  hop limit 64  155 bytes
                └─ inner TCP  59932 → 8080  seq 232260412  ack 1863532988  flags [PSH ACK]  data "GET / HTTP/1.1\r\nHost: [2001:db8:b::1]:8080\r\nUser…"
```

TCP/IP inside a BSV transaction inside BEEF inside TCP/IP. Clean up with:

```sh
sudo ip netns pids bgwA | xargs -r sudo kill; sudo ip netns pids bgwB | xargs -r sudo kill
sudo ip netns del bgwA; sudo ip netns del bgwB
```

### Across a real plane

`scripts/lab-ping.sh` sets up the same two sides over a real plane: both
gateways on one host that holds two consumers' BEEF lanes, each publisher
writing to the plane's ingress on the topic the other side's consumer
elects. It borrows the two lanes (stopping what normally holds them and
adding one topic to each election) and `down` restores both. Its header
lists the environment it reads; the operator keeps the lab's values in a
file named by `LAB_PING_ENV`.

```sh
scripts/lab-ping.sh up          # build, stage, elect, start; waits for the first reply
scripts/lab-ping.sh demo        # tmux: a shell in each side above, each side's -trace below
scripts/lab-ping.sh capture B   # 20 s pcap of side B's lane, for bgw-dissect
scripts/lab-ping.sh down        # restore the lanes and the elections
```

Each side's shell is a namespace on the lane host, entered with `lxc exec`;
side B also serves a page on port 8080. The publishers carry the tree in
every batch (`-tree-every 1`): a batch published before an edge takes the
fresh election is lost, and with it the only copy of the tree the later
txid-only batches would need.

## The router bench

`bgw-bench` measures the router's per-batch CPU end to end on one host: a
separate publisher process writes pre-signed delivery records over loopback,
and the router verifies, applies policy, rewrites and discards.

```sh
$BGW/bgw-bench -duration 2s -warmup 1s -runs 1 -cpus 1,2 -shapes 16x1280 -backends default
```

```text
bgw-bench: go1.27.1, GOMAXPROCS max 72, NumCPU 72, sig path direct, tree 256, warmup 1s, duration 2s, runs 1, publisher separate process
built 16x1280: 256 records, 5358506 bytes per cycle, V2 object 20825 B, cold object 34460 B, in 310ms
RESULT run=1 backend=default path=direct shape=16x1280 cores=1 batches_per_s=1333 pkts_per_s=21321 ...
RESULT run=1 backend=default path=direct shape=16x1280 cores=2 batches_per_s=2380 pkts_per_s=38083 ...
  backend    shape  cores  runs  packets/s min  median    max    efficiency
  default  16x1280      1     1          21321   21321  21321             -
  default  16x1280      2     1          38083   38083  38083  0.89 to 0.89
```

The host these ran on was shared and busy; the method, the reference host
and the recorded sweeps are in [measurements.md](measurements.md) section 6.

## The container

The image carries all five commands, built pure Go (`CGO_ENABLED=0`) on a
distroless nonroot base, with `LICENSE`, `NOTICE` and `LICENSE-THIRD-PARTY`
under `/usr/share/doc/bgateway/`. `make docker-build` builds it with no
network: it copies the modules this repository needs out of the host's
module cache into a local file proxy (under `~/.cache/bgateway/`, outside
the repository) and passes that to the build. Plain `docker build .` fetches modules from the
public proxy instead. The image is tagged locally and never pushed.

```sh
make docker-build
make docker-smoke
```

`make docker-smoke` runs `scripts/docker-smoke.sh`: `bgw-sink`, the relay
and `bgw-pub` in three containers on a private Docker network, sharing a
volume for the logs, then the report. Everything it creates is removed on
exit.

```text
== bgw-pub: 1000 packets in 8-packet batches at 1000 pps
bgw-pub: phase 1: 8-packet batches, 1000 packets at 1000 pps to bgw-smoke-relay:8725 topic tm_bgw_lab
bgw-pub: done: batches 125, packets 1000, packet bytes 1280000, submission bytes 1336795, trees 1, build failures 0, dropped packets 0, rewrites 0
== bgw-sink (exit 0)
bgw-sink: listening [::]:9171 for delivery records, topics [tm_bgw_lab]
bgw-sink: stopped: {Conns:1 Records:125 Batches:125 ParseErrors:0 FramingDrops:0 Panics:0 VerifyOK:125 VerifyFail:0}
== relay
bgw-sink: relay [::]:8725 -> bgw-smoke-sink:9171 (loopback stand-in, not the plane)
bgw-sink: relayed 125 records
== bgw-sink report
bgateway R1 plane measurement

send hosts: pub   receive hosts: sink
...
batches sent 125, receive lines 125, matched 125
lost 0 (0.000%), duplicates 0, reordered 0, unknown 0
verify ok 125, fail 0, skipped 0
delivered and verified 125; lost or refused 0 (0.000%): lost 0, refused 0
docker-smoke: ok
```

The image has no entrypoint, because it carries five commands: name the
command first. Its default command prints the router's usage. The working
directory is the nonroot user's home, so a mounted file there is read by
its bare name (it must be readable by uid 65532). The router, in a container
on the host's network, fed by a publisher on the host:

```sh
cd "$(mktemp -d)"
cat > policy.json <<'EOF'
{
  "publisher": {"any_funded": true},
  "topic": ["tm_bgw_lab"],
  "inner_src": [{"prefix": "2001:db8::/48"}],
  "inner_dst": {"prefixes": ["2001:db8::/48"]}
}
EOF
docker run -d --rm --name bgw-router --network host \
  -v "$PWD/policy.json:/home/nonroot/policy.json:ro" bgateway:latest \
  bgw-router -policy policy.json -trust-any-root -listen '[::1]:8740' -metrics '[::1]:9740'
sleep 1
$BGW/bgw-pub -deliver -addr '[::1]:8740' -batch-packets 8 -batch-wait 20ms -count 400 -log send.log
curl -s 'http://[::1]:9740/metrics' | grep -E '^bgw_router_(records|accepted|emitted_packets)_total'
docker stop bgw-router
```

```text
bgw_router_records_total 50
bgw_router_accepted_total 50
bgw_router_emitted_packets_total 400
```
