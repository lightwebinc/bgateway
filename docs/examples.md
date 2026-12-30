# Examples

Walkthroughs on one host over loopback (`::1` and `127.0.0.1`). bgateway is
an experimental research prototype: a publisher spends the stamps of sheets minted on a
regtest chain you run (a Teranode regtest node), so every section but
[the router bench](#the-router-bench) and [the container](#the-container)
needs that node's JSON-RPC and asset API, and an arcade (or the node's
`sendrawtransaction`) to settle through. Nothing runs on mainnet or
testnet. The endpoints below are placeholders.

Each section starts from the repository root in a fresh shell, with the
setup below.

## Build and check

```sh
make vet
make test
CGO_ENABLED=0 go build -o bin/ ./cmd/...         # every command into bin/ (gitignored)
export BGW=$PWD/bin
```

Or install the released commands (`go install
github.com/lightwebinc/bgateway/cmd/bgw-router@latest`, and likewise the
others) and set `BGW=$(go env GOPATH)/bin`.

The other checks:

```sh
make test-race                                   # go test -race ./...
make test-bdk                                    # the native secp256k1 backend (cgo, -tags bdk)
make fuzz FUZZTIME=3s                            # every Fuzz target, FUZZTIME each (default 30s)
STAGES=fabric OUT=bench/out/fabric bench/run.sh -quick
```

`bench/run.sh` runs every benchmark and the end-to-end loop (full mode, or
`-quick`) into `bench/out/` (gitignored scratch), and `bench/summarize.py
DIR` turns a run into `DIR/summary.md`. `STAGES` picks stages, `OUT` the
directory. The recorded runs the documents cite are tracked in
`bench/results/`. The golden record vector is regenerated with
`go test ./internal/record -run TestGolden -update`.

## A home and a sheet

`bgw-pub chain` keeps a home directory outside any repository: a lab
identity key, a coin pool, and the sheets minted from it.

`bgw-pub chain fund` as used here is coinbase: only on a regtest chain you
run (development and tests). Where a wallet on the chain holds coin, it can
pay the home instead, with nothing mined and no node credentials:
`bgw-pub chain fund -home $LABHOME -asset $ASSET -from-wallet
json+http://127.0.0.1:3321 -sats 100000 -header-source
chaintracks:http://127.0.0.1:8090/chaintracks/v2`. A payment that mines
after the wait has ended is taken with `-take TXID` and the same
`-asset` and `-header-source`.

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
what the block collected and is spendable once 100 blocks bury it: on a
chain that mines on its own, wait; otherwise mine them too (`-blocks 101`
in the first place). Once it matures, mint a sheet:

```sh
$BGW/bgw-pub chain mint -home $LABHOME -asset $ASSET -settle arcade:$ARCADE -outputs 1023
```

It prints the sheet's txid, the height and block that mined it, its stamps
and its fee. The fee came from the pool and the change went back to it
(`chain status` shows both, and every sheet with its reserved stamps). The
router trusts exactly the headers it is given: export the headers of the
sheets' blocks (and whatever else it should trust), from a height `$FROM`
at or below the sheet's:

```sh
$BGW/bgw-pub chain headers -asset $ASSET -from $FROM -out ~/headers.txt
```

```text
bgw-pub: exported 10 whole headers, heights T-8 to T+1; nBits 207fffff; header hash leading zero bits min 1, max 3 (bits:headers 1:3 2:5 3:2); a router's -bca-lab-bits at most 1 certifies under every one
```

## Publisher to router on one host

`bgw-pub -deliver` writes the delivery records a plane consumer would
receive straight to the router (lab only). The policy admits the home's
publisher on `tm_bgw_lab`, allows the synthetic packets' documentation-range
source and destination, and translates the source prefix with NPTv6.
`-emit udp:` sends each emitted inner packet as one datagram, which a small
Python counter receives. The router keeps its record of stamps used in
`stamps.log`.

```sh
cd "$(mktemp -d)"; cp ~/headers.txt .              # the export from the section above
PUB=$($BGW/bgw-pub chain status -home $LABHOME | awk '/^identity key/ {print $3}')
cat > policy.json <<EOF
{
  "publisher": {"allow": ["$PUB"]},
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
$BGW/bgw-router -policy policy.json -headers headers.txt -stamps-log stamps.log \
  -listen '[::1]:8740' -emit 'udp:[::1]:9000' -metrics '[::1]:9740' & ROUTER=$!
sleep 1
$BGW/bgw-pub -chain-home $LABHOME -deliver -addr '[::1]:8740' -batch-packets 8 -batch-wait 20ms -count 1000 -log send.log
sleep 1
curl -s 'http://[::1]:9740/metrics' | grep -v '^#' | grep -v ' 0$'
kill $ROUTER; wait $UDP
```

The 1,000 packets leave as 125 batches, each on one stamp. The router
counts 125 under `bgw_router_records_total` and
`bgw_router_accepted_total`, the sheet under `bgw_router_sheets_total`
(it came with the first batch on it), and 1,000 under
`bgw_router_policy_allowed_packets_total` and
`bgw_router_emitted_packets_total`; the counter receives 1,000 datagrams.
The emitted packets carry the translated source (RFC 6296 adjusts the
subnet word so the checksum is unchanged) and a hop limit one lower.
`"publisher": {"any_funded": true}` admits every publisher not blocked
instead of a list. `-emit tun:NAME` writes the same packets into a Linux
TUN device instead, and needs `CAP_NET_ADMIN`.

Each run starts at the first stamp no earlier run took (they are reserved
in the home 32 at a time, the next 32 written ahead), so a router never sees one stamp used twice.
The publisher never mines or mints: with no stamp left it stops, and
`bgw-pub chain mint` makes the next sheet.

## Parking and sheet fetch

A batch whose sheet the router has not seen waits in the park while the
router fetches the sheet. To force the miss, a small proxy drops the first
delivery record, the one that carries the sheet; the publisher serves its
sheets with `-tree-listen`, and the router fetches from there with
`-tree-fetch-url`. `policy.json` and `headers.txt` are the ones above.

```sh
cat > drop-first.py <<'EOF'
# drop-first.py LISTEN_PORT TO_PORT: forward BRC-149 delivery records from
# [::1]:LISTEN_PORT to [::1]:TO_PORT, dropping the first one (the batch that
# carries the sheet), so every later batch names it by txid only.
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
$BGW/bgw-router -policy policy.json -headers headers.txt -stamps-log stamps.log \
  -listen '[::1]:8740' -metrics '[::1]:9740' -tree-fetch-url 'http://[::1]:9750' & ROUTER=$!
python3 drop-first.py 8741 8740 & PROXY=$!
sleep 1
$BGW/bgw-pub -chain-home $LABHOME -deliver -addr '[::1]:8741' -tree-listen '[::1]:9750' \
  -batch-packets 8 -batch-wait 20ms -count 400 -log send.log
wait $PROXY
curl -s 'http://[::1]:9740/metrics' | grep -E '^bgw_router_(records|accepted|refused|parked|park_released|park_expired|sheet_fetch|emitted_packets)'
kill $ROUTER
```

Every one of the 49 batches that arrived is accepted: the first few park
(`bgw_router_parked_total`) while one fetch brings the sheet
(`bgw_router_sheet_fetched_total 1`), are checked again and pass
(`bgw_router_park_released_total`), and the rest find the sheet held. How
many park depends on how fast the fetch answers. Had the fetch failed, it
would have been tried up to `-tree-fetch-attempts` times in all (3: the
first and two retries) while the batches waited. Run the same thing
without `-tree-fetch-url` and every batch parks, waits out `-park-max-age`
(2 s) and is refused (`bgw_router_refused_total{reason="sheet_miss"}`,
`bgw_router_park_expired_total`); those stamps stay unused at this router.

`bgw-pub -tree-every N` is the publisher-side remedy: it carries the sheet
again on every Nth stamp.

## Certified sources

A policy `inner_src` rule marked `certified` makes the router require each
inner source to be an address its publisher holds a certificate for. The
station registers once, apart from its sheets, and writes a certificate
for one of its addresses:

```sh
$BGW/bgw-pub chain register -home $LABHOME -asset $ASSET -settle arcade:$ARCADE -prefix 2001:db8:0:1::/64
$BGW/bgw-pub chain cert -home $LABHOME -out cert-0.bin        # prints the address
ADDR=$($BGW/bgw-pub chain cert -home $LABHOME | awk '/^address/ {print $2}')
$BGW/bgw-pub chain headers -asset $ASSET -from $FROM -out headers.txt   # again: now with the registration's block
```

The router needs whole headers for the registration's block (the export
writes them), the certificate, and on a regtest chain the lab work rule,
at no more bits than the export reports:

```sh
printf '{"publisher": {"allow": ["%s"]}, "topic": ["tm_bgw_lab"],
 "inner_src": [{"prefix": "2001:db8:0:1::/64", "certified": true}],
 "inner_dst": {"prefixes": ["2001:db8::/48"]}, "mtu": 1500}\n' "$PUB" > certified.json
$BGW/bgw-router -policy certified.json -headers headers.txt -stamps-log stamps.log \
  -cert cert-0.bin -bca-lab-bits 1 -listen '[::1]:8740' -metrics '[::1]:9740' & ROUTER=$!
sleep 1
$BGW/bgw-pub -chain-home $LABHOME -src $ADDR -deliver -addr '[::1]:8740' \
  -batch-packets 8 -batch-wait 20ms -count 80 -log send.log
curl -s 'http://[::1]:9740/metrics' | grep -E '^bgw_router_(certificates|certified_total|not_certified_total|emitted_packets_total)'
```

All 80 packets are emitted and counted under `bgw_router_certified_total`.
The same publisher with `-src` set to another address in the /64 has every
batch pass the check and every packet refused
(`bgw_router_not_certified_total`, and
`bgw_router_policy_dropped_packets_total{reason="not_certified"}`). A
certificate that does not verify stops the router at start, and a policy
with a certified rule and no `-cert` is refused:

```sh
kill $ROUTER
$BGW/bgw-router -policy certified.json -headers headers.txt -in /dev/null
```

## The bflow seam

The router's usage tap serves what it forwarded as `gateway-v1` leaves on
loopback, and its `funded` policy rule reads bflow's funded-state feed.
`policy.json`, `headers.txt` and `$PUB` are the ones above.

```sh
$BGW/bgw-router -policy policy.json -headers headers.txt -stamps-log stamps.log -listen '[::1]:8740' \
  -usage-listen 127.0.0.1:9741 -usage-period 1s & ROUTER=$!
sleep 1
$BGW/bgw-pub -chain-home $LABHOME -deliver -addr '[::1]:8740' -batch-packets 8 -batch-wait 20ms -count 400 -log send.log
sleep 2
curl -si 'http://127.0.0.1:9741/v1/usage'
kill $ROUTER
```

The answer carries the headers `Bgw-Usage-Epoch` and `Bgw-Usage-Cursor`
and one JSON line per leaf: here one record, with `"batches":50`,
`"packets":400`, `"bytes":512000`, the publisher's key, the topic, the
destination class `2001:db8::/48` and the policy's SHA-256
([bflow-seam.md](bflow-seam.md#the-usage-tap) has the leaf). A longer run
makes one record per period, each with the period's deltas and the
cumulatives since the router started. `/v1/bflow/usage` serves the same
ring as bflow's tap document.

Now gate the publisher on a funded-state feed. The feed is a file here
(bflow writes one atomically with `-feed-file`, or serves
`GET /v1/funded`); the router polls it and reads each publisher's `state`.
The same run twice, once with the publisher `funded` and once `dropped`:

```sh
cat > funded.json <<EOF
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
  $BGW/bgw-router -policy funded.json -headers headers.txt -stamps-log stamps.log -listen '[::1]:8740' \
    -metrics '[::1]:9740' -funded-feed feed.json -funded-poll 1s & ROUTER=$!
  sleep 1
  $BGW/bgw-pub -chain-home $LABHOME -deliver -addr '[::1]:8740' -batch-packets 8 -batch-wait 20ms -count 400 -log send.log 2>/dev/null
  echo "== feed state $state"
  curl -s 'http://[::1]:9740/metrics' | grep -E '^bgw_router_(emitted_packets_total|policy_dropped_packets_total\{reason="unfunded"\}|funded_publishers)'
  kill $ROUTER; wait $ROUTER
done
```

With the feed `funded`, all 400 packets are emitted and
`bgw_router_funded_publishers{state="funded"}` is 1. With it `dropped`,
none is emitted and all 400 are counted under
`bgw_router_policy_dropped_packets_total{reason="unfunded"}`; those
batches passed the check, so their stamps are used.

The feed's freshness is measured from its own `generated_at`: a file whose
writer stopped goes stale after the credit window, and every publisher it
showed funded or throttled is then throttled; one it dropped stays dropped
(staleness never lifts a stop). The full contract is in [bflow-seam.md](bflow-seam.md).

## A live path: ping and a web page, both ways

Two gateways, one per side, each with a TUN pair: `bgw-pub -tun` reads what
the kernel routes towards the other side, and `bgw-router -emit tun:` writes
what arrives. A ping, or any TCP connection, then crosses as one signed
carrier transaction per packet, each way, and every packet costs a stamp.
Each side has its own home with a sheet (`~/bgw-a`, `~/bgw-b`, made as in
[A home and a sheet](#a-home-and-a-sheet)), and `headers.txt` holds the
blocks of both sheets. Here the two sides are network namespaces and a
veth stands in for the plane (`-deliver`); it needs root for the
namespaces and TUN devices.

```sh
BGW=$PWD/bin; cd "$(mktemp -d)"; chmod 755 .; cp ~/headers.txt .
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
# side NAME ADDRESS PEER_PREFIX PEER_ROUTER HOME: one gateway in its namespace.
side() {
  sudo ip -n "$1" link set lo up
  sudo ip -n "$1" addr add "$2/128" dev lo
  sudo ip -n "$1" tuntap add bgwin mode tun; sudo ip -n "$1" tuntap add bgwout mode tun
  sudo ip -n "$1" link set bgwin up; sudo ip -n "$1" link set bgwout up
  sudo ip -n "$1" route add "$3" dev bgwin
  sudo ip netns exec "$1" $BGW/bgw-router -policy policy.json -headers headers.txt \
    -stamps-log "$1-stamps.log" -listen '[::]:8740' -emit tun:bgwout -trace 2>"$1-router.log" &
  sleep 0.5
  sudo ip netns exec "$1" $BGW/bgw-pub -chain-home "$5" -tun bgwin -deliver -addr "$4" \
    -batch-packets 1 -batch-wait 1ms -trace -log "$1-send.log" 2>"$1-pub.log" &
}
side bgwA 2001:db8:a::1 2001:db8:b::/48 '[2001:db8:ffff::b]:8740' "$HOME/bgw-a"
side bgwB 2001:db8:b::1 2001:db8:a::/48 '[2001:db8:ffff::a]:8740' "$HOME/bgw-b"
sudo ip netns exec bgwB python3 -m http.server -d www --bind 2001:db8:b::1 8080 >/dev/null 2>&1 &
sudo ip netns exec bgwB timeout 6 tcpdump -i vB -w plane.pcap 'tcp port 8740' 2>/dev/null &
sleep 1
sudo ip netns exec bgwA ping -c 3 -I 2001:db8:a::1 2001:db8:b::1
sudo ip netns exec bgwA curl -s 'http://[2001:db8:b::1]:8080/'
```

The ping is answered with a hop limit of 63 and the page comes back.
`-trace` shows each crossing in the two logs: side A's publisher signs a
carrier for the echo request, side B's router checks that txid and emits
the packet, and the reply comes back in a carrier of side B's own. The
kernel's own router solicitation from the new TUN crosses too, and the far
side's policy refuses it: its link-local source is outside `inner_src`.

`bgw-dissect` takes the capture of the stand-in plane apart, layer by
layer: the outer IPv6 and TCP, the BRC-149 delivery and submission
records, the BEEF, the carrier transaction and the stamp it spends, the
batch record, and the inner packets. `-match` picks the record whose inner
packet holds the HTTP request:

```sh
$BGW/bgw-dissect -pcap plane.pcap -topic tm_bgw_lab -match 'GET /'
```

Clean up with:

```sh
sudo ip netns pids bgwA | xargs -r sudo kill; sudo ip netns pids bgwB | xargs -r sudo kill
sudo ip netns del bgwA; sudo ip netns del bgwB
```

## A site gateway

Two sites of one network, one gateway each ([site.md](site.md)). Each
gateway has its own home with a sheet (as above); the owner's home also
holds the network's topic, whose name `bgw-pub chain topic` prints. `KEY_A`
and `KEY_B` are the gateways' identity keys (`bgw-pub chain status`).

`table.json`, with each key in place of its name:

```json
{"sequence": 1, "issued": "2030-01-01T00:00:00Z", "expiry": "2030-02-01T00:00:00Z",
 "grants": [
  {"member": "KEY_A", "prefixes": [{"prefix": "2001:db8:a::/48", "max_length": 64}], "site": "61",
   "role": 1, "evidence": 1, "expiry": "2030-02-01T00:00:00Z", "sequence": 1},
  {"member": "KEY_B", "prefixes": [{"prefix": "2001:db8:b::/48", "max_length": 64}], "site": "62",
   "role": 1, "evidence": 1, "expiry": "2030-02-01T00:00:00Z", "sequence": 1}],
 "routes": [
  {"gateway": "KEY_A", "prefixes": ["2001:db8:a::/64"], "site": "61",
   "locators": [{"address": "[2001:db8:ffff::a]:8750", "priority": 1, "weight": 1, "transport": 1}],
   "expiry": "2030-02-01T00:00:00Z", "sequence": 1},
  {"gateway": "KEY_B", "prefixes": ["2001:db8:b::/64"], "site": "62",
   "locators": [{"address": "[2001:db8:ffff::b]:8750", "priority": 1, "weight": 1, "transport": 1}],
   "expiry": "2030-02-01T00:00:00Z", "sequence": 1}]}
```

```sh
$BGW/bgw-pub chain topic -home $OWNER -n 0 -out topic.proof      # prints NAME
$BGW/bgw-site grants sign -home $OWNER -topic $NAME -in table.json -out network.grants
$BGW/bgw-site grants verify -in network.grants -topic $NAME -topic-proof topic.proof -headers headers.txt
```

Gateway A's configuration, `a.json`, with the site on VLAN 100 of `eth1`:

```json
{"headers": "headers.txt",
 "networks": [{
   "name": "blue", "topic": "NAME", "topic_proof": "topic.proof", "grants": "network.grants",
   "home": "/home/you/.bgw-a", "state": "blue-state",
   "vrf": "vrf-blue", "table": 1100, "device": "bgw-blue", "address": "2001:db8:a::1",
   "attachments": [{"kind": "vlan", "parent": "eth1", "vlan": 100, "addresses": ["2001:db8:a::1/64"]}],
   "link": {"listen": "[2001:db8:ffff::a]:8750"}}]}
```

```sh
$BGW/bgw-site -config a.json -check
sudo $BGW/bgw-site -config a.json -stats 10s
```

A second network on the same gateway is a second entry with its own VRF,
table, device, home, state and attachment; it may use the same prefix.

## The router bench

`bgw-bench` measures the router's per-batch CPU end to end on one host: a
separate publisher process writes pre-signed delivery records over loopback,
and the router checks, applies policy, rewrites and discards. It mints its
sheets on a synthetic chain in process, so it needs no node.

```sh
$BGW/bgw-bench -duration 2s -warmup 1s -runs 1 -cpus 1,2 -shapes 16x1280 -backends default
```

```text
bgw-bench: go1.27.5, GOMAXPROCS max 32, NumCPU 32, record version 2, sheet 256, warmup 1s, duration 2s, runs 1, publisher separate process
built 16x1280: 256 records, 5386298 bytes per cycle, V2 object 20935 B, cold object 34307 B, in 284ms
RESULT run=1 record=2 backend=default shape=16x1280 cores=1 batches_per_s=1638 pkts_per_s=26206 ...
RESULT run=1 record=2 backend=default shape=16x1280 cores=2 batches_per_s=3243 pkts_per_s=51882 ...
  backend    shape  cores  runs  packets/s min  median    max    efficiency
  default  16x1280      1     1          26206   26206  26206             -
  default  16x1280      2     1          51882   51882  51882  0.99 to 0.99
```

The host this ran on was shared and busy, so the figures are an
illustration, not a measurement; the recorded runs are in
[measurements.md](measurements.md) sections 15 to 17.

## The container

The image carries all six commands under `/usr/local/bin`, built pure Go
(`CGO_ENABLED=0`) on a distroless nonroot base, with `LICENSE`, `NOTICE` and
`LICENSE-THIRD-PARTY` under `/usr/share/doc/bgateway/`. It is published
as `ghcr.io/lightwebinc/bgateway:<version>`; `make docker-build` builds the
same image locally as `bgateway:latest`
([configuration.md](configuration.md#the-container-image)).

```sh
make docker-build
make docker-smoke
```

`make docker-smoke` runs `scripts/docker-smoke.sh`: a short `bgw-bench`
run in one container, which mints a sheet, publishes on its stamps and
checks every batch in the router stage, and then each other command's
`-h`. It does not run `bgw-pub` into `bgw-router`: that needs a node,
which the image does not carry. It ends with `docker-smoke: ok`.

The image has no entrypoint, because it carries six commands: name the
command first. Its default command prints the router's usage. The working
directory is the nonroot user's home, so a mounted file there is read by
its bare name (it must be readable by uid 65532, and the record of stamps
used must be writable by it). The router, in a container on the host's
network, fed by a publisher on the host, with the `policy.json` and
`headers.txt` of
[Publisher to router on one host](#publisher-to-router-on-one-host):

```sh
mkdir run && cp policy.json headers.txt run/ && chmod 777 run
docker run -d --rm --name bgw-router --network host \
  -v "$PWD/run:/home/nonroot/run" bgateway:latest \
  bgw-router -policy run/policy.json -headers run/headers.txt -stamps-log run/stamps.log \
  -listen '[::1]:8740' -metrics '[::1]:9740'
sleep 1
$BGW/bgw-pub -chain-home $LABHOME -deliver -addr '[::1]:8740' -batch-packets 8 -batch-wait 20ms -count 400 -log send.log
curl -s 'http://[::1]:9740/metrics' | grep -E '^bgw_router_(records|accepted|emitted_packets)_total'
docker stop bgw-router
```

Use `ghcr.io/lightwebinc/bgateway:<version>` in place of `bgateway:latest`
to run the published image.
