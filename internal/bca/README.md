# internal/bca: Bitcoin-Certified Addresses

A router that strips a carrier and emits its inner IPv6 packets needs to know
whether an inner source address belongs to the publisher that signed the
batch. This package answers that with Bitcoin-Certified Addresses (BCA), the
construction of Ducroux, "IPv6 Bitcoin-Certified Addresses" (IEEE FNWF 2023,
arXiv 2311.15842), which adapts Cryptographically Generated Addresses (RFC
3972) so the cost of forging an address is the cost of mining a block rather
than of grinding a hash. Design reference: `docs/apps/bgateway/design.md`
section 4 in 1bsv-ops, ruling G3.

## Construction

Parameters of one address (`Cert`):

| Field | Size | Source |
| --- | --- | --- |
| modifier | 16 bytes | one of the publisher's committed random modifiers |
| public key | 33 bytes | the publisher's compressed identity key |
| transaction | raw | the registering transaction (here the funding tree) |
| block header | 80 bytes | the header of the block that mined it |
| subnet prefix | 8 bytes | the /64 the address lives in |
| collision count | 1 byte | 0, 1 or 2 |
| transaction proof | BUMP | the transaction's Merkle path in the block |
| modifier proof | path | the modifier's path in the committed modifier tree |

**Registration.** The funding tree's registration output (built by
`internal/carrier`) carries SHA-256 of the compressed identity key, the root
of a Merkle tree over up to Nmax = 32 random 128-bit modifiers, and the subnet
prefix. `GenerateModifiers` draws the modifiers and `ModifierTree.Registration`
fills `carrier.TreeParams.Registration`.

**Generation** (`Generate`, `Publisher`):

1. Hash1 = the leftmost 64 bits of SHA-256(modifier || header || prefix ||
   collision count || transaction).
2. sec = floor(log2(difficulty) / 16), clamped to 0..7, where difficulty is
   target(0x1d00ffff) / target(nBits), expanded the Bitcoin way. It is
   computed exactly in integers (the largest k with target1 >= target *
   2^(16k)), so a difficulty of exactly 2^16 gives sec 1 with no floating
   point rounding. A difficulty below 1 (regtest bits) gives sec 0.
3. The interface identifier is Hash1 with sec written into its three leftmost
   bits and bits 6 and 7 (u and g, numbered from the most significant bit as
   bit 0, per RFC 4291 and RFC 3972) cleared.
4. The address is prefix || IID.

Duplicate address detection is not performed here. When a caller learns of a
collision, `Publisher.Collision` (or `NextCollision` on a `Cert`) moves to the
next collision count; after the third collision it refuses, as RFC 3972
section 4 does. `Publisher.NextAddress` rotates to the next committed
modifier with the count back at 0; after the last modifier it refuses with
`ErrExhausted`, and a new registering transaction is needed.

**Verification** (`Verify`), in order, each refusal a distinct error:

1. collision count in 0..2 (`ErrCollisionCount`);
2. the address is IPv6 and its /64 is the cert's prefix (`ErrPrefix`);
3. SHA-256(public key) equals the identity hash in the transaction's one
   registration output (`ErrKey`), and that output registers the same prefix
   (`ErrPrefix`); no registration output, or two, is `ErrRegistration`;
4. the header is 80 bytes (`ErrHeader`);
5. the transaction proof takes the txid to the header's Merkle root, with a
   height of at most log2(Mmax) = 28 for Mmax = 2^28 (`ErrTxProof`); when
   `Params.Chain` is set, the header must be byte for byte the chain's
   header at the proof's height (`ErrChain`);
6. the modifier proof takes the modifier to the registered modifier root,
   with a height of at most log2(Nmax) = 5 (`ErrModifierProof`);
7. the proof-of-work rule of `Params`, with sec read from the address
   (`ErrWork`);
8. Hash1 recomputed equals the address's IID ignoring the sec, u and g bits
   (`ErrMismatch`).

Two checks go beyond the list in the design: the registered prefix must equal
the certified prefix (the registration names it, so an address under a
different /64 is refused), and the optional chain check.

**The header is an input, so it must be bound.** Hash1 covers the header, and
the paper's checks bind only its Merkle root (through the transaction proof)
and its work. Without `Params.Chain`, anyone who re-grinds a header over the
real root (another timestamp, nonce, version or previous hash) gets a new
certified address for the same modifier and collision count, at the cost of
the work rule alone, with no new registering transaction; the 32-modifier
rotation limit then bounds nothing. `Params.Chain` is a `HeaderSource`
(`Header(height)`, which `internal/lab`'s `HeaderStore` serves) and binds the
header itself, not just its root.

## Proof of work: Mainnet and Lab

Under `Mainnet` (the paper's rule), the header hash, read as the proof-of-work
number, must have at least 16*(sec+2) leading zero bits. At sec 0 that is 32
bits. Bitcoin's genesis block (difficulty 1, 43 leading zero bits) passes at
sec 0 and fails at sec 1 (48 bits); the tests hold that.

**The lab relaxation.** A lab chain (`internal/lab`) mines headers with regtest
bits and grinds only a few zero bits, so every lab address would fail the
paper's rule. `Lab(n)` replaces 16*(sec+2) with a configured minimum `n`
(1 to 256); sec is still read from the address but no longer changes the
requirement. An address certified under `Lab` proves the construction and the
plumbing, not the cost of spoofing: forging one costs grinding `n` bits,
which is nothing. Under `Lab` a router should set `Params.Chain`, so the
header must be the one its chain holds at the proof's height; that is what
makes each address cost a mined registering transaction. Nothing outside
tests and lab tools should construct `Lab` params.

**Mainnet on a lab chain.** `lab.Chain.MineTarget` mines a block whose
header carries real nBits and meets their target, ground on every core. At
difficulty 1 (`0x1d00ffff`, sec 0, 32 zero bits, about 2^32 hashes) that takes
seconds to minutes on one host, and `cmd/bgw-bca-mainnet` shows an address
under such a header VERIFIED by `Mainnet` and the same address under a lab
header refused (`docs/measurements.md` section 12).

## Modifier tree hashing (our choice)

The paper does not specify how the modifier tree is hashed. This package uses
RFC 6962 (Certificate Transparency) domain separation: leaf = SHA-256(0x00 ||
modifier), node = SHA-256(0x01 || left || right), and a tree over n leaves
splits at the largest power of two below n. Proofs are RFC 6962 audit paths
carried with the leaf index and tree size, verified by the RFC 9162 section
2.1.3.2 algorithm. Domain separation stops a leaf being presented as an inner
node, and the shape needs no padding when n is not a power of two.

## The router's CertChecker

`CertChecker.Check(ctx, publisher, src, cert)` answers whether an inner source
address is certified for the publisher named by the batch record, given the
BCA parameters from its flow descriptor. The cert must name the publisher's
own key. The router checks every inner packet (design section 4) and a batch
carries up to 256, so the checker is built so a publisher's own traffic
cannot be turned into router CPU:

- **Certified addresses** are cached by (publisher, prefix, IID with sec, u
  and g cleared), with the set of sec values the header's work allows. Every
  variant `Verify` would accept (the 4 u and g settings times every sec the
  header's work meets, so all 32 under `Lab`) is answered by one map lookup,
  and alternating the u or g bit does not thrash the cache.
- **Verified certs** are cached by (publisher, the SHA-256 digest whose
  leftmost 64 bits are Hash1). That digest commits to the modifier, header,
  prefix, collision count and transaction, and the cert's validity depends on
  nothing else (the proofs only witness it), so a cache miss with a known
  cert costs one SHA-256 pass and no parsing or proof checks.
- **Cold checks are rate limited per publisher.** Any check that would hash
  (a miss on the address cache) first takes a token from the publisher's
  bucket (default burst 8, refill 2 per second); with none left it is
  refused with `ErrRateLimited` before any hashing. Cheap refusals (collision
  count, prefix, header length, transaction bound) take no token. A
  legitimate publisher needs one cold check per new address, so a spoofing
  publisher throttles only itself, and its cached addresses keep passing.

Refusals are not cached: the limiter bounds their cost, and a publisher that
fixes its descriptor is not held to an old refusal. The limiter's state is
bounded (4096 publishers, oldest out first); an evicted publisher starts with
a full bucket, so many identities buy many bursts, but each identity needs a
mined funding tree and a carrier whose signature and SPV the router checked
before calling `Check`. Both caches are bounded (oldest entry out first) and
never expire on their own; `Reset` after a reorganisation that may orphan a
registering transaction. `Stats` counts cached answers, cert-cache hits,
full verifications and limited refusals.

Measured on the development host (Xeon E5-2699 v3, no SHA extensions, turbo
disabled at 2.3 GHz, shared with other tenants; Go 1.27.1), under the lab
work rule with the chain check on (every row but `CheckCached` sets
`Params.Chain`). The figures are the medians of 5 runs from the router-change
re-run's `bca` stage: `bench/results/router/bca.txt` (tracked; recorded by
`bench/run.sh` with `OUT=bench/out/router STAGES=bca`, `-benchtime 2s -count 5 -tags bdk`,
2026-09-28 20:31 to 20:34 UTC, load average 33.1 to 37.3). Transaction
sizes are the benchmarks' bytes per operation.

| Case | Benchmark | Median | Allocations |
| --- | --- | --- | --- |
| cold verification, tree of 16 outputs (about 1.1 KB) | `VerifyColdM16` | 124 us | 53 |
| cold verification, tree of 256 outputs (about 12.9 KB) | `BCAVerifyColdM256` | 287 us | 53 |
| cold verification, tree of 1024 outputs (about 50 KB) | `VerifyColdM1024` | 762 us | 53 |
| cold verification, tree of 65536 outputs (about 3.2 MB) | `VerifyColdM65536` | 36.8 ms | 53 |
| cold verification, 8 MiB transaction (the bound) | `VerifyColdMaxTx` | 90.3 ms | 53 |
| first check of an address, fresh checker, 256 outputs | `BCACheckerCold` | 442 us | 55 |
| address-cache miss under a known cert, 256 outputs (Hash1 only) | `BCACheckerCertHit` | 56.8 us | none |
| refusal under a known cert, 3.2 MB tree (Hash1 only) | `CheckMissM65536` | 15.0 ms | 4 |
| refusal under a known cert, 8 MiB transaction | `CheckMissMaxTx` | 42.6 ms | 4 |
| refusal by the limiter, 8 MiB transaction | `CheckLimited` | 333 ns | none |
| cached check | `CheckCached` / `BCACheckerCached` | 126 ns / 126 ns | none |

Cold cost is the transaction walk, the txid and Hash1 over the whole
transaction plus a 20-level transaction proof; at small M about a third of it
is decompressing the flow key in the registration output (the strict
`carrier.DecodeRegistration` parses it though the check does not use it).
With the default burst, the most a spoofing publisher can cost the router is
8 hash passes at once and 2 per second after that: at the 8 MiB bound, about
0.34 s at once and 85 ms per second (8 and 2 times `CheckMissMaxTx`).

## Parse guards

The registering transaction arrives from a publisher's descriptor. It is
walked by this package's own reader, which bounds the whole transaction at
8 MiB and every declared count and length against the bytes present before
sizing anything, refuses zero inputs (and so the extended format), and
requires the transaction to end exactly at its locktime. The transaction
proof is bounded (height 28, 1024 elements, every offset within its level's
range, no empty element) before go-sdk's `ComputeRoot` runs, and that call
sits under a recover as a second layer. The modifier proof is bounded to
size 32 and height 5 before hashing.

## Patent note

The construction is patented by nChain as WO2024115335A1 (and, should a
signature ever be folded into the address hash, WO2024217790A1 and
WO2024217791A1). The owner has ruled to adopt it in the prototype (ruling G3)
under the owner position of 2026-09-24: compatible, because we build on BSV.
This package cites the paper and implements the mechanism from its
description; it copies no code.
