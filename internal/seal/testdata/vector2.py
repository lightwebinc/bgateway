# Writes the suite 2 vectors (docs/topic-sealing.md, section 10) that
# topic_test.go checks, as testdata/suite2.txt. It shares no code with the
# package: Python's cryptography library does the agreement and AES-GCM,
# hmac and hashlib the rest, and the two whole records are CBOR written here
# by hand. Run: python3 -I internal/seal/testdata/vector2.py > internal/seal/testdata/suite2.txt
import hashlib, hmac, struct
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives import serialization as s
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

def priv(b): return ec.derive_private_key(int.from_bytes(bytes([b]) * 32, 'big'), ec.SECP256K1())
def pub(k): return k.public_key().public_bytes(s.Encoding.X962, s.PublicFormat.CompressedPoint)
def expand(prk, info): return hmac.new(prk, info + b"\x01", hashlib.sha256).digest()   # HKDF-Expand, one block
def nonce(q): return b"\x00" * 4 + struct.pack(">Q", q)

def head(major, n):                                                                    # a CBOR head, shortest form
    if n < 24: return bytes([major << 5 | n])
    if n < 256: return bytes([major << 5 | 24, n])
    if n < 65536: return bytes([major << 5 | 25]) + struct.pack(">H", n)
    return bytes([major << 5 | 26]) + struct.pack(">I", n)
def bstr(b): return head(2, len(b)) + b
def record(seq, typ, suite, ref, body):                                                # keys 0 to 9, in order
    f = [bstr(b"gwr\x02"), bstr(pub(S)), bstr(N), head(0, seq), bstr(bytes(16)), head(0, typ), head(0, suite), bstr(ref), bstr(body), head(0, 1)]
    return head(5, 10) + b"".join(head(0, i) + v for i, v in enumerate(f))

e, r, S, R = priv(0x11), priv(0x22), priv(0x51), priv(0x52)  # the link's one-time keys (sender's, receiver's), then identities
N = hashlib.sha256(b"tm_lab_net").digest()
run = bytes(range(0xc0, 0xd0))
h1 = bytes.fromhex("71a438c248b47899979f707a93cb1da87382fa72556cc3c6b6b4ad6e63597ae1")
h2 = bytes.fromhex("b99f67e132f1eb4fc384af0a208719c3dbb713bf4e606e0fed14fb4c638b5b8d")
def ctx(p): return b"\x02" + pub(S) + N + run + struct.pack(">I", p)
k1 = expand(h1, b"ip gateway topic seal v1" + ctx(1))
k2 = expand(h2, b"ip gateway topic seal v1" + ctx(2))
ref1 = run + struct.pack(">I", 1)
aad = b"gwr\x02" + pub(S) + N + bytes([1, 2]) + ref1
plain = b"\x81\x41\x45\x00\x00"
long_seq = 0x0102030405060708
ct7 = AESGCM(k1).encrypt(nonce(7), plain, aad)
ctl = AESGCM(k1).encrypt(nonce(long_seq), plain, aad)
hand = b"\x01" + run + struct.pack(">I", 2) + h2 + struct.pack(">I", 1798765432)
# The handover rides a link under suite 1, as vector.py builds it.
x = e.exchange(ec.ECDH(), r.public_key())
prk = hmac.new(b"ip gateway seal v1", x, hashlib.sha256).digest()                        # HKDF-Extract
key1 = expand(prk, bytes([1]) + pub(e) + pub(r) + pub(S) + pub(R) + N)
ref_link = pub(e) + hashlib.sha256(pub(r)).digest()[:16]
aad_link = b"gwr\x02" + pub(S) + N + bytes([3, 1]) + ref_link
hct = AESGCM(key1).encrypt(nonce(8), hand, aad_link)
for name, v in [("publisher", pub(S)), ("network", N), ("run", run), ("h1", h1), ("h2", h2), ("plain", plain),
                ("k1", k1), ("k2", k2), ("ref1", ref1), ("nonce7", nonce(7)), ("nonce_long", nonce(long_seq)), ("aad", aad),
                ("sealed7", ct7), ("sealed_long", ctl), ("handover", hand), ("link_key", key1), ("link_ref", ref_link),
                ("handover_sealed8", hct), ("record_v8", record(7, 1, 2, ref1, ct7)), ("record_v9", record(8, 3, 1, ref_link, hct))]:
    print(name, v.hex())
