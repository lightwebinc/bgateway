# Writes the hop carrier vectors (payload type 5, record/hop.go) that
# hop_test.go and seal's hop_test.go check, as testdata/hop.txt. It shares no
# code with the packages: the body is laid out here byte by byte, Python's
# cryptography library does the agreement and AES-GCM, hmac and hashlib the
# rest, and the whole record is CBOR written by hand.
# Run: python3 -I internal/record/testdata/hop.py > internal/record/testdata/hop.txt
import hashlib, hmac, struct
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives import serialization as s
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

def priv(b): return ec.derive_private_key(int.from_bytes(bytes([b]) * 32, 'big'), ec.SECP256K1())
def pub(k): return k.public_key().public_bytes(s.Encoding.X962, s.PublicFormat.CompressedPoint)
def nonce(q): return b"\x00" * 4 + struct.pack(">Q", q)

def head(major, n):                                                   # a CBOR head, shortest form
    if n < 24: return bytes([major << 5 | n])
    if n < 256: return bytes([major << 5 | 24, n])
    if n < 65536: return bytes([major << 5 | 25]) + struct.pack(">H", n)
    return bytes([major << 5 | 26]) + struct.pack(">I", n)
def bstr(b): return head(2, len(b)) + b

# version, hop limit, origin, destination, previous, stream, kind, object
def hop(ver, limit, origin, dest, prev, stream, kind, obj):
    return bytes([ver, limit]) + origin + dest + prev + struct.pack(">Q", stream) + bytes([kind]) + obj

A, B, T = pub(priv(0x41)), pub(priv(0x42)), pub(priv(0x43))           # origin, destination, a station
stream = 0x0102030405060708
carrier = bytes(range(1, 41))                                         # stands for a carrier: opaque here
txid = bytes(range(0xa0, 0xc0))
first = hop(1, 4, A, B, A, stream, 2, carrier)                        # A's own hop carrier: previous is A
second = hop(1, 3, A, B, T, stream, 2, carrier)                       # a station's, one hop on: previous names who sent it to the station
ask = hop(1, 1, B, A, T, stream, 3, txid)                             # B asks A for a sheet, through T

# The hop carrier T sends B, sealed under suite 1 on the hop link T to B:
# the one-time keys e (T's) and r (B's offer's), identities T and B, the
# transit topic's TopicID as the network.
e, r = priv(0x11), priv(0x22)
St, Rb = priv(0x43), priv(0x42)
N = hashlib.sha256(b"tm_lab_transit").digest()
x = e.exchange(ec.ECDH(), r.public_key())
prk = hmac.new(b"ip gateway seal v1", x, hashlib.sha256).digest()      # HKDF-Extract
key = hmac.new(prk, bytes([1]) + pub(e) + pub(r) + pub(St) + pub(Rb) + N + b"\x01", hashlib.sha256).digest()
ref = pub(e) + hashlib.sha256(pub(r)).digest()[:16]
seq = 9
aad = b"gwr\x02" + pub(St) + N + bytes([5, 1]) + ref
sealed = AESGCM(key).encrypt(nonce(seq), second, aad)
f = [bstr(b"gwr\x02"), bstr(pub(St)), bstr(N), head(0, seq), bstr(bytes(16)), head(0, 5), head(0, 1), bstr(ref), bstr(sealed), head(0, 1)]
rec = head(5, 10) + b"".join(head(0, i) + v for i, v in enumerate(f))

# Bodies a reader refuses, each one change from first.
bad = {
    "bad_version": hop(2, 4, A, B, A, stream, 2, carrier),
    "bad_limit": hop(1, 0, A, B, A, stream, 2, carrier),
    "bad_stream": hop(1, 4, A, B, A, 0, 2, carrier),
    "bad_same": hop(1, 4, A, A, A, stream, 2, carrier),
    "bad_kind": hop(1, 4, A, B, A, stream, 4, carrier),
    "bad_ask": hop(1, 1, B, A, T, stream, 3, txid[:31]),
    "bad_empty": hop(1, 4, A, B, A, stream, 2, b""),
    "bad_key": hop(1, 4, b"\x04" + A[1:], B, A, stream, 2, carrier),
    "bad_previous": hop(1, 4, A, B, b"\x02" + b"\x00" * 32, stream, 2, carrier),
}
for name, v in [("origin", A), ("destination", B), ("station", T), ("carrier", carrier), ("txid", txid),
                ("first", first), ("second", second), ("ask", ask), ("network", N), ("ref", ref), ("sealed", sealed),
                ("record", rec)] + sorted(bad.items()):
    print(name, v.hex())
