# Writes the suite 1 vector that seal_test.go checks. It shares no code with
# the package: Python's cryptography library does the agreement, HMAC and
# AES-GCM. Run: python3 -I internal/seal/testdata/vector.py
import hashlib, hmac, struct
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives import serialization as s
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

def priv(b): return ec.derive_private_key(int.from_bytes(bytes([b]) * 32, 'big'), ec.SECP256K1())
def pub(k): return k.public_key().public_bytes(s.Encoding.X962, s.PublicFormat.CompressedPoint)

e, r, S, R = priv(0x11), priv(0x22), priv(0x51), priv(0x52)  # one-time keys, then identities
N = hashlib.sha256(b"tm_lab_net").digest()
x = e.exchange(ec.ECDH(), r.public_key())
prk = hmac.new(b"ip gateway seal v1", x, hashlib.sha256).digest()           # HKDF-Extract
info = bytes([1]) + pub(e) + pub(r) + pub(S) + pub(R) + N
key = hmac.new(prk, info + b"\x01", hashlib.sha256).digest()              # HKDF-Expand, one block
ref = pub(e) + hashlib.sha256(pub(r)).digest()[:16]
aad = b"gwr\x02" + pub(S) + N + bytes([1, 1]) + ref
ct = AESGCM(key).encrypt(b"\x00" * 4 + struct.pack(">Q", 7), b"\x81\x41\x45\x00\x00", aad)
print("key", key.hex())
print("ref", ref.hex())
print("ct ", ct.hex())
