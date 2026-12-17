#!/usr/bin/env python3
"""Unit tests for RFC 8291 aes128gcm Web Push encryption, VAPID ES256 JWT, and OpenSSL Local CA TLS certs."""

import hashlib
import json
import os
import struct
import subprocess
import sys
import tempfile
from pathlib import Path

from ecdsa import NIST256p, SigningKey, VerifyingKey
from ecdsa.util import sigdecode_string

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "web"))
from certs import ensure_certificates
from web_push import (
    aes128gcm_decrypt,
    b64url_decode,
    b64url_encode,
    build_vapid_headers,
    encrypt_aes128gcm,
    generate_vapid_keys,
    hkdf_sha256,
)


def test_vapid_jwt():
    keys = generate_vapid_keys()
    headers = build_vapid_headers(
        "https://fcm.googleapis.com/fcm/send/test-token-123",
        keys["private_key_b64"],
        keys["public_key_b64"],
    )
    auth = headers["Authorization"]
    assert auth.startswith("vapid t=")
    token = auth.split("vapid t=")[1].split(", k=")[0]
    k_pub = auth.split(", k=")[1]
    assert k_pub == keys["public_key_b64"]

    h_b64, c_b64, sig_b64 = token.split(".")
    claims = json.loads(b64url_decode(c_b64))
    assert claims["aud"] == "https://fcm.googleapis.com"
    assert claims["sub"] == "mailto:hub@babysensehub.local"

    pub_bytes = b64url_decode(k_pub)
    assert len(pub_bytes) == 65 and pub_bytes[0] == 4
    vk = VerifyingKey.from_string(pub_bytes[1:], curve=NIST256p)
    raw_sig = b64url_decode(sig_b64)
    assert len(raw_sig) == 64
    assert vk.verify(raw_sig, f"{h_b64}.{c_b64}".encode("ascii"), hashfunc=hashlib.sha256, sigdecode=sigdecode_string)
    print("PASS: VAPID ES256 JWT signature verified!")


def test_rfc8291_roundtrip():
    ua_sk = SigningKey.generate(curve=NIST256p)
    ua_pub_bytes = b"\x04" + ua_sk.get_verifying_key().to_string()
    auth_secret = os.urandom(16)

    plaintext = json.dumps({"title": "Baby Fell Asleep", "body": "Fell asleep after 5m 30s"}).encode("utf-8")
    encrypted = encrypt_aes128gcm(plaintext, b64url_encode(ua_pub_bytes), b64url_encode(auth_secret))

    salt = encrypted[:16]
    rs, idlen = struct.unpack("!IB", encrypted[16:21])
    assert rs == 4096 and idlen == 65
    as_pub_bytes = encrypted[21 : 21 + idlen]
    ciphertext = encrypted[21 + idlen :]

    as_vk = VerifyingKey.from_string(as_pub_bytes[1:], curve=NIST256p)
    shared_pt = as_vk.pubkey.point * ua_sk.privkey.secret_multiplier
    ecdh_secret = int(shared_pt.x()).to_bytes(32, "big")

    ikm = hkdf_sha256(auth_secret, ecdh_secret, b"WebPush: info\x00" + ua_pub_bytes + as_pub_bytes, 32)
    cek = hkdf_sha256(salt, ikm, b"Content-Encoding: aes128gcm\x00", 16)
    nonce = hkdf_sha256(salt, ikm, b"Content-Encoding: nonce\x00", 12)

    decrypted = aes128gcm_decrypt(cek, nonce, ciphertext)
    assert decrypted.endswith(b"\x02")
    assert decrypted[:-1] == plaintext
    print("PASS: RFC 8291 aes128gcm round-trip decrypt verified!")


def test_certs():
    with tempfile.TemporaryDirectory() as tmp:
        ca_path, srv_cert_path, srv_key_path = ensure_certificates(
            cert_dir=Path(tmp),
            hostnames=("babysensehub.local",),
            extra_ips=["192.168.1.50"],
        )
        # Verify chain with openssl verify!
        subprocess.run(["openssl", "verify", "-CAfile", str(ca_path), str(srv_cert_path)], check=True)
        txt = subprocess.check_output(["openssl", "x509", "-in", str(srv_cert_path), "-noout", "-text"], text=True)
        assert "DNS:babysensehub.local" in txt
        assert "IP Address:192.168.1.50" in txt
        print("PASS: OpenSSL Local CA + leaf TLS certificate chain verified!")


if __name__ == "__main__":
    test_vapid_jwt()
    test_rfc8291_roundtrip()
    test_certs()
