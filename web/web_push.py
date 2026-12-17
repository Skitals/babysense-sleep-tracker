#!/usr/bin/env python3
"""Pure-Python + OpenSSL libcrypto Web Push sender (RFC 8292 VAPID +
RFC 8291 aes128gcm) with SQLite subscription persistence.

Uses only stdlib (hmac, hashlib, ctypes, sqlite3) + globally installed ecdsa
and aiohttp + system OpenSSL libcrypto (EVP_aes_128_gcm).
"""

import asyncio
import base64
import ctypes
import ctypes.util
import hashlib
import hmac
import json
import os
import sqlite3
import struct
import time
from pathlib import Path
from typing import Optional
from urllib.parse import urlparse

import aiohttp
from ecdsa import NIST256p, SigningKey, VerifyingKey
from ecdsa.util import sigencode_string

VAPID_SUBJECT = "mailto:hub@babysensehub.local"

EVP_CTRL_GCM_SET_IVLEN = 0x9
EVP_CTRL_GCM_GET_TAG = 0x10
EVP_CTRL_GCM_SET_TAG = 0x11

_libcrypto = None


def _get_libcrypto():
    global _libcrypto
    if _libcrypto is not None:
        return _libcrypto
    candidates = [
        "/usr/lib/arm-linux-gnueabihf/libcrypto.so.1.1",
        "libcrypto.so.1.1",
        "libcrypto.so.3",
        "libcrypto.so",
        ctypes.util.find_library("crypto"),
    ]
    lib = None
    for cand in candidates:
        if not cand:
            continue
        try:
            lib = ctypes.CDLL(cand)
            break
        except OSError:
            continue
    if lib is None:
        raise RuntimeError("Could not load OpenSSL libcrypto")

    c_void_p = ctypes.c_void_p
    c_int = ctypes.c_int
    c_char_p = ctypes.c_char_p

    lib.EVP_CIPHER_CTX_new.restype = c_void_p
    lib.EVP_CIPHER_CTX_new.argtypes = []
    lib.EVP_CIPHER_CTX_free.restype = None
    lib.EVP_CIPHER_CTX_free.argtypes = [c_void_p]
    lib.EVP_aes_128_gcm.restype = c_void_p
    lib.EVP_aes_128_gcm.argtypes = []

    lib.EVP_EncryptInit_ex.restype = c_int
    lib.EVP_EncryptInit_ex.argtypes = [c_void_p, c_void_p, c_void_p, c_char_p, c_char_p]
    lib.EVP_EncryptUpdate.restype = c_int
    lib.EVP_EncryptUpdate.argtypes = [c_void_p, c_char_p, ctypes.POINTER(c_int), c_char_p, c_int]
    lib.EVP_EncryptFinal_ex.restype = c_int
    lib.EVP_EncryptFinal_ex.argtypes = [c_void_p, c_char_p, ctypes.POINTER(c_int)]

    lib.EVP_DecryptInit_ex.restype = c_int
    lib.EVP_DecryptInit_ex.argtypes = [c_void_p, c_void_p, c_void_p, c_char_p, c_char_p]
    lib.EVP_DecryptUpdate.restype = c_int
    lib.EVP_DecryptUpdate.argtypes = [c_void_p, c_char_p, ctypes.POINTER(c_int), c_char_p, c_int]
    lib.EVP_DecryptFinal_ex.restype = c_int
    lib.EVP_DecryptFinal_ex.argtypes = [c_void_p, c_char_p, ctypes.POINTER(c_int)]

    lib.EVP_CIPHER_CTX_ctrl.restype = c_int
    lib.EVP_CIPHER_CTX_ctrl.argtypes = [c_void_p, c_int, c_int, c_void_p]

    _libcrypto = lib
    return lib


def aes128gcm_encrypt(key: bytes, nonce: bytes, plaintext: bytes) -> bytes:
    """Encrypt plaintext with AES-128-GCM and return ciphertext || 16-byte tag."""
    lib = _get_libcrypto()
    ctx = lib.EVP_CIPHER_CTX_new()
    if not ctx:
        raise RuntimeError("EVP_CIPHER_CTX_new failed")
    try:
        if lib.EVP_EncryptInit_ex(ctx, lib.EVP_aes_128_gcm(), None, None, None) != 1:
            raise RuntimeError("EVP_EncryptInit_ex(cipher) failed")
        if lib.EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_SET_IVLEN, len(nonce), None) != 1:
            raise RuntimeError("EVP_CTRL_GCM_SET_IVLEN failed")
        if lib.EVP_EncryptInit_ex(ctx, None, None, key, nonce) != 1:
            raise RuntimeError("EVP_EncryptInit_ex(key/iv) failed")

        out_buf = ctypes.create_string_buffer(len(plaintext) + 16)
        out_len = ctypes.c_int(0)
        if lib.EVP_EncryptUpdate(ctx, out_buf, ctypes.byref(out_len), plaintext, len(plaintext)) != 1:
            raise RuntimeError("EVP_EncryptUpdate failed")
        total = out_len.value

        fin_buf = ctypes.create_string_buffer(16)
        fin_len = ctypes.c_int(0)
        if lib.EVP_EncryptFinal_ex(ctx, fin_buf, ctypes.byref(fin_len)) != 1:
            raise RuntimeError("EVP_EncryptFinal_ex failed")

        tag_buf = ctypes.create_string_buffer(16)
        if lib.EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_GET_TAG, 16, tag_buf) != 1:
            raise RuntimeError("EVP_CTRL_GCM_GET_TAG failed")

        return out_buf.raw[:total] + fin_buf.raw[:fin_len.value] + tag_buf.raw
    finally:
        lib.EVP_CIPHER_CTX_free(ctx)


def aes128gcm_decrypt(key: bytes, nonce: bytes, ciphertext_and_tag: bytes) -> bytes:
    """Decrypt AES-128-GCM ciphertext || 16-byte tag (used for verification/tests)."""
    if len(ciphertext_and_tag) < 16:
        raise ValueError("Ciphertext too short")
    ct, tag = ciphertext_and_tag[:-16], ciphertext_and_tag[-16:]
    lib = _get_libcrypto()
    ctx = lib.EVP_CIPHER_CTX_new()
    if not ctx:
        raise RuntimeError("EVP_CIPHER_CTX_new failed")
    try:
        if lib.EVP_DecryptInit_ex(ctx, lib.EVP_aes_128_gcm(), None, None, None) != 1:
            raise RuntimeError("EVP_DecryptInit_ex(cipher) failed")
        if lib.EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_SET_IVLEN, len(nonce), None) != 1:
            raise RuntimeError("EVP_CTRL_GCM_SET_IVLEN failed")
        if lib.EVP_DecryptInit_ex(ctx, None, None, key, nonce) != 1:
            raise RuntimeError("EVP_DecryptInit_ex(key/iv) failed")

        out_buf = ctypes.create_string_buffer(len(ct) + 16)
        out_len = ctypes.c_int(0)
        if lib.EVP_DecryptUpdate(ctx, out_buf, ctypes.byref(out_len), ct, len(ct)) != 1:
            raise RuntimeError("EVP_DecryptUpdate failed")
        total = out_len.value

        tag_buf = ctypes.create_string_buffer(tag, 16)
        if lib.EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_SET_TAG, 16, tag_buf) != 1:
            raise RuntimeError("EVP_CTRL_GCM_SET_TAG failed")

        fin_buf = ctypes.create_string_buffer(16)
        fin_len = ctypes.c_int(0)
        if lib.EVP_DecryptFinal_ex(ctx, fin_buf, ctypes.byref(fin_len)) != 1:
            raise ValueError("AES-GCM authentication tag verification failed")

        return out_buf.raw[:total] + fin_buf.raw[:fin_len.value]
    finally:
        lib.EVP_CIPHER_CTX_free(ctx)


def hkdf_sha256(salt: bytes, ikm: bytes, info: bytes, length: int) -> bytes:
    """RFC 5869 HKDF-SHA256 (single-block, length <= 32)."""
    prk = hmac.new(salt, ikm, hashlib.sha256).digest()
    okm = hmac.new(prk, info + b"\x01", hashlib.sha256).digest()
    return okm[:length]


def b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def b64url_decode(text: str) -> bytes:
    pad = "=" * (-len(text) % 4)
    return base64.urlsafe_b64decode(text + pad)


def generate_vapid_keys() -> dict:
    sk = SigningKey.generate(curve=NIST256p)
    priv_raw = sk.to_string()
    pub_raw = b"\x04" + sk.get_verifying_key().to_string()
    return {
        "private_key_b64": b64url_encode(priv_raw),
        "public_key_b64": b64url_encode(pub_raw),
    }


def build_vapid_headers(endpoint: str, priv_b64: str, pub_b64: str, subject: str = VAPID_SUBJECT, ttl: int = 300) -> dict:
    parsed = urlparse(endpoint)
    aud = f"{parsed.scheme}://{parsed.netloc}"
    header = {"typ": "JWT", "alg": "ES256"}
    claims = {
        "aud": aud,
        "exp": int(time.time()) + 12 * 3600,
        "sub": subject,
    }
    signing_input = (
        f"{b64url_encode(json.dumps(header, separators=(',', ':')).encode())}."
        f"{b64url_encode(json.dumps(claims, separators=(',', ':')).encode())}"
    ).encode("ascii")

    sk = SigningKey.from_string(b64url_decode(priv_b64), curve=NIST256p)
    raw_sig = sk.sign_deterministic(signing_input, hashfunc=hashlib.sha256, sigencode=sigencode_string)
    jwt_token = f"{signing_input.decode('ascii')}.{b64url_encode(raw_sig)}"

    return {
        "Authorization": f"vapid t={jwt_token}, k={pub_b64}",
        "TTL": str(ttl),
        "Urgency": "high",
    }


def encrypt_aes128gcm(payload_bytes: bytes, ua_p256dh_b64: str, auth_secret_b64: str) -> bytes:
    """Encrypt Web Push payload per RFC 8291 + RFC 8188 (aes128gcm)."""
    ua_pub_bytes = b64url_decode(ua_p256dh_b64)
    if len(ua_pub_bytes) != 65 or ua_pub_bytes[0] != 4:
        raise ValueError("Invalid client p256dh uncompressed public key")
    auth_secret = b64url_decode(auth_secret_b64)

    ua_vk = VerifyingKey.from_string(ua_pub_bytes[1:], curve=NIST256p)
    as_sk = SigningKey.generate(curve=NIST256p)
    as_pub_bytes = b"\x04" + as_sk.get_verifying_key().to_string()
    salt = os.urandom(16)

    # ECDH shared secret (32-byte big-endian X coordinate)
    shared_pt = ua_vk.pubkey.point * as_sk.privkey.secret_multiplier
    ecdh_secret = int(shared_pt.x()).to_bytes(32, "big")

    # RFC 8291 Section 3.3
    key_info = b"WebPush: info\x00" + ua_pub_bytes + as_pub_bytes
    ikm = hkdf_sha256(auth_secret, ecdh_secret, key_info, 32)
    cek = hkdf_sha256(salt, ikm, b"Content-Encoding: aes128gcm\x00", 16)
    nonce = hkdf_sha256(salt, ikm, b"Content-Encoding: nonce\x00", 12)

    padded = payload_bytes + b"\x02"
    ciphertext = aes128gcm_encrypt(cek, nonce, padded)

    header = salt + struct.pack("!IB", 4096, len(as_pub_bytes)) + as_pub_bytes
    return header + ciphertext


class PushManager:
    """Manages VAPID keys, SQLite push subscriptions, and async delivery."""

    def __init__(self, db_path: Path):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()
        self.vapid = self._ensure_vapid_keys()

    def _init_schema(self):
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS push_config (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS push_subscriptions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                endpoint TEXT UNIQUE NOT NULL,
                p256dh TEXT NOT NULL,
                auth TEXT NOT NULL,
                user_agent TEXT DEFAULT '',
                notify_asleep INTEGER DEFAULT 1,
                notify_awake INTEGER DEFAULT 1,
                notify_summary INTEGER DEFAULT 1,
                notify_alarm INTEGER DEFAULT 1,
                created_at REAL NOT NULL,
                last_success_at REAL,
                last_error TEXT
            );
            """
        )
        self.conn.commit()

    def _ensure_vapid_keys(self) -> dict:
        row = self.conn.execute("SELECT value FROM push_config WHERE key = 'vapid'").fetchone()
        if row:
            try:
                return json.loads(row["value"])
            except Exception:
                pass
        keys = generate_vapid_keys()
        self.conn.execute(
            "INSERT OR REPLACE INTO push_config (key, value) VALUES ('vapid', ?)",
            (json.dumps(keys),),
        )
        self.conn.commit()
        return keys

    @property
    def public_key(self) -> str:
        return self.vapid["public_key_b64"]

    def subscribe(self, sub: dict, user_agent: str = "", prefs: Optional[dict] = None) -> dict:
        endpoint = sub.get("endpoint")
        keys = sub.get("keys") or {}
        p256dh = keys.get("p256dh")
        auth = keys.get("auth")
        if not endpoint or not p256dh or not auth:
            raise ValueError("Invalid PushSubscription: missing endpoint, p256dh, or auth")

        prefs = prefs or {}
        n_asleep = 1 if prefs.get("notify_asleep", True) else 0
        n_awake = 1 if prefs.get("notify_awake", True) else 0
        n_summary = 1 if prefs.get("notify_summary", True) else 0
        n_alarm = 1 if prefs.get("notify_alarm", True) else 0

        self.conn.execute(
            """
            INSERT OR REPLACE INTO push_subscriptions
                (id, endpoint, p256dh, auth, user_agent, notify_asleep, notify_awake, notify_summary, notify_alarm, created_at, last_error)
            VALUES (
                (SELECT id FROM push_subscriptions WHERE endpoint = ?),
                ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL
            )
            """,
            (endpoint, endpoint, p256dh, auth, user_agent[:180], n_asleep, n_awake, n_summary, n_alarm, time.time()),
        )
        self.conn.commit()
        return self.get_status(endpoint)

    def update_prefs(self, endpoint: str, prefs: dict) -> bool:
        cur = self.conn.execute(
            """
            UPDATE push_subscriptions SET
                notify_asleep = ?,
                notify_awake = ?,
                notify_summary = ?,
                notify_alarm = ?
            WHERE endpoint = ?
            """,
            (
                1 if prefs.get("notify_asleep", True) else 0,
                1 if prefs.get("notify_awake", True) else 0,
                1 if prefs.get("notify_summary", True) else 0,
                1 if prefs.get("notify_alarm", True) else 0,
                endpoint,
            ),
        )
        self.conn.commit()
        return cur.rowcount > 0

    def update_all_prefs(self, prefs: dict) -> int:
        cur = self.conn.execute(
            """
            UPDATE push_subscriptions SET
                notify_asleep = ?,
                notify_awake = ?,
                notify_summary = ?,
                notify_alarm = ?
            """,
            (
                1 if prefs.get("notify_asleep", True) else 0,
                1 if prefs.get("notify_awake", True) else 0,
                1 if prefs.get("notify_summary", True) else 0,
                1 if prefs.get("notify_alarm", True) else 0,
            ),
        )
        self.conn.commit()
        return cur.rowcount

    def unsubscribe(self, endpoint: str) -> bool:
        cur = self.conn.execute("DELETE FROM push_subscriptions WHERE endpoint = ?", (endpoint,))
        self.conn.commit()
        return cur.rowcount > 0

    def get_status(self, endpoint: Optional[str] = None) -> dict:
        total = self.conn.execute("SELECT COUNT(*) FROM push_subscriptions").fetchone()[0]
        sub_row = None
        if endpoint:
            r = self.conn.execute("SELECT * FROM push_subscriptions WHERE endpoint = ?", (endpoint,)).fetchone()
            if r:
                sub_row = {
                    "notify_asleep": bool(r["notify_asleep"]),
                    "notify_awake": bool(r["notify_awake"]),
                    "notify_summary": bool(r["notify_summary"]),
                    "notify_alarm": bool(r["notify_alarm"]),
                    "last_success_at": r["last_success_at"],
                    "last_error": r["last_error"],
                }
        return {
            "public_key": self.public_key,
            "subscriber_count": total,
            "subscription": sub_row,
        }

    async def send_to_one(self, sub_row: dict, payload: dict) -> tuple:
        endpoint = sub_row["endpoint"]
        try:
            body_bytes = encrypt_aes128gcm(
                json.dumps(payload).encode("utf-8"),
                sub_row["p256dh"],
                sub_row["auth"],
            )
            headers = build_vapid_headers(
                endpoint,
                self.vapid["private_key_b64"],
                self.vapid["public_key_b64"],
            )
            headers["Content-Encoding"] = "aes128gcm"
            headers["Content-Type"] = "application/octet-stream"

            timeout = aiohttp.ClientTimeout(total=12)
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.post(endpoint, data=body_bytes, headers=headers) as resp:
                    status = resp.status
                    text = await resp.text()
                    if 200 <= status < 300:
                        self.conn.execute(
                            "UPDATE push_subscriptions SET last_success_at = ?, last_error = NULL WHERE endpoint = ?",
                            (time.time(), endpoint),
                        )
                        self.conn.commit()
                        return True, f"HTTP {status}"
                    if status in (404, 410):
                        self.conn.execute("DELETE FROM push_subscriptions WHERE endpoint = ?", (endpoint,))
                        self.conn.commit()
                        return False, f"Expired (HTTP {status}), removed"
                    err = f"HTTP {status}: {text[:160]}"
                    self.conn.execute(
                        "UPDATE push_subscriptions SET last_error = ? WHERE endpoint = ?",
                        (err, endpoint),
                    )
                    self.conn.commit()
                    return False, err
        except Exception as e:
            err = str(e)[:160]
            self.conn.execute(
                "UPDATE push_subscriptions SET last_error = ? WHERE endpoint = ?",
                (err, endpoint),
            )
            self.conn.commit()
            return False, err

    async def broadcast(self, event_kind: str, title: str, body: str, tag: str = None, url: str = "/") -> dict:
        col_map = {
            "asleep": "notify_asleep",
            "awake": "notify_awake",
            "summary": "notify_summary",
            "alarm": "notify_alarm",
        }
        col = col_map.get(event_kind)
        if col:
            rows = self.conn.execute(f"SELECT * FROM push_subscriptions WHERE {col} = 1").fetchall()
        else:
            rows = self.conn.execute("SELECT * FROM push_subscriptions").fetchall()

        if not rows:
            return {"sent": 0, "failed": 0, "results": []}

        payload = {
            "title": title,
            "body": body,
            "tag": tag or f"babysense-{event_kind}",
            "url": url,
            "kind": event_kind,
            "ts": time.time(),
        }
        tasks = [self.send_to_one(dict(r), payload) for r in rows]
        outcomes = await asyncio.gather(*tasks, return_exceptions=True)
        sent = 0
        failed = 0
        details = []
        for out in outcomes:
            if isinstance(out, tuple) and out[0]:
                sent += 1
                details.append({"ok": True, "detail": out[1]})
            else:
                failed += 1
                details.append({"ok": False, "detail": str(out)})
        return {"sent": sent, "failed": failed, "results": details}
