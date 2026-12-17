#!/usr/bin/env python3
"""Generates and manages a local Root CA and Android/Chrome-compliant HTTPS
certificate for babysensehub.local (with IPv4 + IPv6 SANs) using openssl CLI.

Zero Python third-party crypto dependencies required.
- Root CA: 10-year validity, downloadable at /ca.crt for 1-time Android install
- Server cert: 395-day validity (<= 398-day Chrome/Android limit), signed by the CA
"""

import socket
import ssl
import subprocess
import tempfile
from pathlib import Path

DEFAULT_CERT_DIR = Path("/home/pi/babysense-web/certs")


def detect_local_ips() -> list:
    ips = set()
    for target in (("192.168.1.1", 80), ("8.8.8.8", 80)):
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(target)
            ips.add(s.getsockname()[0])
            s.close()
        except Exception:
            pass
    try:
        out = subprocess.check_output(["ip", "-o", "addr", "show"], text=True, timeout=3)
        for line in out.splitlines():
            parts = line.split()
            if len(parts) >= 4 and parts[2] in ("inet", "inet6"):
                addr = parts[3].split("/")[0]
                if not addr.startswith("127.") and addr != "::1" and not addr.startswith("fe80:"):
                    ips.add(addr)
    except Exception:
        pass
    return sorted(ips)


def _run_openssl(args: list):
    subprocess.run(
        ["openssl", *args],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )


def _cert_has_all_sans(cert_path: Path, expected: set) -> bool:
    try:
        out = subprocess.check_output(
            ["openssl", "x509", "-in", str(cert_path), "-noout", "-text", "-checkend", str(30 * 86400)],
            text=True,
            stderr=subprocess.DEVNULL,
        )
        for item in expected:
            if item not in out:
                return False
        return True
    except Exception:
        return False


def ensure_certificates(
    cert_dir: Path = DEFAULT_CERT_DIR,
    hostnames: tuple = ("babysensehub.local", "babysensehub"),
    extra_ips: list = None,
) -> tuple:
    """Ensure Root CA and leaf server cert exist; return (ca_cert_path, server_chain_path, server_key_path)."""
    cert_dir = Path(cert_dir)
    cert_dir.mkdir(parents=True, exist_ok=True)

    ca_key = cert_dir / "ca.key"
    ca_crt = cert_dir / "ca.crt"
    srv_key = cert_dir / "server.key"
    srv_crt = cert_dir / "server.crt"

    # 1. Create Root CA if missing
    if not (ca_key.exists() and ca_crt.exists()):
        with tempfile.NamedTemporaryFile("w", suffix=".cnf", delete=False) as tf:
            tf.write(
                "[req]\n"
                "distinguished_name = dn\n"
                "x509_extensions = v3_ca\n"
                "prompt = no\n"
                "[dn]\n"
                "CN = Babysense Hub Local CA\n"
                "O = Babysense Local\n"
                "[v3_ca]\n"
                "subjectKeyIdentifier = hash\n"
                "authorityKeyIdentifier = keyid:always,issuer\n"
                "basicConstraints = critical, CA:true\n"
                "keyUsage = critical, digitalSignature, cRLSign, keyCertSign\n"
            )
            ca_cnf = Path(tf.name)
        try:
            _run_openssl([
                "req", "-x509", "-new", "-nodes",
                "-newkey", "rsa:2048",
                "-keyout", str(ca_key),
                "-out", str(ca_crt),
                "-days", "3650",
                "-sha256",
                "-config", str(ca_cnf),
            ])
            ca_key.chmod(0o600)
            ca_crt.chmod(0o644)
        finally:
            ca_cnf.unlink(missing_ok=True)

    # 2. Create or refresh leaf server cert (<= 398-day Android/Chrome limit)
    ips = set(detect_local_ips())
    if extra_ips:
        ips.update(extra_ips)
    expected_sans = set(hostnames) | ips

    if not (srv_key.exists() and srv_crt.exists() and _cert_has_all_sans(srv_crt, expected_sans)):
        san_lines = [f"DNS.{i+1} = {h}" for i, h in enumerate(hostnames)]
        san_lines += [f"IP.{i+1} = {ip}" for i, ip in enumerate(sorted(ips))]

        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            csr_path = tmp_dir / "server.csr"
            leaf_path = tmp_dir / "leaf.crt"
            ext_cnf = tmp_dir / "ext.cnf"
            ext_cnf.write_text(
                "basicConstraints = critical, CA:FALSE\n"
                "keyUsage = critical, digitalSignature, keyEncipherment\n"
                "extendedKeyUsage = serverAuth\n"
                "subjectKeyIdentifier = hash\n"
                "authorityKeyIdentifier = keyid,issuer\n"
                "subjectAltName = @alt_names\n"
                "[alt_names]\n"
                + "\n".join(san_lines)
                + "\n"
            )
            _run_openssl([
                "ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", str(srv_key)
            ])
            srv_key.chmod(0o600)
            _run_openssl([
                "req", "-new", "-key", str(srv_key),
                "-subj", f"/CN={hostnames[0]}/O=Babysense Local",
                "-out", str(csr_path),
            ])
            _run_openssl([
                "x509", "-req",
                "-in", str(csr_path),
                "-CA", str(ca_crt),
                "-CAkey", str(ca_key),
                "-CAcreateserial",
                "-out", str(leaf_path),
                "-days", "395",
                "-sha256",
                "-extfile", str(ext_cnf),
            ])
            # Full chain (leaf + CA)
            srv_crt.write_bytes(leaf_path.read_bytes() + ca_crt.read_bytes())
            srv_crt.chmod(0o644)

    return ca_crt, srv_crt, srv_key


def create_ssl_context(cert_dir: Path = DEFAULT_CERT_DIR) -> tuple:
    ca_path, srv_cert, srv_key = ensure_certificates(cert_dir=cert_dir)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.load_cert_chain(certfile=str(srv_cert), keyfile=str(srv_key))
    return ctx, ca_path
