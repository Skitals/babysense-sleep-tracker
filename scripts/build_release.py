#!/usr/bin/env python3
"""Build a self-contained OTA release archive for GitHub Releases or browser upload.

Creates:
  dist/babysense-web-v<VERSION>.tar.gz
  dist/SHA256SUMS
  dist/manifest.json
"""

import argparse
import hashlib
import json
import py_compile
import tarfile
import time
from pathlib import Path

REPO_DIR = Path(__file__).resolve().parents[1]
WEB_DIR = REPO_DIR / "web"
TAP_FILE = REPO_DIR / "pi_tap" / "local_tap.py"
DIST_DIR = REPO_DIR / "dist"

RELEASE_WEB_FILES = [
    "VERSION",
    "server.py",
    "sleep_tracker.py",
    "vitals_dsp.py",
    "certs.py",
    "web_push.py",
    "ota_updater.py",
    "index.html",
    "sw.js",
    "manifest.json",
    "icon.svg",
]


def build_release(out_dir: Path = DIST_DIR, include_tap: bool = True, notes: str = "") -> dict:
    version = (WEB_DIR / "VERSION").read_text(encoding="utf-8").strip()
    if not version:
        raise ValueError("web/VERSION is empty")

    # Compile-check all Python files before packaging
    for fname in RELEASE_WEB_FILES:
        p = WEB_DIR / fname
        if not p.exists():
            raise FileNotFoundError(f"Missing release file: {p}")
        if p.suffix == ".py":
            py_compile.compile(str(p), doraise=True)
    if include_tap and TAP_FILE.exists():
        py_compile.compile(str(TAP_FILE), doraise=True)

    out_dir.mkdir(parents=True, exist_ok=True)
    archive_name = f"babysense-web-v{version}.tar.gz"
    archive_path = out_dir / archive_name

    with tarfile.open(archive_path, "w:gz") as tf:
        for fname in RELEASE_WEB_FILES:
            tf.add(WEB_DIR / fname, arcname=f"web/{fname}")
        if include_tap and TAP_FILE.exists():
            tf.add(TAP_FILE, arcname="pi_tap/local_tap.py")

    raw = archive_path.read_bytes()
    digest = hashlib.sha256(raw).hexdigest()

    (out_dir / "SHA256SUMS").write_text(f"{digest}  {archive_name}\n", encoding="utf-8")
    manifest = {
        "version": version,
        "archive": archive_name,
        "sha256": digest,
        "size_bytes": len(raw),
        "built_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "notes": notes,
    }
    (out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return manifest


def main():
    parser = argparse.ArgumentParser(description="Package a Babysense Sleep Tracker OTA release.")
    parser.add_argument("--out", default=str(DIST_DIR), help="Output directory (default: dist/)")
    parser.add_argument("--notes", default="", help="Optional release notes for manifest.json")
    parser.add_argument("--no-tap", action="store_true", help="Exclude pi_tap/local_tap.py")
    args = parser.parse_args()

    manifest = build_release(out_dir=Path(args.out), include_tap=not args.no_tap, notes=args.notes)
    print(f"Built release v{manifest['version']}:")
    print(f"  Archive:  {Path(args.out) / manifest['archive']} ({manifest['size_bytes']} bytes)")
    print(f"  SHA-256:  {manifest['sha256']}")
    print(f"  Checksums: {Path(args.out) / 'SHA256SUMS'}")


if __name__ == "__main__":
    main()
