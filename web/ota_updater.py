#!/usr/bin/env python3
"""Self-updating OTA manager for Babysense Sleep Tracker.

Supports:
- Checking and installing releases from GitHub Releases (with SHA-256 verification)
- Uploading a local .tar.gz release package directly from the browser
- Pre-install staging + py_compile validation + sleep.db backup
- Preserving all user data (sleep.db*, certs/)
- Detached health-checked restart with automatic rollback to .prev_release/
"""

import argparse
import hashlib
import io
import json
import os
import py_compile
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.request
from pathlib import Path
from typing import Optional

DEFAULT_APP_DIR = Path("/home/pi/babysense-web")
DEFAULT_HUB_TAP_DST = Path("/usr/local/lib/python3.9/site-packages/hub/local_tap.py")
DEFAULT_OTA_REPO = "Skitals/babysense-sleep-tracker"  # Default GitHub "owner/repo" for OTA releases

# Files inside the app directory that are eligible for OTA replacement
ALLOWED_APP_EXTENSIONS = {".py", ".html", ".js", ".json", ".svg", ".css"}
ALLOWED_APP_EXACT = {"VERSION", "babysense-web.service"}
REQUIRED_CORE_FILES = {"server.py", "sleep_tracker.py", "index.html", "VERSION"}

# User data & runtime files that MUST NEVER be touched by an OTA update
PROTECTED_PREFIXES = ("sleep.db", "certs", ".prev_release", ".update_staging", ".ota_")


def parse_semver(ver: str) -> tuple:
    clean = (ver or "").strip().lstrip("vV")
    m = re.match(r"^(\d+)(?:\.(\d+))?(?:\.(\d+))?", clean)
    if not m:
        return (0, 0, 0)
    return tuple(int(x or 0) for x in m.groups())


def is_newer_version(latest: str, current: str) -> bool:
    return parse_semver(latest) > parse_semver(current)


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> Optional[str]:
    if not path.exists():
        return None
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _is_safe_rel_name(name: str) -> bool:
    if not name or name.startswith("/") or name.startswith("\\"):
        return False
    parts = Path(name).parts
    if any(p in ("..", "") for p in parts):
        return False
    return True


def _is_allowed_app_file(filename: str) -> bool:
    if "/" in filename or "\\" in filename:
        return False
    if any(filename.startswith(pref) for pref in PROTECTED_PREFIXES):
        return False
    if filename in ALLOWED_APP_EXACT:
        return True
    return Path(filename).suffix.lower() in ALLOWED_APP_EXTENSIONS


def _atomic_copy(src: Path, dst: Path):
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp = dst.with_name(dst.name + ".ota.tmp")
    shutil.copy2(src, tmp)
    os.replace(tmp, dst)


class OTAManager:
    """Handles staging, verification, installation, and rollback of app updates."""

    def __init__(
        self,
        app_dir: Path = DEFAULT_APP_DIR,
        hub_tap_dst: Path = DEFAULT_HUB_TAP_DST,
        service_name: str = "babysense-web.service",
        health_url: str = "http://127.0.0.1/api/state",
    ):
        self.app_dir = Path(app_dir)
        self.hub_tap_dst = Path(hub_tap_dst)
        self.service_name = service_name
        self.health_url = health_url
        self.prev_dir = self.app_dir / ".prev_release"
        self.result_file = self.app_dir / ".ota_last_result.json"
        self.last_check: Optional[dict] = None

    def get_current_version(self) -> str:
        vf = self.app_dir / "VERSION"
        if vf.exists():
            try:
                v = vf.read_text(encoding="utf-8").strip()
                if v:
                    return v
            except Exception:
                pass
        return "1.0.0"

    def get_default_repo(self) -> str:
        rf = self.app_dir / "ota_repo.txt"
        if rf.exists():
            try:
                val = rf.read_text(encoding="utf-8").strip()
                if val:
                    return val
            except Exception:
                pass
        return DEFAULT_OTA_REPO

    def get_last_result(self) -> Optional[dict]:
        if not self.result_file.exists():
            return None
        try:
            return json.loads(self.result_file.read_text(encoding="utf-8"))
        except Exception:
            return None

    def _write_result(self, payload: dict):
        try:
            tmp = self.result_file.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
            os.replace(tmp, self.result_file)
        except Exception:
            pass

    def has_rollback(self) -> bool:
        return (self.prev_dir / "server.py").exists()

    def get_rollback_version(self) -> Optional[str]:
        vf = self.prev_dir / "VERSION"
        if vf.exists():
            try:
                return vf.read_text(encoding="utf-8").strip() or None
            except Exception:
                pass
        return "previous" if self.has_rollback() else None

    def get_status(self, repo: str = "", auto_check: bool = True, auto_install: bool = False) -> dict:
        return {
            "current_version": self.get_current_version(),
            "repo": repo or self.get_default_repo(),
            "auto_check": bool(auto_check),
            "auto_install": bool(auto_install),
            "last_check": self.last_check,
            "last_result": self.get_last_result(),
            "rollback_available": self.has_rollback(),
            "rollback_version": self.get_rollback_version(),
        }

    async def check_github_release(self, repo: str) -> dict:
        import aiohttp
        repo = (repo or "").strip().strip("/")
        if not re.match(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$", repo):
            raise ValueError("Repository must be in 'owner/repo' format (e.g. username/babysense-sleep-tracker)")

        url = f"https://api.github.com/repos/{repo}/releases/latest"
        headers = {
            "Accept": "application/vnd.github+json",
            "User-Agent": f"babysense-sleep-tracker/{self.get_current_version()}",
        }
        timeout = aiohttp.ClientTimeout(total=15)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.get(url, headers=headers) as resp:
                if resp.status == 404:
                    raise RuntimeError(f"No published GitHub releases found for {repo}")
                if resp.status >= 400:
                    txt = await resp.text()
                    raise RuntimeError(f"GitHub API error (HTTP {resp.status}): {txt[:160]}")
                data = await resp.json()

        tag = (data.get("tag_name") or "").strip()
        latest_ver = tag.lstrip("vV") or "0.0.0"
        cur_ver = self.get_current_version()

        assets = data.get("assets") or []
        tar_asset = None
        sha_asset = None
        for a in assets:
            aname = (a.get("name") or "").lower()
            if aname.endswith(".tar.gz") or aname.endswith(".tgz"):
                if tar_asset is None or "babysense" in aname:
                    tar_asset = a
            elif aname in ("sha256sums", "sha256sums.txt", "manifest.json"):
                sha_asset = a

        info = {
            "checked_at": time.time(),
            "repo": repo,
            "current_version": cur_ver,
            "latest_version": latest_ver,
            "tag": tag,
            "update_available": is_newer_version(latest_ver, cur_ver),
            "release_name": data.get("name") or tag,
            "notes": (data.get("body") or "")[:2000],
            "published_at": data.get("published_at"),
            "html_url": data.get("html_url"),
            "asset_name": tar_asset.get("name") if tar_asset else None,
            "asset_url": tar_asset.get("browser_download_url") if tar_asset else None,
            "asset_size": tar_asset.get("size") if tar_asset else None,
            "sha_asset_name": sha_asset.get("name") if sha_asset else None,
            "sha_asset_url": sha_asset.get("browser_download_url") if sha_asset else None,
        }
        self.last_check = info
        return info

    async def download_github_release(self, release_info: dict) -> tuple:
        import aiohttp
        asset_url = release_info.get("asset_url")
        if not asset_url:
            raise ValueError("Latest GitHub release does not contain a .tar.gz package asset")

        headers = {"User-Agent": f"babysense-sleep-tracker/{self.get_current_version()}"}
        timeout = aiohttp.ClientTimeout(total=60)
        expected_sha = None

        async with aiohttp.ClientSession(timeout=timeout) as session:
            sha_url = release_info.get("sha_asset_url")
            if sha_url:
                async with session.get(sha_url, headers=headers) as sresp:
                    if sresp.status == 200:
                        stext = await sresp.text()
                        expected_sha = self._parse_expected_sha(stext, release_info.get("asset_name") or "")

            async with session.get(asset_url, headers=headers) as resp:
                if resp.status >= 400:
                    raise RuntimeError(f"Failed downloading release asset (HTTP {resp.status})")
                archive_bytes = await resp.read()
                if len(archive_bytes) > 25 * 1024 * 1024:
                    raise ValueError("Release package exceeds 25 MB safety limit")

        return archive_bytes, expected_sha

    @staticmethod
    def _parse_expected_sha(text: str, asset_name: str) -> Optional[str]:
        text = text.strip()
        if text.startswith("{"):
            try:
                obj = json.loads(text)
                for k in ("sha256", "archive_sha256"):
                    if isinstance(obj.get(k), str) and len(obj[k].strip()) == 64:
                        return obj[k].strip().lower()
            except Exception:
                pass
        for line in text.splitlines():
            parts = line.strip().split()
            if len(parts) >= 2 and re.match(r"^[0-9a-fA-F]{64}$", parts[0]):
                fname = parts[1].lstrip("*")
                if not asset_name or fname == asset_name or fname.endswith("/" + asset_name):
                    return parts[0].lower()
        return None

    def stage_archive(self, archive_bytes: bytes, expected_sha256: Optional[str] = None) -> dict:
        """Verify, safely extract, and compile-check a release .tar.gz package."""
        if not archive_bytes or len(archive_bytes) > 25 * 1024 * 1024:
            raise ValueError("Archive is empty or exceeds 25 MB limit")

        actual_sha = sha256_bytes(archive_bytes)
        if expected_sha256 and actual_sha.lower() != expected_sha256.lower():
            raise ValueError(
                f"SHA-256 mismatch: expected {expected_sha256[:16]}..., got {actual_sha[:16]}..."
            )

        stage_root = Path(tempfile.mkdtemp(prefix="babysense-ota-"))
        stage_web = stage_root / "web"
        stage_web.mkdir(parents=True, exist_ok=True)
        staged_tap: Optional[Path] = None
        staged_files = []

        try:
            with tarfile.open(fileobj=io.BytesIO(archive_bytes), mode="r:gz") as tf:
                members = tf.getmembers()
                if not members:
                    raise ValueError("Archive is empty")

                for m in members:
                    if not m.isfile():
                        if m.issym() or m.islnk() or m.isdev():
                            raise ValueError(f"Unsupported special archive member: {m.name}")
                        continue
                    norm = m.name
                    while norm.startswith("./"):
                        norm = norm[2:]
                    if not _is_safe_rel_name(norm):
                        raise ValueError(f"Unsafe archive path: {m.name}")

                    parts = Path(norm).parts
                    # Accept either flat layout (server.py, ...) or web/server.py or <prefix>/web/server.py
                    rel_web_name = None
                    is_tap = False
                    if len(parts) == 1:
                        rel_web_name = parts[0]
                    elif len(parts) >= 2 and parts[-2] == "web":
                        rel_web_name = parts[-1]
                    elif len(parts) >= 2 and parts[-2] == "pi_tap" and parts[-1] == "local_tap.py":
                        is_tap = True
                    elif len(parts) == 2 and parts[1] == "VERSION":
                        rel_web_name = "VERSION"

                    if is_tap:
                        data = tf.extractfile(m).read()
                        staged_tap = stage_root / "local_tap.py"
                        staged_tap.write_bytes(data)
                    elif rel_web_name and _is_allowed_app_file(rel_web_name):
                        data = tf.extractfile(m).read()
                        dst = stage_web / rel_web_name
                        dst.write_bytes(data)
                        staged_files.append(rel_web_name)

            missing = REQUIRED_CORE_FILES - set(staged_files)
            if missing:
                raise ValueError(f"Archive is missing required files: {', '.join(sorted(missing))}")

            # Syntax-check every Python file before touching live code
            for p in stage_web.glob("*.py"):
                py_compile.compile(str(p), doraise=True)
            if staged_tap is not None:
                py_compile.compile(str(staged_tap), doraise=True)

            new_version = (stage_web / "VERSION").read_text(encoding="utf-8").strip() or "unknown"
            return {
                "stage_root": str(stage_root),
                "stage_web": str(stage_web),
                "staged_tap": str(staged_tap) if staged_tap else None,
                "version": new_version,
                "sha256": actual_sha,
                "files": sorted(staged_files),
            }
        except Exception:
            shutil.rmtree(stage_root, ignore_errors=True)
            raise

    def backup_current_release(self) -> Path:
        """Snapshot currently installed code files into .prev_release/ (never touching DB or certs)."""
        tmp_prev = self.app_dir / ".prev_release.tmp"
        if tmp_prev.exists():
            shutil.rmtree(tmp_prev, ignore_errors=True)
        tmp_prev.mkdir(parents=True, exist_ok=True)

        for item in self.app_dir.iterdir():
            if item.is_file() and _is_allowed_app_file(item.name):
                shutil.copy2(item, tmp_prev / item.name)

        if self.prev_dir.exists():
            shutil.rmtree(self.prev_dir, ignore_errors=True)
        os.replace(tmp_prev, self.prev_dir)

        # Also back up sleep.db cleanly if present
        db_file = self.app_dir / "sleep.db"
        if db_file.exists():
            try:
                shutil.copy2(db_file, self.app_dir / "sleep.db.pre_ota.bak")
            except Exception:
                pass
        return self.prev_dir

    def apply_staged(self, staged: dict, trigger_restart: bool = True, restart_hub_if_needed: bool = False) -> dict:
        """Atomically replace live files from a verified staging directory and schedule health-checked restart."""
        stage_root = Path(staged["stage_root"])
        stage_web = Path(staged["stage_web"])
        staged_tap = Path(staged["staged_tap"]) if staged.get("staged_tap") else None
        prev_version = self.get_current_version()

        try:
            self.backup_current_release()

            for fname in staged["files"]:
                src = stage_web / fname
                dst = self.app_dir / fname
                _atomic_copy(src, dst)
                if fname == "server.py":
                    os.chmod(dst, 0o755)
                else:
                    os.chmod(dst, 0o644)

            tap_changed = False
            if staged_tap and staged_tap.exists() and self.hub_tap_dst.parent.exists():
                old_hash = sha256_file(self.hub_tap_dst)
                new_hash = sha256_file(staged_tap)
                if old_hash != new_hash:
                    if self.hub_tap_dst.exists():
                        shutil.copy2(self.hub_tap_dst, self.hub_tap_dst.with_name("local_tap.py.prev.bak"))
                    _atomic_copy(staged_tap, self.hub_tap_dst)
                    os.chmod(self.hub_tap_dst, 0o644)
                    tap_changed = True

            result = {
                "status": "restarting" if trigger_restart else "applied",
                "from_version": prev_version,
                "to_version": staged["version"],
                "sha256": staged["sha256"],
                "files_updated": len(staged["files"]),
                "tap_updated": tap_changed,
                "ts": time.time(),
            }
            self._write_result(result)

            if trigger_restart:
                self._spawn_restart_watchdog(
                    from_version=prev_version,
                    to_version=staged["version"],
                    restart_hub=bool(tap_changed and restart_hub_if_needed),
                )
            return result
        finally:
            shutil.rmtree(stage_root, ignore_errors=True)

    def rollback_from_backup(self, trigger_restart: bool = True) -> dict:
        if not self.has_rollback():
            raise RuntimeError("No previous release backup available to roll back to")

        cur_ver = self.get_current_version()
        prev_ver = self.get_rollback_version() or "previous"

        for item in self.prev_dir.iterdir():
            if item.is_file() and _is_allowed_app_file(item.name):
                dst = self.app_dir / item.name
                _atomic_copy(item, dst)
                if item.name == "server.py":
                    os.chmod(dst, 0o755)

        tap_bak = self.hub_tap_dst.with_name("local_tap.py.prev.bak")
        if tap_bak.exists():
            _atomic_copy(tap_bak, self.hub_tap_dst)

        result = {
            "status": "manual_rollback",
            "from_version": cur_ver,
            "to_version": prev_ver,
            "ts": time.time(),
        }
        self._write_result(result)

        if trigger_restart:
            subprocess.Popen(
                ["/bin/sh", "-c", f"sleep 1 && systemctl restart {self.service_name}"],
                start_new_session=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        return result

    def _spawn_restart_watchdog(self, from_version: str, to_version: str, restart_hub: bool = False):
        cmd = [
            sys.executable,
            str(self.app_dir / "ota_updater.py"),
            "--finish-restart",
            "--app-dir", str(self.app_dir),
            "--service", self.service_name,
            "--health-url", self.health_url,
            "--from-version", from_version,
            "--to-version", to_version,
        ]
        if restart_hub:
            cmd.append("--restart-hub")
        subprocess.Popen(
            cmd,
            start_new_session=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )


def _run_restart_watchdog(args):
    """Detached watchdog: restarts service, verifies health, auto-rolls back on failure."""
    app_dir = Path(args.app_dir)
    mgr = OTAManager(app_dir=app_dir, service_name=args.service, health_url=args.health_url)

    # Give HTTP response a moment to flush to the browser before restarting
    time.sleep(1.2)
    subprocess.run(["systemctl", "restart", args.service], check=False)

    healthy = False
    deadline = time.time() + 25.0
    while time.time() < deadline:
        time.sleep(1.5)
        try:
            with urllib.request.urlopen(args.health_url, timeout=3) as resp:
                if 200 <= resp.status < 300:
                    healthy = True
                    break
        except Exception:
            pass

    if healthy:
        mgr._write_result({
            "status": "ok",
            "from_version": args.from_version,
            "to_version": args.to_version,
            "message": f"Updated cleanly from v{args.from_version} to v{args.to_version}.",
            "ts": time.time(),
        })
        if args.restart_hub:
            subprocess.run(["systemctl", "restart", "hub.service"], check=False)
    else:
        # Automatic zero-brick rollback!
        try:
            mgr.rollback_from_backup(trigger_restart=False)
            subprocess.run(["systemctl", "restart", args.service], check=False)
            mgr._write_result({
                "status": "rolled_back",
                "from_version": args.from_version,
                "to_version": args.to_version,
                "message": f"Update to v{args.to_version} failed health check; automatically rolled back to v{args.from_version}.",
                "ts": time.time(),
            })
        except Exception as e:
            mgr._write_result({
                "status": "error",
                "from_version": args.from_version,
                "to_version": args.to_version,
                "message": f"Update health check failed and rollback hit error: {e}",
                "ts": time.time(),
            })


def main():
    parser = argparse.ArgumentParser(description="Babysense Sleep Tracker OTA helper")
    parser.add_argument("--finish-restart", action="store_true")
    parser.add_argument("--app-dir", default=str(DEFAULT_APP_DIR))
    parser.add_argument("--service", default="babysense-web.service")
    parser.add_argument("--health-url", default="http://127.0.0.1/api/state")
    parser.add_argument("--from-version", default="")
    parser.add_argument("--to-version", default="")
    parser.add_argument("--restart-hub", action="store_true")
    args = parser.parse_args()
    if args.finish_restart:
        _run_restart_watchdog(args)


if __name__ == "__main__":
    main()
