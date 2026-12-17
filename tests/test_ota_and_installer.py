#!/usr/bin/env python3
"""Unit tests for OTAManager, release packager, and offline SD-card installer."""

import io
import os
import stat
import sys
import tarfile
import tempfile
from pathlib import Path

REPO_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_DIR))
sys.path.insert(0, str(REPO_DIR / "web"))
sys.path.insert(0, str(REPO_DIR / "scripts"))

import install_sdcard
from build_release import build_release
from ota_updater import OTAManager, is_newer_version, sha256_bytes


def _make_mock_bpi_root(root: Path):
    """Build a minimal mock Babysense Hub BPI-ROOT filesystem with real hook anchors."""
    site = root / "usr" / "local" / "lib" / "python3.9" / "site-packages"
    (site / "aiohttp").mkdir(parents=True)
    (site / "ecdsa").mkdir(parents=True)
    bs_dir = site / "hub" / "peripheral" / "babysense"
    bs_dir.mkdir(parents=True)

    (bs_dir / "babysense_manager.py").write_text(
        """from hub.config.config import HubConfig

class BabysenseManager:
    def set_babysense(self, babysense):
        if babysense:
            self._babysense = babysense

    def _on_babysense_state(self, new_state: BabysenseState, old_state: BabysenseState):
        pass

    def on_init_params(self):
        self._publish({
            "dfu": self._dfu_controller.get_status()})

    def on_realtime_dump(self, dump):
        self._last_rt = dump

    def on_dump(self, dump):
        logger.trace("publish dump")

    def on_dump_batch(self, batch):
        self._last_dump = batch[-1]

    def on_device_connection_change(self, connected):
        logger.debug("publish connection status: connected={}", connected)
""",
        encoding="utf-8",
    )

    (bs_dir / "babysense.py").write_text(
        """from loguru import logger

class Babysense:
    def on_stream_values(self, stream_values):
        self._dump_handler.set_stream_values(stream_values)

    def set_heart_resp_stream(self, enable):
        count = 0
        if True:
            self._commClient.send_stream_request([COMM_STREAM_CALCULATED_RATE_HRT,COMM_STREAM_CALCULATED_RATE_RESP],enable)
            count += 1
""",
        encoding="utf-8",
    )

    systemd = root / "etc" / "systemd" / "system"
    systemd.mkdir(parents=True)
    (systemd / "upparat.service").write_text("[Unit]\nDescription=Upparat OTA\n", encoding="utf-8")
    (systemd / "multi-user.target.wants").mkdir(parents=True)
    os.symlink("/etc/systemd/system/upparat.service", systemd / "multi-user.target.wants" / "upparat.service")

    hooks = root / "etc" / "upparat" / "hooks"
    hooks.mkdir(parents=True)
    for h in ("download.sh", "install.sh"):
        p = hooks / h
        p.write_text("#!/bin/sh\necho hi\n", encoding="utf-8")
        os.chmod(p, 0o755)

    (root / "home" / "pi").mkdir(parents=True)


def test_sdcard_installer_lifecycle():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / "BPI-ROOT"
        _make_mock_bpi_root(root)

        # 1. Dry run should not create babysense-web or patch files
        res_dry = install_sdcard.install_to_root(root, dry_run=True, ota_repo="example/babysense")
        assert res_dry["ok"] and res_dry["dry_run"]
        assert not (root / "home" / "pi" / "babysense-web").exists()

        # 2. Real install
        res = install_sdcard.install_to_root(root, dry_run=False, ota_repo="example/babysense")
        assert res["ok"] and not res["dry_run"]
        web_dir = root / "home" / "pi" / "babysense-web"
        assert (web_dir / "server.py").exists()
        assert (web_dir / "ota_updater.py").exists()
        assert (web_dir / "ota_repo.txt").read_text(encoding="utf-8").strip() == "example/babysense"
        assert not (web_dir / "sleep.db").exists()

        hub_dir = root / "usr" / "local" / "lib" / "python3.9" / "site-packages" / "hub"
        assert (hub_dir / "local_tap.py").exists()
        mgr_text = (hub_dir / "peripheral" / "babysense" / "babysense_manager.py").read_text(encoding="utf-8")
        assert "from hub import local_tap" in mgr_text
        assert (hub_dir / "peripheral" / "babysense" / "babysense_manager.py.orig.bak").exists()

        # Systemd + Avahi + upparat masked
        assert (root / "etc" / "systemd" / "system" / "babysense-web.service").exists()
        assert (root / "etc" / "systemd" / "system" / "multi-user.target.wants" / "babysense-web.service").is_symlink()
        assert (root / "etc" / "avahi" / "services" / "babysense-web.service").exists()
        upparat = root / "etc" / "systemd" / "system" / "upparat.service"
        assert upparat.is_symlink() and os.readlink(upparat) == "/dev/null"
        dl_mode = (root / "etc" / "upparat" / "hooks" / "download.sh").stat().st_mode
        assert not (dl_mode & stat.S_IXUSR)

        # 3. Idempotent re-install succeeds cleanly
        res2 = install_sdcard.install_to_root(root, dry_run=False)
        assert res2["ok"]

        # Simulate user data (sleep.db) created on Pi
        (web_dir / "sleep.db").write_text("user-sleep-data", encoding="utf-8")

        # 4. Uninstall restores stock files & preserves sleep.db by default
        un = install_sdcard.uninstall_from_root(root, dry_run=False, purge_data=False)
        assert un["ok"]
        assert not (hub_dir / "local_tap.py").exists()
        restored_mgr = (hub_dir / "peripheral" / "babysense" / "babysense_manager.py").read_text(encoding="utf-8")
        assert "local_tap" not in restored_mgr
        assert not (root / "etc" / "systemd" / "system" / "babysense-web.service").exists()
        assert not upparat.is_symlink() and upparat.exists()
        assert (web_dir / "sleep.db").read_text(encoding="utf-8") == "user-sleep-data"
        print("PASS: offline SD-card installer (dry-run, install, re-install, uninstall) OK!")


def test_release_packager_and_ota_apply_rollback():
    assert is_newer_version("1.1.0", "1.0.0")
    assert is_newer_version("v2.0.0", "1.9.9")
    assert not is_newer_version("1.0.0", "1.0.0")
    assert not is_newer_version("0.9.5", "1.0.0")

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        dist_dir = tmp_path / "dist"
        app_dir = tmp_path / "app"
        hub_tap = tmp_path / "hub" / "local_tap.py"
        app_dir.mkdir(parents=True)
        hub_tap.parent.mkdir(parents=True)

        # Seed simulated v0.9.0 installation + user data
        (app_dir / "VERSION").write_text("0.9.0\n", encoding="utf-8")
        (app_dir / "server.py").write_text("print('old server')\n", encoding="utf-8")
        (app_dir / "sleep_tracker.py").write_text("X = 1\n", encoding="utf-8")
        (app_dir / "index.html").write_text("<html>old</html>", encoding="utf-8")
        (app_dir / "sleep.db").write_text("precious-db", encoding="utf-8")
        (app_dir / "certs").mkdir()
        (app_dir / "certs" / "ca.crt").write_text("precious-cert", encoding="utf-8")
        hub_tap.write_text("# old tap\n", encoding="utf-8")

        # Build release archive from real workspace
        manifest = build_release(out_dir=dist_dir, include_tap=True, notes="test release")
        archive_path = dist_dir / manifest["archive"]
        archive_bytes = archive_path.read_bytes()
        assert sha256_bytes(archive_bytes) == manifest["sha256"]

        mgr = OTAManager(app_dir=app_dir, hub_tap_dst=hub_tap)
        assert mgr.get_current_version() == "0.9.0"

        # SHA-256 mismatch must fail
        try:
            mgr.stage_archive(archive_bytes, expected_sha256="0" * 64)
            assert False, "Expected SHA-256 mismatch error"
        except ValueError as e:
            assert "SHA-256 mismatch" in str(e)

        # Path traversal archive must fail
        bad_buf = io.BytesIO()
        with tarfile.open(fileobj=bad_buf, mode="w:gz") as tf:
            ti = tarfile.TarInfo(name="../evil.py")
            data = b"print(1)"
            ti.size = len(data)
            tf.addfile(ti, io.BytesIO(data))
        try:
            mgr.stage_archive(bad_buf.getvalue())
            assert False, "Expected unsafe path error"
        except ValueError as e:
            assert "Unsafe archive path" in str(e)

        # Stage & apply real release without systemd restart
        staged = mgr.stage_archive(archive_bytes, expected_sha256=manifest["sha256"])
        assert staged["version"] == manifest["version"]
        res = mgr.apply_staged(staged, trigger_restart=False)
        assert res["to_version"] == manifest["version"]
        assert res["tap_updated"] is True
        assert mgr.get_current_version() == manifest["version"]
        # User data MUST remain untouched
        assert (app_dir / "sleep.db").read_text(encoding="utf-8") == "precious-db"
        assert (app_dir / "sleep.db.pre_ota.bak").read_text(encoding="utf-8") == "precious-db"
        assert (app_dir / "certs" / "ca.crt").read_text(encoding="utf-8") == "precious-cert"
        assert mgr.has_rollback() and mgr.get_rollback_version() == "0.9.0"

        # Rollback restores v0.9.0 cleanly
        rb = mgr.rollback_from_backup(trigger_restart=False)
        assert rb["to_version"] == "0.9.0"
        assert mgr.get_current_version() == "0.9.0"
        assert (app_dir / "index.html").read_text(encoding="utf-8") == "<html>old</html>"
        assert hub_tap.read_text(encoding="utf-8") == "# old tap\n"
        print("PASS: release packager + OTA stage/verify/apply/rollback OK!")


if __name__ == "__main__":
    test_sdcard_installer_lifecycle()
    test_release_packager_and_ota_apply_rollback()
