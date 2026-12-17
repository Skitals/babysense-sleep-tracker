#!/usr/bin/env python3
"""Offline microSD-card installer for Babysense Local Sleep Tracker.

Installs (or cleanly uninstalls) all sleep-tracker modifications directly onto
a mounted Babysense Hub root filesystem (BPI-ROOT, ext4) — with NO SSH access,
NO password changes, and NO internet/pip installs required.

Usage:
  sudo python3 install_sdcard.py /path/to/BPI-ROOT
  sudo python3 install_sdcard.py /path/to/BPI-ROOT --dry-run
  sudo python3 install_sdcard.py /path/to/BPI-ROOT --repo owner/repo
  sudo python3 install_sdcard.py /path/to/BPI-ROOT --uninstall
"""

import argparse
import ast
import os
import shutil
import stat
import sys
from pathlib import Path

REPO_DIR = Path(__file__).resolve().parent
WEB_SRC_DIR = REPO_DIR / "web"
TAP_SRC_FILE = REPO_DIR / "pi_tap" / "local_tap.py"
SYSTEMD_SRC_FILE = WEB_SRC_DIR / "babysense-web.service"
AVAHI_SRC_FILE = WEB_SRC_DIR / "avahi-babysense-web.service"

WEB_DEPLOY_FILES = [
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
    "babysense-web.service",
]

PI_UID = 1000
PI_GID = 1000


def _replace_once(text: str, target: str, replacement: str, label: str) -> str:
    if target not in text:
        raise RuntimeError(f"Could not find hook anchor '{label}'")
    return text.replace(target, replacement, 1)


def build_patched_manager(text: str) -> str:
    nl = "\r\n" if "\r\n" in text else "\n"
    text = _replace_once(
        text,
        f"from hub.config.config import HubConfig{nl}",
        f"from hub.config.config import HubConfig{nl}from hub import local_tap{nl}",
        "manager import",
    )
    text = _replace_once(
        text,
        f"            self._babysense = babysense{nl}",
        f"            self._babysense = babysense{nl}            local_tap.register_babysense(self._babysense){nl}",
        "set_babysense",
    )
    text = _replace_once(
        text,
        f"    def _on_babysense_state(self, new_state: BabysenseState, old_state: BabysenseState):{nl}",
        f"    def _on_babysense_state(self, new_state: BabysenseState, old_state: BabysenseState):{nl}"
        f"        local_tap.emit('state_change', {{'old_state': old_state.to_dict(), 'new_state': new_state.to_dict()}}){nl}",
        "_on_babysense_state",
    )
    text = _replace_once(
        text,
        f'            "dfu": self._dfu_controller.get_status()}}){nl}',
        f'            "dfu": self._dfu_controller.get_status()}}){nl}'
        f'        local_tap.emit("device_info", {{"device_id": self.babysense_id, "device_time": self._babysense.get_device_time(), '
        f'"session_index": self._babysense.get_session_index(), "fw_version": str(self._babysense.get_fw_version()), '
        f'"led_brightness": self._babysense.get_led_brightness()}}){nl}',
        "on_init_params",
    )
    text = _replace_once(
        text,
        f"        self._last_rt = dump{nl}",
        f"        self._last_rt = dump{nl}        local_tap.emit('realtime_dump', dump){nl}",
        "on_realtime_dump",
    )
    text = _replace_once(
        text,
        f'    def on_dump(self, dump):{nl}        logger.trace("publish dump"){nl}',
        f'    def on_dump(self, dump):{nl}        logger.trace("publish dump"){nl}        local_tap.emit("dump", dump){nl}',
        "on_dump",
    )
    text = _replace_once(
        text,
        f"        self._last_dump = batch[-1]{nl}",
        f"        self._last_dump = batch[-1]{nl}        local_tap.emit('dump_batch', batch){nl}",
        "on_dump_batch",
    )
    text = _replace_once(
        text,
        f'        logger.debug("publish connection status: connected={{}}", connected){nl}',
        f'        logger.debug("publish connection status: connected={{}}", connected){nl}'
        f'        local_tap.emit("connection", {{"connected": connected, "rssi": self._babysense.get_ble_device().rssi if (self._babysense and self._babysense.get_ble_device()) else None}}){nl}',
        "on_device_connection_change",
    )
    ast.parse(text)
    return text


def build_patched_babysense(text: str) -> str:
    nl = "\r\n" if "\r\n" in text else "\n"
    text = _replace_once(
        text,
        f"from loguru import logger{nl}",
        f"from loguru import logger{nl}from hub import local_tap{nl}",
        "babysense import",
    )
    text = _replace_once(
        text,
        f"        self._dump_handler.set_stream_values(stream_values){nl}",
        f"        self._dump_handler.set_stream_values(stream_values){nl}        local_tap.emit('stream_values', stream_values){nl}",
        "on_stream_values",
    )
    text = _replace_once(
        text,
        f"            self._commClient.send_stream_request([COMM_STREAM_CALCULATED_RATE_HRT,COMM_STREAM_CALCULATED_RATE_RESP],enable){nl}"
        f"            count += 1{nl}",
        f"            self._commClient.send_stream_request([COMM_STREAM_CALCULATED_RATE_HRT,COMM_STREAM_CALCULATED_RATE_RESP],enable){nl}"
        f"            count += 1{nl}"
        f"        local_tap.emit('stream_toggle', {{'enable': bool(enable)}}){nl}",
        "set_heart_resp_stream",
    )
    ast.parse(text)
    return text


def _maybe_chown(path: Path, uid: int, gid: int):
    if hasattr(os, "geteuid") and os.geteuid() == 0:
        try:
            os.chown(path, uid, gid)
        except OSError:
            pass


def _find_hub_site_packages(root: Path) -> Path:
    candidates = [
        root / "usr" / "local" / "lib" / "python3.9" / "site-packages",
        *sorted((root / "usr" / "local" / "lib").glob("python3.*/site-packages")),
    ]
    for c in candidates:
        if (c / "hub" / "peripheral" / "babysense" / "babysense_manager.py").exists():
            return c
    raise FileNotFoundError(
        f"Could not locate Babysense hub package under {root}/usr/local/lib/python3.*/site-packages/hub.\n"
        f"Make sure you pointed to the mounted BPI-ROOT (ext4) partition, not BPI-BOOT (FAT32)."
    )


def install_to_root(
    root: Path,
    dry_run: bool = False,
    disable_babysense_ota: bool = True,
    ota_repo: str = "",
) -> dict:
    root = Path(root).resolve()
    if not root.is_dir():
        raise FileNotFoundError(f"Root mount directory does not exist: {root}")

    site_pkg = _find_hub_site_packages(root)
    hub_dir = site_pkg / "hub"
    manager_path = hub_dir / "peripheral" / "babysense" / "babysense_manager.py"
    babysense_path = hub_dir / "peripheral" / "babysense" / "babysense.py"
    manager_bak = Path(str(manager_path) + ".orig.bak")
    babysense_bak = Path(str(babysense_path) + ".orig.bak")

    # Pre-flight: check required preinstalled packages on hub image
    missing_pkgs = [pkg for pkg in ("aiohttp", "ecdsa") if not (site_pkg / pkg).exists()]
    if missing_pkgs:
        print(f"WARNING: Expected pre-installed packages not found under {site_pkg}: {', '.join(missing_pkgs)}")

    # Pre-flight: validate all hook anchors in memory BEFORE touching any file on SD card!
    mgr_base = (manager_bak if manager_bak.exists() else manager_path).read_text(encoding="utf-8")
    bs_base = (babysense_bak if babysense_bak.exists() else babysense_path).read_text(encoding="utf-8")
    patched_mgr = build_patched_manager(mgr_base)
    patched_bs = build_patched_babysense(bs_base)

    # Validate local source files exist
    for fname in WEB_DEPLOY_FILES:
        if not (WEB_SRC_DIR / fname).exists():
            raise FileNotFoundError(f"Missing source file: {WEB_SRC_DIR / fname}")
    for p in (TAP_SRC_FILE, SYSTEMD_SRC_FILE, AVAHI_SRC_FILE):
        if not p.exists():
            raise FileNotFoundError(f"Missing source file: {p}")

    actions = []
    web_dst_dir = root / "home" / "pi" / "babysense-web"
    tap_dst = hub_dir / "local_tap.py"
    systemd_dir = root / "etc" / "systemd" / "system"
    unit_dst = systemd_dir / "babysense-web.service"
    wants_link = systemd_dir / "multi-user.target.wants" / "babysense-web.service"
    avahi_dst = root / "etc" / "avahi" / "services" / "babysense-web.service"

    def log(msg: str):
        prefix = "[DRY-RUN] " if dry_run else ""
        print(f"{prefix}{msg}")
        actions.append(msg)

    # 1. Deploy web app files (never overwriting sleep.db or certs/)
    log(f"Install web app ({len(WEB_DEPLOY_FILES)} files) -> {web_dst_dir}")
    if not dry_run:
        web_dst_dir.mkdir(parents=True, exist_ok=True)
        _maybe_chown(web_dst_dir, PI_UID, PI_GID)
        for fname in WEB_DEPLOY_FILES:
            src = WEB_SRC_DIR / fname
            dst = web_dst_dir / fname
            shutil.copy2(src, dst)
            os.chmod(dst, 0o755 if fname == "server.py" else 0o644)
            _maybe_chown(dst, PI_UID, PI_GID)
        if ota_repo.strip():
            repo_file = web_dst_dir / "ota_repo.txt"
            repo_file.write_text(ota_repo.strip() + "\n", encoding="utf-8")
            os.chmod(repo_file, 0o644)
            _maybe_chown(repo_file, PI_UID, PI_GID)
            log(f"Configured default OTA repository: {ota_repo.strip()}")

    # 2. Install local_tap.py & patch Babysense hub hooks
    log(f"Install BLE telemetry tap -> {tap_dst}")
    log(f"Patch {manager_path} (backup -> {manager_bak.name})")
    log(f"Patch {babysense_path} (backup -> {babysense_bak.name})")
    if not dry_run:
        shutil.copy2(TAP_SRC_FILE, tap_dst)
        os.chmod(tap_dst, 0o644)
        _maybe_chown(tap_dst, 0, 0)

        if not manager_bak.exists():
            shutil.copy2(manager_path, manager_bak)
        if not babysense_bak.exists():
            shutil.copy2(babysense_path, babysense_bak)

        manager_path.write_text(patched_mgr, encoding="utf-8")
        babysense_path.write_text(patched_bs, encoding="utf-8")
        _maybe_chown(manager_path, 0, 0)
        _maybe_chown(babysense_path, 0, 0)

    # 3. Install & enable systemd service
    log(f"Install & enable systemd service -> {unit_dst}")
    if not dry_run:
        systemd_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy2(SYSTEMD_SRC_FILE, unit_dst)
        os.chmod(unit_dst, 0o644)
        _maybe_chown(unit_dst, 0, 0)

        wants_link.parent.mkdir(parents=True, exist_ok=True)
        if wants_link.exists() or wants_link.is_symlink():
            wants_link.unlink()
        os.symlink("/etc/systemd/system/babysense-web.service", wants_link)

    # 4. Install Avahi mDNS service advertisement (HTTP + HTTPS dual-stack)
    log(f"Install Avahi mDNS service -> {avahi_dst}")
    if not dry_run:
        avahi_dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(AVAHI_SRC_FILE, avahi_dst)
        os.chmod(avahi_dst, 0o644)
        _maybe_chown(avahi_dst, 0, 0)

    # 5. Disable Babysense stock OTA (upparat) & apt-daily timers so hub updates don't overwrite tap
    if disable_babysense_ota:
        upparat_unit = systemd_dir / "upparat.service"
        upparat_bak = systemd_dir / "upparat.service.disabled.bak"
        log(f"Mask Babysense stock OTA service ({upparat_unit} -> /dev/null)")
        if not dry_run:
            if upparat_unit.exists() and not upparat_unit.is_symlink():
                if not upparat_bak.exists():
                    shutil.copy2(upparat_unit, upparat_bak)
                upparat_unit.unlink()
            if not upparat_unit.is_symlink():
                os.symlink("/dev/null", upparat_unit)
            upparat_wants = systemd_dir / "multi-user.target.wants" / "upparat.service"
            if upparat_wants.exists() or upparat_wants.is_symlink():
                upparat_wants.unlink()

        hooks_dir = root / "etc" / "upparat" / "hooks"
        for hook_name in ("download.sh", "install.sh"):
            hp = hooks_dir / hook_name
            if hp.exists():
                log(f"Remove execute bit on {hp}")
                if not dry_run:
                    mode = hp.stat().st_mode
                    os.chmod(hp, mode & ~(stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH))

        timers_dir = systemd_dir / "timers.target.wants"
        for tname in ("apt-daily.timer", "apt-daily-upgrade.timer"):
            tp = timers_dir / tname
            if tp.exists() or tp.is_symlink():
                log(f"Disable {tname}")
                if not dry_run:
                    tp.unlink()

    if not dry_run:
        os.sync() if hasattr(os, "sync") else None

    return {
        "ok": True,
        "dry_run": dry_run,
        "version": (WEB_SRC_DIR / "VERSION").read_text(encoding="utf-8").strip(),
        "actions": actions,
    }


def uninstall_from_root(root: Path, dry_run: bool = False, purge_data: bool = False) -> dict:
    root = Path(root).resolve()
    site_pkg = _find_hub_site_packages(root)
    hub_dir = site_pkg / "hub"
    manager_path = hub_dir / "peripheral" / "babysense" / "babysense_manager.py"
    babysense_path = hub_dir / "peripheral" / "babysense" / "babysense.py"
    manager_bak = Path(str(manager_path) + ".orig.bak")
    babysense_bak = Path(str(babysense_path) + ".orig.bak")
    tap_dst = hub_dir / "local_tap.py"
    systemd_dir = root / "etc" / "systemd" / "system"
    web_dst_dir = root / "home" / "pi" / "babysense-web"

    actions = []

    def log(msg: str):
        prefix = "[DRY-RUN] " if dry_run else ""
        print(f"{prefix}{msg}")
        actions.append(msg)

    # 1. Restore stock Babysense Python files
    for orig, bak in ((manager_path, manager_bak), (babysense_path, babysense_bak)):
        if bak.exists():
            log(f"Restore {orig} from {bak.name}")
            if not dry_run:
                shutil.copy2(bak, orig)
                bak.unlink()
    if tap_dst.exists():
        log(f"Remove {tap_dst}")
        if not dry_run:
            tap_dst.unlink()

    # 2. Remove systemd & Avahi files
    for p in (
        systemd_dir / "multi-user.target.wants" / "babysense-web.service",
        systemd_dir / "babysense-web.service",
        root / "etc" / "avahi" / "services" / "babysense-web.service",
    ):
        if p.exists() or p.is_symlink():
            log(f"Remove {p}")
            if not dry_run:
                p.unlink()

    # 3. Restore stock upparat OTA service & hooks
    upparat_unit = systemd_dir / "upparat.service"
    upparat_bak = systemd_dir / "upparat.service.disabled.bak"
    if upparat_unit.is_symlink() and os.readlink(upparat_unit) == "/dev/null":
        log(f"Unmask {upparat_unit}")
        if not dry_run:
            upparat_unit.unlink()
            if upparat_bak.exists():
                shutil.copy2(upparat_bak, upparat_unit)
                upparat_bak.unlink()
    hooks_dir = root / "etc" / "upparat" / "hooks"
    for hook_name in ("download.sh", "install.sh"):
        hp = hooks_dir / hook_name
        if hp.exists():
            log(f"Restore execute bit on {hp}")
            if not dry_run:
                os.chmod(hp, hp.stat().st_mode | 0o755)

    # 4. Remove web app files (keep sleep.db unless --purge-data)
    if web_dst_dir.exists():
        if purge_data:
            log(f"Remove entire {web_dst_dir} (including sleep.db and certs)")
            if not dry_run:
                shutil.rmtree(web_dst_dir)
        else:
            log(f"Remove app code in {web_dst_dir} (preserving sleep.db & certs)")
            if not dry_run:
                for fname in WEB_DEPLOY_FILES + ["ota_repo.txt", ".ota_last_result.json"]:
                    fp = web_dst_dir / fname
                    if fp.exists():
                        fp.unlink()
                shutil.rmtree(web_dst_dir / ".prev_release", ignore_errors=True)
                shutil.rmtree(web_dst_dir / "__pycache__", ignore_errors=True)

    return {"ok": True, "dry_run": dry_run, "actions": actions}


def main():
    parser = argparse.ArgumentParser(
        description="Install or uninstall Babysense Local Sleep Tracker on a mounted microSD card (BPI-ROOT)."
    )
    parser.add_argument("root", help="Mount path of the Babysense Hub BPI-ROOT (ext4) partition")
    parser.add_argument("--dry-run", action="store_true", help="Validate anchors and preview actions without modifying files")
    parser.add_argument("--uninstall", action="store_true", help="Revert hub back to stock from .orig.bak backups")
    parser.add_argument("--purge-data", action="store_true", help="With --uninstall, also delete sleep.db and certs")
    parser.add_argument("--keep-babysense-ota", action="store_true", help="Do not disable Babysense stock upparat OTA service")
    parser.add_argument("--repo", default="", help="Optional GitHub 'owner/repo' to pre-configure in-app OTA updates")
    args = parser.parse_args()

    try:
        if args.uninstall:
            res = uninstall_from_root(Path(args.root), dry_run=args.dry_run, purge_data=args.purge_data)
            print("\nUninstall complete." if not args.dry_run else "\nDry-run complete (no files modified).")
        else:
            res = install_to_root(
                Path(args.root),
                dry_run=args.dry_run,
                disable_babysense_ota=not args.keep_babysense_ota,
                ota_repo=args.repo,
            )
            if args.dry_run:
                print("\nDry-run complete — all firmware hook anchors matched! Re-run without --dry-run to install.")
            else:
                print(
                    f"\nInstalled Babysense Sleep Tracker v{res['version']} successfully!\n"
                    f"Safely eject the microSD card, reinsert it into the Babysense Hub, power on,\n"
                    f"and open http://babysensehub.local/ (or https://babysensehub.local/) in your browser."
                )
    except Exception as e:
        print(f"ERROR: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
