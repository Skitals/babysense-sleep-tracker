#!/usr/bin/env python3
"""Idempotently installs the lightweight local_tap hooks into the Babysense hub package."""

import os
import py_compile
import shutil
import sys

HUB_DIR = "/usr/local/lib/python3.9/site-packages/hub"
TAP_SRC = "/tmp/local_tap.py"
TAP_DST = os.path.join(HUB_DIR, "local_tap.py")
MANAGER_PATH = os.path.join(HUB_DIR, "peripheral", "babysense", "babysense_manager.py")
BABYSENSE_PATH = os.path.join(HUB_DIR, "peripheral", "babysense", "babysense.py")


def backup_once(path):
    bak = path + ".orig.bak"
    if not os.path.exists(bak):
        shutil.copy2(path, bak)
        print(f"Backed up {path} -> {bak}")
    else:
        # Always patch cleanly from original backup so re-runs are idempotent
        shutil.copy2(bak, path)
        print(f"Restored clean baseline from {bak}")


def replace_once(text, target, replacement, label):
    if target not in text:
        raise RuntimeError(f"Could not find hook anchor '{label}' in file")
    return text.replace(target, replacement, 1)


def patch_manager(path):
    with open(path, "r", encoding="utf-8", newline="") as f:
        text = f.read()

    nl = "\r\n" if "\r\n" in text else "\n"

    text = replace_once(
        text,
        f"from hub.config.config import HubConfig{nl}",
        f"from hub.config.config import HubConfig{nl}from hub import local_tap{nl}",
        "manager import",
    )

    text = replace_once(
        text,
        f"            self._babysense = babysense{nl}",
        f"            self._babysense = babysense{nl}            local_tap.register_babysense(self._babysense){nl}",
        "set_babysense",
    )

    text = replace_once(
        text,
        f"    def _on_babysense_state(self, new_state: BabysenseState, old_state: BabysenseState):{nl}",
        f"    def _on_babysense_state(self, new_state: BabysenseState, old_state: BabysenseState):{nl}"
        f"        local_tap.emit('state_change', {{'old_state': old_state.to_dict(), 'new_state': new_state.to_dict()}}){nl}",
        "_on_babysense_state",
    )

    text = replace_once(
        text,
        f'            "dfu": self._dfu_controller.get_status()}}){nl}',
        f'            "dfu": self._dfu_controller.get_status()}}){nl}'
        f'        local_tap.emit("device_info", {{"device_id": self.babysense_id, "device_time": self._babysense.get_device_time(), '
        f'"session_index": self._babysense.get_session_index(), "fw_version": str(self._babysense.get_fw_version()), '
        f'"led_brightness": self._babysense.get_led_brightness()}}){nl}',
        "on_init_params",
    )

    text = replace_once(
        text,
        f"        self._last_rt = dump{nl}",
        f"        self._last_rt = dump{nl}        local_tap.emit('realtime_dump', dump){nl}",
        "on_realtime_dump",
    )

    text = replace_once(
        text,
        f'    def on_dump(self, dump):{nl}        logger.trace("publish dump"){nl}',
        f'    def on_dump(self, dump):{nl}        logger.trace("publish dump"){nl}        local_tap.emit("dump", dump){nl}',
        "on_dump",
    )

    text = replace_once(
        text,
        f"        self._last_dump = batch[-1]{nl}",
        f"        self._last_dump = batch[-1]{nl}        local_tap.emit('dump_batch', batch){nl}",
        "on_dump_batch",
    )

    text = replace_once(
        text,
        f'        logger.debug("publish connection status: connected={{}}", connected){nl}',
        f'        logger.debug("publish connection status: connected={{}}", connected){nl}'
        f'        local_tap.emit("connection", {{"connected": connected, "rssi": self._babysense.get_ble_device().rssi if (self._babysense and self._babysense.get_ble_device()) else None}}){nl}',
        "on_device_connection_change",
    )

    with open(path, "w", encoding="utf-8", newline="") as f:
        f.write(text)


def patch_babysense(path):
    with open(path, "r", encoding="utf-8", newline="") as f:
        text = f.read()

    nl = "\r\n" if "\r\n" in text else "\n"

    text = replace_once(
        text,
        f"from loguru import logger{nl}",
        f"from loguru import logger{nl}from hub import local_tap{nl}",
        "babysense import",
    )

    text = replace_once(
        text,
        f"        self._dump_handler.set_stream_values(stream_values){nl}",
        f"        self._dump_handler.set_stream_values(stream_values){nl}        local_tap.emit('stream_values', stream_values){nl}",
        "on_stream_values",
    )

    text = replace_once(
        text,
        f"            self._commClient.send_stream_request([COMM_STREAM_CALCULATED_RATE_HRT,COMM_STREAM_CALCULATED_RATE_RESP],enable){nl}"
        f"            count += 1{nl}",
        f"            self._commClient.send_stream_request([COMM_STREAM_CALCULATED_RATE_HRT,COMM_STREAM_CALCULATED_RATE_RESP],enable){nl}"
        f"            count += 1{nl}"
        f"        local_tap.emit('stream_toggle', {{'enable': bool(enable)}}){nl}",
        "set_heart_resp_stream",
    )

    with open(path, "w", encoding="utf-8", newline="") as f:
        f.write(text)


def main():
    shutil.copy2(TAP_SRC, TAP_DST)
    os.chmod(TAP_DST, 0o644)
    print(f"Installed {TAP_DST}")

    backup_once(MANAGER_PATH)
    backup_once(BABYSENSE_PATH)

    try:
        patch_manager(MANAGER_PATH)
        patch_babysense(BABYSENSE_PATH)
        for p in (TAP_DST, MANAGER_PATH, BABYSENSE_PATH):
            py_compile.compile(p, doraise=True)
            print(f"Compiled OK: {p}")
    except Exception as e:
        print(f"ERROR during patch/compile: {e}", file=sys.stderr)
        shutil.copy2(MANAGER_PATH + ".orig.bak", MANAGER_PATH)
        shutil.copy2(BABYSENSE_PATH + ".orig.bak", BABYSENSE_PATH)
        print("Restored original backups.", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
