"""Lightweight local telemetry tap for the Babysense hub.

Emits decoded Babysense dumps, live breathing/heart-rate stream values,
state transitions, and connection events to a local UDP listener
(127.0.0.1:8765) and maintains an atomic RAM-backed snapshot at
/run/babysense_live.json.

All operations are strictly exception-guarded and non-blocking so the
hub process is never disrupted.
"""

import asyncio
import json
import os
import socket
import threading
import time
from collections import deque

UDP_TARGET = ("127.0.0.1", 8765)
CONTROL_BIND = ("127.0.0.1", 8766)
STATE_FILE = "/run/babysense_live.json"
MAX_UDP_BYTES = 58000

_lock = threading.Lock()
_sock = None
_babysense_ref = None
_control_started = False

_snapshot = {
    "updated_at": None,
    "last_sample_world_time": 0,
    "connected": None,
    "rssi": None,
    "device_info": {},
    "heart_resp_stream_enabled": False,
    "device_status": {},
    "battery_status": {},
    "rates": {"resp": None, "hrt": None},
    "raw_stream_values": {},
    "latest_realtime_dump": None,
    "latest_dump": None,
    "recent_events": [],
}
_recent_events = deque(maxlen=50)


def _json_default(obj):
    if hasattr(obj, "value"):
        return obj.value
    return str(obj)


def _get_sock():
    global _sock
    if _sock is None:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.setblocking(False)
        _sock = s
    return _sock


def _send_udp(envelope: dict):
    try:
        payload = json.dumps(envelope, default=_json_default).encode("utf-8")
        if len(payload) > MAX_UDP_BYTES:
            # Trim large raw arrays if needed while keeping summary fields
            trimmed = dict(envelope)
            data = trimmed.get("data")
            if isinstance(data, dict) and "raw_dump" in data:
                dcopy = dict(data)
                dcopy["raw_dump_keys"] = list(dcopy["raw_dump"].keys())
                dcopy.pop("raw_dump", None)
                trimmed["data"] = dcopy
                payload = json.dumps(trimmed, default=_json_default).encode("utf-8")
        if len(payload) <= MAX_UDP_BYTES:
            _get_sock().sendto(payload, UDP_TARGET)
    except Exception:
        pass


def _write_snapshot():
    try:
        tmp_path = f"{STATE_FILE}.tmp"
        snap = dict(_snapshot)
        snap["recent_events"] = list(_recent_events)
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(snap, f, default=_json_default)
        os.chmod(tmp_path, 0o644)
        os.replace(tmp_path, STATE_FILE)
    except Exception:
        pass


class _ControlProtocol(asyncio.DatagramProtocol):
    def datagram_received(self, data, addr):
        try:
            msg = json.loads(data.decode("utf-8"))
            cmd = msg.get("cmd")
            if cmd == "set_stream":
                enable = bool(msg.get("enable", False))
                bs = _babysense_ref
                if bs is not None:
                    asyncio.create_task(_apply_stream_toggle(bs, enable))
            elif cmd == "get_state":
                with _lock:
                    _send_udp({"type": "snapshot", "ts": time.time(), "data": dict(_snapshot)})
        except Exception:
            pass


async def _apply_stream_toggle(bs, enable: bool):
    try:
        await bs.set_heart_resp_stream(enable=enable)
        with _lock:
            _snapshot["heart_resp_stream_enabled"] = enable
            _snapshot["updated_at"] = time.time()
            _recent_events.append({
                "ts": time.time(),
                "type": "stream_toggle",
                "enable": enable,
            })
            _write_snapshot()
        _send_udp({"type": "stream_toggle", "ts": time.time(), "data": {"enable": enable}})
    except Exception:
        pass


def _ensure_control_listener():
    global _control_started
    if _control_started:
        return
    try:
        loop = asyncio.get_running_loop()
        _control_started = True

        async def _start():
            try:
                await loop.create_datagram_endpoint(
                    lambda: _ControlProtocol(),
                    local_addr=CONTROL_BIND,
                )
            except Exception:
                pass

        loop.create_task(_start())
    except Exception:
        pass


def register_babysense(bs):
    global _babysense_ref
    try:
        _babysense_ref = bs
        _ensure_control_listener()
    except Exception:
        pass


def emit(event_type: str, data):
    try:
        _ensure_control_listener()
        now = time.time()
        with _lock:
            _snapshot["updated_at"] = now
            if event_type == "realtime_dump" and isinstance(data, dict):
                _snapshot["latest_realtime_dump"] = data
                swt = data.get("sample_world_time") or 0
                if swt >= (_snapshot.get("last_sample_world_time") or 0):
                    _snapshot["last_sample_world_time"] = swt
                if "device_status" in data:
                    _snapshot["device_status"] = data["device_status"]
                if "battery_status" in data:
                    _snapshot["battery_status"] = data["battery_status"]
                if "rates" in data:
                    _snapshot["rates"] = data["rates"]
                _snapshot["connected"] = True
            elif event_type == "dump" and isinstance(data, dict):
                compact = {k: v for k, v in data.items() if k != "raw_dump"}
                if isinstance(data.get("raw_dump"), dict):
                    raw = data["raw_dump"]
                    compact["raw_keys"] = list(raw.keys())
                    if "105" in raw:
                        compact["motion"] = {"signal": raw["105"]}
                    rates = {}
                    if "123" in raw and raw["123"]:
                        rates["resp"] = raw["123"][0]
                    if "124" in raw and raw["124"]:
                        rates["hrt"] = raw["124"][0]
                    if rates:
                        compact["rates"] = rates
                _snapshot["latest_dump"] = compact
                swt = data.get("sample_world_time") or 0
                if swt >= (_snapshot.get("last_sample_world_time") or 0):
                    _snapshot["last_sample_world_time"] = swt
                    if "device_status" in data:
                        _snapshot["device_status"] = data["device_status"]
                    if "battery_status" in data:
                        _snapshot["battery_status"] = data["battery_status"]
                data = compact
            elif event_type == "dump_batch" and isinstance(data, list) and data:
                last = data[-1]
                if isinstance(last, dict):
                    compact = {k: v for k, v in last.items() if k != "raw_dump"}
                    if isinstance(last.get("raw_dump"), dict):
                        raw = last["raw_dump"]
                        compact["raw_keys"] = list(raw.keys())
                        if "105" in raw:
                            compact["motion"] = {"signal": raw["105"]}
                        rates = {}
                        if "123" in raw and raw["123"]:
                            rates["resp"] = raw["123"][0]
                        if "124" in raw and raw["124"]:
                            rates["hrt"] = raw["124"][0]
                        if rates:
                            compact["rates"] = rates
                    _snapshot["latest_dump"] = compact
                    swt = last.get("sample_world_time") or 0
                    if swt >= (_snapshot.get("last_sample_world_time") or 0):
                        _snapshot["last_sample_world_time"] = swt
                        if "device_status" in last:
                            _snapshot["device_status"] = last["device_status"]
                        if "battery_status" in last:
                            _snapshot["battery_status"] = last["battery_status"]
                    data = {"count": len(data), "last": compact}
            elif event_type == "stream_values" and isinstance(data, dict):
                _snapshot["raw_stream_values"] = data
                rates = dict(_snapshot.get("rates") or {})
                if "123" in data and data["123"]:
                    rates["resp"] = data["123"][0]
                if "124" in data and data["124"]:
                    rates["hrt"] = data["124"][0]
                _snapshot["rates"] = rates
                _snapshot["heart_resp_stream_enabled"] = True
            elif event_type == "device_info" and isinstance(data, dict):
                _snapshot["device_info"] = data
                _recent_events.append({"ts": now, "type": event_type, "data": data})
            elif event_type == "connection" and isinstance(data, dict):
                _snapshot["connected"] = data.get("connected")
                if data.get("rssi") is not None:
                    _snapshot["rssi"] = data.get("rssi")
                _recent_events.append({"ts": now, "type": event_type, "data": data})
            elif event_type == "state_change" and isinstance(data, dict):
                if "new_state" in data:
                    _snapshot["device_status"] = data["new_state"]
                _recent_events.append({"ts": now, "type": event_type, "data": data})
            elif event_type == "stream_toggle" and isinstance(data, dict):
                _snapshot["heart_resp_stream_enabled"] = bool(data.get("enable"))
                _recent_events.append({"ts": now, "type": event_type, "data": data})

            _write_snapshot()

        _send_udp({"type": event_type, "ts": now, "data": data})
    except Exception:
        pass
