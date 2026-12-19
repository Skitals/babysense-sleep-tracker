#!/usr/bin/env python3
"""Local live web dashboard & sleep-tracking server for Babysense Hub.

Runs as a standalone aiohttp service (default port 80) accessible at
http://babysensehub.local. Receives live telemetry over localhost UDP
from hub.local_tap, runs the persistent SQLite SleepTracker state machine,
and streams live updates to browsers via Server-Sent Events (SSE).
"""

import ast
import asyncio
import json
import os
import re
import signal
import socket
import time
from collections import deque
from pathlib import Path

from aiohttp import web

from certs import DEFAULT_CERT_DIR, create_ssl_context
from ota_updater import OTAManager
from sleep_tracker import DEFAULT_DB_PATH, SleepTracker
from vitals_dsp import VitalsDSP
from web_push import PushManager

HTTP_HOST = os.environ.get("BABYSENSE_WEB_HOST") or None
HTTP_PORT = int(os.environ.get("BABYSENSE_WEB_PORT", "80"))
HTTPS_PORT = int(os.environ.get("BABYSENSE_HTTPS_PORT", "443"))
CERT_DIR = Path(os.environ.get("BABYSENSE_CERT_DIR", str(DEFAULT_CERT_DIR)))
UDP_LISTEN = ("127.0.0.1", 8765)
UDP_CONTROL = ("127.0.0.1", 8766)
LIVE_STATE_FILE = Path("/run/babysense_live.json")
HUB_LOG_FILE = Path("/home/pi/.hub/hub.log")
HUB_PID_FILE = Path("/home/pi/.hub/hub.pid")
SLEEP_DB_PATH = Path(os.environ.get("BABYSENSE_SLEEP_DB", str(DEFAULT_DB_PATH)))
STATIC_DIR = Path(__file__).resolve().parent

POWER_STATES = {
    0: "Idle",
    1: "Sleep",
    2: "Standby",
    3: "Sensing",
    4: "Testing",
    5: "Registration",
    6: "System Error",
    255: "Unknown",
}

BATTERY_STATES = {
    0: "High",
    1: "Low",
    2: "Critical",
    3: "Fatal",
    255: "Unknown",
}

FRAME_CODES = {
    0: "Idle",
    1: "Alarm Clicks",
    2: "Alarm",
    3: "Alarm Locked",
    255: "Unknown",
}

TS_CODES = {
    0: "Heartbeat + Respiration",
    1: "Heartbeat Only",
    2: "Saturation / Movement",
    3: "No Signal",
    255: "Unknown",
}

SAMPLE_RATES = {
    0: "Low (~41s)",
    1: "High (~1s)",
    255: "Unknown",
}


def decode_status(ds: dict) -> dict:
    if not isinstance(ds, dict):
        return {}
    ps = ds.get("power_state")
    bs = ds.get("battery_state")
    fc = ds.get("frame_code")
    ts = ds.get("ts_code")
    sr = ds.get("sample_rate")
    bv = ds.get("battery_value")
    return {
        "power_state": ps,
        "power_state_label": POWER_STATES.get(ps, str(ps)),
        "battery_state": bs,
        "battery_state_label": BATTERY_STATES.get(bs, str(bs)),
        "battery_value": round(bv, 1) if isinstance(bv, (int, float)) and bv >= 0 else None,
        "frame_code": fc,
        "frame_code_label": FRAME_CODES.get(fc, str(fc)),
        "ts_code": ts,
        "ts_code_label": TS_CODES.get(ts, str(ts)),
        "sample_rate": sr,
        "sample_rate_label": SAMPLE_RATES.get(sr, str(sr)),
    }


def read_system_health() -> dict:
    health = {}
    try:
        temp_raw = Path("/sys/class/thermal/thermal_zone0/temp").read_text().strip()
        temp_c = float(temp_raw)
        health["cpu_temp_c"] = round(temp_c / 1000.0 if temp_c > 200 else temp_c, 1)
    except Exception:
        health["cpu_temp_c"] = None

    try:
        uptime_s = float(Path("/proc/uptime").read_text().split()[0])
        health["uptime_sec"] = int(uptime_s)
    except Exception:
        health["uptime_sec"] = None

    try:
        meminfo = {}
        for line in Path("/proc/meminfo").read_text().splitlines():
            parts = line.split()
            if len(parts) >= 2:
                meminfo[parts[0].rstrip(":")] = int(parts[1])
        total = meminfo.get("MemTotal", 0)
        avail = meminfo.get("MemAvailable", meminfo.get("MemFree", 0))
        if total > 0:
            health["mem_used_pct"] = round(((total - avail) / total) * 100.0, 1)
            health["mem_total_mb"] = round(total / 1024.0, 0)
    except Exception:
        health["mem_used_pct"] = None

    try:
        if HUB_PID_FILE.exists():
            pid = int(HUB_PID_FILE.read_text().strip())
            health["hub_pid"] = pid
            health["hub_running"] = Path(f"/proc/{pid}").exists()
        else:
            health["hub_pid"] = None
            health["hub_running"] = False
    except Exception:
        health["hub_running"] = None

    return health


def send_control_cmd(payload: dict):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.sendto(json.dumps(payload).encode("utf-8"), UDP_CONTROL)
    finally:
        s.close()


class TelemetryStore:
    def __init__(self, db_path: Path = SLEEP_DB_PATH):
        self.updated_at = None
        self.last_realtime_at = None
        self.last_sample_world_time = 0
        self.connected = None
        self.rssi = None
        self.device_info = {}
        self.heart_resp_stream_enabled = False
        self.device_status = {}
        self.battery_status = {}
        self.rates = {"resp": None, "hrt": None}
        self.rates_source = "none"
        self.vitals_dsp = VitalsDSP()
        self.hd_summary = {"mean": None, "variance": None}
        self.latest_page = None
        self.latest_realtime_dump = None
        self.latest_dump = None
        self.motion_samples = deque(maxlen=350)  # ~5s @ 70 Hz
        self.history = deque(maxlen=300)         # rolling telemetry points
        self.events = deque(maxlen=80)
        self.packet_count = 0
        self._last_sse_broadcast_ts = 0.0
        self._last_motion_chunk = []
        self.sse_clients = []  # ordered list of asyncio.Queue (max 10)

        self.push_manager = PushManager(db_path=db_path)
        self.ota = OTAManager(
            app_dir=STATIC_DIR,
            health_url=f"http://127.0.0.1:{HTTP_PORT}/api/state",
        )
        self.tracker = SleepTracker(
            db_path=db_path,
            on_stream_control=self._on_auto_stream_control,
            on_session_event=self._on_tracker_event,
            on_push_event=self._on_push_event,
        )

    def _on_auto_stream_control(self, enable: bool):
        try:
            send_control_cmd({"cmd": "set_stream", "enable": enable})
        except Exception:
            pass

    def _on_tracker_event(self, category: str, message: str, severity: str = "info"):
        self._push_event(category, message, severity=severity)
        if category in ("sleep_session", "sleep_summary", "sleep_state", "sleep_alarm"):
            self._broadcast_sse(category)

    def _on_push_event(self, kind: str, title: str, body: str, url: str = "/"):
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(self.push_manager.broadcast(kind, title, body, url=url))
        except Exception:
            pass

    def load_initial(self):
        self._load_hub_log_history()
        self._load_live_snapshot()

    def _load_hub_log_history(self):
        """Parse recent state/connection/battery/alarm events from hub.log tail."""
        if not HUB_LOG_FILE.exists():
            return
        try:
            size = HUB_LOG_FILE.stat().st_size
            read_len = min(size, 2_500_000)
            with open(HUB_LOG_FILE, "rb") as f:
                if size > read_len:
                    f.seek(size - read_len)
                chunk = f.read().decode("utf-8", errors="ignore")

            ansi_re = re.compile(r"\x1b\[[0-9;]*m")
            ev_re = re.compile(
                r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d+)\s+\|\s+\w+\s+\|\s+Posting hub event with data:\s*(\{.*\})$"
            )
            for line in chunk.splitlines():
                clean = ansi_re.sub("", line).strip()
                m = ev_re.match(clean)
                if not m:
                    continue
                ts_str, dict_str = m.group(1), m.group(2)
                try:
                    payload = ast.literal_eval(dict_str)
                except Exception:
                    continue
                if payload.get("device_type") != "babysense":
                    continue
                cat = payload.get("category")
                data = payload.get("data") or {}
                ds = data.get("device_state") or {}
                msg = self._format_log_event(cat, data, ds)
                self.events.append({
                    "ts_str": ts_str[:19],
                    "ts": (payload.get("timestamp") or 0) / 1000.0,
                    "category": cat,
                    "message": msg,
                    "severity": "alert" if cat == "alarm" else "info",
                })
                if cat == "device_connection":
                    if self.connected is None:
                        self.connected = bool(data.get("state"))
                    if self.rssi is None and data.get("rssi") is not None:
                        self.rssi = data.get("rssi")
                if ds and not self.device_status:
                    self.device_status = ds
        except Exception:
            pass

    @staticmethod
    def _format_log_event(cat: str, data: dict, ds: dict) -> str:
        if cat == "device_connection":
            st = "Connected" if data.get("state") else "Disconnected"
            rssi = data.get("rssi")
            return f"BLE {st}" + (f" (RSSI {rssi} dBm)" if rssi is not None else "")
        if cat == "device_power":
            ps = ds.get("power_state")
            label = POWER_STATES.get(ps, "Sensing" if data.get("state") else "Standby")
            return f"Power state -> {label}"
        if cat == "battery":
            pct = data.get("percentage")
            pct_str = f" ({pct:.1f}%)" if isinstance(pct, (int, float)) else ""
            return f"Battery -> {data.get('state', 'Unknown')}{pct_str}"
        if cat == "alarm":
            return "ALARM triggered!"
        return f"{cat}: {json.dumps(data, default=str)[:120]}"

    def _load_live_snapshot(self):
        if not LIVE_STATE_FILE.exists():
            return
        try:
            snap = json.loads(LIVE_STATE_FILE.read_text(encoding="utf-8"))
            self.updated_at = snap.get("updated_at")
            self.last_sample_world_time = snap.get("last_sample_world_time") or 0
            if snap.get("connected") is not None:
                self.connected = snap.get("connected")
            if snap.get("rssi") is not None:
                self.rssi = snap.get("rssi")
            if snap.get("device_info"):
                self.device_info = snap["device_info"]
            self.heart_resp_stream_enabled = bool(snap.get("heart_resp_stream_enabled", False))
            if snap.get("device_status"):
                self.device_status = snap["device_status"]
            if snap.get("battery_status"):
                self.battery_status = snap["battery_status"]
            if snap.get("rates"):
                self.rates = snap["rates"]

            rt = snap.get("latest_realtime_dump")
            if isinstance(rt, dict):
                self.latest_realtime_dump = rt
                self.last_realtime_at = (rt.get("current_world_time") or 0) / 1000.0 or self.updated_at
                self.hd_summary = rt.get("hd_summary") or self.hd_summary
                self.latest_page = f"{rt.get('page')}.{rt.get('sub_page')}"
                sig = (rt.get("motion") or {}).get("signal") or []
                for v in sig:
                    self.motion_samples.append(v)
                self._append_history_point(rt)

            if isinstance(snap.get("latest_dump"), dict):
                self.latest_dump = snap["latest_dump"]
        except Exception:
            pass

    def _append_history_point(self, dump: dict):
        ds = dump.get("device_status") or {}
        bs = dump.get("battery_status") or {}
        hd = dump.get("hd_summary") or {}
        rates = dump.get("rates") or self.rates or {}
        ts = (dump.get("sample_world_time") or 0) / 1000.0
        if ts <= 0:
            ts = time.time()
        self.history.append({
            "ts": round(ts, 2),
            "variance": round(hd.get("variance"), 3) if isinstance(hd.get("variance"), (int, float)) else None,
            "mean": round(hd.get("mean"), 1) if isinstance(hd.get("mean"), (int, float)) else None,
            "resp": rates.get("resp"),
            "hrt": rates.get("hrt"),
            "battery_avg": round(ds.get("battery_value"), 1) if isinstance(ds.get("battery_value"), (int, float)) else None,
            "battery_1": round(bs.get("battery_1"), 1) if isinstance(bs.get("battery_1"), (int, float)) else None,
            "battery_2": round(bs.get("battery_2"), 1) if isinstance(bs.get("battery_2"), (int, float)) else None,
            "power_state": ds.get("power_state"),
            "ts_code": ds.get("ts_code"),
            "frame_code": ds.get("frame_code"),
        })

    def _push_event(self, category: str, message: str, ts: float = None, severity: str = "info"):
        t = ts or time.time()
        self.events.append({
            "ts": round(t, 2),
            "ts_str": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(t)),
            "category": category,
            "message": message,
            "severity": severity,
        })

    def _battery_pct_from(self, ds: dict, bs: dict):
        bv = ds.get("battery_value") if isinstance(ds, dict) else None
        if isinstance(bv, (int, float)) and bv >= 0:
            return float(bv)
        if isinstance(bs, dict):
            vals = [v for v in (bs.get("battery_1"), bs.get("battery_2")) if isinstance(v, (int, float)) and v >= 0]
            if vals:
                return float(min(vals))
        return None

    def ingest(self, envelope: dict):
        ev_type = envelope.get("type")
        data = envelope.get("data")
        now = envelope.get("ts") or time.time()
        self.updated_at = now
        self.packet_count += 1

        if ev_type == "realtime_dump" and isinstance(data, dict):
            self.latest_realtime_dump = data
            self.last_realtime_at = now
            self.connected = True
            swt = data.get("sample_world_time") or 0
            if swt >= self.last_sample_world_time:
                self.last_sample_world_time = swt
            ds = data.get("device_status") or self.device_status
            bs = data.get("battery_status") or self.battery_status
            hd = data.get("hd_summary") or self.hd_summary
            if "device_status" in data:
                self.device_status = ds
            if "battery_status" in data:
                self.battery_status = bs
            if "hd_summary" in data:
                self.hd_summary = hd
            sig = (data.get("motion") or {}).get("signal") or []
            for v in sig:
                self.motion_samples.append(v)

            sample_ts = swt / 1000.0 if swt > 0 else now
            if abs(sample_ts - now) > 120:
                sample_ts = now

            # Compute Standby DSP vitals from raw ~62.5 Hz waveform
            dsp_resp, dsp_hrt = self.vitals_dsp.add_chunk(sample_ts, sig, ds.get("sample_rate"))

            # Prefer native monitor rates (123/124) when non-zero; fall back to Standby DSP
            raw_r = data.get("rates") or {}
            native_resp = raw_r.get("resp") if (raw_r.get("resp") or 0) > 0 else None
            native_hrt = raw_r.get("hrt") if (raw_r.get("hrt") or 0) > 0 else None
            eff_resp = native_resp if native_resp is not None else dsp_resp
            eff_hrt = native_hrt if native_hrt is not None else dsp_hrt
            self.rates = {"resp": eff_resp or 0, "hrt": eff_hrt or 0}
            if native_resp is not None or native_hrt is not None:
                self.rates_source = "sensor"
            elif dsp_resp is not None or dsp_hrt is not None:
                self.rates_source = "dsp"
            else:
                self.rates_source = "none"

            self.latest_page = f"{data.get('page')}.{data.get('sub_page')}"
            self._last_motion_chunk = list(sig)
            data_with_rates = dict(data)
            data_with_rates["rates"] = self.rates
            self._append_history_point(data_with_rates)

            # Feed SleepTracker state machine
            self.tracker.ingest_sample(
                ts=sample_ts,
                power_state=ds.get("power_state"),
                sample_rate=ds.get("sample_rate"),
                ts_code=ds.get("ts_code"),
                frame_code=ds.get("frame_code"),
                variance=hd.get("variance"),
                resp_rpm=eff_resp,
                hrt_bpm=eff_hrt,
                battery_pct=self._battery_pct_from(ds, bs),
                mean_val=hd.get("mean"),
            )

        elif ev_type == "dump" and isinstance(data, dict):
            self.latest_dump = data
            swt = data.get("sample_world_time") or 0
            if swt >= self.last_sample_world_time:
                self.last_sample_world_time = swt
                if "device_status" in data:
                    self.device_status = data["device_status"]
                if "battery_status" in data:
                    self.battery_status = data["battery_status"]
                if "hd_summary" in data:
                    self.hd_summary = data["hd_summary"]
                self.latest_page = f"{data.get('page')}.{data.get('sub_page')}"

        elif ev_type == "dump_batch" and isinstance(data, dict):
            last = data.get("last")
            if isinstance(last, dict):
                self.latest_dump = last
                swt = last.get("sample_world_time") or 0
                if swt >= self.last_sample_world_time:
                    self.last_sample_world_time = swt
                    if "device_status" in last:
                        self.device_status = last["device_status"]
                    if "battery_status" in last:
                        self.battery_status = last["battery_status"]
                    if "hd_summary" in last:
                        self.hd_summary = last["hd_summary"]

        elif ev_type == "stream_values" and isinstance(data, dict):
            self.heart_resp_stream_enabled = True
            r_val = data["123"][0] if ("123" in data and data["123"]) else 0
            h_val = data["124"][0] if ("124" in data and data["124"]) else 0
            if r_val > 0 or h_val > 0:
                rates = dict(self.rates or {})
                if r_val > 0:
                    rates["resp"] = r_val
                if h_val > 0:
                    rates["hrt"] = h_val
                self.rates = rates
                self.rates_source = "sensor"
            else:
                # Standby zero-value heartbeat packet — no need to trigger redundant SSE broadcast
                return

        elif ev_type == "stream_toggle" and isinstance(data, dict):
            enabled = bool(data.get("enable"))
            self.heart_resp_stream_enabled = enabled
            self._push_event("stream", f"Live breathing/HR stream -> {'ON' if enabled else 'OFF'}", now)

        elif ev_type == "device_info" and isinstance(data, dict):
            self.device_info = data
            self._push_event(
                "device_info",
                f"Initialized Babysense {data.get('device_id')} (FW {data.get('fw_version')})",
                now,
            )

        elif ev_type == "connection" and isinstance(data, dict):
            self.connected = bool(data.get("connected"))
            if data.get("rssi") is not None:
                self.rssi = data.get("rssi")
            msg = "BLE Connected" if self.connected else "BLE Disconnected"
            if self.rssi is not None:
                msg += f" (RSSI {self.rssi} dBm)"
            self._push_event("device_connection", msg, now, severity="warn" if not self.connected else "info")

        elif ev_type == "state_change" and isinstance(data, dict):
            old_s = data.get("old_state") or {}
            new_s = data.get("new_state") or {}
            if new_s:
                self.device_status = new_s
            changes = []
            if old_s.get("power_state") != new_s.get("power_state"):
                changes.append(
                    f"Power: {POWER_STATES.get(old_s.get('power_state'), '?')} -> {POWER_STATES.get(new_s.get('power_state'), '?')}"
                )
            if old_s.get("battery_state") != new_s.get("battery_state"):
                changes.append(
                    f"Battery: {BATTERY_STATES.get(old_s.get('battery_state'), '?')} -> {BATTERY_STATES.get(new_s.get('battery_state'), '?')}"
                )
            if old_s.get("frame_code") != new_s.get("frame_code"):
                changes.append(
                    f"Alarm: {FRAME_CODES.get(old_s.get('frame_code'), '?')} -> {FRAME_CODES.get(new_s.get('frame_code'), '?')}"
                )
            if changes:
                sev = "alert" if new_s.get("frame_code", 0) not in (0, 255) else "info"
                self._push_event("state_change", " | ".join(changes), now, severity=sev)

        self._broadcast_sse(ev_type)

    def snapshot(self) -> dict:
        bs = self.battery_status or {}
        b1 = bs.get("battery_1")
        b2 = bs.get("battery_2")
        hd = self.hd_summary or {}
        now = time.time()
        sessions = self.tracker.list_sessions(limit=15)
        latest_completed = next((s for s in sessions if s.get("status") == "completed"), None)
        return {
            "server_time": now,
            "updated_at": self.updated_at,
            "last_realtime_at": self.last_realtime_at,
            "connected": self.connected,
            "rssi": self.rssi,
            "device_info": self.device_info,
            "heart_resp_stream_enabled": self.heart_resp_stream_enabled,
            "device_status": decode_status(self.device_status),
            "battery_status": {
                "battery_1": round(b1, 1) if isinstance(b1, (int, float)) else None,
                "battery_2": round(b2, 1) if isinstance(b2, (int, float)) else None,
            },
            "rates": self.rates,
            "rates_source": self.rates_source,
            "dsp": {
                "fs_hz": round(self.vitals_dsp.fs, 1),
                "resp_snr": self.vitals_dsp.resp_confidence,
                "hr_snr": self.vitals_dsp.hr_confidence,
            },
            "hd_summary": {
                "mean": round(hd.get("mean"), 2) if isinstance(hd.get("mean"), (int, float)) else None,
                "variance": round(hd.get("variance"), 3) if isinstance(hd.get("variance"), (int, float)) else None,
            },
            "latest_page": self.latest_page,
            "packet_count": self.packet_count,
            "motion_samples": list(self.motion_samples),
            "history": list(self.history),
            "events": list(reversed(self.events)),
            "sleep": {
                "phase": self.tracker.phase,
                "active_session": self.tracker.get_active_summary(now),
                "latest_completed_id": latest_completed["id"] if latest_completed else None,
                "session_count_total": len(sessions),
                "stats_24h": self.tracker.get_24h_stats(now),
                "settings": self.tracker.settings,
            },
            "system": read_system_health(),
        }

    def delta_snapshot(self) -> dict:
        """Compact ~1.8 KB live update for SSE ticks (avoids resending full 300-pt history every second)."""
        bs = self.battery_status or {}
        b1 = bs.get("battery_1")
        b2 = bs.get("battery_2")
        hd = self.hd_summary or {}
        now = time.time()
        sessions = self.tracker.list_sessions(limit=15)
        latest_completed = next((s for s in sessions if s.get("status") == "completed"), None)
        return {
            "server_time": now,
            "updated_at": self.updated_at,
            "last_realtime_at": self.last_realtime_at,
            "connected": self.connected,
            "rssi": self.rssi,
            "device_info": self.device_info,
            "heart_resp_stream_enabled": self.heart_resp_stream_enabled,
            "device_status": decode_status(self.device_status),
            "battery_status": {
                "battery_1": round(b1, 1) if isinstance(b1, (int, float)) else None,
                "battery_2": round(b2, 1) if isinstance(b2, (int, float)) else None,
            },
            "rates": self.rates,
            "rates_source": self.rates_source,
            "dsp": {
                "fs_hz": round(self.vitals_dsp.fs, 1),
                "resp_snr": self.vitals_dsp.resp_confidence,
                "hr_snr": self.vitals_dsp.hr_confidence,
            },
            "hd_summary": {
                "mean": round(hd.get("mean"), 2) if isinstance(hd.get("mean"), (int, float)) else None,
                "variance": round(hd.get("variance"), 3) if isinstance(hd.get("variance"), (int, float)) else None,
            },
            "latest_page": self.latest_page,
            "packet_count": self.packet_count,
            "motion_chunk": self._last_motion_chunk,
            "latest_history_point": self.history[-1] if self.history else None,
            "events": list(reversed(self.events))[:15],
            "sleep": {
                "phase": self.tracker.phase,
                "active_session": self.tracker.get_active_summary(now),
                "latest_completed_id": latest_completed["id"] if latest_completed else None,
                "session_count_total": len(sessions),
                "stats_24h": self.tracker.get_24h_stats(now),
                "settings": self.tracker.settings,
            },
            "system": read_system_health(),
        }

    def _broadcast_sse(self, ev_type: str):
        if not self.sse_clients:
            return
        if ev_type in ("dump", "dump_batch"):
            return
        now = time.time()
        # Throttle routine realtime_dump ticks to at most once every 2 seconds
        if ev_type == "realtime_dump" and (now - self._last_sse_broadcast_ts) < 2.0:
            return
        self._last_sse_broadcast_ts = now
        payload = json.dumps({"event": ev_type, "delta": self.delta_snapshot()})
        for q in list(self.sse_clients):
            try:
                if q.full():
                    q.get_nowait()
                q.put_nowait(payload)
            except Exception:
                pass


class TelemetryUDPProtocol(asyncio.DatagramProtocol):
    def __init__(self, store: TelemetryStore):
        self.store = store

    def datagram_received(self, data, addr):
        try:
            envelope = json.loads(data.decode("utf-8"))
            self.store.ingest(envelope)
        except Exception:
            pass


async def handle_index(request: web.Request) -> web.Response:
    html = (STATIC_DIR / "index.html").read_text(encoding="utf-8")
    return web.Response(text=html, content_type="text/html", headers={"Cache-Control": "no-cache"})


async def handle_sw(request: web.Request) -> web.Response:
    js = (STATIC_DIR / "sw.js").read_text(encoding="utf-8")
    return web.Response(
        text=js,
        content_type="application/javascript",
        headers={"Cache-Control": "no-cache", "Service-Worker-Allowed": "/"},
    )


async def handle_manifest(request: web.Request) -> web.Response:
    text = (STATIC_DIR / "manifest.json").read_text(encoding="utf-8")
    return web.Response(text=text, content_type="application/manifest+json", headers={"Cache-Control": "no-cache"})


async def handle_icon(request: web.Request) -> web.Response:
    svg = (STATIC_DIR / "icon.svg").read_text(encoding="utf-8")
    return web.Response(text=svg, content_type="image/svg+xml", headers={"Cache-Control": "public, max-age=86400"})


async def handle_ca_cert(request: web.Request) -> web.Response:
    ca_path = request.app.get("ca_cert_path")
    if not ca_path or not Path(ca_path).exists():
        return web.json_response({"error": "CA certificate not available"}, status=404)
    return web.Response(
        body=Path(ca_path).read_bytes(),
        content_type="application/x-x509-ca-cert",
        headers={
            "Content-Disposition": 'attachment; filename="Babysense-Local-CA.crt"',
            "Cache-Control": "no-cache",
        },
    )


async def handle_push_status(request: web.Request) -> web.Response:
    store: TelemetryStore = request.app["store"]
    endpoint = request.query.get("endpoint")
    status = store.push_manager.get_status(endpoint=endpoint)
    status["https_enabled"] = bool(request.app.get("https_enabled", False))
    status["https_port"] = HTTPS_PORT
    status["global_prefs"] = {
        "notify_asleep": bool(store.tracker.settings.get("notify_asleep", True)),
        "notify_awake": bool(store.tracker.settings.get("notify_awake", True)),
        "notify_summary": bool(store.tracker.settings.get("notify_summary", True)),
        "notify_alarm": bool(store.tracker.settings.get("notify_alarm", True)),
    }
    return web.json_response(status, headers={"Cache-Control": "no-cache"})


async def handle_push_subscribe(request: web.Request) -> web.Response:
    store: TelemetryStore = request.app["store"]
    try:
        body = await request.json()
        sub = body.get("subscription") or body
        prefs = body.get("prefs") or {
            "notify_asleep": store.tracker.settings.get("notify_asleep", True),
            "notify_awake": store.tracker.settings.get("notify_awake", True),
            "notify_summary": store.tracker.settings.get("notify_summary", True),
            "notify_alarm": store.tracker.settings.get("notify_alarm", True),
        }
        ua = request.headers.get("User-Agent", "")
        status = store.push_manager.subscribe(sub, user_agent=ua, prefs=prefs)
        return web.json_response({"ok": True, **status})
    except Exception as e:
        return web.json_response({"ok": False, "error": str(e)}, status=400)


async def handle_push_unsubscribe(request: web.Request) -> web.Response:
    store: TelemetryStore = request.app["store"]
    try:
        body = await request.json()
        endpoint = body.get("endpoint")
        if not endpoint:
            return web.json_response({"ok": False, "error": "missing endpoint"}, status=400)
        removed = store.push_manager.unsubscribe(endpoint)
        return web.json_response({"ok": True, "removed": removed, **store.push_manager.get_status()})
    except Exception as e:
        return web.json_response({"ok": False, "error": str(e)}, status=400)


async def handle_push_prefs(request: web.Request) -> web.Response:
    store: TelemetryStore = request.app["store"]
    try:
        body = await request.json()
        endpoint = body.get("endpoint")
        prefs = body.get("prefs") or body
        notify_updates = {
            k: bool(prefs[k])
            for k in ("notify_asleep", "notify_awake", "notify_summary", "notify_alarm")
            if k in prefs
        }
        if notify_updates:
            updated_cfg = store.tracker.update_settings(notify_updates)
            store.push_manager.update_all_prefs(updated_cfg)
            store._broadcast_sse("settings_updated")
        elif endpoint:
            store.push_manager.update_prefs(endpoint, prefs)
        st = store.push_manager.get_status(endpoint)
        st["global_prefs"] = {
            "notify_asleep": bool(store.tracker.settings.get("notify_asleep", True)),
            "notify_awake": bool(store.tracker.settings.get("notify_awake", True)),
            "notify_summary": bool(store.tracker.settings.get("notify_summary", True)),
            "notify_alarm": bool(store.tracker.settings.get("notify_alarm", True)),
        }
        return web.json_response({"ok": True, **st})
    except Exception as e:
        return web.json_response({"ok": False, "error": str(e)}, status=400)


async def handle_push_test(request: web.Request) -> web.Response:
    store: TelemetryStore = request.app["store"]
    res = await store.push_manager.broadcast(
        "test",
        "Babysense Sleep Tracker",
        "Push notifications are working! You'll be alerted when baby falls asleep or wakes up.",
        tag="babysense-test",
        url="/",
    )
    return web.json_response({"ok": res["sent"] > 0, **res})


async def handle_state(request: web.Request) -> web.Response:
    store: TelemetryStore = request.app["store"]
    return web.json_response(store.snapshot(), headers={"Cache-Control": "no-cache"})


async def handle_raw(request: web.Request) -> web.Response:
    if LIVE_STATE_FILE.exists():
        try:
            data = json.loads(LIVE_STATE_FILE.read_text(encoding="utf-8"))
            return web.json_response(data, headers={"Cache-Control": "no-cache"})
        except Exception as e:
            return web.json_response({"error": str(e)}, status=500)
    return web.json_response({"error": "live state file not yet created"}, status=404)


async def handle_stream_toggle(request: web.Request) -> web.Response:
    try:
        body = await request.json()
        enable = bool(body.get("enable", False))
        send_control_cmd({"cmd": "set_stream", "enable": enable})
        return web.json_response({"ok": True, "requested_enable": enable})
    except Exception as e:
        return web.json_response({"ok": False, "error": str(e)}, status=400)


async def handle_list_sessions(request: web.Request) -> web.Response:
    store: TelemetryStore = request.app["store"]
    limit = min(100, max(1, int(request.query.get("limit", "40"))))
    return web.json_response(
        {
            "sessions": store.tracker.list_sessions(limit=limit),
            "stats_24h": store.tracker.get_24h_stats(),
        },
        headers={"Cache-Control": "no-cache"},
    )


async def handle_get_session(request: web.Request) -> web.Response:
    store: TelemetryStore = request.app["store"]
    try:
        sid = int(request.match_info["id"])
    except ValueError:
        return web.json_response({"error": "invalid session id"}, status=400)
    detail = store.tracker.get_session_detail(sid)
    if not detail:
        return web.json_response({"error": "session not found"}, status=404)
    return web.json_response(detail, headers={"Cache-Control": "no-cache"})


async def handle_update_session(request: web.Request) -> web.Response:
    store: TelemetryStore = request.app["store"]
    try:
        sid = int(request.match_info["id"])
        body = await request.json()
    except Exception as e:
        return web.json_response({"error": str(e)}, status=400)
    ok = store.tracker.update_session_meta(sid, label=body.get("label"), notes=body.get("notes"))
    if not ok:
        return web.json_response({"error": "session not found"}, status=404)
    store._broadcast_sse("session_updated")
    return web.json_response({"ok": True, "session": store.tracker.get_session_detail(sid)})


async def handle_delete_session(request: web.Request) -> web.Response:
    store: TelemetryStore = request.app["store"]
    try:
        sid = int(request.match_info["id"])
    except ValueError:
        return web.json_response({"error": "invalid session id"}, status=400)
    ok = store.tracker.delete_session(sid)
    if not ok:
        return web.json_response({"error": "session not found"}, status=404)
    store._broadcast_sse("session_deleted")
    return web.json_response({"ok": True})


async def handle_end_active_session(request: web.Request) -> web.Response:
    store: TelemetryStore = request.app["store"]
    ended = store.tracker.force_end_active_session()
    store._broadcast_sse("sleep_summary")
    return web.json_response({"ok": True, "ended": ended})


async def handle_merge_sessions(request: web.Request) -> web.Response:
    store: TelemetryStore = request.app["store"]
    try:
        body = await request.json()
        ids = body.get("session_ids") or []
        merged = store.tracker.merge_sessions(ids)
        store._broadcast_sse("sleep_summary")
        return web.json_response({"ok": True, "session": merged})
    except Exception as e:
        return web.json_response({"ok": False, "error": str(e)}, status=400)


async def handle_add_manual_nap(request: web.Request) -> web.Response:
    store: TelemetryStore = request.app["store"]
    try:
        body = await request.json()
        start_ts = float(body["start_ts"])
        if "duration_sec" in body and body["duration_sec"] is not None:
            duration_sec = float(body["duration_sec"])
        else:
            duration_sec = float(body["duration_min"]) * 60.0
        label = body.get("label") or "Nap"
        notes = body.get("notes") or ""
        session = store.tracker.add_manual_nap(
            start_ts=start_ts,
            duration_sec=duration_sec,
            label=label,
            notes=notes,
        )
        store._broadcast_sse("sleep_summary")
        return web.json_response({"ok": True, "session": session})
    except Exception as e:
        return web.json_response({"ok": False, "error": str(e)}, status=400)


async def handle_period_summary(request: web.Request) -> web.Response:
    store: TelemetryStore = request.app["store"]
    period = request.query.get("period", "weekly")
    try:
        offset = max(0, int(request.query.get("offset", "0")))
    except ValueError:
        offset = 0
    summary = store.tracker.get_period_summary(period=period, offset=offset)
    return web.json_response(summary, headers={"Cache-Control": "no-cache"})


async def handle_ota_status(request: web.Request) -> web.Response:
    store: TelemetryStore = request.app["store"]
    cfg = store.tracker.settings
    status = store.ota.get_status(
        repo=cfg.get("ota_repo") or "",
        auto_check=bool(cfg.get("ota_auto_check", True)),
        auto_install=bool(cfg.get("ota_auto_install", False)),
    )
    status["crib_empty"] = store.tracker.phase == "empty_crib"
    return web.json_response(status, headers={"Cache-Control": "no-cache"})


async def handle_ota_check(request: web.Request) -> web.Response:
    store: TelemetryStore = request.app["store"]
    try:
        body = await request.json() if request.can_read_body else {}
    except Exception:
        body = {}
    repo = (body.get("repo") or "").strip() if isinstance(body, dict) else ""
    if repo:
        store.tracker.update_settings({"ota_repo": repo})
    else:
        repo = (store.tracker.settings.get("ota_repo") or store.ota.get_default_repo() or "").strip()
    if not repo:
        return web.json_response({"ok": False, "error": "Enter a GitHub repository (owner/repo) first."}, status=400)
    try:
        info = await store.ota.check_github_release(repo)
        return web.json_response({"ok": True, "release": info, "status": store.ota.get_status(
            repo=repo,
            auto_check=bool(store.tracker.settings.get("ota_auto_check", True)),
            auto_install=bool(store.tracker.settings.get("ota_auto_install", False)),
        )})
    except Exception as e:
        return web.json_response({"ok": False, "error": str(e)}, status=400)


async def handle_ota_install_release(request: web.Request) -> web.Response:
    store: TelemetryStore = request.app["store"]
    try:
        body = await request.json() if request.can_read_body else {}
    except Exception:
        body = {}
    force = bool(body.get("force", False)) if isinstance(body, dict) else False
    if store.tracker.phase != "empty_crib" and not force:
        return web.json_response(
            {"ok": False, "needs_confirm": True, "error": "Baby is currently in the crib. Pass force=true to update anyway."},
            status=409,
        )
    repo = ((body.get("repo") if isinstance(body, dict) else None) or store.tracker.settings.get("ota_repo") or store.ota.get_default_repo() or "").strip()
    if not repo:
        return web.json_response({"ok": False, "error": "No GitHub repository configured."}, status=400)
    try:
        release = store.ota.last_check
        if not release or release.get("repo") != repo or not release.get("asset_url"):
            release = await store.ota.check_github_release(repo)
        archive_bytes, expected_sha = await store.ota.download_github_release(release)
        staged = store.ota.stage_archive(archive_bytes, expected_sha256=expected_sha)
        res = store.ota.apply_staged(
            staged,
            trigger_restart=True,
            restart_hub_if_needed=(store.tracker.phase == "empty_crib"),
        )
        return web.json_response({"ok": True, "result": res})
    except Exception as e:
        return web.json_response({"ok": False, "error": str(e)}, status=400)


async def handle_ota_upload(request: web.Request) -> web.Response:
    store: TelemetryStore = request.app["store"]
    force = request.query.get("force") in ("1", "true", "yes")
    if store.tracker.phase != "empty_crib" and not force:
        return web.json_response(
            {"ok": False, "needs_confirm": True, "error": "Baby is currently in the crib. Confirm to install anyway."},
            status=409,
        )
    try:
        ctype = request.headers.get("Content-Type", "")
        archive_bytes = b""
        if "multipart/form-data" in ctype:
            reader = await request.multipart()
            async for field in reader:
                if field.name in ("file", "package", "archive"):
                    archive_bytes = await field.read()
                    break
        else:
            archive_bytes = await request.read()
        if not archive_bytes:
            return web.json_response({"ok": False, "error": "No update archive uploaded."}, status=400)
        staged = store.ota.stage_archive(archive_bytes)
        res = store.ota.apply_staged(
            staged,
            trigger_restart=True,
            restart_hub_if_needed=(store.tracker.phase == "empty_crib"),
        )
        return web.json_response({"ok": True, "result": res})
    except Exception as e:
        return web.json_response({"ok": False, "error": str(e)}, status=400)


async def handle_ota_rollback(request: web.Request) -> web.Response:
    store: TelemetryStore = request.app["store"]
    try:
        res = store.ota.rollback_from_backup(trigger_restart=True)
        return web.json_response({"ok": True, "result": res})
    except Exception as e:
        return web.json_response({"ok": False, "error": str(e)}, status=400)


async def handle_get_settings(request: web.Request) -> web.Response:
    store: TelemetryStore = request.app["store"]
    return web.json_response(store.tracker.settings, headers={"Cache-Control": "no-cache"})


async def handle_update_settings(request: web.Request) -> web.Response:
    store: TelemetryStore = request.app["store"]
    try:
        body = await request.json()
        updated = store.tracker.update_settings(body)
        if any(k in body for k in ("notify_asleep", "notify_awake", "notify_summary", "notify_alarm")):
            store.push_manager.update_all_prefs(updated)
        store._broadcast_sse("settings_updated")
        return web.json_response({"ok": True, "settings": updated})
    except Exception as e:
        return web.json_response({"ok": False, "error": str(e)}, status=400)


async def handle_sse(request: web.Request) -> web.StreamResponse:
    store: TelemetryStore = request.app["store"]
    resp = web.StreamResponse(
        status=200,
        reason="OK",
        headers={
            "Content-Type": "text/event-stream",
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
    await resp.prepare(request)

    q: asyncio.Queue = asyncio.Queue(maxsize=4)
    # Cap max concurrent SSE clients to 10; evict oldest stalled client if needed
    while len(store.sse_clients) >= 10:
        old_q = store.sse_clients.pop(0)
        try:
            old_q.put_nowait(None)
        except Exception:
            pass
    store.sse_clients.append(q)

    async def _safe_write(chunk: bytes) -> bool:
        transport = request.transport
        if transport is None or transport.is_closing():
            return False
        # Drop stalled/half-open mobile sockets before they accumulate RAM
        if transport.get_write_buffer_size() > 65536:
            return False
        await asyncio.wait_for(resp.write(chunk), timeout=5.0)
        return True

    try:
        init_payload = json.dumps({"event": "init", "state": store.snapshot()})
        if not await _safe_write(f"data: {init_payload}\n\n".encode("utf-8")):
            return resp
        while True:
            try:
                msg = await asyncio.wait_for(q.get(), timeout=15.0)
                if msg is None:
                    break
                if not await _safe_write(f"data: {msg}\n\n".encode("utf-8")):
                    break
            except asyncio.TimeoutError:
                hb = json.dumps({"event": "heartbeat", "server_time": time.time()})
                if not await _safe_write(f"data: {hb}\n\n".encode("utf-8")):
                    break
    except (asyncio.CancelledError, asyncio.TimeoutError, ConnectionResetError, BrokenPipeError):
        pass
    finally:
        if q in store.sse_clients:
            store.sse_clients.remove(q)
        try:
            if request.transport and not request.transport.is_closing():
                request.transport.close()
        except Exception:
            pass
    return resp


async def _timeout_watcher(store: TelemetryStore):
    try:
        while True:
            await asyncio.sleep(10.0)
            store.tracker.check_timeout()
    except asyncio.CancelledError:
        pass


async def _ota_watcher(store: TelemetryStore):
    """Periodically check GitHub Releases; optionally auto-install ONLY when crib is empty."""
    try:
        await asyncio.sleep(90.0)
        while True:
            try:
                cfg = store.tracker.settings
                repo = (cfg.get("ota_repo") or store.ota.get_default_repo() or "").strip()
                if repo and cfg.get("ota_auto_check", True):
                    info = await store.ota.check_github_release(repo)
                    if (
                        info.get("update_available")
                        and info.get("asset_url")
                        and cfg.get("ota_auto_install", False)
                        and store.tracker.phase == "empty_crib"
                    ):
                        archive_bytes, expected_sha = await store.ota.download_github_release(info)
                        staged = store.ota.stage_archive(archive_bytes, expected_sha256=expected_sha)
                        store.ota.apply_staged(staged, trigger_restart=True, restart_hub_if_needed=True)
                        return
            except Exception:
                pass
            await asyncio.sleep(6 * 3600)
    except asyncio.CancelledError:
        pass


async def on_startup(app: web.Application):
    store: TelemetryStore = app["store"]
    store.load_initial()
    loop = asyncio.get_running_loop()
    transport, _ = await loop.create_datagram_endpoint(
        lambda: TelemetryUDPProtocol(store),
        local_addr=UDP_LISTEN,
    )
    app["udp_transport"] = transport
    app["timeout_task"] = asyncio.create_task(_timeout_watcher(store))
    app["ota_task"] = asyncio.create_task(_ota_watcher(store))


async def on_cleanup(app: web.Application):
    for key in ("timeout_task", "ota_task"):
        task = app.get(key)
        if task:
            task.cancel()
    transport = app.get("udp_transport")
    if transport:
        transport.close()


def create_app(db_path: Path = SLEEP_DB_PATH, ca_cert_path: Path = None, https_enabled: bool = False) -> web.Application:
    app = web.Application(client_max_size=30 * 1024 * 1024)
    app["store"] = TelemetryStore(db_path=db_path)
    app["ca_cert_path"] = ca_cert_path
    app["https_enabled"] = https_enabled
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    app.router.add_get("/", handle_index)
    app.router.add_get("/sw.js", handle_sw)
    app.router.add_get("/manifest.json", handle_manifest)
    app.router.add_get("/icon.svg", handle_icon)
    app.router.add_get("/ca.crt", handle_ca_cert)
    app.router.add_get("/api/state", handle_state)
    app.router.add_get("/api/raw", handle_raw)
    app.router.add_get("/api/stream", handle_sse)
    app.router.add_post("/api/stream-toggle", handle_stream_toggle)
    app.router.add_get("/api/sessions", handle_list_sessions)
    app.router.add_post("/api/sessions/manual", handle_add_manual_nap)
    app.router.add_post("/api/sessions/merge", handle_merge_sessions)
    app.router.add_post("/api/sessions/end-active", handle_end_active_session)
    app.router.add_get("/api/sessions/{id}", handle_get_session)
    app.router.add_patch("/api/sessions/{id}", handle_update_session)
    app.router.add_delete("/api/sessions/{id}", handle_delete_session)
    app.router.add_get("/api/summaries/period", handle_period_summary)
    app.router.add_get("/api/settings", handle_get_settings)
    app.router.add_post("/api/settings", handle_update_settings)
    app.router.add_get("/api/push/status", handle_push_status)
    app.router.add_post("/api/push/subscribe", handle_push_subscribe)
    app.router.add_post("/api/push/unsubscribe", handle_push_unsubscribe)
    app.router.add_post("/api/push/prefs", handle_push_prefs)
    app.router.add_post("/api/push/test", handle_push_test)
    app.router.add_get("/api/ota/status", handle_ota_status)
    app.router.add_post("/api/ota/check", handle_ota_check)
    app.router.add_post("/api/ota/install-release", handle_ota_install_release)
    app.router.add_post("/api/ota/upload", handle_ota_upload)
    app.router.add_post("/api/ota/rollback", handle_ota_rollback)
    return app


async def _serve_dual():
    ssl_ctx = None
    ca_path = None
    if HTTPS_PORT > 0:
        try:
            ssl_ctx, ca_path = create_ssl_context(cert_dir=CERT_DIR)
        except Exception as e:
            print(f"WARNING: Could not initialize HTTPS context: {e}")

    app = create_app(ca_cert_path=ca_path, https_enabled=ssl_ctx is not None)
    runner = web.AppRunner(app)
    await runner.setup()

    http_site = web.TCPSite(runner, host=HTTP_HOST, port=HTTP_PORT, shutdown_timeout=2.0)
    await http_site.start()
    print(f"======== Running HTTP on port {HTTP_PORT} (dual-stack) ========")

    if ssl_ctx is not None:
        https_site = web.TCPSite(runner, host=HTTP_HOST, port=HTTPS_PORT, ssl_context=ssl_ctx, shutdown_timeout=2.0)
        await https_site.start()
        print(f"======== Running HTTPS on port {HTTPS_PORT} (dual-stack) ========")

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    await stop_event.wait()
    await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(_serve_dual())
