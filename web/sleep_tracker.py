#!/usr/bin/env python3
"""Persistent sleep session detector, state machine, and SQLite storage
for Babysense Hub.

Tracks:
- Crib placement detection (monitor enters onSensing / high sample rate)
- Sleep onset latency ("time to fall asleep")
- Sleep vs. awake epochs & night wakings
- Crib removal detection (with grace period for brief BLE blips)
- Automatic Sleep Summaries with 15-second timeline buckets for graphing
  sleep/awake state, breathing rate, heart rate, and motion variance.
"""

import json
import sqlite3
import time
from collections import deque
from datetime import datetime, timedelta
from pathlib import Path
from statistics import mean
from typing import Callable, Optional

DEFAULT_DB_PATH = Path("/home/pi/babysense-web/sleep.db")

DEFAULT_SETTINGS = {
    "crib_detect_sec": 30,             # Continuous sensing seconds before starting a session (ignores brief bumps)
    "onset_window_sec": 180,           # Calm window to detect initial sleep onset (3 min)
    "awake_window_sec": 60,            # Active window to detect wakeup from sleep (1 min)
    "resleep_window_sec": 120,         # Calm window to return from awake -> asleep (2 min)
    "removal_grace_sec": 75,           # Seconds of low-rate standby/no-signal before ending session
    "auto_stitch_gap_sec": 900,        # Auto-reopen previous night/asleep session if crib sensing resumes within 15m
    "pre_bedtime_merge_gap_sec": 3600, # Count manual sleep ending within 60m before crib Night Sleep toward Night Sleep
    "min_session_sec": 60,             # Sessions shorter than this are discarded on end
    "min_awake_only_session_sec": 600, # Discard <10m auto-crib sessions where baby never fell asleep
    "min_presence_variance": 1000.0,   # Min ADC variance in Standby to count as baby present (empty pad ~10-600)
    "motion_sleep_threshold": 220000.0,  # Max ADC variance considered calm/asleep (position-tolerant)
    "motion_awake_threshold": 600000.0,  # Variance strongly indicating movement/awake
    "auto_rate_stream": False,          # Only needed for native rates in Alarm-ON mode; DSP works in Standby without it
    "bucket_sec": 15,                  # Timeline bucket resolution stored in SQLite
    "notify_asleep": True,             # Push alert when baby falls asleep
    "notify_awake": True,              # Push alert when baby wakes up
    "notify_summary": True,            # Push sleep summary when removed from crib
    "notify_alarm": True,              # Urgent push alert on monitor alarm
    "ota_repo": "",                    # GitHub "owner/repo" for self-hosted OTA releases
    "ota_auto_check": True,            # Periodically check GitHub Releases for updates
    "ota_auto_install": False,         # Auto-install updates only when crib is empty
}


def _fmt_dur_short(sec: Optional[float]) -> str:
    if sec is None:
        return "—"
    s = max(0, int(round(sec)))
    h = s // 3600
    m = (s % 3600) // 60
    r = s % 60
    if h > 0:
        return f"{h}h {m}m"
    if m > 0:
        return f"{m}m"
    return f"{r}s"


def _fmt_clock_12h(minutes_since_midnight: float) -> str:
    total_min = int(round(minutes_since_midnight)) % 1440
    h24 = total_min // 60
    m = total_min % 60
    ampm = "AM" if h24 < 12 else "PM"
    h12 = h24 % 12
    if h12 == 0:
        h12 = 12
    return f"{h12}:{m:02d} {ampm}"


def _is_night_session(row: dict) -> bool:
    lbl = (row.get("label") or "").lower()
    if "night" in lbl or "bed" in lbl:
        return True
    if "nap" in lbl:
        return False
    if row.get("source") == "manual":
        return False
    placed_at = row.get("placed_at")
    if placed_at:
        hr = time.localtime(placed_at).tm_hour
        return hr >= 18 or hr < 5
    return False


class SleepTracker:
    """Real-time baby sleep state machine backed by SQLite."""

    def __init__(
        self,
        db_path: Path = DEFAULT_DB_PATH,
        on_stream_control: Optional[Callable[[bool], None]] = None,
        on_session_event: Optional[Callable[[str, str, str], None]] = None,
        on_push_event: Optional[Callable[[str, str, str, str], None]] = None,
    ):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._on_stream_control = on_stream_control
        self._on_session_event = on_session_event
        self._on_push_event = on_push_event

        self.conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA synchronous=NORMAL;")
        self._init_schema()

        self.settings = self._load_settings()

        # Live state machine variables
        self.phase = "empty_crib"  # empty_crib | falling_asleep | asleep | awake
        self.active_session_id: Optional[int] = None
        self.placed_at: Optional[float] = None
        self.fell_asleep_at: Optional[float] = None
        self.last_sensing_at: Optional[float] = None
        self.sensing_candidate_since: Optional[float] = None
        self._last_candidate_ts: Optional[float] = None
        self.non_sensing_since: Optional[float] = None

        # Accumulators for current active session
        self.wakeups_count = 0
        self.alarms_count = 0
        self._prev_alarm_active = False
        self.battery_start_pct: Optional[float] = None
        self.battery_end_pct: Optional[float] = None
        self.state_segments = []  # list of {"state": str, "start": float, "end": float}
        self._current_seg_start: Optional[float] = None

        # Recent 15s-bucket classifier history: deque of (ts, epoch_class)
        # epoch_class in ("sleep", "awake", "sat", "no_signal")
        self._epoch_window = deque(maxlen=60)
        # Recent 15s-bucket variance history for position-invariant stability check
        self._var_window = deque(maxlen=6)

        # Current 15s bucket accumulator
        self._bucket_start: Optional[float] = None
        self._bucket_variances = []
        self._bucket_resps = []
        self._bucket_hrts = []
        self._bucket_ts_codes = []
        self._bucket_frame_codes = []
        self._bucket_bats = []

        # Lightweight summary cache to avoid re-scanning session_points on every 1Hz SSE tick
        self._cache_ts: float = 0.0
        self._cached_active: Optional[dict] = None
        self._cached_24h: Optional[dict] = None

        # Restore any unfinished active session (e.g. after Pi reboot)
        self._resume_active_session_if_any()

    def _invalidate_cache(self):
        self._cache_ts = 0.0
        self._cached_active = None
        self._cached_24h = None

    def _init_schema(self):
        cur = self.conn.cursor()
        cur.executescript(
            """
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS sleep_sessions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                status TEXT NOT NULL DEFAULT 'active',
                source TEXT NOT NULL DEFAULT 'crib',
                label TEXT NOT NULL DEFAULT '',
                notes TEXT NOT NULL DEFAULT '',
                placed_at REAL NOT NULL,
                fell_asleep_at REAL,
                removed_at REAL,
                time_to_fall_asleep_sec REAL,
                total_in_crib_sec REAL DEFAULT 0,
                total_asleep_sec REAL DEFAULT 0,
                total_awake_sec REAL DEFAULT 0,
                mid_sleep_awake_sec REAL DEFAULT 0,
                sleep_efficiency_pct REAL DEFAULT 0,
                longest_sleep_stretch_sec REAL DEFAULT 0,
                wakeups_count INTEGER DEFAULT 0,
                alarms_count INTEGER DEFAULT 0,
                avg_resp_rpm REAL,
                min_resp_rpm REAL,
                max_resp_rpm REAL,
                avg_hrt_bpm REAL,
                min_hrt_bpm REAL,
                max_hrt_bpm REAL,
                avg_variance REAL,
                battery_start_pct REAL,
                battery_end_pct REAL
            );

            CREATE TABLE IF NOT EXISTS session_points (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id INTEGER NOT NULL,
                ts REAL NOT NULL,
                sleep_state TEXT NOT NULL,
                epoch_class TEXT NOT NULL,
                resp_rpm REAL,
                hrt_bpm REAL,
                variance REAL,
                ts_code INTEGER,
                frame_code INTEGER,
                battery_pct REAL,
                FOREIGN KEY (session_id) REFERENCES sleep_sessions(id) ON DELETE CASCADE
            );

            CREATE INDEX IF NOT EXISTS idx_points_session_ts
                ON session_points(session_id, ts);
            """
        )
        cols = {r[1] for r in cur.execute("PRAGMA table_info(sleep_sessions)").fetchall()}
        if "source" not in cols:
            cur.execute("ALTER TABLE sleep_sessions ADD COLUMN source TEXT NOT NULL DEFAULT 'crib'")
        self.conn.commit()

    def _load_settings(self) -> dict:
        cfg = dict(DEFAULT_SETTINGS)
        rows = self.conn.execute("SELECT key, value FROM settings").fetchall()
        for r in rows:
            if r["key"] in cfg:
                try:
                    cfg[r["key"]] = json.loads(r["value"])
                except Exception:
                    pass
        return cfg

    def update_settings(self, updates: dict) -> dict:
        for k, v in updates.items():
            if k not in DEFAULT_SETTINGS:
                continue
            default_v = DEFAULT_SETTINGS[k]
            if isinstance(default_v, bool):
                val = bool(v)
            elif isinstance(default_v, int):
                val = max(0 if k in ("auto_stitch_gap_sec", "pre_bedtime_merge_gap_sec") else 1, int(v))
            elif isinstance(default_v, float):
                val = max(0.1, float(v))
            elif isinstance(default_v, str):
                val = str(v).strip()[:120]
            else:
                val = v
            self.settings[k] = val
            self.conn.execute(
                "INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)",
                (k, json.dumps(val)),
            )
        self.conn.commit()
        return dict(self.settings)

    def _resume_active_session_if_any(self):
        row = self.conn.execute(
            "SELECT * FROM sleep_sessions WHERE status = 'active' ORDER BY id DESC LIMIT 1"
        ).fetchone()
        if not row:
            return
        now = time.time()
        last_pt = self.conn.execute(
            "SELECT * FROM session_points WHERE session_id = ? ORDER BY ts DESC LIMIT 1",
            (row["id"],),
        ).fetchone()
        last_ts = last_pt["ts"] if last_pt else row["placed_at"]

        # If it was stale for more than 25 minutes while server was down, finalize it cleanly
        if now - last_ts > 1500:
            self._finalize_session_by_id(row["id"], removed_at=last_ts)
            return

        self.active_session_id = row["id"]
        self.placed_at = row["placed_at"]
        self.fell_asleep_at = row["fell_asleep_at"]
        self.last_sensing_at = last_ts
        self.wakeups_count = row["wakeups_count"] or 0
        self.alarms_count = row["alarms_count"] or 0
        self.battery_start_pct = row["battery_start_pct"]
        self.battery_end_pct = row["battery_end_pct"]
        self.phase = last_pt["sleep_state"] if last_pt else "falling_asleep"
        self._current_seg_start = last_ts

        # Restore recent epoch history so a restart doesn't reset onset/awake windows
        recent_pts = self.conn.execute(
            "SELECT ts, epoch_class, variance FROM session_points WHERE session_id = ? ORDER BY ts DESC LIMIT 40",
            (row["id"],),
        ).fetchall()
        for rp in reversed(recent_pts):
            self._epoch_window.append((rp["ts"], rp["epoch_class"]))
            if isinstance(rp["variance"], (int, float)):
                self._var_window.append(float(rp["variance"]))

    def _emit_event(self, category: str, msg: str, severity: str = "info"):
        if self._on_session_event:
            try:
                self._on_session_event(category, msg, severity)
            except Exception:
                pass

    def _emit_push(self, kind: str, title: str, body: str, url: str = "/"):
        pref_key = f"notify_{kind}"
        if pref_key in self.settings and not self.settings.get(pref_key, True):
            return
        if self._on_push_event:
            try:
                self._on_push_event(kind, title, body, url)
            except Exception:
                pass

    def _request_stream(self, enable: bool):
        if self.settings.get("auto_rate_stream") and self._on_stream_control:
            try:
                self._on_stream_control(enable)
            except Exception:
                pass

    def _classify_epoch(
        self,
        variance: Optional[float],
        ts_code: Optional[int],
        frame_code: Optional[int],
        resp_rpm: Optional[float] = None,
        hrt_bpm: Optional[float] = None,
        recent_vars=None,
    ) -> str:
        if frame_code is not None and frame_code not in (0, 255):
            return "no_signal"
        if ts_code == 3:  # Neither heartbeat nor respiration
            return "no_signal"
        if ts_code == 2:  # Saturation (strong movement)
            return "sat"
        v = variance if isinstance(variance, (int, float)) else 0.0
        awake_thr = self.settings["motion_awake_threshold"]
        sleep_thr = self.settings["motion_sleep_threshold"]
        if v >= awake_thr:
            return "sat"
        if v <= sleep_thr:
            return "sleep"
        # Middle zone (sleep_thr < v < awake_thr):
        # Sleeping directly over the piezo pad boosts steady breathing amplitude
        # without movement spikes, while keeping DSP breathing & heart rate locked.
        rv = list(recent_vars) if recent_vars is not None else list(self._var_window)
        rv.append(v)
        if len(rv) >= 3:
            tail = rv[-4:]
            hi = max(tail)
            lo = max(1.0, min(tail))
            vitals_locked = (
                isinstance(resp_rpm, (int, float)) and resp_rpm > 0
                and isinstance(hrt_bpm, (int, float)) and hrt_bpm > 0
            )
            if hi < awake_thr and (hi / lo) <= 2.5 and vitals_locked:
                return "sleep"
        return "awake"

    def _is_sensing_sample(
        self,
        power_state: Optional[int],
        sample_rate: Optional[int],
        ts_code: Optional[int],
        mean_val: Optional[float] = None,
        variance: Optional[float] = None,
    ) -> bool:
        # Power state 3 = explicit Sensing (alarm ON)
        if power_state == 3:
            return True
        # In Standby (alarm OFF), Babysense switches to sample_rate == 1 (~1 Hz) when a baby is in the crib,
        # but ambient footsteps/vibrations can also wake it briefly while empty (dropping to var ~10-600 even
        # though mean_val stays ~13,000). A real baby breathing always produces variance >= ~5,000, so requiring
        # variance >= min_presence_variance (default 1000) cleanly rejects silent/empty pads.
        if sample_rate == 1 and ts_code != 3:
            min_var = float(self.settings.get("min_presence_variance", 1000.0))
            if isinstance(variance, (int, float)) and variance >= min_var:
                return True
        return False

    def ingest_sample(
        self,
        ts: float,
        power_state: Optional[int],
        sample_rate: Optional[int],
        ts_code: Optional[int],
        frame_code: Optional[int],
        variance: Optional[float],
        resp_rpm: Optional[float],
        hrt_bpm: Optional[float],
        battery_pct: Optional[float],
        mean_val: Optional[float] = None,
    ):
        """Process one incoming telemetry sample (typically 1 Hz while in crib, ~41s when empty)."""
        sensing = self._is_sensing_sample(power_state, sample_rate, ts_code, mean_val, variance)
        alarm_active = frame_code is not None and frame_code not in (0, 255)

        if self.active_session_id is None:
            # Currently EMPTY CRIB
            if sensing:
                # Reset candidate timer if there was a gap > 10s between sensing samples
                if (
                    self.sensing_candidate_since is None
                    or (self._last_candidate_ts is not None and (ts - self._last_candidate_ts) > 10.0)
                ):
                    self.sensing_candidate_since = ts
                self._last_candidate_ts = ts
                if ts - self.sensing_candidate_since >= self.settings["crib_detect_sec"]:
                    self._start_session(placed_at=self.sensing_candidate_since, battery_pct=battery_pct)
                    self.last_sensing_at = ts
                    self.non_sensing_since = None
                    self._last_candidate_ts = None
                    self._accumulate_bucket(
                        ts, variance, resp_rpm, hrt_bpm, ts_code, frame_code, battery_pct
                    )
            else:
                self.sensing_candidate_since = None
                self._last_candidate_ts = None
            return

        # Currently IN ACTIVE SESSION
        if battery_pct is not None:
            self.battery_end_pct = battery_pct

        if alarm_active and not self._prev_alarm_active:
            self.alarms_count += 1
            self.conn.execute(
                "UPDATE sleep_sessions SET alarms_count = ? WHERE id = ?",
                (self.alarms_count, self.active_session_id),
            )
            self.conn.commit()
            self._emit_event("sleep_alarm", "Monitor alarm triggered during sleep session!", "alert")
            self._emit_push("alarm", "Babysense Alarm!", "Monitor alarm triggered — check crib immediately.", "/")
        self._prev_alarm_active = alarm_active

        if sensing:
            self.last_sensing_at = ts
            self.non_sensing_since = None
            self._accumulate_bucket(
                ts, variance, resp_rpm, hrt_bpm, ts_code, frame_code, battery_pct
            )
        else:
            # Monitor moved to Standby / Idle / Off
            if self.non_sensing_since is None:
                self.non_sensing_since = ts
            if ts - self.non_sensing_since >= self.settings["removal_grace_sec"]:
                self._flush_bucket(force=True)
                removed_at = self.last_sensing_at or self.non_sensing_since
                self._end_active_session(removed_at=removed_at)

    def check_timeout(self, now: Optional[float] = None):
        """Called periodically (e.g., every 10s) to finalize sessions if BLE disconnects or goes silent."""
        if self.active_session_id is None:
            return
        now = now or time.time()
        ref = self.non_sensing_since or self.last_sensing_at or self.placed_at
        if ref is None:
            return
        # If we already saw standby (sample_rate=0), respect removal_grace_sec;
        # if BLE went completely silent (disconnect/reconnect blip), allow 5 minutes before ending.
        grace = self.settings["removal_grace_sec"] if self.non_sensing_since else max(self.settings["removal_grace_sec"] * 4, 300)
        if now - ref >= grace:
            self._flush_bucket(force=True)
            self._end_active_session(removed_at=self.last_sensing_at or ref)

    def _insert_gap_bridge_points(
        self,
        session_id: int,
        gap_start: float,
        gap_end: float,
        sleep_state: str,
        epoch_class: str,
    ):
        bucket = max(5, int(self.settings.get("bucket_sec", 15)))
        t = gap_start + bucket
        rows = []
        while t < gap_end - (bucket * 0.5):
            rows.append((session_id, t, sleep_state, epoch_class, None, None, None, 255, 0, None))
            t += bucket
        if rows:
            self.conn.executemany(
                """
                INSERT INTO session_points
                    (session_id, ts, sleep_state, epoch_class, resp_rpm, hrt_bpm, variance, ts_code, frame_code, battery_pct)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )

    def _try_auto_stitch_previous(self, placed_at: float, battery_pct: Optional[float]) -> bool:
        """If the previous crib session ended recently (e.g. Babysense Standby hardware dropout
        during motionless sleep), reopen and continue it instead of splitting into two sessions."""
        max_gap = float(self.settings.get("auto_stitch_gap_sec", 900))
        if max_gap <= 0:
            return False
        prev = self.conn.execute(
            """
            SELECT * FROM sleep_sessions
            WHERE status = 'completed' AND source = 'crib' AND removed_at IS NOT NULL
            ORDER BY removed_at DESC LIMIT 1
            """
        ).fetchone()
        if not prev:
            return False
        gap = placed_at - float(prev["removed_at"])
        if gap < 0 or gap > max_gap:
            return False

        last_pt = self.conn.execute(
            "SELECT * FROM session_points WHERE session_id = ? ORDER BY ts DESC LIMIT 1",
            (prev["id"],),
        ).fetchone()
        ended_asleep = bool(last_pt and last_pt["sleep_state"] == "asleep")
        is_night = _is_night_session(dict(prev))
        if not (ended_asleep or is_night):
            return False

        # Reopen previous session
        if ended_asleep:
            self._insert_gap_bridge_points(prev["id"], float(prev["removed_at"]), placed_at, "asleep", "sleep")
        else:
            self._insert_gap_bridge_points(prev["id"], float(prev["removed_at"]), placed_at, "awake", "awake")

        self.conn.execute(
            "UPDATE sleep_sessions SET status = 'active', removed_at = NULL, battery_end_pct = COALESCE(?, battery_end_pct) WHERE id = ?",
            (battery_pct, prev["id"]),
        )
        self.conn.commit()

        self.active_session_id = prev["id"]
        self.placed_at = prev["placed_at"]
        self.fell_asleep_at = prev["fell_asleep_at"]
        self.phase = last_pt["sleep_state"] if last_pt else ("asleep" if prev["fell_asleep_at"] else "falling_asleep")
        self.wakeups_count = prev["wakeups_count"] or 0
        self.alarms_count = prev["alarms_count"] or 0
        self._prev_alarm_active = False
        self.battery_start_pct = prev["battery_start_pct"]
        self.battery_end_pct = battery_pct if battery_pct is not None else prev["battery_end_pct"]
        self._current_seg_start = placed_at
        self._epoch_window.clear()
        self._var_window.clear()
        recent_pts = self.conn.execute(
            "SELECT ts, epoch_class, variance FROM session_points WHERE session_id = ? ORDER BY ts DESC LIMIT 40",
            (prev["id"],),
        ).fetchall()
        for rp in reversed(recent_pts):
            self._epoch_window.append((rp["ts"], rp["epoch_class"]))
            if isinstance(rp["variance"], (int, float)):
                self._var_window.append(float(rp["variance"]))
        self._reset_bucket()
        self._invalidate_cache()
        self._request_stream(True)
        self._emit_event(
            "sleep_session",
            f"Resumed {prev['label'] or 'Sleep'} session #{prev['id']} after {_fmt_dur_short(gap)} Standby gap",
        )
        return True

    def _start_session(self, placed_at: float, battery_pct: Optional[float]):
        if self._try_auto_stitch_previous(placed_at, battery_pct):
            return
        hour = time.localtime(placed_at).tm_hour
        default_label = "Night Sleep" if (hour >= 19 or hour < 6) else "Nap"
        cur = self.conn.execute(
            """
            INSERT INTO sleep_sessions (status, label, placed_at, battery_start_pct, battery_end_pct)
            VALUES ('active', ?, ?, ?, ?)
            """,
            (default_label, placed_at, battery_pct, battery_pct),
        )
        self.conn.commit()
        self.active_session_id = cur.lastrowid
        self.placed_at = placed_at
        self.fell_asleep_at = None
        self.phase = "falling_asleep"
        self.wakeups_count = 0
        self.alarms_count = 0
        self._prev_alarm_active = False
        self.battery_start_pct = battery_pct
        self.battery_end_pct = battery_pct
        self._current_seg_start = placed_at
        self._epoch_window.clear()
        self._var_window.clear()
        self._reset_bucket()
        self._request_stream(True)
        self._emit_event("sleep_session", f"Baby placed in crib — started {default_label} session #{self.active_session_id}")

    def _reset_bucket(self):
        self._bucket_start = None
        self._bucket_variances = []
        self._bucket_resps = []
        self._bucket_hrts = []
        self._bucket_ts_codes = []
        self._bucket_frame_codes = []
        self._bucket_bats = []

    def _accumulate_bucket(
        self,
        ts: float,
        variance: Optional[float],
        resp_rpm: Optional[float],
        hrt_bpm: Optional[float],
        ts_code: Optional[int],
        frame_code: Optional[int],
        battery_pct: Optional[float],
    ):
        if self._bucket_start is None:
            self._bucket_start = ts

        if isinstance(variance, (int, float)):
            self._bucket_variances.append(float(variance))
        if isinstance(resp_rpm, (int, float)) and resp_rpm > 0:
            self._bucket_resps.append(float(resp_rpm))
        if isinstance(hrt_bpm, (int, float)) and hrt_bpm > 0:
            self._bucket_hrts.append(float(hrt_bpm))
        if ts_code is not None:
            self._bucket_ts_codes.append(int(ts_code))
        if frame_code is not None:
            self._bucket_frame_codes.append(int(frame_code))
        if isinstance(battery_pct, (int, float)) and battery_pct >= 0:
            self._bucket_bats.append(float(battery_pct))

        if ts - self._bucket_start >= self.settings["bucket_sec"]:
            self._flush_bucket(force=False, bucket_ts=ts)

    def _flush_bucket(self, force: bool = False, bucket_ts: Optional[float] = None):
        if self.active_session_id is None or self._bucket_start is None:
            return
        if not self._bucket_variances and not self._bucket_ts_codes:
            self._reset_bucket()
            return

        ts = bucket_ts or self._bucket_start
        avg_var = round(mean(self._bucket_variances), 2) if self._bucket_variances else None
        avg_resp = round(mean(self._bucket_resps), 1) if self._bucket_resps else None
        avg_hrt = round(mean(self._bucket_hrts), 1) if self._bucket_hrts else None
        avg_bat = round(mean(self._bucket_bats), 1) if self._bucket_bats else None

        # Dominant or worst-case codes within the bucket
        fc = max(self._bucket_frame_codes) if self._bucket_frame_codes else 0
        if 2 in self._bucket_ts_codes:
            tsc = 2
        elif self._bucket_ts_codes:
            tsc = max(set(self._bucket_ts_codes), key=self._bucket_ts_codes.count)
        else:
            tsc = 255

        epoch_class = self._classify_epoch(
            avg_var, tsc, fc, resp_rpm=avg_resp, hrt_bpm=avg_hrt
        )
        if isinstance(avg_var, (int, float)):
            self._var_window.append(float(avg_var))
        self._epoch_window.append((ts, epoch_class))
        self._evaluate_phase_transition(ts)

        self.conn.execute(
            """
            INSERT INTO session_points
                (session_id, ts, sleep_state, epoch_class, resp_rpm, hrt_bpm, variance, ts_code, frame_code, battery_pct)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                self.active_session_id,
                ts,
                self.phase,
                epoch_class,
                avg_resp,
                avg_hrt,
                avg_var,
                tsc,
                fc,
                avg_bat,
            ),
        )
        self.conn.commit()
        self._invalidate_cache()
        self._reset_bucket()

    def _recent_epochs(self, now_ts: float, window_sec: float):
        cutoff = now_ts - window_sec
        return [(t, c) for (t, c) in self._epoch_window if t >= cutoff]

    def _evaluate_phase_transition(self, ts: float):
        bucket = max(1, self.settings["bucket_sec"])

        if self.phase == "falling_asleep":
            win = self._recent_epochs(ts, self.settings["onset_window_sec"])
            min_pts = max(2, int(self.settings["onset_window_sec"] / bucket * 0.65))
            if len(win) >= min_pts:
                sleep_cnt = sum(1 for _, c in win if c == "sleep")
                sat_cnt = sum(1 for _, c in win if c == "sat")
                max_sat = max(1, int(len(win) * 0.15))
                if sleep_cnt / len(win) >= 0.75 and sat_cnt <= max_sat:
                    # Backdate sleep onset to first calm epoch in this qualifying window
                    onset_ts = next((t for t, c in win if c == "sleep"), ts)
                    self.phase = "asleep"
                    self.fell_asleep_at = onset_ts
                    latency = max(0.0, onset_ts - (self.placed_at or onset_ts))
                    # Relabel points from onset_ts onward as 'asleep' so hypnogram is accurate
                    self.conn.execute(
                        "UPDATE session_points SET sleep_state = 'asleep' WHERE session_id = ? AND ts >= ?",
                        (self.active_session_id, onset_ts),
                    )
                    self.conn.execute(
                        "UPDATE sleep_sessions SET fell_asleep_at = ?, time_to_fall_asleep_sec = ? WHERE id = ?",
                        (onset_ts, round(latency, 1), self.active_session_id),
                    )
                    self.conn.commit()
                    self._emit_event(
                        "sleep_state",
                        f"Baby fell asleep (time to fall asleep: {int(latency // 60)}m {int(latency % 60)}s)",
                    )
                    self._emit_push(
                        "asleep",
                        "Baby Fell Asleep",
                        f"Fell asleep after {int(latency // 60)}m {int(latency % 60)}s in crib.",
                        "/",
                    )

        elif self.phase == "asleep":
            win = self._recent_epochs(ts, self.settings["awake_window_sec"])
            min_pts = max(2, int(self.settings["awake_window_sec"] / bucket * 0.75))
            if len(win) >= min_pts:
                active_cnt = sum(1 for _, c in win if c in ("awake", "sat"))
                if active_cnt / len(win) >= 0.60:
                    wake_ts = next((t for t, c in win if c in ("awake", "sat")), ts)
                    self.phase = "awake"
                    self.wakeups_count += 1
                    self.conn.execute(
                        "UPDATE session_points SET sleep_state = 'awake' WHERE session_id = ? AND ts >= ?",
                        (self.active_session_id, wake_ts),
                    )
                    self.conn.execute(
                        "UPDATE sleep_sessions SET wakeups_count = ? WHERE id = ?",
                        (self.wakeups_count, self.active_session_id),
                    )
                    self.conn.commit()
                    self._emit_event("sleep_state", f"Baby woke up in crib (wakeup #{self.wakeups_count})")
                    m_now = self._compute_session_metrics(self.active_session_id, self.placed_at or ts, self.fell_asleep_at, ts)
                    asleep_str = _fmt_dur_short(m_now["total_asleep_sec"])
                    self._emit_push(
                        "awake",
                        "Baby Woke Up",
                        f"Wakeup #{self.wakeups_count} in crib ({asleep_str} asleep so far).",
                        "/",
                    )

        elif self.phase == "awake":
            win = self._recent_epochs(ts, self.settings["resleep_window_sec"])
            min_pts = max(2, int(self.settings["resleep_window_sec"] / bucket * 0.65))
            if len(win) >= min_pts:
                sleep_cnt = sum(1 for _, c in win if c == "sleep")
                sat_cnt = sum(1 for _, c in win if c == "sat")
                max_sat = max(1, int(len(win) * 0.15))
                if sleep_cnt / len(win) >= 0.75 and sat_cnt <= max_sat:
                    resleep_ts = next((t for t, c in win if c == "sleep"), ts)
                    self.phase = "asleep"
                    self.conn.execute(
                        "UPDATE session_points SET sleep_state = 'asleep' WHERE session_id = ? AND ts >= ?",
                        (self.active_session_id, resleep_ts),
                    )
                    self.conn.commit()
                    self._emit_event("sleep_state", "Baby fell back asleep")
                    self._emit_push(
                        "asleep",
                        "Baby Fell Back Asleep",
                        f"Back asleep in crib after wakeup #{self.wakeups_count}.",
                        "/",
                    )

    def _compute_session_metrics(self, session_id: int, placed_at: float, fell_asleep_at: Optional[float], removed_at: float) -> dict:
        pts = self.conn.execute(
            "SELECT * FROM session_points WHERE session_id = ? ORDER BY ts ASC",
            (session_id,),
        ).fetchall()

        total_in_crib = max(0.0, removed_at - placed_at)
        total_asleep = 0.0
        total_awake = 0.0
        mid_sleep_awake = 0.0
        post_wake_awake = 0.0
        longest_stretch = 0.0
        current_stretch = 0.0

        resps, hrts, variances = [], [], []
        bucket = float(self.settings["bucket_sec"])

        # Identify the final asleep point so awake time AFTER final wakeup is excluded from sleep efficiency
        last_asleep_idx = None
        for i, pt in enumerate(pts):
            if pt["sleep_state"] == "asleep":
                last_asleep_idx = i

        for i, pt in enumerate(pts):
            if i + 1 < len(pts):
                dt = min(max(0.0, pts[i + 1]["ts"] - pt["ts"]), bucket * 3)
            else:
                dt = min(max(0.0, removed_at - pt["ts"]), bucket * 2)

            st = pt["sleep_state"]
            if st == "asleep":
                total_asleep += dt
                current_stretch += dt
                if current_stretch > longest_stretch:
                    longest_stretch = current_stretch
            else:
                total_awake += dt
                if last_asleep_idx is not None and i > last_asleep_idx:
                    post_wake_awake += dt
                elif st == "awake":
                    mid_sleep_awake += dt
                current_stretch = 0.0

            if pt["resp_rpm"] is not None and pt["resp_rpm"] > 0:
                resps.append(pt["resp_rpm"])
            if pt["hrt_bpm"] is not None and pt["hrt_bpm"] > 0:
                hrts.append(pt["hrt_bpm"])
            if pt["variance"] is not None:
                variances.append(pt["variance"])

        # Normalize awake/asleep sum cleanly against total_in_crib if points exist
        if total_in_crib > 0 and (total_asleep + total_awake) > 0:
            scale = total_in_crib / (total_asleep + total_awake)
            total_asleep *= scale
            total_awake *= scale
            mid_sleep_awake *= scale
            post_wake_awake *= scale
            longest_stretch = min(longest_stretch * scale, total_asleep)
        elif total_in_crib > 0:
            total_awake = total_in_crib

        # Sleep efficiency excludes crib time spent awake after the final wakeup
        eff_denom = max(total_asleep, total_in_crib - post_wake_awake)
        efficiency = (
            round(min(100.0, (total_asleep / eff_denom) * 100.0), 1)
            if (last_asleep_idx is not None and eff_denom > 0)
            else 0.0
        )
        latency = (
            round(max(0.0, fell_asleep_at - placed_at), 1)
            if fell_asleep_at is not None
            else None
        )

        return {
            "total_in_crib_sec": round(total_in_crib, 1),
            "total_asleep_sec": round(total_asleep, 1),
            "total_awake_sec": round(total_awake, 1),
            "mid_sleep_awake_sec": round(mid_sleep_awake, 1),
            "post_wake_awake_sec": round(post_wake_awake, 1),
            "time_to_fall_asleep_sec": latency,
            "sleep_efficiency_pct": efficiency,
            "longest_sleep_stretch_sec": round(longest_stretch, 1),
            "avg_resp_rpm": round(mean(resps), 1) if resps else None,
            "min_resp_rpm": round(min(resps), 1) if resps else None,
            "max_resp_rpm": round(max(resps), 1) if resps else None,
            "avg_hrt_bpm": round(mean(hrts), 1) if hrts else None,
            "min_hrt_bpm": round(min(hrts), 1) if hrts else None,
            "max_hrt_bpm": round(max(hrts), 1) if hrts else None,
            "avg_variance": round(mean(variances), 2) if variances else None,
        }

    def _finalize_session_by_id(self, session_id: int, removed_at: float):
        row = self.conn.execute(
            "SELECT * FROM sleep_sessions WHERE id = ?", (session_id,)
        ).fetchone()
        if not row:
            return
        total_dur = max(0.0, removed_at - row["placed_at"])
        if total_dur < self.settings["min_session_sec"]:
            self.conn.execute("DELETE FROM session_points WHERE session_id = ?", (session_id,))
            self.conn.execute("DELETE FROM sleep_sessions WHERE id = ?", (session_id,))
            self.conn.commit()
            self._invalidate_cache()
            self._emit_event("sleep_session", f"Discarded brief crib session #{session_id} ({int(total_dur)}s)")
            return

        m = self._compute_session_metrics(
            session_id, row["placed_at"], row["fell_asleep_at"], removed_at
        )
        # Discard short auto-crib sessions where baby never fell asleep (e.g. ambient vibration bursts)
        min_awake_only = float(self.settings.get("min_awake_only_session_sec", 600))
        if row["fell_asleep_at"] is None and m["total_asleep_sec"] <= 0 and total_dur < min_awake_only:
            self.conn.execute("DELETE FROM session_points WHERE session_id = ?", (session_id,))
            self.conn.execute("DELETE FROM sleep_sessions WHERE id = ?", (session_id,))
            self.conn.commit()
            self._invalidate_cache()
            self._emit_event(
                "sleep_session",
                f"Discarded no-sleep crib trigger #{session_id} ({int(total_dur)}s, 0s asleep)",
            )
            return
        self.conn.execute(
            """
            UPDATE sleep_sessions SET
                status = 'completed',
                removed_at = ?,
                time_to_fall_asleep_sec = ?,
                total_in_crib_sec = ?,
                total_asleep_sec = ?,
                total_awake_sec = ?,
                mid_sleep_awake_sec = ?,
                sleep_efficiency_pct = ?,
                longest_sleep_stretch_sec = ?,
                avg_resp_rpm = ?,
                min_resp_rpm = ?,
                max_resp_rpm = ?,
                avg_hrt_bpm = ?,
                min_hrt_bpm = ?,
                max_hrt_bpm = ?,
                avg_variance = ?,
                battery_end_pct = COALESCE(?, battery_end_pct)
            WHERE id = ?
            """,
            (
                removed_at,
                m["time_to_fall_asleep_sec"],
                m["total_in_crib_sec"],
                m["total_asleep_sec"],
                m["total_awake_sec"],
                m["mid_sleep_awake_sec"],
                m["sleep_efficiency_pct"],
                m["longest_sleep_stretch_sec"],
                m["avg_resp_rpm"],
                m["min_resp_rpm"],
                m["max_resp_rpm"],
                m["avg_hrt_bpm"],
                m["min_hrt_bpm"],
                m["max_hrt_bpm"],
                m["avg_variance"],
                self.battery_end_pct,
                session_id,
            ),
        )
        self.conn.commit()
        self._invalidate_cache()
        asleep_str = _fmt_dur_short(m["total_asleep_sec"])
        awake_str = _fmt_dur_short(m["total_awake_sec"])
        in_crib_str = _fmt_dur_short(m["total_in_crib_sec"])
        label = (row["label"] or "Sleep").strip()
        wakeups = row["wakeups_count"] or 0

        self._emit_event(
            "sleep_summary",
            f"Baby removed from crib — {label} Summary #{session_id} saved ({asleep_str} asleep / {awake_str} awake / {in_crib_str} in crib)",
        )

        eff_pct = int(round(m["sleep_efficiency_pct"]))
        line1 = f"Asleep: {asleep_str} ({eff_pct}%) · Awake: {awake_str}"
        line2_parts = [f"In crib: {in_crib_str}"]
        if m["time_to_fall_asleep_sec"] is not None:
            line2_parts.append(f"Fell asleep: {_fmt_dur_short(m['time_to_fall_asleep_sec'])}")
            line2_parts.append(f"Wakeups: {wakeups}")
            if m["longest_sleep_stretch_sec"] >= 60:
                line2_parts.append(f"Longest: {_fmt_dur_short(m['longest_sleep_stretch_sec'])}")
        else:
            line2_parts.append("Did not fall asleep")
        lines = [line1, " · ".join(line2_parts)]

        vitals_parts = []
        if m["avg_resp_rpm"] is not None:
            vitals_parts.append(f"{m['avg_resp_rpm']} rpm")
        if m["avg_hrt_bpm"] is not None:
            vitals_parts.append(f"{m['avg_hrt_bpm']} bpm")
        if vitals_parts:
            lines.append("Avg: " + " · ".join(vitals_parts))

        self._emit_push(
            "summary",
            f"{label} Summary",
            "\n".join(lines),
            f"/#summaries-{session_id}",
        )

    def _end_active_session(self, removed_at: float):
        if self.active_session_id is None:
            return
        sid = self.active_session_id
        self._finalize_session_by_id(sid, removed_at)
        self.active_session_id = None
        self.placed_at = None
        self.fell_asleep_at = None
        self.last_sensing_at = None
        self.sensing_candidate_since = None
        self.non_sensing_since = None
        self.phase = "empty_crib"
        self._epoch_window.clear()
        self._var_window.clear()
        self._reset_bucket()
        self._request_stream(False)

    def force_end_active_session(self) -> bool:
        if self.active_session_id is None:
            return False
        self._flush_bucket(force=True)
        self._end_active_session(removed_at=time.time())
        return True

    def get_active_summary(self, now: Optional[float] = None) -> Optional[dict]:
        if self.active_session_id is None or self.placed_at is None:
            return None
        now = now or time.time()
        if self._cached_active is not None and (now - self._cache_ts) < 5.0:
            # Update elapsed wall-clock counters cheaply without re-querying SQLite
            cached = dict(self._cached_active)
            dt_extra = max(0.0, now - self._cache_ts)
            cached["total_in_crib_sec"] = round((cached["total_in_crib_sec"] or 0.0) + dt_extra, 1)
            if self.phase == "asleep":
                cached["total_asleep_sec"] = round((cached["total_asleep_sec"] or 0.0) + dt_extra, 1)
            else:
                cached["total_awake_sec"] = round((cached["total_awake_sec"] or 0.0) + dt_extra, 1)
            cached["removal_countdown_sec"] = (
                max(0, round(self.settings["removal_grace_sec"] - (now - self.non_sensing_since)))
                if self.non_sensing_since
                else None
            )
            return cached
        row = self.conn.execute(
            "SELECT * FROM sleep_sessions WHERE id = ?", (self.active_session_id,)
        ).fetchone()
        if not row:
            return None
        m = self._compute_session_metrics(
            self.active_session_id, self.placed_at, self.fell_asleep_at, now
        )
        res = {
            "id": self.active_session_id,
            "status": "active",
            "phase": self.phase,
            "label": row["label"],
            "notes": row["notes"],
            "placed_at": self.placed_at,
            "fell_asleep_at": self.fell_asleep_at,
            "wakeups_count": self.wakeups_count,
            "alarms_count": self.alarms_count,
            "removal_countdown_sec": (
                max(0, round(self.settings["removal_grace_sec"] - (now - self.non_sensing_since)))
                if self.non_sensing_since
                else None
            ),
            **m,
        }
        self._cached_active = res
        self._cache_ts = now
        return res

    def list_sessions(self, limit: int = 30) -> list:
        rows = self.conn.execute(
            "SELECT * FROM sleep_sessions ORDER BY placed_at DESC LIMIT ?",
            (limit,),
        ).fetchall()
        out = []
        now = time.time()
        for r in rows:
            d = dict(r)
            if d["status"] == "active":
                live = self.get_active_summary(now)
                if live:
                    d.update(live)
            out.append(d)
        return out

    def get_session_detail(self, session_id: int) -> Optional[dict]:
        row = self.conn.execute(
            "SELECT * FROM sleep_sessions WHERE id = ?", (session_id,)
        ).fetchone()
        if not row:
            return None
        d = dict(row)
        if d["status"] == "active":
            live = self.get_active_summary()
            if live:
                d.update(live)
        pts = self.conn.execute(
            """
            SELECT ts, sleep_state, epoch_class, resp_rpm, hrt_bpm, variance, ts_code, frame_code, battery_pct
            FROM session_points
            WHERE session_id = ?
            ORDER BY ts ASC
            """,
            (session_id,),
        ).fetchall()
        d["points"] = [dict(p) for p in pts]
        return d

    def update_session_meta(self, session_id: int, label: Optional[str] = None, notes: Optional[str] = None) -> bool:
        row = self.conn.execute("SELECT id FROM sleep_sessions WHERE id = ?", (session_id,)).fetchone()
        if not row:
            return False
        if label is not None:
            self.conn.execute("UPDATE sleep_sessions SET label = ? WHERE id = ?", (label[:64], session_id))
        if notes is not None:
            self.conn.execute("UPDATE sleep_sessions SET notes = ? WHERE id = ?", (notes[:500], session_id))
        self.conn.commit()
        return True

    def delete_session(self, session_id: int) -> bool:
        if session_id == self.active_session_id:
            self.active_session_id = None
            self.phase = "empty_crib"
            self.placed_at = None
            self.fell_asleep_at = None
            self._epoch_window.clear()
            self._var_window.clear()
            self._reset_bucket()
        self.conn.execute("DELETE FROM session_points WHERE session_id = ?", (session_id,))
        cur = self.conn.execute("DELETE FROM sleep_sessions WHERE id = ?", (session_id,))
        self.conn.commit()
        self._invalidate_cache()
        return cur.rowcount > 0

    def merge_sessions(self, session_ids: list) -> dict:
        """Merge two or more completed crib sessions into the earliest one and rescore."""
        clean_ids = sorted({int(x) for x in session_ids})
        if len(clean_ids) < 2:
            raise ValueError("Provide at least two distinct session IDs to merge")
        placeholders = ",".join("?" for _ in clean_ids)
        rows = self.conn.execute(
            f"SELECT * FROM sleep_sessions WHERE id IN ({placeholders}) ORDER BY placed_at ASC",
            clean_ids,
        ).fetchall()
        if len(rows) != len(clean_ids):
            raise ValueError("One or more session IDs were not found")
        for r in rows:
            if r["status"] != "completed":
                raise ValueError(f"Session #{r['id']} is still active; end it before merging")
            if r["source"] != "crib":
                raise ValueError(f"Session #{r['id']} is a manual nap and cannot be merged with crib telemetry")

        primary = rows[0]
        primary_id = primary["id"]
        others = rows[1:]

        # Bridge any quiet Standby gaps between consecutive sessions
        for prev_r, next_r in zip(rows, rows[1:]):
            prev_end = prev_r["removed_at"]
            next_start = next_r["placed_at"]
            if prev_end and next_start and next_start > prev_end:
                last_pt = self.conn.execute(
                    "SELECT sleep_state FROM session_points WHERE session_id = ? ORDER BY ts DESC LIMIT 1",
                    (prev_r["id"],),
                ).fetchone()
                ended_asleep = bool(last_pt and last_pt["sleep_state"] == "asleep")
                if ended_asleep and (next_start - prev_end) <= 1800:
                    self._insert_gap_bridge_points(primary_id, float(prev_end), float(next_start), "asleep", "sleep")
                elif (next_start - prev_end) <= 1800:
                    self._insert_gap_bridge_points(primary_id, float(prev_end), float(next_start), "awake", "awake")

        # Reassign all points to primary session
        for o in others:
            self.conn.execute(
                "UPDATE session_points SET session_id = ? WHERE session_id = ?",
                (primary_id, o["id"]),
            )

        final_removed_at = max(r["removed_at"] for r in rows if r["removed_at"] is not None)
        total_alarms = sum((r["alarms_count"] or 0) for r in rows)
        end_bat = next((r["battery_end_pct"] for r in reversed(rows) if r["battery_end_pct"] is not None), primary["battery_end_pct"])
        notes_list = [r["notes"].strip() for r in rows if (r["notes"] or "").strip()]
        merged_notes = " | ".join(dict.fromkeys(notes_list))[:500]

        self.conn.execute(
            """
            UPDATE sleep_sessions SET
                removed_at = ?,
                alarms_count = ?,
                battery_end_pct = ?,
                notes = ?
            WHERE id = ?
            """,
            (final_removed_at, total_alarms, end_bat, merged_notes, primary_id),
        )
        for o in others:
            self.conn.execute("DELETE FROM sleep_sessions WHERE id = ?", (o["id"],))
        self.conn.commit()

        # Rescore combined points so sleep_state, latency, wakeups, and all summary metrics are consistent
        self.rescore_session(primary_id)
        self._invalidate_cache()
        self._emit_event(
            "sleep_summary",
            f"Merged sessions {', '.join('#' + str(r['id']) for r in rows)} into #{primary_id}",
        )
        return self.get_session_detail(primary_id)

    def get_24h_stats(self, now: Optional[float] = None) -> dict:
        now = now or time.time()
        cutoff = now - 86400
        rows = self.conn.execute(
            "SELECT * FROM sleep_sessions WHERE placed_at >= ? OR status = 'active' ORDER BY placed_at DESC",
            (cutoff,),
        ).fetchall()
        total_asleep = 0.0
        total_awake = 0.0
        total_in_crib = 0.0
        longest = 0.0
        latencies = []
        session_count = 0
        for r in rows:
            if r["status"] == "active":
                d = self.get_active_summary(now)
                if not d:
                    continue
            else:
                d = dict(r)
            session_count += 1
            total_asleep += d.get("total_asleep_sec") or 0.0
            total_awake += d.get("total_awake_sec") or 0.0
            total_in_crib += d.get("total_in_crib_sec") or 0.0
            longest = max(longest, d.get("longest_sleep_stretch_sec") or 0.0)
            if d.get("time_to_fall_asleep_sec") is not None:
                latencies.append(d["time_to_fall_asleep_sec"])
        return {
            "session_count_24h": session_count,
            "total_asleep_sec_24h": round(total_asleep, 1),
            "total_awake_sec_24h": round(total_awake, 1),
            "total_in_crib_sec_24h": round(total_in_crib, 1),
            "longest_stretch_sec_24h": round(longest, 1),
            "avg_onset_sec_24h": round(mean(latencies), 1) if latencies else None,
        }

    def add_manual_nap(
        self,
        start_ts: float,
        duration_sec: float,
        label: str = "Nap",
        notes: str = "",
    ) -> dict:
        """Log an out-of-crib nap (e.g., stroller, car, or contact nap)."""
        start_ts = float(start_ts)
        duration_sec = float(duration_sec)
        if start_ts <= 0:
            raise ValueError("Invalid start time")
        if duration_sec < 60 or duration_sec > 86400:
            raise ValueError("Duration must be between 1 minute and 24 hours")

        clean_label = (label or "Nap").strip()[:64] or "Nap"
        clean_notes = (notes or "").strip()[:500]
        end_ts = start_ts + duration_sec
        dur = round(duration_sec, 1)

        cur = self.conn.execute(
            """
            INSERT INTO sleep_sessions (
                status, source, label, notes,
                placed_at, fell_asleep_at, removed_at, time_to_fall_asleep_sec,
                total_in_crib_sec, total_asleep_sec, total_awake_sec, mid_sleep_awake_sec,
                sleep_efficiency_pct, longest_sleep_stretch_sec, wakeups_count, alarms_count
            )
            VALUES (
                'completed', 'manual', ?, ?,
                ?, ?, ?, NULL,
                ?, ?, 0.0, 0.0,
                100.0, ?, 0, 0
            )
            """,
            (clean_label, clean_notes, start_ts, start_ts, end_ts, dur, dur, dur),
        )
        self.conn.commit()
        sid = cur.lastrowid
        self._invalidate_cache()
        self._emit_event(
            "sleep_summary",
            f"Logged manual {clean_label} #{sid} ({_fmt_dur_short(dur)})",
        )
        return self.get_session_detail(sid)

    def get_period_summary(
        self,
        period: str = "weekly",
        offset: int = 0,
        now: Optional[float] = None,
    ) -> dict:
        """Compute weekly (7-day) or monthly (30-day) sleep summary including
        average bedtime, average sleep duration, daily nap count, nap duration,
        and per-day breakdown."""
        period = "monthly" if str(period).lower() == "monthly" else "weekly"
        days_count = 30 if period == "monthly" else 7
        offset = max(0, int(offset or 0))
        now = now or time.time()

        today = datetime.fromtimestamp(now).date()
        end_date = today - timedelta(days=offset * days_count)
        start_date = end_date - timedelta(days=days_count - 1)

        # Query with +/-1 day buffer to capture midnight-spanning night sleeps
        query_start = datetime(start_date.year, start_date.month, start_date.day).timestamp() - 43200
        query_end = datetime(end_date.year, end_date.month, end_date.day).timestamp() + 86400 + 43200

        rows = self.conn.execute(
            """
            SELECT * FROM sleep_sessions
            WHERE status = 'completed' AND placed_at >= ? AND placed_at <= ?
            ORDER BY placed_at ASC
            """,
            (query_start, query_end),
        ).fetchall()

        day_map = {}
        day_list = []
        for i in range(days_count):
            d = start_date + timedelta(days=i)
            key = d.isoformat()
            rec = {
                "date": key,
                "label": d.strftime("%a %b %-d") if days_count == 7 else d.strftime("%b %-d"),
                "short_label": d.strftime("%a") if days_count == 7 else d.strftime("%-m/%-d"),
                "night_asleep_sec": 0.0,
                "nap_asleep_sec": 0.0,
                "total_asleep_sec": 0.0,
                "night_count": 0,
                "nap_count": 0,
                "manual_nap_count": 0,
                "bedtime_ts": None,
                "bedtime_min_from_noon": None,
                "bedtime_str": None,
                "wakeup_ts": None,
                "wakeup_str": None,
                "has_data": False,
            }
            day_map[key] = rec
            day_list.append(rec)

        night_bedtimes_from_noon = []
        night_wakeups_min = []
        night_efficiencies = []
        all_nap_durations = []
        total_naps = 0
        manual_naps = 0

        # Pre-identify manual sleep sessions that immediately precede a crib Night Sleep
        # (e.g. falling asleep in parent's arms and transferring to crib within pre_bedtime_merge_gap_sec).
        sessions_list = [dict(r) for r in rows]
        pre_bed_gap = float(self.settings.get("pre_bedtime_merge_gap_sec", 3600))
        crib_nights = [s for s in sessions_list if s.get("source") != "manual" and _is_night_session(s)]
        manual_night_target = {}  # manual_session_id -> paired crib_night dict
        if pre_bed_gap > 0 and crib_nights:
            for s in sessions_list:
                if s.get("source") != "manual":
                    continue
                m_start = float(s["placed_at"])
                m_end = float(s.get("removed_at") or m_start)
                best_night = None
                best_gap = None
                for cn in crib_nights:
                    n_start = float(cn["placed_at"])
                    gap = n_start - m_end
                    # Allow up to 15 min slight overlap (rounded entry times) or up to pre_bed_gap before crib placement
                    if m_start < n_start and -900.0 <= gap <= pre_bed_gap:
                        if best_gap is None or abs(gap) < abs(best_gap):
                            best_gap = gap
                            best_night = cn
                if best_night is not None:
                    manual_night_target[s["id"]] = best_night

        for s in sessions_list:
            paired_night = manual_night_target.get(s["id"])
            if paired_night is not None:
                is_night = True
                # Assign to the exact same sleep_day as the crib Night Sleep it precedes
                n_dt = datetime.fromtimestamp(paired_night["placed_at"])
                sleep_day = n_dt.date() - timedelta(days=1) if n_dt.hour < 5 else n_dt.date()
                placed_dt = datetime.fromtimestamp(s["placed_at"])
            else:
                placed_dt = datetime.fromtimestamp(s["placed_at"])
                is_night = _is_night_session(s)
                # A bedtime between 12:00 AM and 4:59 AM belongs to the previous night's sleep day
                sleep_day = placed_dt.date()
                if is_night and placed_dt.hour < 5:
                    sleep_day = sleep_day - timedelta(days=1)

            key = sleep_day.isoformat()
            if key not in day_map:
                continue

            rec = day_map[key]
            asleep_sec = float(s.get("total_asleep_sec") or 0.0)
            rec["has_data"] = True
            rec["total_asleep_sec"] += asleep_sec

            if is_night:
                rec["night_asleep_sec"] += asleep_sec
                if paired_night is None:
                    rec["night_count"] += 1
                    if s.get("sleep_efficiency_pct") is not None:
                        night_efficiencies.append(float(s["sleep_efficiency_pct"]))
                elif rec["night_count"] == 0:
                    # Will be incremented when paired crib night is processed (or ensure >= 1 if crib night was outside window)
                    pass

                # Track earliest night bedtime and latest morning wakeup for this night
                if rec["bedtime_ts"] is None or s["placed_at"] < rec["bedtime_ts"]:
                    rec["bedtime_ts"] = s["placed_at"]
                    mins = placed_dt.hour * 60 + placed_dt.minute + placed_dt.second / 60.0
                    rec["bedtime_min_from_noon"] = (mins - 720.0) % 1440.0
                    rec["bedtime_str"] = _fmt_clock_12h(mins)
                if paired_night is None and s.get("removed_at") and (rec["wakeup_ts"] is None or s["removed_at"] > rec["wakeup_ts"]):
                    rec["wakeup_ts"] = s["removed_at"]
                    wdt = datetime.fromtimestamp(s["removed_at"])
                    wmins = wdt.hour * 60 + wdt.minute + wdt.second / 60.0
                    rec["wakeup_str"] = _fmt_clock_12h(wmins)
            else:
                rec["nap_asleep_sec"] += asleep_sec
                rec["nap_count"] += 1
                total_naps += 1
                all_nap_durations.append(asleep_sec)
                if s.get("source") == "manual":
                    rec["manual_nap_count"] += 1
                    manual_naps += 1

        # Finalize per-day numbers & collect per-night bedtimes/wakeups
        today_iso = today.isoformat()
        tracked_days = 0
        daily_avg_days = 0
        daily_avg_sleep_sec = 0.0
        today_excluded = False
        days_with_night = 0
        total_sleep_sec = 0.0
        total_night_sec = 0.0
        total_nap_sec = 0.0

        for rec in day_list:
            rec["night_asleep_sec"] = round(rec["night_asleep_sec"], 1)
            rec["nap_asleep_sec"] = round(rec["nap_asleep_sec"], 1)
            rec["total_asleep_sec"] = round(rec["total_asleep_sec"], 1)
            rec["avg_nap_dur_sec"] = (
                round(rec["nap_asleep_sec"] / rec["nap_count"], 1) if rec["nap_count"] > 0 else None
            )
            rec["is_today"] = rec["date"] == today_iso
            if rec["has_data"]:
                tracked_days += 1
                total_sleep_sec += rec["total_asleep_sec"]
                total_night_sec += rec["night_asleep_sec"]
                total_nap_sec += rec["nap_asleep_sec"]
                # Exclude the current day from Avg Daily Sleep while tonight's night sleep hasn't occurred yet
                if rec["is_today"] and rec["night_count"] == 0:
                    today_excluded = True
                else:
                    daily_avg_days += 1
                    daily_avg_sleep_sec += rec["total_asleep_sec"]
            if rec["night_count"] > 0:
                days_with_night += 1
                if rec["bedtime_min_from_noon"] is not None:
                    night_bedtimes_from_noon.append(rec["bedtime_min_from_noon"])
                if rec["wakeup_ts"] is not None:
                    wdt = datetime.fromtimestamp(rec["wakeup_ts"])
                    night_wakeups_min.append(wdt.hour * 60 + wdt.minute + wdt.second / 60.0)

        avg_bedtime_min = mean(night_bedtimes_from_noon) if night_bedtimes_from_noon else None
        avg_bedtime_str = _fmt_clock_12h(avg_bedtime_min + 720.0) if avg_bedtime_min is not None else None
        earliest_bedtime_str = (
            _fmt_clock_12h(min(night_bedtimes_from_noon) + 720.0) if night_bedtimes_from_noon else None
        )
        latest_bedtime_str = (
            _fmt_clock_12h(max(night_bedtimes_from_noon) + 720.0) if night_bedtimes_from_noon else None
        )
        avg_wakeup_str = _fmt_clock_12h(mean(night_wakeups_min)) if night_wakeups_min else None

        range_label = (
            f"{start_date.strftime('%b %-d')} – {end_date.strftime('%b %-d, %Y')}"
            if start_date.year == end_date.year
            else f"{start_date.strftime('%b %-d, %Y')} – {end_date.strftime('%b %-d, %Y')}"
        )

        return {
            "period": period,
            "days_count": days_count,
            "offset": offset,
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
            "range_label": range_label,
            "tracked_days": tracked_days,
            "daily_avg_days": daily_avg_days,
            "today_excluded_from_daily_avg": today_excluded,
            "days_with_night": days_with_night,
            "avg_bedtime_str": avg_bedtime_str,
            "avg_bedtime_min_from_noon": round(avg_bedtime_min, 1) if avg_bedtime_min is not None else None,
            "earliest_bedtime_str": earliest_bedtime_str,
            "latest_bedtime_str": latest_bedtime_str,
            "avg_wakeup_str": avg_wakeup_str,
            "avg_daily_sleep_sec": round(daily_avg_sleep_sec / daily_avg_days, 1) if daily_avg_days > 0 else None,
            "avg_night_sleep_sec": round(total_night_sec / days_with_night, 1) if days_with_night > 0 else None,
            "avg_night_efficiency_pct": round(mean(night_efficiencies), 1) if night_efficiencies else None,
            "avg_daily_naps": round(total_naps / tracked_days, 1) if tracked_days > 0 else 0.0,
            "total_naps": total_naps,
            "manual_naps": manual_naps,
            "avg_nap_duration_sec": round(mean(all_nap_durations), 1) if all_nap_durations else None,
            "avg_daily_nap_total_sec": round(total_nap_sec / tracked_days, 1) if tracked_days > 0 else None,
            "total_sleep_sec": round(total_sleep_sec, 1),
            "total_night_sec": round(total_night_sec, 1),
            "total_nap_sec": round(total_nap_sec, 1),
            "days": day_list,
        }

    def rescore_session(self, session_id: int) -> Optional[dict]:
        """Re-classify stored session_points using the current classifier & thresholds
        and recompute all session summary metrics in SQLite."""
        row = self.conn.execute(
            "SELECT * FROM sleep_sessions WHERE id = ?", (session_id,)
        ).fetchone()
        if not row:
            return None
        pts = self.conn.execute(
            "SELECT * FROM session_points WHERE session_id = ? ORDER BY ts ASC",
            (session_id,),
        ).fetchall()
        if not pts:
            return None

        bucket = max(1, self.settings["bucket_sec"])
        onset_win = self.settings["onset_window_sec"]
        awake_win = self.settings["awake_window_sec"]
        resleep_win = self.settings["resleep_window_sec"]

        phase = "falling_asleep"
        fell_asleep_at = None
        wakeups_count = 0
        epoch_window = deque(maxlen=60)
        var_window = deque(maxlen=6)

        scored = []
        for pt in pts:
            ts = pt["ts"]
            var = pt["variance"]
            if pt["ts_code"] == 255 and var is None and pt["epoch_class"] in ("sleep", "awake"):
                ep = pt["epoch_class"]
            else:
                ep = self._classify_epoch(
                    var,
                    pt["ts_code"],
                    pt["frame_code"],
                    resp_rpm=pt["resp_rpm"],
                    hrt_bpm=pt["hrt_bpm"],
                    recent_vars=var_window,
                )
            if isinstance(var, (int, float)):
                var_window.append(float(var))
            epoch_window.append((ts, ep))

            if phase == "falling_asleep":
                cutoff = ts - onset_win
                win = [(t, c) for (t, c) in epoch_window if t >= cutoff]
                min_pts = max(2, int(onset_win / bucket * 0.65))
                if len(win) >= min_pts:
                    sleep_cnt = sum(1 for _, c in win if c == "sleep")
                    sat_cnt = sum(1 for _, c in win if c == "sat")
                    max_sat = max(1, int(len(win) * 0.15))
                    if sleep_cnt / len(win) >= 0.75 and sat_cnt <= max_sat:
                        onset_ts = next((t for t, c in win if c == "sleep"), ts)
                        phase = "asleep"
                        fell_asleep_at = onset_ts
                        for idx in range(len(scored) - 1, -1, -1):
                            if scored[idx][1] >= onset_ts:
                                scored[idx][3] = "asleep"
                            else:
                                break
            elif phase == "asleep":
                cutoff = ts - awake_win
                win = [(t, c) for (t, c) in epoch_window if t >= cutoff]
                min_pts = max(2, int(awake_win / bucket * 0.75))
                if len(win) >= min_pts:
                    active_cnt = sum(1 for _, c in win if c in ("awake", "sat"))
                    if active_cnt / len(win) >= 0.60:
                        wake_ts = next((t for t, c in win if c in ("awake", "sat")), ts)
                        phase = "awake"
                        wakeups_count += 1
                        for idx in range(len(scored) - 1, -1, -1):
                            if scored[idx][1] >= wake_ts:
                                scored[idx][3] = "awake"
                            else:
                                break
            elif phase == "awake":
                cutoff = ts - resleep_win
                win = [(t, c) for (t, c) in epoch_window if t >= cutoff]
                min_pts = max(2, int(resleep_win / bucket * 0.65))
                if len(win) >= min_pts:
                    sleep_cnt = sum(1 for _, c in win if c == "sleep")
                    sat_cnt = sum(1 for _, c in win if c == "sat")
                    max_sat = max(1, int(len(win) * 0.15))
                    if sleep_cnt / len(win) >= 0.75 and sat_cnt <= max_sat:
                        resleep_ts = next((t for t, c in win if c == "sleep"), ts)
                        phase = "asleep"
                        for idx in range(len(scored) - 1, -1, -1):
                            if scored[idx][1] >= resleep_ts:
                                scored[idx][3] = "asleep"
                            else:
                                break

            scored.append([pt["id"], ts, ep, phase])

        self.conn.executemany(
            "UPDATE session_points SET epoch_class = ?, sleep_state = ? WHERE id = ?",
            [(ep, st, pid) for (pid, _, ep, st) in scored],
        )

        removed_at = row["removed_at"] if row["removed_at"] is not None else pts[-1]["ts"]
        m = self._compute_session_metrics(session_id, row["placed_at"], fell_asleep_at, removed_at)

        self.conn.execute(
            """
            UPDATE sleep_sessions SET
                fell_asleep_at = ?,
                time_to_fall_asleep_sec = ?,
                total_in_crib_sec = ?,
                total_asleep_sec = ?,
                total_awake_sec = ?,
                mid_sleep_awake_sec = ?,
                sleep_efficiency_pct = ?,
                longest_sleep_stretch_sec = ?,
                wakeups_count = ?,
                avg_resp_rpm = ?,
                min_resp_rpm = ?,
                max_resp_rpm = ?,
                avg_hrt_bpm = ?,
                min_hrt_bpm = ?,
                max_hrt_bpm = ?,
                avg_variance = ?
            WHERE id = ?
            """,
            (
                fell_asleep_at,
                m["time_to_fall_asleep_sec"],
                m["total_in_crib_sec"],
                m["total_asleep_sec"],
                m["total_awake_sec"],
                m["mid_sleep_awake_sec"],
                m["sleep_efficiency_pct"],
                m["longest_sleep_stretch_sec"],
                wakeups_count,
                m["avg_resp_rpm"],
                m["min_resp_rpm"],
                m["max_resp_rpm"],
                m["avg_hrt_bpm"],
                m["min_hrt_bpm"],
                m["max_hrt_bpm"],
                m["avg_variance"],
                session_id,
            ),
        )
        self.conn.commit()
        self._invalidate_cache()
        return {
            "session_id": session_id,
            "fell_asleep_at": fell_asleep_at,
            "wakeups_count": wakeups_count,
            **m,
        }
