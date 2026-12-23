#!/usr/bin/env python3
"""Unit tests for SleepTracker state machine and summary calculations."""

import tempfile
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "web"))
from sleep_tracker import SleepTracker


def test_full_sleep_session():
    with tempfile.TemporaryDirectory() as tmp:
        db = Path(tmp) / "test_sleep.db"
        stream_cmds = []
        events = []

        tracker = SleepTracker(
            db_path=db,
            on_stream_control=lambda en: stream_cmds.append(en),
            on_session_event=lambda cat, msg, sev: events.append((cat, msg, sev)),
        )
        tracker.update_settings({"auto_rate_stream": True})

        t = 1_700_000_000.0
        # 1. Standby (empty crib)
        for _ in range(3):
            tracker.ingest_sample(t, power_state=2, sample_rate=0, ts_code=0, frame_code=0,
                                  variance=0, resp_rpm=0, hrt_bpm=0, battery_pct=85.0)
            t += 40
        assert tracker.phase == "empty_crib"
        assert tracker.active_session_id is None

        # 2. Placed in crib (power_state=2 Standby + sample_rate=1 High, 4 min restless falling asleep)
        placed_t = t
        for i in range(240):
            tracker.ingest_sample(t, power_state=2, sample_rate=1, ts_code=2 if i % 10 < 4 else 0,
                                  frame_code=0, variance=1500000.0, resp_rpm=34.0, hrt_bpm=132.0, battery_pct=85.0, mean_val=13500.0)
            t += 1
        assert tracker.active_session_id is not None
        assert tracker.phase == "falling_asleep"
        assert stream_cmds == [True]

        # 3. Calm sleep for 10 minutes
        for i in range(600):
            tracker.ingest_sample(t, power_state=2, sample_rate=1, ts_code=0,
                                  frame_code=0, variance=2500.0, resp_rpm=24.0, hrt_bpm=112.0, battery_pct=84.5, mean_val=13800.0)
            t += 1
        assert tracker.phase == "asleep"
        assert tracker.fell_asleep_at is not None
        latency = tracker.fell_asleep_at - placed_t
        assert 200 <= latency <= 280, f"Unexpected latency: {latency}"

        # 4. Mid-sleep waking for 2 minutes
        for i in range(120):
            tracker.ingest_sample(t, power_state=2, sample_rate=1, ts_code=2,
                                  frame_code=0, variance=850000.0, resp_rpm=38.0, hrt_bpm=140.0, battery_pct=84.0, mean_val=13200.0)
            t += 1
        assert tracker.phase == "awake"
        assert tracker.wakeups_count == 1

        # 5. Back to sleep for 8 minutes
        for i in range(480):
            tracker.ingest_sample(t, power_state=2, sample_rate=1, ts_code=0,
                                  frame_code=0, variance=3000.0, resp_rpm=23.0, hrt_bpm=108.0, battery_pct=83.5, mean_val=13800.0)
            t += 1
        assert tracker.phase == "asleep"

        # 6. Removed from crib (Standby + Low sample rate for 90s)
        for i in range(3):
            tracker.ingest_sample(t, power_state=2, sample_rate=0, ts_code=0,
                                  frame_code=0, variance=0.0, resp_rpm=0.0, hrt_bpm=0.0, battery_pct=83.5, mean_val=0.0)
            t += 40

        assert tracker.phase == "empty_crib"
        assert tracker.active_session_id is None
        assert stream_cmds == [True, False]

        sessions = tracker.list_sessions()
        assert len(sessions) == 1
        s = sessions[0]
        assert s["status"] == "completed"
        assert s["wakeups_count"] == 1
        assert 1400 <= s["total_in_crib_sec"] <= 1500
        assert 900 <= s["total_asleep_sec"] <= 1150
        assert 280 <= s["total_awake_sec"] <= 500
        assert 60 <= s["sleep_efficiency_pct"] <= 85
        assert s["avg_resp_rpm"] is not None and 20 <= s["avg_resp_rpm"] <= 35
        assert s["avg_hrt_bpm"] is not None and 105 <= s["avg_hrt_bpm"] <= 135
        assert s["longest_sleep_stretch_sec"] >= 450

        detail = tracker.get_session_detail(s["id"])
        assert len(detail["points"]) >= 80
        print("PASS: full sleep session test OK!")
        print(f"  In crib: {s['total_in_crib_sec']/60:.1f}m | Asleep: {s['total_asleep_sec']/60:.1f}m | "
              f"Awake: {s['total_awake_sec']/60:.1f}m | Onset: {s['time_to_fall_asleep_sec']/60:.1f}m | "
              f"Eff: {s['sleep_efficiency_pct']}% | Resp avg: {s['avg_resp_rpm']} | HR avg: {s['avg_hrt_bpm']}")


def test_position_invariant_sleep_and_rescore():
    with tempfile.TemporaryDirectory() as tmp:
        db = Path(tmp) / "test_rescore.db"
        tracker = SleepTracker(db_path=db)

        t = 1_700_000_000.0
        # 1. Calm onset & sleep (6 min, var ~20k)
        for _ in range(360):
            tracker.ingest_sample(t, power_state=2, sample_rate=1, ts_code=0,
                                  frame_code=0, variance=20000.0, resp_rpm=28.0, hrt_bpm=92.0,
                                  battery_pct=90.0, mean_val=13500.0)
            t += 1
        assert tracker.phase == "asleep"

        # 2. Rolls onto sensor pad (5 min, steady var ~85k-110k, locked vitals)
        pad_start = t
        for i in range(300):
            v = 85000.0 + (i % 15) * 1500.0
            tracker.ingest_sample(t, power_state=2, sample_rate=1, ts_code=0,
                                  frame_code=0, variance=v, resp_rpm=28.5, hrt_bpm=89.0,
                                  battery_pct=90.0, mean_val=13500.0)
            t += 1
        assert tracker.phase == "asleep", "Steady ~85k-110k breathing should remain asleep"

        # 3. Very strong pad-centered breathing (5 min, steady var ~280k-320k, locked vitals)
        for i in range(300):
            v = 280000.0 + (i % 10) * 4000.0
            tracker.ingest_sample(t, power_state=2, sample_rate=1, ts_code=0,
                                  frame_code=0, variance=v, resp_rpm=29.0, hrt_bpm=90.0,
                                  battery_pct=90.0, mean_val=13500.0)
            t += 1
        pad_end = t
        assert tracker.phase == "asleep", "Steady ~280k-320k breathing with locked vitals should remain asleep"

        # 4. Real wakeup with erratic movement spikes (2 min)
        for i in range(120):
            v = 950000.0 if (i % 6 < 3) else 280000.0
            tracker.ingest_sample(t, power_state=2, sample_rate=1, ts_code=0,
                                  frame_code=0, variance=v, resp_rpm=36.0, hrt_bpm=128.0,
                                  battery_pct=90.0, mean_val=13500.0)
            t += 1
        assert tracker.phase == "awake", "Erratic spikes >= 600k should trigger awake"

        # 5. Back to sleep (5 min)
        for _ in range(300):
            tracker.ingest_sample(t, power_state=2, sample_rate=1, ts_code=0,
                                  frame_code=0, variance=25000.0, resp_rpm=27.0, hrt_bpm=95.0,
                                  battery_pct=90.0, mean_val=13500.0)
            t += 1
        assert tracker.phase == "asleep"

        # 6. Removed from crib
        for _ in range(3):
            tracker.ingest_sample(t, power_state=2, sample_rate=0, ts_code=0,
                                  frame_code=0, variance=0.0, resp_rpm=0.0, hrt_bpm=0.0,
                                  battery_pct=90.0, mean_val=0.0)
            t += 40

        live = tracker.list_sessions()[0]
        assert live["status"] == "completed"
        assert live["wakeups_count"] == 1
        assert 60 <= live["mid_sleep_awake_sec"] <= 210, f"Unexpected mid_sleep_awake_sec: {live['mid_sleep_awake_sec']}"

        # Simulate legacy pre-upgrade DB rows where sections 2 & 3 were misclassified as awake
        tracker.conn.execute(
            "UPDATE session_points SET epoch_class = 'awake', sleep_state = 'awake' WHERE session_id = ? AND ts >= ? AND ts <= ?",
            (live["id"], pad_start, pad_end),
        )
        tracker.conn.execute(
            "UPDATE sleep_sessions SET wakeups_count = 3, sleep_efficiency_pct = 40.0, mid_sleep_awake_sec = 720.0 WHERE id = ?",
            (live["id"],),
        )
        tracker.conn.commit()

        res = tracker.rescore_session(live["id"])
        assert res is not None
        assert res["wakeups_count"] == 1, f"Expected 1 real wakeup after rescore, got {res['wakeups_count']}"
        assert 60 <= res["mid_sleep_awake_sec"] <= 210, f"Unexpected rescored mid_sleep_awake_sec: {res['mid_sleep_awake_sec']}"
        assert abs(res["sleep_efficiency_pct"] - live["sleep_efficiency_pct"]) <= 0.5
        print("PASS: position-invariant sleep + rescore test OK!")
        print(f"  Live & rescored: eff={res['sleep_efficiency_pct']}% mid_awake={res['mid_sleep_awake_sec']/60:.1f}m wakeups={res['wakeups_count']}")


def test_push_summary_and_notification_toggles():
    with tempfile.TemporaryDirectory() as tmp:
        db = Path(tmp) / "test_notify.db"
        pushes = []
        tracker = SleepTracker(
            db_path=db,
            on_push_event=lambda kind, title, body, url: pushes.append((kind, title, body, url)),
        )

        # Session 1: all notifications enabled -> asleep, awake, asleep, summary
        t = 1_700_000_000.0
        for _ in range(120):  # 2m awake
            tracker.ingest_sample(t, 2, 1, 2, 0, 1200000.0, 34.0, 130.0, 90.0, 13500.0)
            t += 1
        for _ in range(360):  # 6m asleep
            tracker.ingest_sample(t, 2, 1, 0, 0, 20000.0, 26.0, 102.0, 90.0, 13500.0)
            t += 1
        for _ in range(120):  # 2m awake
            tracker.ingest_sample(t, 2, 1, 2, 0, 950000.0, 35.0, 128.0, 90.0, 13500.0)
            t += 1
        for _ in range(300):  # 5m asleep
            tracker.ingest_sample(t, 2, 1, 0, 0, 18000.0, 25.0, 100.0, 90.0, 13500.0)
            t += 1
        for _ in range(3):    # removed from crib
            tracker.ingest_sample(t, 2, 0, 0, 0, 0.0, 0.0, 0.0, 90.0, 0.0)
            t += 40

        kinds = [p[0] for p in pushes]
        assert kinds == ["asleep", "awake", "asleep", "summary"], f"Unexpected push sequence: {kinds}"
        _, sum_title, sum_body, sum_url = pushes[-1]
        assert "Summary" in sum_title
        assert "Asleep:" in sum_body and "Awake:" in sum_body and "In crib:" in sum_body
        assert "Fell asleep:" in sum_body and "Wakeups: 1" in sum_body
        assert "rpm" in sum_body and "bpm" in sum_body
        assert sum_url.startswith("/#summaries-")

        # Session 2: disable asleep & awake, keep only summary enabled
        pushes.clear()
        tracker.update_settings({
            "notify_asleep": False,
            "notify_awake": False,
            "notify_summary": True,
        })
        for _ in range(360):  # 6m asleep
            tracker.ingest_sample(t, 2, 1, 0, 0, 20000.0, 26.0, 102.0, 90.0, 13500.0)
            t += 1
        for _ in range(120):  # 2m awake
            tracker.ingest_sample(t, 2, 1, 2, 0, 950000.0, 35.0, 128.0, 90.0, 13500.0)
            t += 1
        for _ in range(3):    # removed
            tracker.ingest_sample(t, 2, 0, 0, 0, 0.0, 0.0, 0.0, 90.0, 0.0)
            t += 40
        assert [p[0] for p in pushes] == ["summary"], f"Expected only summary push, got {[p[0] for p in pushes]}"

        # Session 3: disable summary too -> zero pushes
        pushes.clear()
        tracker.update_settings({"notify_summary": False})
        for _ in range(240):
            tracker.ingest_sample(t, 2, 1, 0, 0, 20000.0, 26.0, 102.0, 90.0, 13500.0)
            t += 1
        for _ in range(3):
            tracker.ingest_sample(t, 2, 0, 0, 0, 0.0, 0.0, 0.0, 90.0, 0.0)
            t += 40
        assert pushes == [], f"Expected no pushes when all disabled, got {pushes}"

        print("PASS: push summary + notification toggles test OK!")
        print(f"  Sample summary push:\n    {sum_title}\n    " + sum_body.replace("\n", "\n    "))


def test_manual_naps_and_period_summaries():
    from datetime import datetime, timedelta
    with tempfile.TemporaryDirectory() as tmp:
        db = Path(tmp) / "test_periods.db"
        tracker = SleepTracker(db_path=db)

        # Anchor at 2026-12-17 14:00 local time
        anchor = datetime(2026, 12, 17, 14, 0, 0)
        now_ts = anchor.timestamp()

        # Night 1: Dec 15 21:30 -> Dec 16 07:30 (9h asleep)
        n1_start = datetime(2026, 12, 15, 21, 30, 0).timestamp()
        n1_end = datetime(2026, 12, 16, 7, 30, 0).timestamp()
        tracker.conn.execute(
            """
            INSERT INTO sleep_sessions (
                status, source, label, notes, placed_at, fell_asleep_at, removed_at,
                total_in_crib_sec, total_asleep_sec, total_awake_sec, sleep_efficiency_pct
            ) VALUES ('completed', 'crib', 'Night Sleep', '', ?, ?, ?, 36000, 32400, 3600, 90.0)
            """,
            (n1_start, n1_start + 600, n1_end),
        )

        # Night 2: Dec 17 00:30 (belongs to Dec 16 bedtime!) -> Dec 17 09:30 (8h asleep)
        n2_start = datetime(2026, 12, 17, 0, 30, 0).timestamp()
        n2_end = datetime(2026, 12, 17, 9, 30, 0).timestamp()
        tracker.conn.execute(
            """
            INSERT INTO sleep_sessions (
                status, source, label, notes, placed_at, fell_asleep_at, removed_at,
                total_in_crib_sec, total_asleep_sec, total_awake_sec, sleep_efficiency_pct
            ) VALUES ('completed', 'crib', 'Night Sleep', '', ?, ?, ?, 32400, 28800, 3600, 88.9)
            """,
            (n2_start, n2_start + 600, n2_end),
        )

        # Crib nap on Dec 16 10:00 (1h asleep)
        cn_start = datetime(2026, 12, 16, 10, 0, 0).timestamp()
        tracker.conn.execute(
            """
            INSERT INTO sleep_sessions (
                status, source, label, notes, placed_at, fell_asleep_at, removed_at,
                total_in_crib_sec, total_asleep_sec, total_awake_sec, sleep_efficiency_pct
            ) VALUES ('completed', 'crib', 'Nap', '', ?, ?, ?, 3900, 3600, 300, 92.3)
            """,
            (cn_start, cn_start + 300, cn_start + 3900),
        )
        tracker.conn.commit()

        # Manual out-of-crib naps: Dec 16 14:30 (45m) and Dec 17 11:00 (30m)
        m1 = tracker.add_manual_nap(
            start_ts=datetime(2026, 12, 16, 14, 30, 0).timestamp(),
            duration_sec=45 * 60,
            label="Stroller Nap",
            notes="walk in park",
        )
        m2 = tracker.add_manual_nap(
            start_ts=datetime(2026, 12, 17, 11, 0, 0).timestamp(),
            duration_sec=30 * 60,
            label="Car Nap",
        )
        assert m1["source"] == "manual" and m1["total_asleep_sec"] == 2700.0
        assert m1["time_to_fall_asleep_sec"] is None
        assert m2["source"] == "manual" and m2["label"] == "Car Nap"

        wk = tracker.get_period_summary(period="weekly", offset=0, now=now_ts)
        assert wk["days_count"] == 7
        assert wk["tracked_days"] == 3  # Dec 15, Dec 16, Dec 17
        assert wk["days_with_night"] == 2  # Dec 15, Dec 16 (since Dec 17 00:30 maps to Dec 16 night)
        # Avg of 9:30 PM and 12:30 AM MUST be 11:00 PM!
        assert wk["avg_bedtime_str"] == "11:00 PM", f"Unexpected avg bedtime: {wk['avg_bedtime_str']}"
        assert wk["earliest_bedtime_str"] == "9:30 PM"
        assert wk["latest_bedtime_str"] == "12:30 AM"
        assert wk["total_naps"] == 3
        assert wk["manual_naps"] == 2
        assert wk["avg_daily_naps"] == 1.0  # 3 naps across 3 tracked days
        # Avg nap duration = (60m + 45m + 30m) / 3 = 45m = 2700s
        assert wk["avg_nap_duration_sec"] == 2700.0
        # Avg night sleep = (9h + 8h) / 2 = 8.5h = 30600s
        assert wk["avg_night_sleep_sec"] == 30600.0
        # Today (Dec 17) has no night sleep yet, so Avg Daily Sleep excludes Dec 17:
        # Dec 15 = 9h (32400s), Dec 16 = 8h night + 1h crib nap + 45m manual nap = 9.75h (35100s)
        # Avg across those 2 completed days = (32400 + 35100) / 2 = 33750s (9h 22.5m)
        assert wk["today_excluded_from_daily_avg"] is True
        assert wk["daily_avg_days"] == 2
        assert wk["avg_daily_sleep_sec"] == 33750.0, f"Unexpected avg_daily_sleep_sec: {wk['avg_daily_sleep_sec']}"

        mo = tracker.get_period_summary(period="monthly", offset=0, now=now_ts)
        assert mo["days_count"] == 30
        assert mo["avg_bedtime_str"] == "11:00 PM"
        assert mo["total_naps"] == 3
        print("PASS: manual naps + weekly/monthly period summaries test OK!")
        print(f"  Weekly: avg bedtime={wk['avg_bedtime_str']} ({wk['earliest_bedtime_str']}–{wk['latest_bedtime_str']}), "
              f"avg daily sleep={wk['avg_daily_sleep_sec']/3600:.2f}h, avg night={wk['avg_night_sleep_sec']/3600:.2f}h, "
              f"daily naps={wk['avg_daily_naps']}, avg nap={wk['avg_nap_duration_sec']/60:.0f}m")


def test_empty_crib_vibration_rejection():
    with tempfile.TemporaryDirectory() as tmp:
        db = Path(tmp) / "test_vibe.db"
        pushes = []
        tracker = SleepTracker(
            db_path=db,
            on_push_event=lambda kind, title, body, url: pushes.append((kind, title, body)),
        )
        t = 1_700_000_000.0

        # 1. Brief 15s floor bump in Standby, followed by dead-quiet empty pad (mean=13500, var=50)
        for _ in range(15):
            tracker.ingest_sample(t, 2, 1, 0, 0, 5_000_000.0, None, None, 80.0, 13500.0)
            t += 1
        for _ in range(30):
            tracker.ingest_sample(t, 2, 1, 0, 0, 50.0, None, None, 80.0, 13500.0)
            t += 1
        assert tracker.active_session_id is None, "Brief 15s bump + silent pad must not start a session"

        # 2. Repeated vibration bursts over 3 minutes (never sleeping -> 0s asleep)
        for _ in range(4):
            for _ in range(35):
                tracker.ingest_sample(t, 2, 1, 0, 0, 8_000_000.0, None, None, 80.0, 13500.0)
                t += 1
            for _ in range(25):
                tracker.ingest_sample(t, 2, 1, 0, 0, 40.0, None, None, 80.0, 13500.0)
                t += 1
        # Pad drops to empty low-rate standby
        for _ in range(3):
            tracker.ingest_sample(t, 2, 0, 0, 0, 0.0, 0.0, 0.0, 80.0, 0.0)
            t += 40

        assert tracker.active_session_id is None
        assert tracker.list_sessions() == [], f"Expected zero phantom sessions, got {tracker.list_sessions()}"
        assert pushes == [], f"Expected zero false push alerts, got {pushes}"
        print("PASS: empty-crib vibration rejection test OK!")


def test_auto_stitch_and_merge_sessions():
    with tempfile.TemporaryDirectory() as tmp:
        db = Path(tmp) / "test_stitch.db"
        tracker = SleepTracker(db_path=db)

        # 1. Baby sleeps for 6 minutes, then Babysense Standby drops to sample_rate=0 for 10 minutes
        t = 1_700_000_000.0
        for _ in range(360):
            tracker.ingest_sample(t, 2, 1, 0, 0, 20000.0, 26.0, 105.0, 85.0, 13500.0)
            t += 1
        assert tracker.phase == "asleep"
        first_sid = tracker.active_session_id

        # 10 min of empty Standby (sample_rate=0) -> session finalizes, then resumes!
        for _ in range(15):
            tracker.ingest_sample(t, 2, 0, 0, 0, 0.0, 0.0, 0.0, 85.0, 0.0)
            t += 40
        assert tracker.active_session_id is None
        assert len(tracker.list_sessions()) == 1

        # Hardware wakes back up into sample_rate=1 -> should auto-stitch back into first_sid!
        for _ in range(300):
            tracker.ingest_sample(t, 2, 1, 0, 0, 22000.0, 25.0, 102.0, 84.0, 13500.0)
            t += 1
        assert tracker.active_session_id == first_sid, f"Expected auto-stitch to #{first_sid}, got #{tracker.active_session_id}"

        # End session cleanly
        for _ in range(4):
            tracker.ingest_sample(t, 2, 0, 0, 0, 0.0, 0.0, 0.0, 84.0, 0.0)
            t += 40
        sessions = tracker.list_sessions()
        assert len(sessions) == 1
        assert sessions[0]["id"] == first_sid
        assert sessions[0]["total_asleep_sec"] > 1100  # ~6m + 10m bridged + 5m

        # 2. Test manual merge_sessions() across two separate completed sessions
        tracker.update_settings({"auto_stitch_gap_sec": 0})
        t += 3600
        for _ in range(300):
            tracker.ingest_sample(t, 2, 1, 0, 0, 18000.0, 25.0, 100.0, 84.0, 13500.0)
            t += 1
        for _ in range(4):
            tracker.ingest_sample(t, 2, 0, 0, 0, 0.0, 0.0, 0.0, 84.0, 0.0)
            t += 40
        t += 600  # 10 min gap
        for _ in range(300):
            tracker.ingest_sample(t, 2, 1, 0, 0, 21000.0, 26.0, 101.0, 83.0, 13500.0)
            t += 1
        for _ in range(4):
            tracker.ingest_sample(t, 2, 0, 0, 0, 0.0, 0.0, 0.0, 83.0, 0.0)
            t += 40

        all_s = sorted(tracker.list_sessions(), key=lambda x: x["id"])
        assert len(all_s) == 3
        merged = tracker.merge_sessions([all_s[1]["id"], all_s[2]["id"]])
        assert merged["id"] == all_s[1]["id"]
        assert merged["total_asleep_sec"] > 1000
        assert len(tracker.list_sessions()) == 2
        print("PASS: Standby auto-stitch + manual merge_sessions test OK!")


def test_post_wake_efficiency_and_pre_bedtime_manual_sleep():
    from datetime import datetime
    with tempfile.TemporaryDirectory() as tmp:
        db = Path(tmp) / "test_eff_prebed.db"
        tracker = SleepTracker(db_path=db)

        # 1. Sleep efficiency must exclude awake time in crib AFTER the final wakeup
        t = 1_700_000_000.0
        # 2 min awake onset -> 10 min asleep -> 8 min awake in crib after final wakeup (total 20m in crib)
        for _ in range(120):
            tracker.ingest_sample(t, 2, 1, 2, 0, 1_200_000.0, 34.0, 128.0, 90.0, 13500.0)
            t += 1
        for _ in range(600):
            tracker.ingest_sample(t, 2, 1, 0, 0, 20_000.0, 26.0, 100.0, 90.0, 13500.0)
            t += 1
        for _ in range(480):  # 8 min playing awake after final wakeup before pickup
            tracker.ingest_sample(t, 2, 1, 2, 0, 1_500_000.0, 35.0, 132.0, 90.0, 13500.0)
            t += 1
        for _ in range(4):    # removed from crib
            tracker.ingest_sample(t, 2, 0, 0, 0, 0.0, 0.0, 0.0, 90.0, 0.0)
            t += 40

        s = tracker.list_sessions()[0]
        # Old efficiency would be ~10/20 = 50%. Excluding 8m post-wake -> ~10/12 = ~83%!
        assert s["sleep_efficiency_pct"] >= 78.0, f"Expected efficiency excluding post-wake >= 78%, got {s['sleep_efficiency_pct']}%"
        assert s["total_awake_sec"] >= 500, "Total awake should still reflect full awake time in crib"

        # 2. Pre-bedtime manual sleep (20:30->21:30, 60m) followed 15m later by Night Sleep (21:45->07:45, 8h asleep)
        #    should count toward Night Sleep & Bedtime (8:30 PM), NOT as a daytime nap!
        db2 = Path(tmp) / "test_prebed_period.db"
        tr2 = SleepTracker(db_path=db2)
        anchor = datetime(2026, 12, 22, 14, 0, 0).timestamp()

        # Daytime nap: Dec 20 14:00->15:00 (60m) -> MUST stay a Nap
        tr2.add_manual_nap(datetime(2026, 12, 20, 14, 0, 0).timestamp(), 3600, label="Contact Nap")
        # Pre-bedtime contact sleep: Dec 20 20:30->21:30 (60m), 15m before Night Sleep -> MUST merge into Night Sleep!
        tr2.add_manual_nap(datetime(2026, 12, 20, 20, 30, 0).timestamp(), 3600, label="Contact Nap")
        # Crib Night Sleep: Dec 20 21:45 -> Dec 21 07:45 (8h asleep)
        n_start = datetime(2026, 12, 20, 21, 45, 0).timestamp()
        n_end = datetime(2026, 12, 21, 7, 45, 0).timestamp()
        tr2.conn.execute(
            """
            INSERT INTO sleep_sessions (
                status, source, label, notes, placed_at, fell_asleep_at, removed_at,
                total_in_crib_sec, total_asleep_sec, total_awake_sec, sleep_efficiency_pct
            ) VALUES ('completed', 'crib', 'Night Sleep', '', ?, ?, ?, 36000, 28800, 7200, 80.0)
            """,
            (n_start, n_start + 600, n_end),
        )
        tr2.conn.commit()

        wk = tr2.get_period_summary(period="weekly", offset=0, now=anchor)
        assert wk["total_naps"] == 1, f"Expected only 1 daytime nap (pre-bedtime excluded), got {wk['total_naps']}"
        assert wk["days_with_night"] == 1
        assert wk["avg_bedtime_str"] == "8:30 PM", f"Expected bedtime 8:30 PM from pre-bedtime sleep, got {wk['avg_bedtime_str']}"
        # Night sleep = 8h crib + 1h pre-bedtime = 9h (32400s)
        assert wk["avg_night_sleep_sec"] == 32400.0, f"Expected 9h night sleep, got {wk['avg_night_sleep_sec']}"
        # Daily sleep = 9h night + 1h afternoon nap = 10h (36000s)
        assert wk["avg_daily_sleep_sec"] == 36000.0, f"Expected 10h daily sleep, got {wk['avg_daily_sleep_sec']}"
        print(f"PASS: post-wake efficiency ({s['sleep_efficiency_pct']}%) + pre-bedtime night sleep merge OK!")


if __name__ == "__main__":
    test_full_sleep_session()
    test_position_invariant_sleep_and_rescore()
    test_push_summary_and_notification_toggles()
    test_manual_naps_and_period_summaries()
    test_empty_crib_vibration_rejection()
    test_auto_stitch_and_merge_sessions()
    test_post_wake_efficiency_and_pre_bedtime_manual_sleep()
