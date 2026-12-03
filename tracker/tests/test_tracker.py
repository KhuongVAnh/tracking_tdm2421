import json
import os
import sqlite3
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from app.config import Settings, load_settings
from app.mavlink_inspect import extract_event_subtopic, extract_remote_id, inspect_mavlink_payload
from app.storage import TrackerStorage, format_date
from app.tracker import MqttSignalTracker


def make_settings(tmp: str) -> Settings:
    return Settings(
        mqtt_host="127.0.0.1",
        mqtt_port=1883,
        mqtt_user="pilot",
        mqtt_pass="pilot123",
        mqtt_topic="p3000m/c2/+/tx",
        loss_timeout_ms=250,
        flight_end_timeout_sec=120,
        watcher_interval_ms=20,
        tz_offset_hours=7,
        retention_days=30,
        log_max_bytes=1024 * 1024,
        log_backup_count=2,
        db_path=os.path.join(tmp, "tracker.db"),
        event_log_path=os.path.join(tmp, "events.log"),
        event_jsonl_path=os.path.join(tmp, "events.jsonl"),
    )


class TestMavlinkAndTracker(unittest.TestCase):
    def test_default_broker_settings(self):
        old_host = os.environ.pop("MQTT_HOST", None)
        old_port = os.environ.pop("MQTT_PORT", None)
        try:
            cfg = load_settings()
            self.assertEqual(cfg.mqtt_host, "103.253.20.32")
            self.assertEqual(cfg.mqtt_port, 10002)
            self.assertEqual(cfg.mqtt_event_topic, "p3000m/c2/+/event/+")
        finally:
            if old_host is not None:
                os.environ["MQTT_HOST"] = old_host
            if old_port is not None:
                os.environ["MQTT_PORT"] = old_port

    def test_extract_remote_id(self):
        self.assertEqual(extract_remote_id("p3000m/c2/1866ASDD0000VT5/tx"), "1866ASDD0000VT5")
        self.assertEqual(extract_remote_id("custom/c2/DRONE_01/tx"), "DRONE_01")
        self.assertEqual(extract_remote_id("p3000m/c2/1866ASDD0000VT5/event/boot"), "1866ASDD0000VT5")
        self.assertEqual(extract_remote_id("p3000m/c2/1866ASDD0000VT5/event/outage"), "1866ASDD0000VT5")
        self.assertEqual(extract_remote_id("p3000m/c2/1866ASDD0000VT5/event/ip"), "1866ASDD0000VT5")
        self.assertEqual(extract_remote_id("p3000m/c2/1866ASDD0000VT5/event/hb"), "1866ASDD0000VT5")
        self.assertEqual(extract_event_subtopic("p3000m/c2/1866ASDD0000VT5/event/boot"), "boot")
        self.assertIsNone(extract_event_subtopic("p3000m/c2/1866ASDD0000VT5/tx"))

    def test_inspect_mavlink_v2_frames(self):
        # MAVLink v2 HEARTBEAT (#0, payload len 9 -> total 10+9+2=21 bytes)
        hb = bytearray(21)
        hb[0] = 0xFD
        hb[1] = 9
        hb[5] = 1
        hb[7] = 0
        # MAVLink v2 ATTITUDE (#30, payload len 28 -> total 10+28+2=40 bytes)
        att = bytearray(40)
        att[0] = 0xFD
        att[1] = 28
        att[5] = 1
        att[7] = 30
        frames, att_cnt, hb_cnt, sysid = inspect_mavlink_payload(bytes(hb + att))
        self.assertEqual(frames, 2)
        self.assertEqual(att_cnt, 1)
        self.assertEqual(hb_cnt, 1)
        self.assertEqual(sysid, 1)

    def test_loss_and_recovery_250ms(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings = make_settings(tmp)
            storage = TrackerStorage(
                db_path=settings.db_path,
                event_log_path=settings.event_log_path,
                event_jsonl_path=settings.event_jsonl_path,
                tz=settings.tz,
            )
            try:
                tracker = MqttSignalTracker(settings, storage)
                topic = "p3000m/c2/1866ASDD0000VT5/tx"
                base_wall = time.time() - 30.0

                # t = 100.000: first packet -> ONLINE
                tracker.handle_packet(topic, b"\xFD\x09" + b"\x00" * 19, now_mono=100.000, now_wall=base_wall)
                # t = 100.100: normal 10Hz packet -> still ONLINE, no outage
                tracker.handle_packet(topic, b"\xFD\x09" + b"\x00" * 19, now_mono=100.100, now_wall=base_wall + 0.100)
                tracker.check_timeouts_and_sample(now_mono=100.300, now_wall=base_wall + 0.300, sample_now=False)
                tracker.drain_write_queue_sync()
                self.assertEqual(len(storage.query_outages()), 0)

                # t = 100.360: 260ms since last packet (100.100) -> LOST
                tracker.check_timeouts_and_sample(now_mono=100.360, now_wall=base_wall + 0.360, sample_now=True)
                tracker.drain_write_queue_sync()
                snap = tracker.get_status_snapshot()
                self.assertEqual(snap["lost_count"], 1)
                self.assertEqual(snap["devices"][0]["status"], "LOST")

                open_events = storage.query_outages(status="OPEN")
                self.assertEqual(len(open_events), 1)
                self.assertEqual(open_events[0]["remote_id"], "1866ASDD0000VT5")

                # t = 107.600: packet recovers (7.5s unconfirmed C2 gap from 100.100) -> CLOSED OUTAGE (not blind REBOOT)
                tracker.handle_packet(topic, b"\xFD\x09" + b"\x00" * 19, now_mono=107.600, now_wall=base_wall + 7.600)
                tracker.drain_write_queue_sync()
                snap2 = tracker.get_status_snapshot()
                self.assertEqual(snap2["online_count"], 1)
                self.assertEqual(snap2["devices"][0]["status"], "ONLINE")

                closed_events = storage.query_outages(status="CLOSED")
                self.assertEqual(len(closed_events), 1)
                self.assertAlmostEqual(closed_events[0]["duration_ms"], 7500.0, places=1)
                self.assertEqual(closed_events[0]["severity"], "OUTAGE")
                self.assertEqual(closed_events[0]["confirmed_by_device"], 0)
                self.assertTrue(os.path.exists(settings.event_log_path))
                self.assertTrue(os.path.exists(settings.event_jsonl_path))

                summary = storage.query_outage_summary()
                self.assertEqual(summary["total_count"], 1)
                self.assertEqual(summary["reboot_count"], 0)
                self.assertEqual(summary["outage_count"], 1)
                self.assertEqual(summary["open_count"], 0)
                self.assertAlmostEqual(summary["max_duration_ms"], 7500.0, places=1)

                # Date/time range filtering (start_ts / end_ts)
                in_range = storage.query_outages(
                    remote_id="1866ASDD0000VT5",
                    start_ts=base_wall - 1.0,
                    end_ts=base_wall + 1.0,
                )
                self.assertEqual(len(in_range), 1)
                out_range = storage.query_outages(
                    remote_id="1866ASDD0000VT5",
                    start_ts=base_wall + 5.0,
                    end_ts=base_wall + 10.0,
                )
                self.assertEqual(len(out_range), 0)
                self.assertEqual(
                    storage.query_outage_summary(start_ts=base_wall + 5.0, end_ts=base_wall + 10.0)["total_count"],
                    0,
                )

                # Downsampling preserves lost_flag and worst max_gap_ms across buckets
                samples = [
                    {"ts": float(i), "ts_local": "t", "mqtt_hz": 12.0, "bytes_per_sec": 800.0,
                     "mav_fps": 20.0, "att_hz": 6.0, "max_gap_ms": 90.0, "lost_flag": 0}
                    for i in range(10)
                ]
                samples[4]["max_gap_ms"] = 620.0
                samples[4]["lost_flag"] = 1
                ds = storage.downsample_samples(samples, max_points=3)
                self.assertEqual(len(ds), 3)
                self.assertTrue(any(p["lost_flag"] == 1 and p["max_gap_ms"] == 620.0 for p in ds))

                # Ensure restore across tracker restart resets to OFFLINE and does not log bogus gap
                storage.close_stale_open_outages_on_boot(base_wall + 20.0)
                tracker2 = MqttSignalTracker(settings, storage)
                self.assertEqual(tracker2.get_status_snapshot()["devices"][0]["status"], "OFFLINE")
                tracker2.handle_packet(topic, b"\xFD\x09" + b"\x00" * 19, now_mono=5.0, now_wall=base_wall + 25.0)
                tracker2.drain_write_queue_sync()
                self.assertEqual(tracker2.get_status_snapshot()["devices"][0]["status"], "ONLINE")
                self.assertEqual(len(storage.query_outages()), 1)
                # Ensure get_timeseries falls back to SQLite when in-memory window is incomplete after restart
                ts_list = tracker2.get_timeseries("1866ASDD0000VT5", window_seconds=300)
                self.assertGreaterEqual(len(ts_list), 1)
            finally:
                storage.close()

    def test_flight_end_after_2min_and_daily_reset(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings = make_settings(tmp)
            storage = TrackerStorage(
                db_path=settings.db_path,
                event_log_path=settings.event_log_path,
                event_jsonl_path=settings.event_jsonl_path,
                tz=settings.tz,
            )
            try:
                tracker = MqttSignalTracker(settings, storage)
                topic = "p3000m/c2/1866ASDD0000VT5/tx"
                pkt = b"\xFD\x09" + b"\x00" * 19
                # Anchor on 2026-11-27 08:00:00 UTC+7 (01:00:00 UTC)
                day1_wall = 1795741200.0
                day1_str = format_date(day1_wall, settings.tz)
                day2_wall = day1_wall + 86400.0
                day2_str = format_date(day2_wall, settings.tz)
                self.assertNotEqual(day1_str, day2_str)

                # Flight #1 starts at mono=100.0
                tracker.handle_packet(topic, pkt, now_mono=100.0, now_wall=day1_wall)
                # Real outage: 100.0 -> 100.40 -> 100.90 (900 ms)
                tracker.check_timeouts_and_sample(now_mono=100.40, now_wall=day1_wall + 0.40, sample_now=False)
                tracker.handle_packet(topic, pkt, now_mono=100.90, now_wall=day1_wall + 0.90)
                # End of flight: >250ms triggers LOST, then >120s converts to FLIGHT_ENDED & cancels trailing outage
                tracker.check_timeouts_and_sample(now_mono=101.30, now_wall=day1_wall + 1.30, sample_now=False)
                tracker.drain_write_queue_sync()
                self.assertEqual(len(storage.query_outages(status="OPEN")), 1)

                tracker.check_timeouts_and_sample(now_mono=221.00, now_wall=day1_wall + 121.00, sample_now=True)
                tracker.drain_write_queue_sync()

                snap = tracker.get_status_snapshot()
                self.assertEqual(snap["devices"][0]["status"], "FLIGHT_ENDED")
                self.assertEqual(snap["devices"][0]["total_outages"], 1)
                self.assertEqual(len(storage.query_outages(status="OPEN")), 0)
                self.assertEqual(len(storage.query_outages()), 1)

                flights_day1 = storage.query_flights(flight_date=day1_str)["flights"]
                self.assertEqual(len(flights_day1), 1)
                self.assertEqual(flights_day1[0]["flight_no"], 1)
                self.assertEqual(flights_day1[0]["status"], "ENDED")
                self.assertAlmostEqual(flights_day1[0]["end_ts"], day1_wall + 0.90, places=2)
                self.assertEqual(flights_day1[0]["outage_count"], 1)

                # Flight #2 on same day -> flight_no == 2
                tracker.handle_packet(topic, pkt, now_mono=300.0, now_wall=day1_wall + 200.0)
                tracker.check_timeouts_and_sample(now_mono=421.0, now_wall=day1_wall + 321.0, sample_now=False)
                tracker.drain_write_queue_sync()

                flights_day1_after = storage.query_flights(flight_date=day1_str)["flights"]
                self.assertEqual([f["flight_no"] for f in flights_day1_after], [2, 1])

                # Next day -> resets back to flight_no == 1
                tracker.handle_packet(topic, pkt, now_mono=86500.0, now_wall=day2_wall)
                tracker.drain_write_queue_sync()
                flights_day2 = storage.query_flights(flight_date=day2_str)["flights"]
                self.assertEqual(len(flights_day2), 1)
                self.assertEqual(flights_day2[0]["flight_no"], 1)
                self.assertEqual(flights_day2[0]["status"], "ACTIVE")
            finally:
                storage.close()

    def test_legacy_db_migration(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings = make_settings(tmp)
            # Create old schema DB without flights table or outages.flight_id
            conn = sqlite3.connect(settings.db_path)
            conn.executescript(
                """
                CREATE TABLE devices (
                    remote_id TEXT PRIMARY KEY, topic TEXT NOT NULL, status TEXT NOT NULL,
                    first_seen_ts REAL NOT NULL, last_packet_ts REAL NOT NULL,
                    last_lost_ts REAL, last_recovered_ts REAL,
                    total_packets INTEGER NOT NULL DEFAULT 0, total_bytes INTEGER NOT NULL DEFAULT 0,
                    total_mav_frames INTEGER NOT NULL DEFAULT 0, total_outages INTEGER NOT NULL DEFAULT 0,
                    total_downtime_ms REAL NOT NULL DEFAULT 0, max_gap_ms REAL NOT NULL DEFAULT 0,
                    last_sysid INTEGER
                );
                CREATE TABLE outages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, remote_id TEXT NOT NULL, topic TEXT NOT NULL,
                    lost_at_ts REAL NOT NULL, detected_at_ts REAL NOT NULL, recovered_at_ts REAL,
                    duration_ms REAL, status TEXT NOT NULL, severity TEXT NOT NULL, note TEXT DEFAULT ''
                );
                CREATE TABLE rate_samples (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, remote_id TEXT NOT NULL, ts REAL NOT NULL,
                    mqtt_hz REAL NOT NULL, bytes_per_sec REAL NOT NULL, mav_fps REAL NOT NULL,
                    att_hz REAL NOT NULL, max_gap_ms REAL NOT NULL, lost_flag INTEGER NOT NULL DEFAULT 0
                );
                """
            )
            conn.close()

            storage = TrackerStorage(
                db_path=settings.db_path,
                event_log_path=settings.event_log_path,
                event_jsonl_path=settings.event_jsonl_path,
                tz=settings.tz,
            )
            try:
                cols = {r[1] for r in storage._conn.execute("PRAGMA table_info(outages)").fetchall()}
                self.assertIn("flight_id", cols)
                self.assertIn("confirmed_by_device", cols)
                self.assertIn("old_ip", cols)
                self.assertIn("new_ip", cols)
                self.assertEqual(storage.get_next_flight_no("1866ASDD0000VT5", "2026-11-27"), 1)
            finally:
                storage.close()

    def test_boot_vs_flight_end_and_retained_dedup(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings = make_settings(tmp)
            storage = TrackerStorage(
                db_path=settings.db_path,
                event_log_path=settings.event_log_path,
                event_jsonl_path=settings.event_jsonl_path,
                tz=settings.tz,
            )
            try:
                tracker = MqttSignalTracker(settings, storage)
                rid = "1866ASDD0000VT5"
                tx_topic = f"p3000m/c2/{rid}/tx"
                boot_topic = f"p3000m/c2/{rid}/event/boot"
                pkt = b"\xFD\x09" + b"\x00" * 19
                t0 = 1795745000.0

                # 1) Cold power-on -> FLIGHT_BOOT (INFO, NOT counted in total_reboots)
                boot1 = json.dumps({
                    "v": 1, "type": "BOOT", "rid": rid, "boot_id": 1, "seq": 1,
                    "reset_reason": "POWERON",
                    "boot_ts_ms": int((t0 - 6.2) * 1000), "connected_ts_ms": int(t0 * 1000),
                    "boot_to_net_ms": 6200, "uptime_ms": 6200, "end_mono_ms": 6200,
                    "ip": "10.24.1.10", "rssi_dbm": -73, "csq": 20,
                    "gps": {"valid": True, "lat": 21.02851, "lon": 105.85417, "alt": 18.5},
                }).encode()
                tracker.handle_event_packet(boot_topic, boot1, is_retained=False, now_mono=10.0, now_wall=t0)
                # Duplicate retained delivery of same (boot_id=1, seq=1) -> ignored
                tracker.handle_event_packet(boot_topic, boot1, is_retained=True, now_mono=10.2, now_wall=t0 + 0.2)
                tracker.handle_packet(tx_topic, pkt, now_mono=10.5, now_wall=t0 + 0.5)
                tracker.drain_write_queue_sync()

                dev = tracker.get_status_snapshot()["devices"][0]
                self.assertEqual(dev["total_reboots"], 0)
                self.assertEqual(dev["total_outages"], 0)
                self.assertEqual(dev["current_ip"], "10.24.1.10")
                self.assertEqual(dev["last_boot_id"], 1)
                self.assertEqual(len(storage.query_outages(severity="FLIGHT_BOOT")), 1)

                # 2) Mid-flight power dip / reboot at t0 + 15s (< 120s active session) -> REBOOT fault!
                tracker.check_timeouts_and_sample(now_mono=11.0, now_wall=t0 + 1.0, sample_now=True)
                boot2 = json.dumps({
                    "v": 1, "type": "BOOT", "rid": rid, "boot_id": 2, "seq": 1,
                    "reset_reason": "POWERON", "ts": int(t0 + 15), "uptime_ms": 5800,
                    "ip": "10.24.1.11", "rssi_dbm": -75,
                }).encode()
                tracker.handle_event_packet(boot_topic, boot2, is_retained=False, now_mono=25.0, now_wall=t0 + 15.0)
                tracker.drain_write_queue_sync()

                dev = tracker.get_status_snapshot()["devices"][0]
                self.assertEqual(dev["total_reboots"], 1)
                self.assertEqual(dev["total_outages"], 1)
                self.assertEqual(dev["status"], "ONLINE")
                reboots = storage.query_outages(severity="REBOOT")
                self.assertEqual(len(reboots), 1)
                self.assertEqual(reboots[0]["confirmed_by_device"], 1)
                self.assertEqual(reboots[0]["boot_id"], 2)

                # 3) End of flight (>= 120s silence) -> FLIGHT_ENDED
                tracker.check_timeouts_and_sample(now_mono=150.0, now_wall=t0 + 140.0, sample_now=True)
                tracker.drain_write_queue_sync()
                self.assertEqual(tracker.get_status_snapshot()["devices"][0]["status"], "FLIGHT_ENDED")

                # 4) Next flight normal power-on after >= 120s -> FLIGHT_BOOT (Flight #2, total_reboots stays 1)
                boot3 = json.dumps({
                    "v": 1, "type": "BOOT", "rid": rid, "boot_id": 3, "seq": 1,
                    "reset_reason": "POWERON", "ts": int(t0 + 200), "uptime_ms": 5500,
                    "ip": "10.24.2.50", "rssi_dbm": -71,
                }).encode()
                tracker.handle_event_packet(boot_topic, boot3, is_retained=False, now_mono=210.0, now_wall=t0 + 200.0)
                tracker.drain_write_queue_sync()

                dev = tracker.get_status_snapshot()["devices"][0]
                self.assertEqual(dev["current_flight_no"], 2)
                self.assertEqual(dev["total_reboots"], 1)
                self.assertEqual(len(storage.query_outages(severity="FLIGHT_BOOT")), 2)

                # 5) Even after >= 120s rest, an abnormal reset_reason (TASK_WDT) MUST count as REBOOT!
                tracker.check_timeouts_and_sample(now_mono=340.0, now_wall=t0 + 330.0, sample_now=True)
                boot4 = json.dumps({
                    "v": 1, "type": "BOOT", "rid": rid, "boot_id": 4, "seq": 1,
                    "reset_reason": "TASK_WDT", "ts": int(t0 + 400), "uptime_ms": 5100,
                    "ip": "10.24.2.51", "rssi_dbm": -77,
                }).encode()
                tracker.handle_event_packet(boot_topic, boot4, is_retained=False, now_mono=410.0, now_wall=t0 + 400.0)
                tracker.drain_write_queue_sync()

                self.assertEqual(tracker.get_status_snapshot()["devices"][0]["total_reboots"], 2)
                self.assertEqual(len(storage.query_outages(severity="REBOOT")), 2)
            finally:
                storage.close()

    def test_outage_and_ip_change_two_rows_both_orders_and_bench_hb(self):
        with tempfile.TemporaryDirectory() as tmp:
            settings = make_settings(tmp)
            storage = TrackerStorage(
                db_path=settings.db_path,
                event_log_path=settings.event_log_path,
                event_jsonl_path=settings.event_jsonl_path,
                tz=settings.tz,
            )
            try:
                tracker = MqttSignalTracker(settings, storage)
                rid = "1866ASDD0000VT5"
                tx_topic = f"p3000m/c2/{rid}/tx"
                outage_topic = f"p3000m/c2/{rid}/event/outage"
                ip_topic = f"p3000m/c2/{rid}/event/ip"
                hb_topic = f"p3000m/c2/{rid}/event/hb"
                pkt = b"\xFD\x09" + b"\x00" * 19
                t0 = time.time() - 60.0

                # Order A: C2 LOST -> event/outage + event/ip arrive BEFORE next C2 tx
                tracker.handle_packet(tx_topic, pkt, now_mono=100.0, now_wall=t0)
                tracker.check_timeouts_and_sample(now_mono=100.35, now_wall=t0 + 0.35, sample_now=True)
                outage1 = json.dumps({
                    "v": 1, "type": "OUTAGE", "rid": rid, "boot_id": 5, "seq": 2,
                    "lost_ts": int(t0), "rec_ts": int(t0 + 8), "duration_ms": 8200,
                    "drop_reason": "pdp_lost", "old_ip": "10.10.1.5", "ip": "10.99.8.7",
                    "rssi_lost_dbm": -109, "rssi_rec_dbm": -79,
                    "gps_lost": {"lat": 21.01001, "lon": 105.81002, "alt": 42.0},
                }).encode()
                ip1 = json.dumps({
                    "v": 1, "type": "IP_CHANGE", "rid": rid, "boot_id": 5, "seq": 3,
                    "ts": int(t0 + 8), "old_ip": "10.10.1.5", "new_ip": "10.99.8.7",
                    "cause": "after_outage", "rssi_dbm": -79,
                    "gps": {"lat": 21.01055, "lon": 105.81088, "alt": 43.0},
                }).encode()
                tracker.handle_event_packet(outage_topic, outage1, is_retained=False, now_mono=108.2, now_wall=t0 + 8.2)
                tracker.handle_event_packet(ip_topic, ip1, is_retained=False, now_mono=108.25, now_wall=t0 + 8.25)
                tracker.handle_packet(tx_topic, pkt, now_mono=108.3, now_wall=t0 + 8.3)
                tracker.drain_write_queue_sync()

                dev = tracker.get_status_snapshot()["devices"][0]
                self.assertEqual(dev["total_outages"], 1)
                self.assertEqual(dev["total_ip_changes"], 1)
                self.assertEqual(dev["current_ip"], "10.99.8.7")
                self.assertAlmostEqual(dev["total_downtime_ms"], 8200.0, places=1)

                # Order B: C2 LOST -> C2 tx arrives FIRST -> event/outage arrives 0.2s AFTER -> upgrades in-place!
                tracker.check_timeouts_and_sample(now_mono=108.7, now_wall=t0 + 8.7, sample_now=True)
                tracker.handle_packet(tx_topic, pkt, now_mono=112.5, now_wall=t0 + 12.5)
                outage2 = json.dumps({
                    "v": 1, "type": "OUTAGE", "rid": rid, "boot_id": 5, "seq": 4,
                    "lost_ts": int(t0 + 8), "rec_ts": int(t0 + 12), "duration_ms": 4100,
                    "drop_reason": "socket_closed", "old_ip": "10.99.8.7", "ip": "10.99.8.7",
                    "rssi_lost_dbm": -103, "rssi_rec_dbm": -81,
                }).encode()
                tracker.handle_event_packet(outage_topic, outage2, is_retained=False, now_mono=112.7, now_wall=t0 + 12.7)
                tracker.drain_write_queue_sync()

                dev = tracker.get_status_snapshot()["devices"][0]
                self.assertEqual(dev["total_outages"], 2)
                self.assertAlmostEqual(dev["total_downtime_ms"], 12300.0, places=1)
                sig_rows = storage.query_outages(severity="SIGNAL_LOSS")
                ip_rows = storage.query_outages(severity="IP_CHANGE")
                self.assertEqual(len(sig_rows), 2)
                self.assertEqual(len(ip_rows), 1)

                summary = storage.query_outage_summary()
                self.assertEqual(summary["total_count"], 2)
                self.assertEqual(summary["event_row_count"], 3)
                self.assertEqual(summary["signal_loss_count"], 2)
                self.assertEqual(summary["ip_change_count"], 1)
                self.assertAlmostEqual(summary["total_downtime_ms"], 12300.0, places=1)

                markers = storage.query_chart_markers(rid, window_seconds=300)
                self.assertEqual(len(markers), 3)
                csv_out = storage.export_outages_csv(remote_id=rid)
                self.assertIn("10.99.8.7", csv_out)
                self.assertIn("SIGNAL_LOSS", csv_out)
                self.assertIn("IP_CHANGE", csv_out)

                # Standalone bench device WITHOUT FC (only BOOT + 10s HB, zero C2 tx packets)
                bench_rid = "BENCH_NO_FC_01"
                tracker.handle_event_packet(
                    f"p3000m/c2/{bench_rid}/event/boot",
                    json.dumps({
                        "v": 1, "type": "BOOT", "rid": bench_rid, "boot_id": 1, "seq": 1,
                        "reset_reason": "POWERON", "ts": int(t0 + 20), "uptime_ms": 4000, "ip": "10.50.0.2",
                    }).encode(),
                    is_retained=False,
                    now_mono=200.0,
                    now_wall=t0 + 20.0,
                )
                tracker.check_timeouts_and_sample(now_mono=205.0, now_wall=t0 + 25.0, sample_now=True)
                tracker.handle_event_packet(
                    f"p3000m/c2/{bench_rid}/event/hb",
                    json.dumps({"v": 1, "type": "HB", "rid": bench_rid, "boot_id": 1, "ip": "10.50.0.2", "rssi_dbm": -70}).encode(),
                    is_retained=False,
                    now_mono=210.0,
                    now_wall=t0 + 30.0,
                )
                tracker.drain_write_queue_sync()
                bench_dev = next(d for d in tracker.get_status_snapshot()["devices"] if d["remote_id"] == bench_rid)
                self.assertEqual(bench_dev["status"], "ONLINE")
                self.assertEqual(bench_dev["total_outages"], 0)
            finally:
                storage.close()


if __name__ == "__main__":
    unittest.main()
