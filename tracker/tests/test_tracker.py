import os
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from app.config import Settings
from app.mavlink_inspect import extract_remote_id, inspect_mavlink_payload
from app.storage import TrackerStorage
from app.tracker import MqttSignalTracker


class TestMavlinkAndTracker(unittest.TestCase):
    def test_extract_remote_id(self):
        self.assertEqual(extract_remote_id("p3000m/c2/1866ASDD0000VT5/tx"), "1866ASDD0000VT5")
        self.assertEqual(extract_remote_id("custom/c2/DRONE_01/tx"), "DRONE_01")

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
            settings = Settings(
                mqtt_host="127.0.0.1",
                mqtt_port=1883,
                mqtt_user="pilot",
                mqtt_pass="pilot123",
                mqtt_topic="p3000m/c2/+/tx",
                loss_timeout_ms=250,
                watcher_interval_ms=20,
                tz_offset_hours=7,
                retention_days=30,
                log_max_bytes=1024 * 1024,
                log_backup_count=2,
                db_path=os.path.join(tmp, "tracker.db"),
                event_log_path=os.path.join(tmp, "events.log"),
                event_jsonl_path=os.path.join(tmp, "events.jsonl"),
            )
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

                # t = 107.600: packet recovers (7.5s gap from 100.100) -> CLOSED REBOOT_SUSPECT
                tracker.handle_packet(topic, b"\xFD\x09" + b"\x00" * 19, now_mono=107.600, now_wall=base_wall + 7.600)
                tracker.drain_write_queue_sync()
                snap2 = tracker.get_status_snapshot()
                self.assertEqual(snap2["online_count"], 1)
                self.assertEqual(snap2["devices"][0]["status"], "ONLINE")

                closed_events = storage.query_outages(status="CLOSED")
                self.assertEqual(len(closed_events), 1)
                self.assertAlmostEqual(closed_events[0]["duration_ms"], 7500.0, places=1)
                self.assertEqual(closed_events[0]["severity"], "REBOOT_SUSPECT")
                self.assertTrue(os.path.exists(settings.event_log_path))
                self.assertTrue(os.path.exists(settings.event_jsonl_path))

                summary = storage.query_outage_summary()
                self.assertEqual(summary["total_count"], 1)
                self.assertEqual(summary["reboot_count"], 1)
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


if __name__ == "__main__":
    unittest.main()
