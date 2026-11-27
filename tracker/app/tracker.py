from collections import deque
from dataclasses import dataclass, field
import logging
import queue
import threading
import time
from typing import Any, Deque, Dict, List, Optional

import paho.mqtt.client as mqtt

from .config import Settings
from .mavlink_inspect import extract_remote_id, inspect_mavlink_payload
from .storage import TrackerStorage, format_date, format_ts

logger = logging.getLogger("tdm2421.tracker")


@dataclass
class DeviceRuntime:
    remote_id: str
    topic: str
    status: str  # "ONLINE" | "LOST" | "FLIGHT_ENDED" | "OFFLINE"
    first_seen_wall: float
    last_rx_wall: float
    last_rx_mono: float
    last_lost_wall: Optional[float] = None
    prev_lost_wall: Optional[float] = None
    last_recovered_wall: Optional[float] = None
    open_lost_wall: Optional[float] = None
    open_detected_wall: Optional[float] = None
    open_outage_key: Optional[int] = None
    current_flight_key: Optional[int] = None
    current_flight_date: Optional[str] = None
    current_flight_no: int = 0
    current_flight_start_wall: Optional[float] = None
    current_flight_end_wall: Optional[float] = None
    total_packets: int = 0
    total_bytes: int = 0
    total_mav_frames: int = 0
    total_outages: int = 0
    total_downtime_ms: float = 0.0
    max_gap_ms: float = 0.0
    last_sysid: Optional[int] = None

    # 1-second rolling telemetry window
    win_pkts: int = 0
    win_bytes: int = 0
    win_mav_frames: int = 0
    win_att_frames: int = 0
    win_max_gap_ms: float = 0.0

    # Last completed 1-second snapshot
    cur_mqtt_hz: float = 0.0
    cur_bytes_per_sec: float = 0.0
    cur_mav_fps: float = 0.0
    cur_att_hz: float = 0.0
    cur_max_gap_ms: float = 0.0

    recent_samples: Deque[Dict[str, Any]] = field(default_factory=lambda: deque(maxlen=600))


class MqttSignalTracker:
    """Monitors MQTT C2 downlink topics per Remote ID with non-blocking RX timestamping.

    All disk writes (SQLite + rotating logs) are offloaded to a background writer queue so
    disk I/O latency never delays incoming MQTT packet timestamps.
    """

    def __init__(self, settings: Settings, storage: TrackerStorage) -> None:
        self.settings = settings
        self.storage = storage
        self._lock = threading.Lock()
        self._devices: Dict[str, DeviceRuntime] = {}
        self._stop_event = threading.Event()
        self._watcher_thread: Optional[threading.Thread] = None
        self._writer_thread: Optional[threading.Thread] = None
        self._write_queue: "queue.Queue[Optional[tuple[str, Any]]]" = queue.Queue()
        self._open_db_ids: Dict[int, int] = {}
        self._flight_db_ids: Dict[int, int] = {}
        self._flight_counters: Dict[tuple[str, str], int] = {}
        self._next_outage_key = 1
        self._next_flight_key = 1
        self._mqtt_client: Optional[mqtt.Client] = None
        self._mqtt_connected = False
        self._last_mqtt_error = ""
        self._started_at_wall = time.time()

        self._restore_known_devices()

    def _restore_known_devices(self) -> None:
        now_mono = time.monotonic()
        for row in self.storage.load_devices():
            rid = row["remote_id"]
            latest = self.storage.query_flights(remote_id=rid, limit=1)["flights"]
            last_f = latest[0] if latest else None
            self._devices[rid] = DeviceRuntime(
                remote_id=rid,
                topic=row["topic"],
                status="OFFLINE",
                first_seen_wall=row["first_seen_ts"],
                last_rx_wall=row["last_packet_ts"],
                last_rx_mono=now_mono,
                last_lost_wall=row.get("last_lost_ts"),
                prev_lost_wall=row.get("last_lost_ts"),
                last_recovered_wall=row.get("last_recovered_ts"),
                current_flight_date=last_f["flight_date"] if last_f else None,
                current_flight_no=int(last_f["flight_no"]) if last_f else 0,
                current_flight_start_wall=last_f["start_ts"] if last_f else None,
                current_flight_end_wall=last_f["end_ts"] if last_f else None,
                total_packets=int(row["total_packets"]),
                total_bytes=int(row["total_bytes"]),
                total_mav_frames=int(row["total_mav_frames"]),
                total_outages=int(row["total_outages"]),
                total_downtime_ms=float(row["total_downtime_ms"]),
                max_gap_ms=float(row["max_gap_ms"]),
                last_sysid=row.get("last_sysid"),
            )

    def start(self) -> None:
        self._stop_event.clear()
        self._writer_thread = threading.Thread(target=self._writer_loop, name="tracker-writer", daemon=True)
        self._writer_thread.start()

        client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id="tdm2421-vps-tracker",
            protocol=mqtt.MQTTv311,
        )
        if self.settings.mqtt_user:
            client.username_pw_set(self.settings.mqtt_user, self.settings.mqtt_pass)
        client.reconnect_delay_set(min_delay=1, max_delay=10)
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.on_message = self._on_message
        client.connect_async(self.settings.mqtt_host, self.settings.mqtt_port, keepalive=30)
        client.loop_start()
        self._mqtt_client = client

        self._watcher_thread = threading.Thread(target=self._watcher_loop, name="tracker-watcher", daemon=True)
        self._watcher_thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._watcher_thread is not None:
            self._watcher_thread.join(timeout=2.0)
        if self._mqtt_client is not None:
            self._mqtt_client.loop_stop()
            try:
                self._mqtt_client.disconnect()
            except Exception:
                pass
        with self._lock:
            for dev in self._devices.values():
                self._write_queue.put(("upsert_device", self._device_row_dict(dev)))
        self._write_queue.put(None)
        if self._writer_thread is not None:
            self._writer_thread.join(timeout=5.0)

    def flush_writes(self) -> None:
        """Block until all currently queued DB/log writes have finished (used in tests)."""
        self._write_queue.join()

    def _on_connect(self, client: mqtt.Client, userdata: Any, flags: Any, reason_code: Any, properties: Any = None) -> None:
        if getattr(reason_code, "is_failure", False):
            self._mqtt_connected = False
            self._last_mqtt_error = f"Connect failed: {reason_code}"
            return
        self._mqtt_connected = True
        self._last_mqtt_error = ""
        client.subscribe(self.settings.mqtt_topic, qos=0)

    def _on_disconnect(self, client: mqtt.Client, userdata: Any, disconnect_flags: Any, reason_code: Any, properties: Any = None) -> None:
        self._mqtt_connected = False
        if getattr(reason_code, "is_failure", False):
            self._last_mqtt_error = f"Disconnected: {reason_code}"

    def _on_message(self, client: mqtt.Client, userdata: Any, msg: mqtt.MQTTMessage) -> None:
        # Capture monotonic and wall timestamps immediately on socket callback before parsing.
        now_mono = time.monotonic()
        now_wall = time.time()
        self.handle_packet(msg.topic, msg.payload, now_mono=now_mono, now_wall=now_wall)

    def _start_new_flight_locked(self, dev: DeviceRuntime, topic: str, now_wall: float) -> None:
        fdate = format_date(now_wall, self.settings.tz)
        pair = (dev.remote_id, fdate)
        if pair not in self._flight_counters:
            next_no = self.storage.get_next_flight_no(dev.remote_id, fdate)
        else:
            next_no = self._flight_counters[pair] + 1
        self._flight_counters[pair] = next_no

        fkey = self._next_flight_key
        self._next_flight_key += 1

        dev.current_flight_key = fkey
        dev.current_flight_date = fdate
        dev.current_flight_no = next_no
        dev.current_flight_start_wall = now_wall
        dev.current_flight_end_wall = None
        dev.win_pkts = 0
        dev.win_bytes = 0
        dev.win_mav_frames = 0
        dev.win_att_frames = 0
        dev.win_max_gap_ms = 0.0

        self._write_queue.put(
            (
                "start_flight",
                {
                    "flight_key": fkey,
                    "remote_id": dev.remote_id,
                    "topic": topic,
                    "flight_date": fdate,
                    "flight_no": next_no,
                    "start_ts": now_wall,
                },
            )
        )

    def _end_active_flight_locked(
        self,
        dev: DeviceRuntime,
        end_wall: float,
        cancel_outage: bool = True,
    ) -> None:
        cancel_outage_key: Optional[int] = None
        if cancel_outage and dev.open_outage_key is not None:
            cancel_outage_key = dev.open_outage_key
            dev.total_outages = max(0, dev.total_outages - 1)
            dev.last_lost_wall = dev.prev_lost_wall

        fkey = dev.current_flight_key
        if fkey is not None:
            self._write_queue.put(
                (
                    "end_flight",
                    {
                        "flight_key": fkey,
                        "cancel_outage_key": cancel_outage_key,
                        "remote_id": dev.remote_id,
                        "topic": dev.topic,
                        "flight_date": dev.current_flight_date or format_date(end_wall, self.settings.tz),
                        "flight_no": dev.current_flight_no,
                        "start_ts": dev.current_flight_start_wall or end_wall,
                        "end_ts": end_wall,
                    },
                )
            )

        dev.status = "FLIGHT_ENDED"
        dev.current_flight_end_wall = end_wall
        dev.current_flight_key = None
        dev.open_outage_key = None
        dev.open_lost_wall = None
        dev.open_detected_wall = None
        dev.cur_mqtt_hz = 0.0
        dev.cur_bytes_per_sec = 0.0
        dev.cur_mav_fps = 0.0
        dev.cur_att_hz = 0.0
        dev.cur_max_gap_ms = 0.0

    def handle_packet(
        self,
        topic: str,
        payload: bytes,
        now_mono: Optional[float] = None,
        now_wall: Optional[float] = None,
    ) -> None:
        now_mono = time.monotonic() if now_mono is None else now_mono
        now_wall = time.time() if now_wall is None else now_wall
        remote_id = extract_remote_id(topic)
        frames, att_frames, _hb_frames, sysid = inspect_mavlink_payload(payload)
        plen = len(payload)
        flight_end_ms = float(self.settings.flight_end_timeout_sec) * 1000.0

        with self._lock:
            dev = self._devices.get(remote_id)
            if dev is None:
                dev = DeviceRuntime(
                    remote_id=remote_id,
                    topic=topic,
                    status="ONLINE",
                    first_seen_wall=now_wall,
                    last_rx_wall=now_wall,
                    last_rx_mono=now_mono,
                )
                self._devices[remote_id] = dev
                self._write_queue.put(("log_seen", (remote_id, topic, now_wall)))
                self._start_new_flight_locked(dev, topic, now_wall)
                need_persist = True
            elif dev.status in ("OFFLINE", "FLIGHT_ENDED"):
                dev.topic = topic
                dev.status = "ONLINE"
                self._write_queue.put(("log_seen", (remote_id, topic, now_wall)))
                self._start_new_flight_locked(dev, topic, now_wall)
                need_persist = True
            else:
                need_persist = False
                dev.topic = topic
                gap_ms = max(0.0, (now_mono - dev.last_rx_mono) * 1000.0)

                if dev.total_packets > 0 and gap_ms >= flight_end_ms:
                    # Silence exceeded flight_end_timeout_sec: close previous flight and start a new one.
                    self._end_active_flight_locked(dev, dev.last_rx_wall, cancel_outage=True)
                    dev.status = "ONLINE"
                    self._start_new_flight_locked(dev, topic, now_wall)
                    need_persist = True
                else:
                    if gap_ms > dev.win_max_gap_ms:
                        dev.win_max_gap_ms = gap_ms
                    if gap_ms > dev.max_gap_ms:
                        dev.max_gap_ms = gap_ms

                    if dev.status == "LOST":
                        lost_wall = dev.open_lost_wall if dev.open_lost_wall is not None else dev.last_rx_wall
                        det_wall = dev.open_detected_wall if dev.open_detected_wall is not None else now_wall
                        outage_key = dev.open_outage_key
                        fkey = dev.current_flight_key
                        dev.status = "ONLINE"
                        dev.last_recovered_wall = now_wall
                        dev.total_downtime_ms += gap_ms
                        dev.open_outage_key = None
                        dev.open_lost_wall = None
                        dev.open_detected_wall = None
                        self._write_queue.put(
                            (
                                "close_outage",
                                {
                                    "outage_key": outage_key,
                                    "flight_key": fkey,
                                    "remote_id": remote_id,
                                    "topic": topic,
                                    "lost_at_ts": lost_wall,
                                    "detected_at_ts": det_wall,
                                    "recovered_at_ts": now_wall,
                                    "duration_ms": gap_ms,
                                },
                            )
                        )
                        need_persist = True
                    elif dev.total_packets > 0 and gap_ms >= float(self.settings.loss_timeout_ms):
                        dev.total_outages += 1
                        dev.prev_lost_wall = dev.last_lost_wall
                        dev.last_lost_wall = dev.last_rx_wall
                        dev.last_recovered_wall = now_wall
                        dev.total_downtime_ms += gap_ms
                        self._write_queue.put(
                            (
                                "close_outage",
                                {
                                    "outage_key": None,
                                    "flight_key": dev.current_flight_key,
                                    "remote_id": remote_id,
                                    "topic": topic,
                                    "lost_at_ts": dev.last_rx_wall,
                                    "detected_at_ts": now_wall,
                                    "recovered_at_ts": now_wall,
                                    "duration_ms": gap_ms,
                                },
                            )
                        )
                        need_persist = True

            dev.last_rx_wall = now_wall
            dev.last_rx_mono = now_mono
            dev.total_packets += 1
            dev.total_bytes += plen
            dev.total_mav_frames += frames
            if sysid is not None:
                dev.last_sysid = sysid

            dev.win_pkts += 1
            dev.win_bytes += plen
            dev.win_mav_frames += frames
            dev.win_att_frames += att_frames

            if need_persist:
                self._write_queue.put(("upsert_device", self._device_row_dict(dev)))

    def check_timeouts_and_sample(
        self,
        now_mono: Optional[float] = None,
        now_wall: Optional[float] = None,
        sample_now: bool = False,
        sample_dt_s: float = 1.0,
    ) -> None:
        now_mono = time.monotonic() if now_mono is None else now_mono
        now_wall = time.time() if now_wall is None else now_wall
        threshold_s = self.settings.loss_timeout_ms / 1000.0
        flight_end_s = float(self.settings.flight_end_timeout_sec)
        dt_s = max(0.1, sample_dt_s)

        samples_to_store: List[Dict[str, Any]] = []

        with self._lock:
            for dev in self._devices.values():
                elapsed_s = now_mono - dev.last_rx_mono
                persisted_this_tick = False

                if dev.status in ("ONLINE", "LOST") and dev.total_packets > 0 and elapsed_s >= flight_end_s:
                    # Exceeded 2 minutes of silence: treat as flight ended rather than a signal outage.
                    self._end_active_flight_locked(dev, dev.last_rx_wall, cancel_outage=True)
                    self._write_queue.put(("upsert_device", self._device_row_dict(dev)))
                    persisted_this_tick = True
                elif dev.status == "ONLINE" and dev.total_packets > 0 and elapsed_s >= threshold_s:
                    outage_key = self._next_outage_key
                    self._next_outage_key += 1
                    dev.status = "LOST"
                    dev.total_outages += 1
                    dev.prev_lost_wall = dev.last_lost_wall
                    dev.last_lost_wall = dev.last_rx_wall
                    dev.open_lost_wall = dev.last_rx_wall
                    dev.open_detected_wall = now_wall
                    dev.open_outage_key = outage_key
                    self._write_queue.put(
                        (
                            "open_outage",
                            {
                                "outage_key": outage_key,
                                "flight_key": dev.current_flight_key,
                                "remote_id": dev.remote_id,
                                "topic": dev.topic,
                                "lost_at_ts": dev.last_rx_wall,
                                "detected_at_ts": now_wall,
                                "threshold_ms": self.settings.loss_timeout_ms,
                            },
                        )
                    )
                    self._write_queue.put(("upsert_device", self._device_row_dict(dev)))
                    persisted_this_tick = True

                if sample_now and dev.status in ("ONLINE", "LOST"):
                    dev.cur_mqtt_hz = round(dev.win_pkts / dt_s, 2)
                    dev.cur_bytes_per_sec = round(dev.win_bytes / dt_s, 1)
                    dev.cur_mav_fps = round(dev.win_mav_frames / dt_s, 2)
                    dev.cur_att_hz = round(dev.win_att_frames / dt_s, 2)
                    dev.cur_max_gap_ms = round(dev.win_max_gap_ms, 1)

                    sample = {
                        "remote_id": dev.remote_id,
                        "ts": now_wall,
                        "ts_local": format_ts(now_wall, self.settings.tz),
                        "mqtt_hz": dev.cur_mqtt_hz,
                        "bytes_per_sec": dev.cur_bytes_per_sec,
                        "mav_fps": dev.cur_mav_fps,
                        "att_hz": dev.cur_att_hz,
                        "max_gap_ms": dev.cur_max_gap_ms,
                        "lost_flag": dev.status == "LOST",
                    }
                    dev.recent_samples.append(sample)
                    samples_to_store.append(sample)

                    dev.win_pkts = 0
                    dev.win_bytes = 0
                    dev.win_mav_frames = 0
                    dev.win_att_frames = 0
                    dev.win_max_gap_ms = 0.0
                    if not persisted_this_tick:
                        self._write_queue.put(("upsert_device", self._device_row_dict(dev)))

        if samples_to_store:
            self._write_queue.put(("insert_rates", samples_to_store))

    def _process_write_item(self, op: str, data: Any) -> None:
        if op == "log_seen":
            remote_id, topic, ts = data
            self.storage.write_log_line("SEEN", remote_id, topic, {"ts": ts})
        elif op == "start_flight":
            fdb_id = self.storage.start_flight(
                data["remote_id"],
                data["topic"],
                data["flight_date"],
                data["flight_no"],
                data["start_ts"],
            )
            self._flight_db_ids[data["flight_key"]] = fdb_id
        elif op == "end_flight":
            fdb_id = self._flight_db_ids.pop(data["flight_key"], None)
            cancel_okey = data.get("cancel_outage_key")
            cancel_db_id = self._open_db_ids.pop(cancel_okey, None) if cancel_okey is not None else None
            self.storage.end_flight(
                fdb_id,
                data["remote_id"],
                data["topic"],
                data["flight_date"],
                data["flight_no"],
                data["start_ts"],
                data["end_ts"],
                cancel_outage_db_id=cancel_db_id,
            )
        elif op == "open_outage":
            fkey = data.get("flight_key")
            flight_id = self._flight_db_ids.get(fkey) if fkey is not None else None
            db_id = self.storage.open_outage(
                data["remote_id"],
                data["topic"],
                data["lost_at_ts"],
                data["detected_at_ts"],
                data["threshold_ms"],
                flight_id=flight_id,
            )
            self._open_db_ids[data["outage_key"]] = db_id
        elif op == "close_outage":
            key = data["outage_key"]
            db_id = self._open_db_ids.pop(key, None) if key is not None else None
            fkey = data.get("flight_key")
            flight_id = self._flight_db_ids.get(fkey) if fkey is not None else None
            self.storage.close_outage(
                db_id,
                data["remote_id"],
                data["topic"],
                data["lost_at_ts"],
                data["detected_at_ts"],
                data["recovered_at_ts"],
                data["duration_ms"],
                flight_id=flight_id,
            )
        elif op == "upsert_device":
            self.storage.upsert_device(data)
        elif op == "insert_rates":
            self.storage.insert_rate_samples(data)
        elif op == "prune":
            self.storage.prune_old_records(data)

    def drain_write_queue_sync(self) -> None:
        """Synchronously process all pending write items (helpful for unit tests)."""
        while True:
            try:
                item = self._write_queue.get_nowait()
            except queue.Empty:
                break
            try:
                if item is not None:
                    self._process_write_item(item[0], item[1])
            finally:
                self._write_queue.task_done()

    def _writer_loop(self) -> None:
        while True:
            item = self._write_queue.get()
            if item is None:
                self._write_queue.task_done()
                break
            try:
                self._process_write_item(item[0], item[1])
            except Exception:
                logger.exception("Failed processing background storage op=%s", item[0])
            finally:
                self._write_queue.task_done()

    def _watcher_loop(self) -> None:
        sleep_s = self.settings.watcher_interval_ms / 1000.0
        last_sample_mono = time.monotonic()
        last_prune_mono = last_sample_mono
        while not self._stop_event.wait(sleep_s):
            now_mono = time.monotonic()
            now_wall = time.time()
            dt_s = now_mono - last_sample_mono
            sample_now = dt_s >= 1.0
            if sample_now:
                last_sample_mono = now_mono
            self.check_timeouts_and_sample(
                now_mono=now_mono,
                now_wall=now_wall,
                sample_now=sample_now,
                sample_dt_s=dt_s if sample_now else 1.0,
            )
            if (now_mono - last_prune_mono) >= 600.0:
                last_prune_mono = now_mono
                self._write_queue.put(("prune", self.settings.retention_days))

    @staticmethod
    def _device_row_dict(dev: DeviceRuntime) -> Dict[str, Any]:
        return {
            "remote_id": dev.remote_id,
            "topic": dev.topic,
            "status": dev.status,
            "first_seen_ts": dev.first_seen_wall,
            "last_packet_ts": dev.last_rx_wall,
            "last_lost_ts": dev.last_lost_wall,
            "last_recovered_ts": dev.last_recovered_wall,
            "total_packets": dev.total_packets,
            "total_bytes": dev.total_bytes,
            "total_mav_frames": dev.total_mav_frames,
            "total_outages": dev.total_outages,
            "total_downtime_ms": dev.total_downtime_ms,
            "max_gap_ms": dev.max_gap_ms,
            "last_sysid": dev.last_sysid,
        }

    def get_status_snapshot(self) -> Dict[str, Any]:
        now_mono = time.monotonic()
        now_wall = time.time()
        tz = self.settings.tz

        devices_out: List[Dict[str, Any]] = []
        with self._lock:
            for rid in sorted(self._devices.keys()):
                dev = self._devices[rid]
                silence_ms = 0.0 if dev.status in ("OFFLINE", "FLIGHT_ENDED") else max(0.0, (now_mono - dev.last_rx_mono) * 1000.0)
                cur_outage_ms = 0.0
                if dev.status == "LOST":
                    cur_outage_ms = max(0.0, (now_wall - (dev.open_lost_wall or dev.last_rx_wall)) * 1000.0)
                devices_out.append(
                    {
                        "remote_id": dev.remote_id,
                        "topic": dev.topic,
                        "status": dev.status,
                        "last_sysid": dev.last_sysid,
                        "current_flight_no": dev.current_flight_no,
                        "current_flight_date": dev.current_flight_date,
                        "current_flight_start_local": format_ts(dev.current_flight_start_wall, tz),
                        "current_flight_end_local": format_ts(dev.current_flight_end_wall, tz),
                        "mqtt_hz": dev.cur_mqtt_hz,
                        "bytes_per_sec": dev.cur_bytes_per_sec,
                        "mav_fps": dev.cur_mav_fps,
                        "att_hz": dev.cur_att_hz,
                        "cur_max_gap_ms": dev.cur_max_gap_ms,
                        "max_gap_ms": round(dev.max_gap_ms, 1),
                        "silence_ms": round(silence_ms, 1),
                        "current_outage_ms": round(cur_outage_ms, 1),
                        "total_packets": dev.total_packets,
                        "total_bytes": dev.total_bytes,
                        "total_mav_frames": dev.total_mav_frames,
                        "total_outages": dev.total_outages,
                        "total_downtime_ms": round(dev.total_downtime_ms + cur_outage_ms, 1),
                        "first_seen_local": format_ts(dev.first_seen_wall, tz),
                        "last_packet_local": format_ts(dev.last_rx_wall, tz),
                        "last_lost_local": format_ts(dev.last_lost_wall, tz),
                        "last_recovered_local": format_ts(dev.last_recovered_wall, tz),
                    }
                )

        return {
            "server_time_local": format_ts(now_wall, tz),
            "started_at_local": format_ts(self._started_at_wall, tz),
            "tz_offset_hours": self.settings.tz_offset_hours,
            "mqtt_connected": self._mqtt_connected,
            "mqtt_error": self._last_mqtt_error,
            "mqtt_topic": self.settings.mqtt_topic,
            "loss_timeout_ms": self.settings.loss_timeout_ms,
            "flight_end_timeout_sec": self.settings.flight_end_timeout_sec,
            "device_count": len(devices_out),
            "online_count": sum(1 for d in devices_out if d["status"] == "ONLINE"),
            "lost_count": sum(1 for d in devices_out if d["status"] == "LOST"),
            "devices": devices_out,
        }

    def get_timeseries(
        self,
        remote_id: str,
        window_seconds: int = 300,
        max_points: int = 900,
        start_ts: Optional[float] = None,
        end_ts: Optional[float] = None,
    ) -> List[Dict[str, Any]]:
        if start_ts is None and end_ts is None and window_seconds <= 600:
            cutoff = time.time() - window_seconds
            with self._lock:
                dev = self._devices.get(remote_id)
                if dev is not None and dev.recent_samples:
                    first_mem_ts = float(dev.recent_samples[0]["ts"])
                    if first_mem_ts <= cutoff + 2.0 or dev.first_seen_wall >= cutoff:
                        return [s for s in dev.recent_samples if s["ts"] >= cutoff]
        return self.storage.query_rate_samples(
            remote_id,
            window_seconds=window_seconds,
            max_points=max_points,
            start_ts=start_ts,
            end_ts=end_ts,
        )
