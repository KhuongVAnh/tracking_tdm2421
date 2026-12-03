from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import json
import logging
import queue
import threading
import time
from typing import Any, Deque, Dict, List, Optional, Set, Tuple

try:
    import paho.mqtt.client as mqtt
except ImportError:  # pragma: no cover - allows running unit tests without paho installed locally
    mqtt = None  # type: ignore[assignment]

from .config import Settings
from .mavlink_inspect import extract_event_subtopic, extract_remote_id, inspect_mavlink_payload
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
    last_alive_wall: float = 0.0
    last_alive_mono: float = 0.0
    flight_c2_packets: int = 0
    last_closed_c2_outage_wall: Optional[float] = None
    last_closed_c2_gap_ms: float = 0.0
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

    # Device-reported lifecycle & network metadata
    last_boot_id: Optional[int] = None
    last_reset_reason: str = ""
    current_ip: str = ""
    last_rssi_dbm: Optional[int] = None
    total_reboots: int = 0
    total_ip_changes: int = 0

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
    """Monitors MQTT C2 downlink streams and device diagnostic events per Remote ID.

    All disk writes (SQLite + rotating logs) are offloaded to a background writer queue so
    disk I/O latency never delays incoming MQTT packet timestamps.
    """

    def __init__(self, settings: Settings, storage: TrackerStorage) -> None:
        self.settings = settings
        self.storage = storage
        self._lock = threading.Lock()
        self._devices: Dict[str, DeviceRuntime] = {}
        self._seen_events: Set[Tuple[str, int, int]] = self.storage.load_seen_event_keys()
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
                last_alive_wall=row["last_packet_ts"],
                last_alive_mono=now_mono,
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
                last_boot_id=row.get("last_boot_id"),
                last_reset_reason=row.get("last_reset_reason") or "",
                current_ip=row.get("current_ip") or "",
                last_rssi_dbm=row.get("last_rssi_dbm"),
                total_reboots=int(row.get("total_reboots") or 0),
                total_ip_changes=int(row.get("total_ip_changes") or 0),
            )

    def start(self) -> None:
        self._stop_event.clear()
        self._writer_thread = threading.Thread(target=self._writer_loop, name="tracker-writer", daemon=True)
        self._writer_thread.start()

        client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id="tdm2421-vps-tracker",
            clean_session=False,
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
        if self.settings.mqtt_event_topic:
            client.subscribe(self.settings.mqtt_event_topic, qos=1)

    def _on_disconnect(self, client: mqtt.Client, userdata: Any, disconnect_flags: Any, reason_code: Any, properties: Any = None) -> None:
        self._mqtt_connected = False
        if getattr(reason_code, "is_failure", False):
            self._last_mqtt_error = f"Disconnected: {reason_code}"

    def _on_message(self, client: mqtt.Client, userdata: Any, msg: mqtt.MQTTMessage) -> None:
        now_mono = time.monotonic()
        now_wall = time.time()
        if extract_event_subtopic(msg.topic) is not None:
            self.handle_event_packet(
                msg.topic,
                msg.payload,
                is_retained=bool(msg.retain),
                now_mono=now_mono,
                now_wall=now_wall,
            )
        else:
            self.handle_packet(msg.topic, msg.payload, now_mono=now_mono, now_wall=now_wall)

    @staticmethod
    def _derive_c2_tx_topic(event_topic: str, remote_id: str) -> str:
        parts = [p for p in event_topic.strip("/").split("/") if p]
        if len(parts) >= 3 and parts[-2] == "event":
            return "/".join(parts[:-2] + ["tx"])
        return f"p3000m/c2/{remote_id}/tx"

    @staticmethod
    def _extract_gps_tuple(gps_obj: Any) -> Tuple[Optional[float], Optional[float], Optional[float]]:
        if not isinstance(gps_obj, dict) or gps_obj.get("valid") is False:
            return None, None, None
        try:
            lat = float(gps_obj["lat"])
            lon = float(gps_obj["lon"])
            alt = float(gps_obj.get("alt", 0.0))
            return lat, lon, alt
        except (KeyError, TypeError, ValueError):
            return None, None, None

    @staticmethod
    def _resolve_event_timestamps(obj: Dict[str, Any], ev_type: str, now_wall: float) -> Tuple[float, float, float]:
        """Return (start_ts_sec, end_ts_sec, duration_ms) anchored to valid Unix seconds."""
        if ev_type == "BOOT":
            raw_start_ms = float(obj.get("boot_ts_ms") or (float(obj["boot_ts"]) * 1000.0 if obj.get("boot_ts") else 0))
            raw_end_ms = float(obj.get("connected_ts_ms") or (float(obj["ts"]) * 1000.0 if obj.get("ts") else 0))
            dur_ms = max(0.0, float(obj.get("boot_to_net_ms") or obj.get("duration_ms") or 0.0))
        elif ev_type == "OUTAGE":
            raw_start_ms = float(obj.get("lost_ts_ms") or (float(obj["lost_ts"]) * 1000.0 if obj.get("lost_ts") else 0))
            raw_end_ms = float(obj.get("recovered_ts_ms") or (float(obj["rec_ts"]) * 1000.0 if obj.get("rec_ts") else 0))
            dur_ms = max(0.0, float(obj.get("duration_ms") or 0.0))
        else:
            raw_end_ms = float(obj.get("ts_ms") or (float(obj["ts"]) * 1000.0 if obj.get("ts") else 0))
            raw_start_ms = raw_end_ms
            dur_ms = 0.0

        min_valid_ms = 1_700_000_000_000.0
        max_valid_ms = (now_wall + 120.0) * 1000.0

        if min_valid_ms <= raw_end_ms <= max_valid_ms:
            end_ts = raw_end_ms / 1000.0
            if min_valid_ms <= raw_start_ms <= max_valid_ms and raw_start_ms <= raw_end_ms:
                start_ts = raw_start_ms / 1000.0
                if dur_ms <= 0.0 and ev_type in ("BOOT", "OUTAGE"):
                    dur_ms = max(0.0, (end_ts - start_ts) * 1000.0)
            else:
                start_ts = max(0.0, end_ts - (dur_ms / 1000.0))
            return start_ts, end_ts, dur_ms

        # Fallback when cellular tower did not provide AT+QLTS=2 time yet
        uptime_ms = float(obj.get("uptime_ms") or 0.0)
        end_mono_ms = float(obj.get("end_mono_ms") or uptime_ms)
        lag_s = max(0.0, (uptime_ms - end_mono_ms) / 1000.0) if uptime_ms >= end_mono_ms else 0.0
        end_ts = max(0.0, now_wall - lag_s)
        start_ts = max(0.0, end_ts - (dur_ms / 1000.0))
        return start_ts, end_ts, dur_ms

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
        dev.flight_c2_packets = 0
        dev.last_closed_c2_outage_wall = None
        dev.last_closed_c2_gap_ms = 0.0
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
        dev.flight_c2_packets = 0
        dev.last_closed_c2_outage_wall = None
        dev.last_closed_c2_gap_ms = 0.0
        dev.open_outage_key = None
        dev.open_lost_wall = None
        dev.open_detected_wall = None
        dev.cur_mqtt_hz = 0.0
        dev.cur_bytes_per_sec = 0.0
        dev.cur_mav_fps = 0.0
        dev.cur_att_hz = 0.0
        dev.cur_max_gap_ms = 0.0

    def handle_event_packet(
        self,
        topic: str,
        payload: bytes,
        is_retained: bool = False,
        now_mono: Optional[float] = None,
        now_wall: Optional[float] = None,
    ) -> None:
        now_mono = time.monotonic() if now_mono is None else now_mono
        now_wall = time.time() if now_wall is None else now_wall

        try:
            raw_text = payload.decode("utf-8", errors="replace")
            obj = json.loads(raw_text)
            if not isinstance(obj, dict):
                return
        except Exception:
            return

        ev_type = str(obj.get("type") or "").upper()
        if ev_type not in ("BOOT", "OUTAGE", "IP_CHANGE", "HB"):
            return

        remote_id = str(obj.get("rid") or extract_remote_id(topic)).strip() or extract_remote_id(topic)
        c2_topic = self._derive_c2_tx_topic(topic, remote_id)
        flight_end_s = float(self.settings.flight_end_timeout_sec)

        with self._lock:
            dev = self._devices.get(remote_id)

            # 1. Idle heartbeat (sent only when FC C2 stream is idle >=10s)
            if ev_type == "HB":
                if is_retained:
                    return
                if dev is None:
                    dev = DeviceRuntime(
                        remote_id=remote_id,
                        topic=c2_topic,
                        status="ONLINE",
                        first_seen_wall=now_wall,
                        last_rx_wall=now_wall,
                        last_rx_mono=now_mono,
                        last_alive_wall=now_wall,
                        last_alive_mono=now_mono,
                    )
                    self._devices[remote_id] = dev
                    self._write_queue.put(("log_seen", (remote_id, c2_topic, now_wall)))
                    self._start_new_flight_locked(dev, c2_topic, now_wall)
                else:
                    if dev.status in ("ONLINE", "LOST") and (now_mono - dev.last_alive_mono) >= flight_end_s:
                        end_w = dev.last_rx_wall if dev.flight_c2_packets > 0 else dev.last_alive_wall
                        self._end_active_flight_locked(dev, end_w, cancel_outage=True)
                    if dev.status in ("OFFLINE", "FLIGHT_ENDED"):
                        dev.status = "ONLINE"
                        self._start_new_flight_locked(dev, dev.topic, now_wall)

                ip_hb = str(obj.get("ip") or "")
                if ip_hb:
                    dev.current_ip = ip_hb
                if obj.get("rssi_dbm") is not None:
                    try:
                        dev.last_rssi_dbm = int(obj["rssi_dbm"])
                    except (TypeError, ValueError):
                        pass
                if obj.get("boot_id"):
                    try:
                        dev.last_boot_id = int(obj["boot_id"])
                    except (TypeError, ValueError):
                        pass

                dev.last_alive_mono = now_mono
                dev.last_alive_wall = now_wall
                if dev.flight_c2_packets == 0:
                    dev.last_rx_wall = now_wall
                    dev.last_rx_mono = now_mono
                self._write_queue.put(("upsert_device", self._device_row_dict(dev)))
                return

            # 2. Deduplicate QoS 1 / Retained lifecycle events by (remote_id, boot_id, seq)
            try:
                boot_id = int(obj.get("boot_id") or 0)
                seq = int(obj.get("seq") or 0)
            except (TypeError, ValueError):
                return

            ev_key = (remote_id, boot_id, seq)
            if boot_id > 0 and seq > 0 and ev_key in self._seen_events:
                if dev is not None:
                    ip_dup = str(obj.get("new_ip") or obj.get("ip") or "")
                    if ip_dup and not dev.current_ip:
                        dev.current_ip = ip_dup
                    if dev.last_boot_id is None:
                        dev.last_boot_id = boot_id
                return

            if boot_id > 0 and seq > 0:
                self._seen_events.add(ev_key)

            start_ts, end_ts, duration_ms = self._resolve_event_timestamps(obj, ev_type, now_wall)
            is_stale_retained = bool(is_retained and (now_wall - end_ts) >= flight_end_s)

            was_new_device = dev is None
            if dev is None:
                dev = DeviceRuntime(
                    remote_id=remote_id,
                    topic=c2_topic,
                    status="OFFLINE" if is_stale_retained else "ONLINE",
                    first_seen_wall=min(start_ts, now_wall),
                    last_rx_wall=end_ts,
                    last_rx_mono=now_mono,
                    last_alive_wall=end_ts,
                    last_alive_mono=now_mono,
                )
                self._devices[remote_id] = dev
                self._write_queue.put(("log_seen", (remote_id, c2_topic, end_ts)))
                if not is_stale_retained:
                    self._start_new_flight_locked(dev, c2_topic, start_ts)
            elif not is_stale_retained:
                if dev.status in ("ONLINE", "LOST") and (now_mono - dev.last_alive_mono) >= flight_end_s:
                    end_w = dev.last_rx_wall if dev.flight_c2_packets > 0 else dev.last_alive_wall
                    self._end_active_flight_locked(dev, end_w, cancel_outage=True)

            if ev_type == "BOOT":
                reset_reason = str(obj.get("reset_reason") or "UNKNOWN").upper()
                ip_str = str(obj.get("ip") or "")
                rssi = int(obj["rssi_dbm"]) if obj.get("rssi_dbm") is not None else None
                lat, lon, alt = self._extract_gps_tuple(obj.get("gps"))

                in_active_window = (not was_new_device) and (not is_stale_retained) and (dev.status in ("ONLINE", "LOST"))
                abnormal_reset = reset_reason != "POWERON"
                is_reboot_fault = in_active_window or abnormal_reset

                if not is_stale_retained and dev.status in ("OFFLINE", "FLIGHT_ENDED"):
                    dev.status = "ONLINE"
                    self._start_new_flight_locked(dev, dev.topic, start_ts)

                dev.last_boot_id = boot_id
                dev.last_reset_reason = reset_reason
                if ip_str:
                    dev.current_ip = ip_str
                if rssi is not None:
                    dev.last_rssi_dbm = rssi

                if is_reboot_fault:
                    dev.total_reboots += 1
                    open_okey = dev.open_outage_key
                    if in_active_window:
                        lost_wall = dev.open_lost_wall if (dev.status == "LOST" and dev.open_lost_wall is not None) else dev.last_alive_wall
                        eff_dur_ms = max(duration_ms, max(0.0, (end_ts - lost_wall) * 1000.0))
                    else:
                        lost_wall = start_ts
                        eff_dur_ms = duration_ms

                    if dev.status == "LOST":
                        dev.status = "ONLINE"
                        dev.last_recovered_wall = end_ts
                        dev.total_downtime_ms += eff_dur_ms
                        dev.open_outage_key = None
                        dev.open_lost_wall = None
                        dev.open_detected_wall = None
                    elif dev.last_closed_c2_outage_wall is not None and abs(end_ts - dev.last_closed_c2_outage_wall) <= 20.0:
                        dev.total_downtime_ms = max(
                            0.0, dev.total_downtime_ms - dev.last_closed_c2_gap_ms + eff_dur_ms
                        )
                        dev.last_closed_c2_outage_wall = None
                        dev.last_closed_c2_gap_ms = 0.0
                    else:
                        dev.total_outages += 1
                        dev.prev_lost_wall = dev.last_lost_wall
                        dev.last_lost_wall = lost_wall
                        dev.last_recovered_wall = end_ts
                        dev.total_downtime_ms += eff_dur_ms

                    parts_note = [f"Reboot #{boot_id} ({reset_reason})"]
                    if ip_str:
                        parts_note.append(f"IP {ip_str}")
                    if rssi is not None and rssi != 0:
                        parts_note.append(f"RSSI {rssi} dBm")
                    note_str = " · ".join(parts_note)

                    self._write_queue.put(
                        (
                            "confirmed_outage",
                            {
                                "outage_key": open_okey,
                                "flight_key": dev.current_flight_key,
                                "remote_id": remote_id,
                                "topic": dev.topic,
                                "event_type": "REBOOT",
                                "severity": "REBOOT",
                                "lost_at_ts": lost_wall,
                                "detected_at_ts": now_wall,
                                "recovered_at_ts": end_ts,
                                "duration_ms": eff_dur_ms,
                                "boot_id": boot_id,
                                "seq": seq,
                                "reset_reason": reset_reason,
                                "drop_reason": "",
                                "old_ip": "",
                                "new_ip": ip_str,
                                "rssi_lost_dbm": None,
                                "rssi_rec_dbm": rssi,
                                "lat": lat,
                                "lon": lon,
                                "alt": alt,
                                "note": note_str,
                                "raw_json": raw_text,
                            },
                        )
                    )
                else:
                    parts_note = [f"Bật nguồn chuyến mới · Boot #{boot_id} (POWERON)"]
                    if ip_str:
                        parts_note.append(f"IP {ip_str}")
                    if rssi is not None and rssi != 0:
                        parts_note.append(f"RSSI {rssi} dBm")
                    note_str = " · ".join(parts_note)

                    self._write_queue.put(
                        (
                            "info_event",
                            {
                                "flight_key": dev.current_flight_key,
                                "remote_id": remote_id,
                                "topic": dev.topic,
                                "event_type": "FLIGHT_BOOT",
                                "severity": "FLIGHT_BOOT",
                                "event_ts": end_ts,
                                "detected_at_ts": now_wall,
                                "duration_ms": duration_ms,
                                "boot_id": boot_id,
                                "seq": seq,
                                "reset_reason": reset_reason,
                                "old_ip": "",
                                "new_ip": ip_str,
                                "ip_cause": "",
                                "rssi_rec_dbm": rssi,
                                "lat": lat,
                                "lon": lon,
                                "alt": alt,
                                "note": note_str,
                                "raw_json": raw_text,
                            },
                        )
                    )

            elif ev_type == "OUTAGE":
                if not is_stale_retained and dev.status in ("OFFLINE", "FLIGHT_ENDED"):
                    dev.status = "ONLINE"
                    self._start_new_flight_locked(dev, dev.topic, start_ts)

                drop_reason = str(obj.get("drop_reason") or "unknown")
                old_ip = str(obj.get("old_ip") or "")
                new_ip = str(obj.get("ip") or "")
                rssi_lost = int(obj["rssi_lost_dbm"]) if obj.get("rssi_lost_dbm") is not None else None
                rssi_rec = int(obj["rssi_rec_dbm"]) if obj.get("rssi_rec_dbm") is not None else None
                lat, lon, alt = self._extract_gps_tuple(obj.get("gps_lost"))
                if lat is None:
                    lat, lon, alt = self._extract_gps_tuple(obj.get("gps_rec"))

                if boot_id > 0:
                    dev.last_boot_id = boot_id
                if new_ip:
                    dev.current_ip = new_ip
                if rssi_rec is not None:
                    dev.last_rssi_dbm = rssi_rec

                open_okey = dev.open_outage_key
                if dev.status == "LOST":
                    dev.status = "ONLINE"
                    dev.last_recovered_wall = end_ts
                    dev.total_downtime_ms += duration_ms
                    dev.open_outage_key = None
                    dev.open_lost_wall = None
                    dev.open_detected_wall = None
                elif dev.last_closed_c2_outage_wall is not None and abs(end_ts - dev.last_closed_c2_outage_wall) <= 20.0:
                    dev.total_downtime_ms = max(
                        0.0, dev.total_downtime_ms - dev.last_closed_c2_gap_ms + duration_ms
                    )
                    dev.last_closed_c2_outage_wall = None
                    dev.last_closed_c2_gap_ms = 0.0
                else:
                    dev.total_outages += 1
                    dev.prev_lost_wall = dev.last_lost_wall
                    dev.last_lost_wall = start_ts
                    dev.last_recovered_wall = end_ts
                    dev.total_downtime_ms += duration_ms

                parts_note = [f"Mất sóng 4G ({drop_reason})"]
                if rssi_lost is not None or rssi_rec is not None:
                    parts_note.append(f"RSSI {rssi_lost if rssi_lost is not None else '?'}→{rssi_rec if rssi_rec is not None else '?'} dBm")
                note_str = " · ".join(parts_note)

                self._write_queue.put(
                    (
                        "confirmed_outage",
                        {
                            "outage_key": open_okey,
                            "flight_key": dev.current_flight_key,
                            "remote_id": remote_id,
                            "topic": dev.topic,
                            "event_type": "SIGNAL_LOSS",
                            "severity": "SIGNAL_LOSS",
                            "lost_at_ts": start_ts,
                            "detected_at_ts": now_wall,
                            "recovered_at_ts": end_ts,
                            "duration_ms": duration_ms,
                            "boot_id": boot_id,
                            "seq": seq,
                            "reset_reason": "",
                            "drop_reason": drop_reason,
                            "old_ip": old_ip,
                            "new_ip": new_ip,
                            "rssi_lost_dbm": rssi_lost,
                            "rssi_rec_dbm": rssi_rec,
                            "lat": lat,
                            "lon": lon,
                            "alt": alt,
                            "note": note_str,
                            "raw_json": raw_text,
                        },
                    )
                )

            elif ev_type == "IP_CHANGE":
                if not is_stale_retained and dev.status in ("OFFLINE", "FLIGHT_ENDED"):
                    dev.status = "ONLINE"
                    self._start_new_flight_locked(dev, dev.topic, end_ts)

                old_ip = str(obj.get("old_ip") or "")
                new_ip = str(obj.get("new_ip") or "")
                ip_cause = str(obj.get("cause") or "unknown")
                rssi = int(obj["rssi_dbm"]) if obj.get("rssi_dbm") is not None else None
                lat, lon, alt = self._extract_gps_tuple(obj.get("gps"))

                dev.total_ip_changes += 1
                if boot_id > 0:
                    dev.last_boot_id = boot_id
                if new_ip:
                    dev.current_ip = new_ip
                if rssi is not None:
                    dev.last_rssi_dbm = rssi

                cause_map = {
                    "after_outage": "sau mất sóng",
                    "live_change": "đổi nóng đang bay",
                    "reconnect_change": "khi nối lại",
                }
                cause_vi = cause_map.get(ip_cause, ip_cause)
                parts_note = [f"Đổi IP: {old_ip or '?'} → {new_ip or '?'} ({cause_vi})"]
                if rssi is not None and rssi != 0:
                    parts_note.append(f"RSSI {rssi} dBm")
                note_str = " · ".join(parts_note)

                self._write_queue.put(
                    (
                        "info_event",
                        {
                            "flight_key": dev.current_flight_key,
                            "remote_id": remote_id,
                            "topic": dev.topic,
                            "event_type": "IP_CHANGE",
                            "severity": "IP_CHANGE",
                            "event_ts": end_ts,
                            "detected_at_ts": now_wall,
                            "duration_ms": 0.0,
                            "boot_id": boot_id,
                            "seq": seq,
                            "reset_reason": "",
                            "old_ip": old_ip,
                            "new_ip": new_ip,
                            "ip_cause": ip_cause,
                            "rssi_rec_dbm": rssi,
                            "lat": lat,
                            "lon": lon,
                            "alt": alt,
                            "note": note_str,
                            "raw_json": raw_text,
                        },
                    )
                )

            if not is_stale_retained:
                dev.last_alive_mono = now_mono
                dev.last_alive_wall = now_wall
                if dev.flight_c2_packets == 0 or ev_type in ("BOOT", "OUTAGE"):
                    dev.last_rx_wall = max(dev.last_rx_wall, end_ts)
                    dev.last_rx_mono = now_mono

            self._write_queue.put(("upsert_device", self._device_row_dict(dev)))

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
                    last_alive_wall=now_wall,
                    last_alive_mono=now_mono,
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
                alive_gap_ms = max(0.0, (now_mono - dev.last_alive_mono) * 1000.0)
                gap_ms = max(0.0, (now_mono - dev.last_rx_mono) * 1000.0) if dev.flight_c2_packets > 0 else 0.0

                if (dev.total_packets > 0 or dev.last_boot_id is not None) and alive_gap_ms >= flight_end_ms:
                    end_w = dev.last_rx_wall if dev.flight_c2_packets > 0 else dev.last_alive_wall
                    self._end_active_flight_locked(dev, end_w, cancel_outage=True)
                    dev.status = "ONLINE"
                    self._start_new_flight_locked(dev, topic, now_wall)
                    need_persist = True
                elif dev.flight_c2_packets > 0:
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
                        dev.last_closed_c2_outage_wall = now_wall
                        dev.last_closed_c2_gap_ms = gap_ms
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
                    elif gap_ms >= float(self.settings.loss_timeout_ms):
                        dev.total_outages += 1
                        dev.prev_lost_wall = dev.last_lost_wall
                        dev.last_lost_wall = dev.last_rx_wall
                        dev.last_recovered_wall = now_wall
                        dev.total_downtime_ms += gap_ms
                        dev.last_closed_c2_outage_wall = now_wall
                        dev.last_closed_c2_gap_ms = gap_ms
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
            dev.last_alive_wall = now_wall
            dev.last_alive_mono = now_mono
            dev.flight_c2_packets += 1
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
                elapsed_c2_s = now_mono - dev.last_rx_mono
                elapsed_alive_s = now_mono - dev.last_alive_mono
                persisted_this_tick = False

                if dev.status in ("ONLINE", "LOST") and (dev.total_packets > 0 or dev.last_boot_id is not None) and elapsed_alive_s >= flight_end_s:
                    end_w = dev.last_rx_wall if dev.flight_c2_packets > 0 else dev.last_alive_wall
                    self._end_active_flight_locked(dev, end_w, cancel_outage=True)
                    self._write_queue.put(("upsert_device", self._device_row_dict(dev)))
                    persisted_this_tick = True
                elif dev.status == "ONLINE" and dev.flight_c2_packets > 0 and elapsed_c2_s >= threshold_s:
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
        elif op == "confirmed_outage":
            okey = data.get("outage_key")
            target_db_id = self._open_db_ids.pop(okey, None) if okey is not None else None
            fkey = data.get("flight_key")
            flight_id = self._flight_db_ids.get(fkey) if fkey is not None else None
            row_id = self.storage.upsert_confirmed_outage(
                target_outage_id=target_db_id,
                remote_id=data["remote_id"],
                topic=data["topic"],
                flight_id=flight_id,
                event_type=data["event_type"],
                severity=data["severity"],
                lost_at_ts=data["lost_at_ts"],
                detected_at_ts=data["detected_at_ts"],
                recovered_at_ts=data["recovered_at_ts"],
                duration_ms=data["duration_ms"],
                boot_id=data.get("boot_id"),
                reset_reason=data.get("reset_reason", ""),
                drop_reason=data.get("drop_reason", ""),
                old_ip=data.get("old_ip", ""),
                new_ip=data.get("new_ip", ""),
                rssi_lost_dbm=data.get("rssi_lost_dbm"),
                rssi_rec_dbm=data.get("rssi_rec_dbm"),
                lat=data.get("lat"),
                lon=data.get("lon"),
                alt=data.get("alt"),
                note=data.get("note", ""),
            )
            if data.get("boot_id") and data.get("seq"):
                self.storage.record_device_event_receipt(
                    data["remote_id"],
                    int(data["boot_id"]),
                    int(data["seq"]),
                    data["event_type"],
                    data["detected_at_ts"],
                    row_id,
                    data.get("raw_json", "{}"),
                )
        elif op == "info_event":
            fkey = data.get("flight_key")
            flight_id = self._flight_db_ids.get(fkey) if fkey is not None else None
            row_id = self.storage.insert_info_event(
                remote_id=data["remote_id"],
                topic=data["topic"],
                flight_id=flight_id,
                event_type=data["event_type"],
                severity=data["severity"],
                event_ts=data["event_ts"],
                detected_at_ts=data["detected_at_ts"],
                duration_ms=data.get("duration_ms", 0.0),
                boot_id=data.get("boot_id"),
                reset_reason=data.get("reset_reason", ""),
                old_ip=data.get("old_ip", ""),
                new_ip=data.get("new_ip", ""),
                ip_cause=data.get("ip_cause", ""),
                rssi_rec_dbm=data.get("rssi_rec_dbm"),
                lat=data.get("lat"),
                lon=data.get("lon"),
                alt=data.get("alt"),
                note=data.get("note", ""),
            )
            if data.get("boot_id") and data.get("seq"):
                self.storage.record_device_event_receipt(
                    data["remote_id"],
                    int(data["boot_id"]),
                    int(data["seq"]),
                    data["event_type"],
                    data["detected_at_ts"],
                    row_id,
                    data.get("raw_json", "{}"),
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
            "last_boot_id": dev.last_boot_id,
            "last_reset_reason": dev.last_reset_reason,
            "current_ip": dev.current_ip,
            "last_rssi_dbm": dev.last_rssi_dbm,
            "total_reboots": dev.total_reboots,
            "total_ip_changes": dev.total_ip_changes,
        }

    def get_status_snapshot(self) -> Dict[str, Any]:
        now_mono = time.monotonic()
        now_wall = time.time()
        tz = self.settings.tz

        devices_out: List[Dict[str, Any]] = []
        with self._lock:
            for rid in sorted(self._devices.keys()):
                dev = self._devices[rid]
                ref_mono = dev.last_rx_mono if dev.flight_c2_packets > 0 else dev.last_alive_mono
                silence_ms = 0.0 if dev.status in ("OFFLINE", "FLIGHT_ENDED") else max(0.0, (now_mono - ref_mono) * 1000.0)
                cur_outage_ms = 0.0
                if dev.status == "LOST":
                    cur_outage_ms = max(0.0, (now_wall - (dev.open_lost_wall or dev.last_rx_wall)) * 1000.0)
                devices_out.append(
                    {
                        "remote_id": dev.remote_id,
                        "topic": dev.topic,
                        "status": dev.status,
                        "last_sysid": dev.last_sysid,
                        "last_boot_id": dev.last_boot_id,
                        "last_reset_reason": dev.last_reset_reason,
                        "current_ip": dev.current_ip,
                        "last_rssi_dbm": dev.last_rssi_dbm,
                        "total_reboots": dev.total_reboots,
                        "total_ip_changes": dev.total_ip_changes,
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
            "mqtt_event_topic": self.settings.mqtt_event_topic,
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
