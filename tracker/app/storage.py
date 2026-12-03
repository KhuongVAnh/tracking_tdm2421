import csv
import io
import json
import logging
from logging.handlers import RotatingFileHandler
import os
import sqlite3
import threading
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set, Tuple


def classify_severity(duration_ms: Optional[float]) -> str:
    """Classify unconfirmed server-side C2 stream silence (never guesses REBOOT blindly)."""
    if duration_ms is None:
        return "OPEN"
    if duration_ms >= 1000.0:
        return "OUTAGE"
    return "MICRO_GAP"


def format_ts(ts: Optional[float], tz: timezone) -> Optional[str]:
    if ts is None:
        return None
    dt = datetime.fromtimestamp(ts, tz=tz)
    return dt.strftime("%Y-%m-%d %H:%M:%S.") + f"{int(dt.microsecond / 1000):03d}"


def format_date(ts: float, tz: timezone) -> str:
    return datetime.fromtimestamp(ts, tz=tz).strftime("%Y-%m-%d")


class TrackerStorage:
    """SQLite (WAL) + rotating plain-text/JSONL event log storage."""

    def __init__(
        self,
        db_path: str,
        event_log_path: str,
        event_jsonl_path: str,
        tz: timezone,
        log_max_bytes: int = 10 * 1024 * 1024,
        log_backup_count: int = 5,
    ) -> None:
        self.db_path = db_path
        self.event_log_path = event_log_path
        self.event_jsonl_path = event_jsonl_path
        self.tz = tz
        self._lock = threading.Lock()

        for path in (db_path, event_log_path, event_jsonl_path):
            parent = os.path.dirname(os.path.abspath(path))
            os.makedirs(parent, exist_ok=True)

        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA synchronous=NORMAL;")
        self._init_schema()

        self._text_logger = self._make_logger("tdm2421.events.text", event_log_path, log_max_bytes, log_backup_count)
        self._jsonl_logger = self._make_logger("tdm2421.events.jsonl", event_jsonl_path, log_max_bytes, log_backup_count)

    @staticmethod
    def _make_logger(name: str, path: str, max_bytes: int, backup_count: int) -> logging.Logger:
        logger = logging.getLogger(name)
        logger.setLevel(logging.INFO)
        logger.propagate = False
        logger.handlers.clear()
        handler = RotatingFileHandler(path, maxBytes=max_bytes, backupCount=backup_count, encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(message)s"))
        logger.addHandler(handler)
        return logger

    @staticmethod
    def _ensure_columns(cur: sqlite3.Cursor, table: str, additions: List[Tuple[str, str]]) -> None:
        existing = {row[1] for row in cur.execute(f"PRAGMA table_info({table})").fetchall()}
        for col_name, col_ddl in additions:
            if col_name not in existing:
                cur.execute(f"ALTER TABLE {table} ADD COLUMN {col_name} {col_ddl};")

    def _init_schema(self) -> None:
        with self._lock:
            cur = self._conn.cursor()
            cur.executescript(
                """
                CREATE TABLE IF NOT EXISTS devices (
                    remote_id TEXT PRIMARY KEY,
                    topic TEXT NOT NULL,
                    status TEXT NOT NULL,
                    first_seen_ts REAL NOT NULL,
                    last_packet_ts REAL NOT NULL,
                    last_lost_ts REAL,
                    last_recovered_ts REAL,
                    total_packets INTEGER NOT NULL DEFAULT 0,
                    total_bytes INTEGER NOT NULL DEFAULT 0,
                    total_mav_frames INTEGER NOT NULL DEFAULT 0,
                    total_outages INTEGER NOT NULL DEFAULT 0,
                    total_downtime_ms REAL NOT NULL DEFAULT 0,
                    max_gap_ms REAL NOT NULL DEFAULT 0,
                    last_sysid INTEGER,
                    last_boot_id INTEGER,
                    last_reset_reason TEXT DEFAULT '',
                    current_ip TEXT DEFAULT '',
                    last_rssi_dbm INTEGER,
                    total_reboots INTEGER NOT NULL DEFAULT 0,
                    total_ip_changes INTEGER NOT NULL DEFAULT 0
                );

                CREATE TABLE IF NOT EXISTS flights (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    remote_id TEXT NOT NULL,
                    flight_date TEXT NOT NULL,
                    flight_no INTEGER NOT NULL,
                    start_ts REAL NOT NULL,
                    end_ts REAL,
                    status TEXT NOT NULL,
                    note TEXT DEFAULT ''
                );

                CREATE INDEX IF NOT EXISTS idx_flights_date_rid
                    ON flights(flight_date DESC, remote_id, flight_no ASC);

                CREATE TABLE IF NOT EXISTS outages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    remote_id TEXT NOT NULL,
                    topic TEXT NOT NULL,
                    flight_id INTEGER,
                    lost_at_ts REAL NOT NULL,
                    detected_at_ts REAL NOT NULL,
                    recovered_at_ts REAL,
                    duration_ms REAL,
                    status TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    note TEXT DEFAULT '',
                    event_type TEXT NOT NULL DEFAULT 'C2_GAP',
                    confirmed_by_device INTEGER NOT NULL DEFAULT 0,
                    boot_id INTEGER,
                    reset_reason TEXT DEFAULT '',
                    drop_reason TEXT DEFAULT '',
                    old_ip TEXT DEFAULT '',
                    new_ip TEXT DEFAULT '',
                    ip_cause TEXT DEFAULT '',
                    rssi_lost_dbm INTEGER,
                    rssi_rec_dbm INTEGER,
                    lat REAL,
                    lon REAL,
                    alt REAL
                );

                CREATE INDEX IF NOT EXISTS idx_outages_rid_lost
                    ON outages(remote_id, lost_at_ts DESC);
                CREATE INDEX IF NOT EXISTS idx_outages_lost
                    ON outages(lost_at_ts DESC);
                CREATE INDEX IF NOT EXISTS idx_outages_status
                    ON outages(status);

                CREATE TABLE IF NOT EXISTS device_event_receipts (
                    remote_id TEXT NOT NULL,
                    boot_id INTEGER NOT NULL,
                    seq INTEGER NOT NULL,
                    event_type TEXT NOT NULL,
                    received_at_ts REAL NOT NULL,
                    outage_id INTEGER,
                    raw_json TEXT NOT NULL,
                    PRIMARY KEY (remote_id, boot_id, seq)
                );

                CREATE INDEX IF NOT EXISTS idx_receipts_ts
                    ON device_event_receipts(received_at_ts DESC);

                CREATE TABLE IF NOT EXISTS rate_samples (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    remote_id TEXT NOT NULL,
                    ts REAL NOT NULL,
                    mqtt_hz REAL NOT NULL,
                    bytes_per_sec REAL NOT NULL,
                    mav_fps REAL NOT NULL,
                    att_hz REAL NOT NULL,
                    max_gap_ms REAL NOT NULL,
                    lost_flag INTEGER NOT NULL DEFAULT 0
                );

                CREATE INDEX IF NOT EXISTS idx_rates_rid_ts
                    ON rate_samples(remote_id, ts DESC);
                """
            )
            self._ensure_columns(
                cur,
                "devices",
                [
                    ("last_boot_id", "INTEGER"),
                    ("last_reset_reason", "TEXT DEFAULT ''"),
                    ("current_ip", "TEXT DEFAULT ''"),
                    ("last_rssi_dbm", "INTEGER"),
                    ("total_reboots", "INTEGER NOT NULL DEFAULT 0"),
                    ("total_ip_changes", "INTEGER NOT NULL DEFAULT 0"),
                ],
            )
            self._ensure_columns(
                cur,
                "outages",
                [
                    ("flight_id", "INTEGER"),
                    ("event_type", "TEXT NOT NULL DEFAULT 'C2_GAP'"),
                    ("confirmed_by_device", "INTEGER NOT NULL DEFAULT 0"),
                    ("boot_id", "INTEGER"),
                    ("reset_reason", "TEXT DEFAULT ''"),
                    ("drop_reason", "TEXT DEFAULT ''"),
                    ("old_ip", "TEXT DEFAULT ''"),
                    ("new_ip", "TEXT DEFAULT ''"),
                    ("ip_cause", "TEXT DEFAULT ''"),
                    ("rssi_lost_dbm", "INTEGER"),
                    ("rssi_rec_dbm", "INTEGER"),
                    ("lat", "REAL"),
                    ("lon", "REAL"),
                    ("alt", "REAL"),
                ],
            )
            cur.execute("CREATE INDEX IF NOT EXISTS idx_outages_flight ON outages(flight_id);")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_outages_sev ON outages(severity);")
            self._conn.commit()

    def close_stale_open_outages_on_boot(self, boot_ts: float) -> int:
        with self._lock:
            cur = self._conn.execute(
                """
                UPDATE outages
                SET status = 'INTERRUPTED',
                    recovered_at_ts = ?,
                    duration_ms = (? - lost_at_ts) * 1000.0,
                    severity = 'INTERRUPTED',
                    note = 'Tracker restarted before recovery'
                WHERE status = 'OPEN'
                """,
                (boot_ts, boot_ts),
            )
            self._conn.execute(
                """
                UPDATE flights
                SET status = 'INTERRUPTED',
                    end_ts = COALESCE(
                        (SELECT last_packet_ts FROM devices WHERE devices.remote_id = flights.remote_id),
                        ?
                    ),
                    note = 'Tracker restarted'
                WHERE status = 'ACTIVE'
                """,
                (boot_ts,),
            )
            self._conn.execute(
                "UPDATE devices SET status = 'OFFLINE' WHERE status IN ('ONLINE', 'LOST', 'FLIGHT_ENDED')"
            )
            self._conn.commit()
            return cur.rowcount

    def load_devices(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM devices ORDER BY remote_id ASC").fetchall()
            return [dict(r) for r in rows]

    def load_seen_event_keys(self) -> Set[Tuple[str, int, int]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT remote_id, boot_id, seq FROM device_event_receipts"
            ).fetchall()
            return {(str(r["remote_id"]), int(r["boot_id"]), int(r["seq"])) for r in rows}

    def record_device_event_receipt(
        self,
        remote_id: str,
        boot_id: int,
        seq: int,
        event_type: str,
        received_at_ts: float,
        outage_id: Optional[int],
        raw_json: str,
    ) -> bool:
        with self._lock:
            cur = self._conn.execute(
                """
                INSERT OR IGNORE INTO device_event_receipts (
                    remote_id, boot_id, seq, event_type, received_at_ts, outage_id, raw_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (remote_id, boot_id, seq, event_type, received_at_ts, outage_id, raw_json),
            )
            self._conn.commit()
            return cur.rowcount > 0

    def upsert_device(self, dev: Dict[str, Any]) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO devices (
                    remote_id, topic, status, first_seen_ts, last_packet_ts,
                    last_lost_ts, last_recovered_ts, total_packets, total_bytes,
                    total_mav_frames, total_outages, total_downtime_ms, max_gap_ms, last_sysid,
                    last_boot_id, last_reset_reason, current_ip, last_rssi_dbm,
                    total_reboots, total_ip_changes
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(remote_id) DO UPDATE SET
                    topic = excluded.topic,
                    status = excluded.status,
                    last_packet_ts = excluded.last_packet_ts,
                    last_lost_ts = excluded.last_lost_ts,
                    last_recovered_ts = excluded.last_recovered_ts,
                    total_packets = excluded.total_packets,
                    total_bytes = excluded.total_bytes,
                    total_mav_frames = excluded.total_mav_frames,
                    total_outages = excluded.total_outages,
                    total_downtime_ms = excluded.total_downtime_ms,
                    max_gap_ms = excluded.max_gap_ms,
                    last_sysid = excluded.last_sysid,
                    last_boot_id = excluded.last_boot_id,
                    last_reset_reason = excluded.last_reset_reason,
                    current_ip = excluded.current_ip,
                    last_rssi_dbm = excluded.last_rssi_dbm,
                    total_reboots = excluded.total_reboots,
                    total_ip_changes = excluded.total_ip_changes
                """,
                (
                    dev["remote_id"],
                    dev["topic"],
                    dev["status"],
                    dev["first_seen_ts"],
                    dev["last_packet_ts"],
                    dev.get("last_lost_ts"),
                    dev.get("last_recovered_ts"),
                    dev["total_packets"],
                    dev["total_bytes"],
                    dev["total_mav_frames"],
                    dev["total_outages"],
                    dev["total_downtime_ms"],
                    dev["max_gap_ms"],
                    dev.get("last_sysid"),
                    dev.get("last_boot_id"),
                    dev.get("last_reset_reason", ""),
                    dev.get("current_ip", ""),
                    dev.get("last_rssi_dbm"),
                    int(dev.get("total_reboots", 0)),
                    int(dev.get("total_ip_changes", 0)),
                ),
            )
            self._conn.commit()

    def write_log_line(self, event_type: str, remote_id: str, topic: str, payload: Dict[str, Any]) -> None:
        ts = payload.get("ts") or time.time()
        ts_str = format_ts(ts, self.tz)
        if event_type == "SEEN":
            text_line = f"[{ts_str}] [SEEN] remote_id={remote_id} topic={topic}"
        elif event_type == "LOST":
            text_line = (
                f"[{ts_str}] [LOST] remote_id={remote_id} topic={topic} "
                f"last_pkt={format_ts(payload.get('lost_at_ts'), self.tz)} "
                f"threshold_ms={payload.get('threshold_ms')}"
            )
        elif event_type == "RECOVERED":
            text_line = (
                f"[{ts_str}] [RECOVERED] remote_id={remote_id} topic={topic} "
                f"lost_at={format_ts(payload.get('lost_at_ts'), self.tz)} "
                f"duration_ms={payload.get('duration_ms', 0):.1f} "
                f"severity={payload.get('severity')}"
            )
        elif event_type in ("REBOOT", "FLIGHT_BOOT"):
            text_line = (
                f"[{ts_str}] [{event_type}] remote_id={remote_id} "
                f"boot_id={payload.get('boot_id')} reason={payload.get('reset_reason')} "
                f"ip={payload.get('new_ip')} boot_to_net_ms={payload.get('duration_ms', 0):.0f}"
            )
        elif event_type == "SIGNAL_LOSS":
            text_line = (
                f"[{ts_str}] [SIGNAL_LOSS] remote_id={remote_id} "
                f"lost_at={format_ts(payload.get('lost_at_ts'), self.tz)} "
                f"recovered_at={format_ts(payload.get('recovered_at_ts'), self.tz)} "
                f"duration_ms={payload.get('duration_ms', 0):.1f} "
                f"drop_reason={payload.get('drop_reason')} "
                f"rssi={payload.get('rssi_lost_dbm')}->{payload.get('rssi_rec_dbm')}dBm"
            )
        elif event_type == "IP_CHANGE":
            text_line = (
                f"[{ts_str}] [IP_CHANGE] remote_id={remote_id} "
                f"old_ip={payload.get('old_ip')} new_ip={payload.get('new_ip')} "
                f"cause={payload.get('ip_cause')} rssi={payload.get('rssi_rec_dbm')}dBm"
            )
        elif event_type == "FLIGHT_START":
            text_line = (
                f"[{ts_str}] [FLIGHT_START] remote_id={remote_id} "
                f"date={payload.get('flight_date')} flight_no=#{payload.get('flight_no')}"
            )
        elif event_type == "FLIGHT_END":
            text_line = (
                f"[{ts_str}] [FLIGHT_END] remote_id={remote_id} "
                f"date={payload.get('flight_date')} flight_no=#{payload.get('flight_no')} "
                f"start={format_ts(payload.get('start_ts'), self.tz)} "
                f"end={format_ts(payload.get('end_ts'), self.tz)} "
                f"duration_s={payload.get('duration_sec', 0):.1f}"
            )
        else:
            text_line = f"[{ts_str}] [{event_type}] remote_id={remote_id} topic={topic}"

        record = {
            "event": event_type,
            "remote_id": remote_id,
            "topic": topic,
            "ts": ts,
            "ts_local": ts_str,
            **payload,
        }
        self._text_logger.info(text_line)
        self._jsonl_logger.info(json.dumps(record, ensure_ascii=False))

    def get_next_flight_no(self, remote_id: str, flight_date: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COALESCE(MAX(flight_no), 0) AS max_no FROM flights WHERE remote_id = ? AND flight_date = ?",
                (remote_id, flight_date),
            ).fetchone()
            return int(row["max_no"]) + 1 if row is not None else 1

    def start_flight(
        self,
        remote_id: str,
        topic: str,
        flight_date: str,
        flight_no: int,
        start_ts: float,
    ) -> int:
        with self._lock:
            cur = self._conn.execute(
                """
                INSERT INTO flights (remote_id, flight_date, flight_no, start_ts, status)
                VALUES (?, ?, ?, ?, 'ACTIVE')
                """,
                (remote_id, flight_date, flight_no, start_ts),
            )
            self._conn.commit()
            flight_db_id = int(cur.lastrowid)

        self.write_log_line(
            "FLIGHT_START",
            remote_id,
            topic,
            {
                "ts": start_ts,
                "flight_id": flight_db_id,
                "flight_date": flight_date,
                "flight_no": flight_no,
            },
        )
        return flight_db_id

    def end_flight(
        self,
        flight_db_id: Optional[int],
        remote_id: str,
        topic: str,
        flight_date: str,
        flight_no: int,
        start_ts: float,
        end_ts: float,
        cancel_outage_db_id: Optional[int] = None,
    ) -> None:
        with self._lock:
            if cancel_outage_db_id is not None:
                self._conn.execute(
                    "DELETE FROM outages WHERE id = ? AND status = 'OPEN'",
                    (cancel_outage_db_id,),
                )
            if flight_db_id is not None:
                self._conn.execute(
                    "UPDATE flights SET end_ts = ?, status = 'ENDED' WHERE id = ?",
                    (end_ts, flight_db_id),
                )
            self._conn.commit()

        self.write_log_line(
            "FLIGHT_END",
            remote_id,
            topic,
            {
                "ts": end_ts,
                "flight_id": flight_db_id,
                "flight_date": flight_date,
                "flight_no": flight_no,
                "start_ts": start_ts,
                "end_ts": end_ts,
                "duration_sec": max(0.0, end_ts - start_ts),
            },
        )

    def get_flight(self, flight_id: int) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute("SELECT * FROM flights WHERE id = ?", (flight_id,)).fetchone()
            if row is None:
                return None
            item = dict(row)
        now = time.time()
        end_eff = item["end_ts"] if item["end_ts"] is not None else now
        item["duration_sec"] = round(max(0.0, end_eff - item["start_ts"]), 1)
        item["start_local"] = format_ts(item["start_ts"], self.tz)
        item["end_local"] = format_ts(item["end_ts"], self.tz)
        return item

    def query_flights(
        self,
        flight_date: Optional[str] = None,
        remote_id: Optional[str] = None,
        limit: int = 300,
    ) -> Dict[str, Any]:
        clauses = []
        params: List[Any] = []
        if flight_date:
            clauses.append("f.flight_date = ?")
            params.append(flight_date)
        if remote_id:
            clauses.append("f.remote_id = ?")
            params.append(remote_id)
        where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        sql = f"""
            SELECT
                f.*,
                COALESCE(SUM(CASE WHEN o.id IS NOT NULL AND o.status != 'INFO' THEN 1 ELSE 0 END), 0) AS outage_count,
                COALESCE(SUM(CASE WHEN o.id IS NOT NULL AND o.status != 'INFO' THEN o.duration_ms ELSE 0.0 END), 0.0) AS downtime_ms,
                COALESCE(SUM(CASE WHEN o.severity IN ('REBOOT', 'REBOOT_SUSPECT') THEN 1 ELSE 0 END), 0) AS reboot_count,
                COALESCE(SUM(CASE WHEN o.severity = 'IP_CHANGE' THEN 1 ELSE 0 END), 0) AS ip_change_count
            FROM flights f
            LEFT JOIN outages o ON o.flight_id = f.id
            {where}
            GROUP BY f.id
            ORDER BY f.flight_date DESC, f.start_ts DESC, f.id DESC
            LIMIT ?
        """
        params.append(max(1, min(limit, 1000)))
        now = time.time()
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
            date_rows = self._conn.execute(
                "SELECT DISTINCT flight_date FROM flights ORDER BY flight_date DESC LIMIT 90"
            ).fetchall()

        flights: List[Dict[str, Any]] = []
        for r in rows:
            item = dict(r)
            end_eff = item["end_ts"] if item["end_ts"] is not None else now
            item["duration_sec"] = round(max(0.0, end_eff - item["start_ts"]), 1)
            item["downtime_ms"] = round(float(item["downtime_ms"] or 0.0), 1)
            item["start_local"] = format_ts(item["start_ts"], self.tz)
            item["end_local"] = format_ts(item["end_ts"], self.tz)
            flights.append(item)

        dates = [d["flight_date"] for d in date_rows]
        today_str = format_date(now, self.tz)
        if today_str not in dates:
            dates.insert(0, today_str)
        return {"dates": dates, "flights": flights}

    def open_outage(
        self,
        remote_id: str,
        topic: str,
        lost_at_ts: float,
        detected_at_ts: float,
        threshold_ms: int,
        flight_id: Optional[int] = None,
    ) -> int:
        with self._lock:
            cur = self._conn.execute(
                """
                INSERT INTO outages (
                    remote_id, topic, flight_id, lost_at_ts, detected_at_ts,
                    status, severity, event_type, confirmed_by_device
                ) VALUES (?, ?, ?, ?, ?, 'OPEN', 'OPEN', 'C2_GAP', 0)
                """,
                (remote_id, topic, flight_id, lost_at_ts, detected_at_ts),
            )
            self._conn.commit()
            outage_id = int(cur.lastrowid)

        self.write_log_line(
            "LOST",
            remote_id,
            topic,
            {
                "ts": detected_at_ts,
                "outage_id": outage_id,
                "flight_id": flight_id,
                "lost_at_ts": lost_at_ts,
                "lost_at_local": format_ts(lost_at_ts, self.tz),
                "threshold_ms": threshold_ms,
            },
        )
        return outage_id

    def close_outage(
        self,
        outage_id: Optional[int],
        remote_id: str,
        topic: str,
        lost_at_ts: float,
        detected_at_ts: float,
        recovered_at_ts: float,
        duration_ms: float,
        flight_id: Optional[int] = None,
    ) -> int:
        severity = classify_severity(duration_ms)
        with self._lock:
            if outage_id is not None:
                cur = self._conn.execute(
                    """
                    UPDATE outages
                    SET recovered_at_ts = ?, duration_ms = ?, status = 'CLOSED', severity = ?
                    WHERE id = ? AND confirmed_by_device = 0
                    """,
                    (recovered_at_ts, duration_ms, severity, outage_id),
                )
                if cur.rowcount == 0:
                    existing = self._conn.execute(
                        "SELECT id FROM outages WHERE id = ?", (outage_id,)
                    ).fetchone()
                    if existing is not None:
                        return int(existing["id"])
                    outage_id = None
            if outage_id is None:
                cur = self._conn.execute(
                    """
                    INSERT INTO outages (
                        remote_id, topic, flight_id, lost_at_ts, detected_at_ts,
                        recovered_at_ts, duration_ms, status, severity, event_type, confirmed_by_device
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 'CLOSED', ?, 'C2_GAP', 0)
                    """,
                    (remote_id, topic, flight_id, lost_at_ts, detected_at_ts, recovered_at_ts, duration_ms, severity),
                )
                outage_id = int(cur.lastrowid)
            self._conn.commit()

        self.write_log_line(
            "RECOVERED",
            remote_id,
            topic,
            {
                "ts": recovered_at_ts,
                "outage_id": outage_id,
                "flight_id": flight_id,
                "lost_at_ts": lost_at_ts,
                "lost_at_local": format_ts(lost_at_ts, self.tz),
                "recovered_at_ts": recovered_at_ts,
                "recovered_at_local": format_ts(recovered_at_ts, self.tz),
                "duration_ms": round(duration_ms, 2),
                "severity": severity,
            },
        )
        return outage_id

    def upsert_confirmed_outage(
        self,
        target_outage_id: Optional[int],
        remote_id: str,
        topic: str,
        flight_id: Optional[int],
        event_type: str,
        severity: str,
        lost_at_ts: float,
        detected_at_ts: float,
        recovered_at_ts: float,
        duration_ms: float,
        boot_id: Optional[int],
        reset_reason: str = "",
        drop_reason: str = "",
        old_ip: str = "",
        new_ip: str = "",
        rssi_lost_dbm: Optional[int] = None,
        rssi_rec_dbm: Optional[int] = None,
        lat: Optional[float] = None,
        lon: Optional[float] = None,
        alt: Optional[float] = None,
        note: str = "",
    ) -> int:
        """Upgrade an open/recent C2_GAP outage or insert a confirmed REBOOT / SIGNAL_LOSS row."""
        with self._lock:
            row_id = target_outage_id
            if row_id is None:
                cand = self._conn.execute(
                    """
                    SELECT id, flight_id FROM outages
                    WHERE remote_id = ?
                      AND confirmed_by_device = 0
                      AND event_type = 'C2_GAP'
                      AND status IN ('OPEN', 'CLOSED')
                      AND ABS(COALESCE(recovered_at_ts, ?) - ?) <= 20.0
                    ORDER BY id DESC LIMIT 1
                    """,
                    (remote_id, recovered_at_ts, recovered_at_ts),
                ).fetchone()
                if cand is not None:
                    row_id = int(cand["id"])
                    if flight_id is None and cand["flight_id"] is not None:
                        flight_id = int(cand["flight_id"])

            if row_id is not None:
                cur = self._conn.execute(
                    """
                    UPDATE outages
                    SET flight_id = COALESCE(?, flight_id),
                        lost_at_ts = ?,
                        recovered_at_ts = ?,
                        duration_ms = ?,
                        status = 'CLOSED',
                        severity = ?,
                        event_type = ?,
                        confirmed_by_device = 1,
                        boot_id = ?,
                        reset_reason = ?,
                        drop_reason = ?,
                        old_ip = ?,
                        new_ip = ?,
                        rssi_lost_dbm = ?,
                        rssi_rec_dbm = ?,
                        lat = ?,
                        lon = ?,
                        alt = ?,
                        note = ?
                    WHERE id = ?
                    """,
                    (
                        flight_id,
                        lost_at_ts,
                        recovered_at_ts,
                        duration_ms,
                        severity,
                        event_type,
                        boot_id,
                        reset_reason,
                        drop_reason,
                        old_ip,
                        new_ip,
                        rssi_lost_dbm,
                        rssi_rec_dbm,
                        lat,
                        lon,
                        alt,
                        note,
                        row_id,
                    ),
                )
                if cur.rowcount == 0:
                    row_id = None

            if row_id is None:
                cur = self._conn.execute(
                    """
                    INSERT INTO outages (
                        remote_id, topic, flight_id, lost_at_ts, detected_at_ts,
                        recovered_at_ts, duration_ms, status, severity, note,
                        event_type, confirmed_by_device, boot_id, reset_reason,
                        drop_reason, old_ip, new_ip, rssi_lost_dbm, rssi_rec_dbm,
                        lat, lon, alt
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 'CLOSED', ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        remote_id,
                        topic,
                        flight_id,
                        lost_at_ts,
                        detected_at_ts,
                        recovered_at_ts,
                        duration_ms,
                        severity,
                        note,
                        event_type,
                        boot_id,
                        reset_reason,
                        drop_reason,
                        old_ip,
                        new_ip,
                        rssi_lost_dbm,
                        rssi_rec_dbm,
                        lat,
                        lon,
                        alt,
                    ),
                )
                row_id = int(cur.lastrowid)
            self._conn.commit()

        self.write_log_line(
            severity,
            remote_id,
            topic,
            {
                "ts": recovered_at_ts,
                "outage_id": row_id,
                "flight_id": flight_id,
                "lost_at_ts": lost_at_ts,
                "recovered_at_ts": recovered_at_ts,
                "duration_ms": round(duration_ms, 2),
                "boot_id": boot_id,
                "reset_reason": reset_reason,
                "drop_reason": drop_reason,
                "old_ip": old_ip,
                "new_ip": new_ip,
                "rssi_lost_dbm": rssi_lost_dbm,
                "rssi_rec_dbm": rssi_rec_dbm,
                "lat": lat,
                "lon": lon,
                "alt": alt,
                "note": note,
            },
        )
        return row_id

    def insert_info_event(
        self,
        remote_id: str,
        topic: str,
        flight_id: Optional[int],
        event_type: str,
        severity: str,
        event_ts: float,
        detected_at_ts: float,
        duration_ms: float = 0.0,
        boot_id: Optional[int] = None,
        reset_reason: str = "",
        old_ip: str = "",
        new_ip: str = "",
        ip_cause: str = "",
        rssi_rec_dbm: Optional[int] = None,
        lat: Optional[float] = None,
        lon: Optional[float] = None,
        alt: Optional[float] = None,
        note: str = "",
    ) -> int:
        """Insert a standalone informational lifecycle event (FLIGHT_BOOT or IP_CHANGE)."""
        start_ts = max(0.0, event_ts - (duration_ms / 1000.0)) if duration_ms > 0 else event_ts
        with self._lock:
            cur = self._conn.execute(
                """
                INSERT INTO outages (
                    remote_id, topic, flight_id, lost_at_ts, detected_at_ts,
                    recovered_at_ts, duration_ms, status, severity, note,
                    event_type, confirmed_by_device, boot_id, reset_reason,
                    old_ip, new_ip, ip_cause, rssi_rec_dbm, lat, lon, alt
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'INFO', ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    remote_id,
                    topic,
                    flight_id,
                    start_ts,
                    detected_at_ts,
                    event_ts,
                    duration_ms,
                    severity,
                    note,
                    event_type,
                    boot_id,
                    reset_reason,
                    old_ip,
                    new_ip,
                    ip_cause,
                    rssi_rec_dbm,
                    lat,
                    lon,
                    alt,
                ),
            )
            self._conn.commit()
            row_id = int(cur.lastrowid)

        self.write_log_line(
            severity,
            remote_id,
            topic,
            {
                "ts": event_ts,
                "outage_id": row_id,
                "flight_id": flight_id,
                "duration_ms": round(duration_ms, 2),
                "boot_id": boot_id,
                "reset_reason": reset_reason,
                "old_ip": old_ip,
                "new_ip": new_ip,
                "ip_cause": ip_cause,
                "rssi_rec_dbm": rssi_rec_dbm,
                "lat": lat,
                "lon": lon,
                "alt": alt,
                "note": note,
            },
        )
        return row_id

    def insert_rate_samples(self, samples: List[Dict[str, Any]]) -> None:
        if not samples:
            return
        with self._lock:
            self._conn.executemany(
                """
                INSERT INTO rate_samples (
                    remote_id, ts, mqtt_hz, bytes_per_sec, mav_fps, att_hz, max_gap_ms, lost_flag
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        s["remote_id"],
                        s["ts"],
                        s["mqtt_hz"],
                        s["bytes_per_sec"],
                        s["mav_fps"],
                        s["att_hz"],
                        s["max_gap_ms"],
                        1 if s["lost_flag"] else 0,
                    )
                    for s in samples
                ],
            )
            self._conn.commit()

    def prune_old_records(self, retention_days: int) -> None:
        cutoff = time.time() - retention_days * 86400.0
        with self._lock:
            self._conn.execute("DELETE FROM rate_samples WHERE ts < ?", (cutoff,))
            self._conn.execute("DELETE FROM outages WHERE status != 'OPEN' AND lost_at_ts < ?", (cutoff,))
            self._conn.execute("DELETE FROM flights WHERE status != 'ACTIVE' AND start_ts < ?", (cutoff,))
            self._conn.execute("DELETE FROM device_event_receipts WHERE received_at_ts < ?", (cutoff,))
            self._conn.commit()

    @staticmethod
    def _build_outage_where(
        remote_id: Optional[str] = None,
        min_duration_ms: float = 0.0,
        status: Optional[str] = None,
        severity: Optional[str] = None,
        start_ts: Optional[float] = None,
        end_ts: Optional[float] = None,
        flight_id: Optional[int] = None,
    ) -> tuple[str, List[Any]]:
        clauses = []
        params: List[Any] = []
        if flight_id is not None:
            clauses.append("flight_id = ?")
            params.append(flight_id)
        if remote_id:
            clauses.append("remote_id = ?")
            params.append(remote_id)
        if min_duration_ms > 0:
            clauses.append("(duration_ms IS NULL OR duration_ms >= ?)")
            params.append(min_duration_ms)
        if status:
            clauses.append("status = ?")
            params.append(status.upper())
        if severity:
            sev_up = severity.upper()
            if sev_up == "REBOOT":
                clauses.append("severity IN ('REBOOT', 'REBOOT_SUSPECT')")
            elif sev_up == "OUTAGE_ALL":
                clauses.append("severity IN ('SIGNAL_LOSS', 'OUTAGE')")
            else:
                clauses.append("severity = ?")
                params.append(sev_up)
        if start_ts is not None:
            clauses.append("lost_at_ts >= ?")
            params.append(start_ts)
        if end_ts is not None:
            clauses.append("lost_at_ts <= ?")
            params.append(end_ts)
        where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        return where, params

    def query_outages(
        self,
        remote_id: Optional[str] = None,
        min_duration_ms: float = 0.0,
        status: Optional[str] = None,
        severity: Optional[str] = None,
        start_ts: Optional[float] = None,
        end_ts: Optional[float] = None,
        flight_id: Optional[int] = None,
        limit: int = 200,
    ) -> List[Dict[str, Any]]:
        where, params = self._build_outage_where(
            remote_id=remote_id,
            min_duration_ms=min_duration_ms,
            status=status,
            severity=severity,
            start_ts=start_ts,
            end_ts=end_ts,
            flight_id=flight_id,
        )
        sql = f"SELECT * FROM outages {where} ORDER BY COALESCE(recovered_at_ts, lost_at_ts) DESC, id DESC LIMIT ?"
        params.append(max(1, min(limit, 5000)))

        now = time.time()
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()

        result: List[Dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            live_dur = item["duration_ms"]
            if item["status"] == "OPEN" and live_dur is None:
                live_dur = max(0.0, (now - item["lost_at_ts"]) * 1000.0)
            item["duration_ms"] = round(live_dur, 1) if live_dur is not None else None
            item["lost_at_local"] = format_ts(item["lost_at_ts"], self.tz)
            item["detected_at_local"] = format_ts(item["detected_at_ts"], self.tz)
            item["recovered_at_local"] = format_ts(item["recovered_at_ts"], self.tz)
            result.append(item)
        return result

    def query_outage_summary(
        self,
        remote_id: Optional[str] = None,
        min_duration_ms: float = 0.0,
        status: Optional[str] = None,
        severity: Optional[str] = None,
        start_ts: Optional[float] = None,
        end_ts: Optional[float] = None,
        flight_id: Optional[int] = None,
    ) -> Dict[str, Any]:
        where, params = self._build_outage_where(
            remote_id=remote_id,
            min_duration_ms=min_duration_ms,
            status=status,
            severity=severity,
            start_ts=start_ts,
            end_ts=end_ts,
            flight_id=flight_id,
        )
        sql = f"SELECT status, severity, lost_at_ts, duration_ms FROM outages {where}"
        now = time.time()
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()

        total_count = 0
        event_row_count = 0
        open_count = 0
        total_downtime_ms = 0.0
        max_duration_ms = 0.0
        reboot_count = 0
        signal_loss_count = 0
        outage_count = 0
        micro_gap_count = 0
        ip_change_count = 0
        boot_count = 0

        for r in rows:
            event_row_count += 1
            st = r["status"]
            sev = r["severity"]
            dur = r["duration_ms"]

            if st != "INFO":
                total_count += 1
                if st == "OPEN":
                    open_count += 1
                    if dur is None:
                        dur = max(0.0, (now - r["lost_at_ts"]) * 1000.0)
                if dur is not None:
                    total_downtime_ms += dur
                    if dur > max_duration_ms:
                        max_duration_ms = dur

            if sev in ("REBOOT", "REBOOT_SUSPECT"):
                reboot_count += 1
            elif sev == "SIGNAL_LOSS":
                signal_loss_count += 1
                outage_count += 1
            elif sev == "OUTAGE":
                outage_count += 1
            elif sev == "MICRO_GAP":
                micro_gap_count += 1
            elif sev == "IP_CHANGE":
                ip_change_count += 1
            elif sev == "FLIGHT_BOOT":
                boot_count += 1

        return {
            "total_count": total_count,
            "event_row_count": event_row_count,
            "open_count": open_count,
            "total_downtime_ms": round(total_downtime_ms, 1),
            "max_duration_ms": round(max_duration_ms, 1),
            "reboot_count": reboot_count,
            "signal_loss_count": signal_loss_count,
            "outage_count": outage_count,
            "micro_gap_count": micro_gap_count,
            "ip_change_count": ip_change_count,
            "boot_count": boot_count,
        }

    def query_chart_markers(
        self,
        remote_id: str,
        window_seconds: int = 300,
        start_ts: Optional[float] = None,
        end_ts: Optional[float] = None,
    ) -> List[Dict[str, Any]]:
        if start_ts is not None or end_ts is not None:
            eff_end = end_ts if end_ts is not None else time.time()
            eff_start = start_ts if start_ts is not None else (eff_end - max(30, min(window_seconds, 86400)))
        else:
            eff_end = time.time()
            eff_start = eff_end - max(30, min(window_seconds, 86400))

        with self._lock:
            rows = self._conn.execute(
                """
                SELECT id, severity, event_type, lost_at_ts, recovered_at_ts,
                       duration_ms, reset_reason, old_ip, new_ip, ip_cause, note
                FROM outages
                WHERE remote_id = ?
                  AND severity IN ('REBOOT', 'REBOOT_SUSPECT', 'FLIGHT_BOOT', 'SIGNAL_LOSS', 'IP_CHANGE')
                  AND COALESCE(recovered_at_ts, lost_at_ts) >= ?
                  AND lost_at_ts <= ?
                ORDER BY COALESCE(recovered_at_ts, lost_at_ts) ASC
                LIMIT 200
                """,
                (remote_id, eff_start, eff_end),
            ).fetchall()

        markers: List[Dict[str, Any]] = []
        for r in rows:
            ts_val = float(r["recovered_at_ts"] if r["recovered_at_ts"] is not None else r["lost_at_ts"])
            markers.append(
                {
                    "id": r["id"],
                    "ts": ts_val,
                    "ts_local": format_ts(ts_val, self.tz),
                    "severity": r["severity"],
                    "reset_reason": r["reset_reason"] or "",
                    "old_ip": r["old_ip"] or "",
                    "new_ip": r["new_ip"] or "",
                    "duration_ms": r["duration_ms"],
                    "note": r["note"] or "",
                }
            )
        return markers

    def query_rate_samples(
        self,
        remote_id: str,
        window_seconds: int = 300,
        max_points: int = 900,
        start_ts: Optional[float] = None,
        end_ts: Optional[float] = None,
    ) -> List[Dict[str, Any]]:
        if start_ts is not None or end_ts is not None:
            eff_end = end_ts if end_ts is not None else time.time()
            eff_start = start_ts if start_ts is not None else (eff_end - max(30, min(window_seconds, 86400)))
            sql = """
                SELECT ts, mqtt_hz, bytes_per_sec, mav_fps, att_hz, max_gap_ms, lost_flag
                FROM rate_samples
                WHERE remote_id = ? AND ts >= ? AND ts <= ?
                ORDER BY ts ASC
            """
            params = (remote_id, eff_start, eff_end)
        else:
            cutoff = time.time() - max(30, min(window_seconds, 86400))
            sql = """
                SELECT ts, mqtt_hz, bytes_per_sec, mav_fps, att_hz, max_gap_ms, lost_flag
                FROM rate_samples
                WHERE remote_id = ? AND ts >= ?
                ORDER BY ts ASC
            """
            params = (remote_id, cutoff)

        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["ts_local"] = format_ts(d["ts"], self.tz)
            out.append(d)
        return self.downsample_samples(out, max_points=max_points)

    @staticmethod
    def downsample_samples(samples: List[Dict[str, Any]], max_points: int = 900) -> List[Dict[str, Any]]:
        """Downsample long windows while preserving outage flags and worst-case gap/rate dips."""
        if max_points <= 0 or len(samples) <= max_points:
            return samples
        bucket_size = (len(samples) + max_points - 1) // max_points
        reduced: List[Dict[str, Any]] = []
        for i in range(0, len(samples), bucket_size):
            chunk = samples[i : i + bucket_size]
            last = chunk[-1]
            any_lost = any(bool(c["lost_flag"]) for c in chunk)
            worst_gap = max(float(c["max_gap_ms"]) for c in chunk)
            avg_hz = sum(float(c["mqtt_hz"]) for c in chunk) / len(chunk)
            avg_bps = sum(float(c["bytes_per_sec"]) for c in chunk) / len(chunk)
            avg_mav = sum(float(c["mav_fps"]) for c in chunk) / len(chunk)
            avg_att = sum(float(c["att_hz"]) for c in chunk) / len(chunk)
            reduced.append(
                {
                    "ts": last["ts"],
                    "ts_local": last["ts_local"],
                    "mqtt_hz": round(avg_hz, 2),
                    "bytes_per_sec": round(avg_bps, 1),
                    "mav_fps": round(avg_mav, 2),
                    "att_hz": round(avg_att, 2),
                    "max_gap_ms": round(worst_gap, 1),
                    "lost_flag": 1 if any_lost else 0,
                }
            )
        return reduced

    def export_outages_csv(
        self,
        remote_id: Optional[str] = None,
        min_duration_ms: float = 0.0,
        status: Optional[str] = None,
        severity: Optional[str] = None,
        start_ts: Optional[float] = None,
        end_ts: Optional[float] = None,
        flight_id: Optional[int] = None,
    ) -> str:
        rows = self.query_outages(
            remote_id=remote_id,
            min_duration_ms=min_duration_ms,
            status=status,
            severity=severity,
            start_ts=start_ts,
            end_ts=end_ts,
            flight_id=flight_id,
            limit=5000,
        )
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(
            [
                "id",
                "remote_id",
                "topic",
                "status",
                "severity",
                "event_type",
                "confirmed_by_device",
                "lost_at_utc7",
                "detected_at_utc7",
                "recovered_at_utc7",
                "duration_ms",
                "boot_id",
                "reset_reason",
                "drop_reason",
                "old_ip",
                "new_ip",
                "ip_cause",
                "rssi_lost_dbm",
                "rssi_rec_dbm",
                "lat",
                "lon",
                "alt",
                "note",
            ]
        )
        for r in rows:
            writer.writerow(
                [
                    r["id"],
                    r["remote_id"],
                    r["topic"],
                    r["status"],
                    r["severity"],
                    r.get("event_type", ""),
                    r.get("confirmed_by_device", 0),
                    r["lost_at_local"] or "",
                    r["detected_at_local"] or "",
                    r["recovered_at_local"] or "",
                    r["duration_ms"] if r["duration_ms"] is not None else "",
                    r.get("boot_id") if r.get("boot_id") is not None else "",
                    r.get("reset_reason") or "",
                    r.get("drop_reason") or "",
                    r.get("old_ip") or "",
                    r.get("new_ip") or "",
                    r.get("ip_cause") or "",
                    r.get("rssi_lost_dbm") if r.get("rssi_lost_dbm") is not None else "",
                    r.get("rssi_rec_dbm") if r.get("rssi_rec_dbm") is not None else "",
                    r.get("lat") if r.get("lat") is not None else "",
                    r.get("lon") if r.get("lon") is not None else "",
                    r.get("alt") if r.get("alt") is not None else "",
                    r.get("note", ""),
                ]
            )
        return buf.getvalue()

    def close(self) -> None:
        for logger in (self._text_logger, self._jsonl_logger):
            for h in list(logger.handlers):
                h.close()
                logger.removeHandler(h)
