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
from typing import Any, Dict, List, Optional


def classify_severity(duration_ms: Optional[float]) -> str:
    if duration_ms is None:
        return "OPEN"
    if duration_ms >= 5000.0:
        return "REBOOT_SUSPECT"
    if duration_ms >= 1000.0:
        return "OUTAGE"
    return "MICRO_GAP"


def format_ts(ts: Optional[float], tz: timezone) -> Optional[str]:
    if ts is None:
        return None
    dt = datetime.fromtimestamp(ts, tz=tz)
    return dt.strftime("%Y-%m-%d %H:%M:%S.") + f"{int(dt.microsecond / 1000):03d}"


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
                    last_sysid INTEGER
                );

                CREATE TABLE IF NOT EXISTS outages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    remote_id TEXT NOT NULL,
                    topic TEXT NOT NULL,
                    lost_at_ts REAL NOT NULL,
                    detected_at_ts REAL NOT NULL,
                    recovered_at_ts REAL,
                    duration_ms REAL,
                    status TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    note TEXT DEFAULT ''
                );

                CREATE INDEX IF NOT EXISTS idx_outages_rid_lost
                    ON outages(remote_id, lost_at_ts DESC);
                CREATE INDEX IF NOT EXISTS idx_outages_lost
                    ON outages(lost_at_ts DESC);
                CREATE INDEX IF NOT EXISTS idx_outages_status
                    ON outages(status);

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
                "UPDATE devices SET status = 'OFFLINE' WHERE status IN ('ONLINE', 'LOST')"
            )
            self._conn.commit()
            return cur.rowcount

    def load_devices(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM devices ORDER BY remote_id ASC").fetchall()
            return [dict(r) for r in rows]

    def upsert_device(self, dev: Dict[str, Any]) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO devices (
                    remote_id, topic, status, first_seen_ts, last_packet_ts,
                    last_lost_ts, last_recovered_ts, total_packets, total_bytes,
                    total_mav_frames, total_outages, total_downtime_ms, max_gap_ms, last_sysid
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                    last_sysid = excluded.last_sysid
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

    def open_outage(self, remote_id: str, topic: str, lost_at_ts: float, detected_at_ts: float, threshold_ms: int) -> int:
        with self._lock:
            cur = self._conn.execute(
                """
                INSERT INTO outages (remote_id, topic, lost_at_ts, detected_at_ts, status, severity)
                VALUES (?, ?, ?, ?, 'OPEN', 'OPEN')
                """,
                (remote_id, topic, lost_at_ts, detected_at_ts),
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
    ) -> int:
        severity = classify_severity(duration_ms)
        with self._lock:
            if outage_id is not None:
                cur = self._conn.execute(
                    """
                    UPDATE outages
                    SET recovered_at_ts = ?, duration_ms = ?, status = 'CLOSED', severity = ?
                    WHERE id = ?
                    """,
                    (recovered_at_ts, duration_ms, severity, outage_id),
                )
                if cur.rowcount == 0:
                    outage_id = None
            if outage_id is None:
                cur = self._conn.execute(
                    """
                    INSERT INTO outages (
                        remote_id, topic, lost_at_ts, detected_at_ts,
                        recovered_at_ts, duration_ms, status, severity
                    ) VALUES (?, ?, ?, ?, ?, ?, 'CLOSED', ?)
                    """,
                    (remote_id, topic, lost_at_ts, detected_at_ts, recovered_at_ts, duration_ms, severity),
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
                "lost_at_ts": lost_at_ts,
                "lost_at_local": format_ts(lost_at_ts, self.tz),
                "recovered_at_ts": recovered_at_ts,
                "recovered_at_local": format_ts(recovered_at_ts, self.tz),
                "duration_ms": round(duration_ms, 2),
                "severity": severity,
            },
        )
        return outage_id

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
            self._conn.commit()

    @staticmethod
    def _build_outage_where(
        remote_id: Optional[str] = None,
        min_duration_ms: float = 0.0,
        status: Optional[str] = None,
        start_ts: Optional[float] = None,
        end_ts: Optional[float] = None,
    ) -> tuple[str, List[Any]]:
        clauses = []
        params: List[Any] = []
        if remote_id:
            clauses.append("remote_id = ?")
            params.append(remote_id)
        if min_duration_ms > 0:
            clauses.append("(duration_ms IS NULL OR duration_ms >= ?)")
            params.append(min_duration_ms)
        if status:
            clauses.append("status = ?")
            params.append(status.upper())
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
        start_ts: Optional[float] = None,
        end_ts: Optional[float] = None,
        limit: int = 200,
    ) -> List[Dict[str, Any]]:
        where, params = self._build_outage_where(
            remote_id=remote_id,
            min_duration_ms=min_duration_ms,
            status=status,
            start_ts=start_ts,
            end_ts=end_ts,
        )
        sql = f"SELECT * FROM outages {where} ORDER BY lost_at_ts DESC, id DESC LIMIT ?"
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
        start_ts: Optional[float] = None,
        end_ts: Optional[float] = None,
    ) -> Dict[str, Any]:
        where, params = self._build_outage_where(
            remote_id=remote_id,
            min_duration_ms=min_duration_ms,
            status=status,
            start_ts=start_ts,
            end_ts=end_ts,
        )
        sql = f"SELECT status, severity, lost_at_ts, duration_ms FROM outages {where}"
        now = time.time()
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()

        total_count = 0
        open_count = 0
        total_downtime_ms = 0.0
        max_duration_ms = 0.0
        reboot_count = 0
        outage_count = 0
        micro_gap_count = 0

        for r in rows:
            total_count += 1
            dur = r["duration_ms"]
            if r["status"] == "OPEN":
                open_count += 1
                if dur is None:
                    dur = max(0.0, (now - r["lost_at_ts"]) * 1000.0)
            if dur is not None:
                total_downtime_ms += dur
                if dur > max_duration_ms:
                    max_duration_ms = dur
            sev = r["severity"]
            if sev == "REBOOT_SUSPECT":
                reboot_count += 1
            elif sev == "OUTAGE":
                outage_count += 1
            elif sev == "MICRO_GAP":
                micro_gap_count += 1

        return {
            "total_count": total_count,
            "open_count": open_count,
            "total_downtime_ms": round(total_downtime_ms, 1),
            "max_duration_ms": round(max_duration_ms, 1),
            "reboot_count": reboot_count,
            "outage_count": outage_count,
            "micro_gap_count": micro_gap_count,
        }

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
        start_ts: Optional[float] = None,
        end_ts: Optional[float] = None,
    ) -> str:
        rows = self.query_outages(
            remote_id=remote_id,
            min_duration_ms=min_duration_ms,
            status=status,
            start_ts=start_ts,
            end_ts=end_ts,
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
                "lost_at_utc7",
                "detected_at_utc7",
                "recovered_at_utc7",
                "duration_ms",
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
                    r["lost_at_local"] or "",
                    r["detected_at_local"] or "",
                    r["recovered_at_local"] or "",
                    r["duration_ms"] if r["duration_ms"] is not None else "",
                    r.get("note", ""),
                ]
            )
        return buf.getvalue()

    def close(self) -> None:
        for logger in (self._text_logger, self._jsonl_logger):
            for h in list(logger.handlers):
                h.close()
                logger.removeHandler(h)
        with self._lock:
            self._conn.close()
