import os
from dataclasses import dataclass
from datetime import timedelta, timezone


@dataclass(frozen=True)
class Settings:
    mqtt_host: str
    mqtt_port: int
    mqtt_user: str
    mqtt_pass: str
    mqtt_topic: str
    loss_timeout_ms: int
    flight_end_timeout_sec: int
    watcher_interval_ms: int
    tz_offset_hours: int
    retention_days: int
    log_max_bytes: int
    log_backup_count: int
    db_path: str
    event_log_path: str
    event_jsonl_path: str
    mqtt_event_topic: str = "p3000m/c2/+/event/+"

    @property
    def tz(self) -> timezone:
        return timezone(timedelta(hours=self.tz_offset_hours))


def load_settings() -> Settings:
    return Settings(
        mqtt_host=os.getenv("MQTT_HOST", "103.253.20.32"),
        mqtt_port=int(os.getenv("MQTT_PORT", "10002")),
        mqtt_user=os.getenv("MQTT_USER", "pilot"),
        mqtt_pass=os.getenv("MQTT_PASS", "pilot123"),
        mqtt_topic=os.getenv("MQTT_TOPIC", "p3000m/c2/+/tx"),
        mqtt_event_topic=os.getenv("MQTT_EVENT_TOPIC", "p3000m/c2/+/event/+"),
        loss_timeout_ms=max(50, int(os.getenv("LOSS_TIMEOUT_MS", "250"))),
        flight_end_timeout_sec=max(5, int(os.getenv("FLIGHT_END_TIMEOUT_SEC", "120"))),
        watcher_interval_ms=max(5, int(os.getenv("WATCHER_INTERVAL_MS", "20"))),
        tz_offset_hours=int(os.getenv("TZ_OFFSET_HOURS", "7")),
        retention_days=max(1, int(os.getenv("RETENTION_DAYS", "30"))),
        log_max_bytes=max(1024 * 100, int(os.getenv("LOG_MAX_BYTES", str(10 * 1024 * 1024)))),
        log_backup_count=max(1, int(os.getenv("LOG_BACKUP_COUNT", "5"))),
        db_path=os.getenv("DB_PATH", "/app/data/tracker.db"),
        event_log_path=os.getenv("EVENT_LOG_PATH", "/app/data/events.log"),
        event_jsonl_path=os.getenv("EVENT_JSONL_PATH", "/app/data/events.jsonl"),
    )
