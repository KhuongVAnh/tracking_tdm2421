from collections import deque
from contextlib import asynccontextmanager
import os
import time
from typing import Optional

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, PlainTextResponse, Response

from .config import load_settings
from .storage import TrackerStorage
from .tracker import MqttSignalTracker

settings = load_settings()
storage = TrackerStorage(
    db_path=settings.db_path,
    event_log_path=settings.event_log_path,
    event_jsonl_path=settings.event_jsonl_path,
    tz=settings.tz,
    log_max_bytes=settings.log_max_bytes,
    log_backup_count=settings.log_backup_count,
)
tracker: Optional[MqttSignalTracker] = None


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global tracker
    storage.close_stale_open_outages_on_boot(time.time())
    tracker = MqttSignalTracker(settings, storage)
    tracker.start()
    try:
        yield
    finally:
        if tracker is not None:
            tracker.stop()
        storage.close()


app = FastAPI(title="TDM2421 MQTT Signal Tracker", lifespan=lifespan)

STATIC_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "static")


@app.get("/", include_in_schema=False)
def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"), headers={"Cache-Control": "no-store"})


@app.get("/healthz")
def healthz():
    return {"ok": True, "mqtt_connected": tracker.get_status_snapshot()["mqtt_connected"] if tracker else False}


@app.get("/api/status")
def api_status():
    assert tracker is not None
    return tracker.get_status_snapshot()


def _validate_range(start_ts: Optional[float], end_ts: Optional[float]) -> None:
    if start_ts is not None and end_ts is not None and start_ts > end_ts:
        raise HTTPException(status_code=400, detail="start_ts must be <= end_ts")


@app.get("/api/flights")
def api_flights(
    flight_date: Optional[str] = Query(default=None),
    remote_id: Optional[str] = Query(default=None),
    limit: int = Query(default=300, ge=1, le=1000),
):
    return storage.query_flights(
        flight_date=flight_date or None,
        remote_id=remote_id or None,
        limit=limit,
    )


@app.get("/api/events")
def api_events(
    remote_id: Optional[str] = Query(default=None),
    min_duration_ms: float = Query(default=0.0, ge=0.0),
    status: Optional[str] = Query(default=None),
    severity: Optional[str] = Query(default=None),
    start_ts: Optional[float] = Query(default=None),
    end_ts: Optional[float] = Query(default=None),
    flight_id: Optional[int] = Query(default=None, ge=1),
    limit: int = Query(default=250, ge=1, le=2000),
):
    _validate_range(start_ts, end_ts)
    rid = remote_id or None
    st = status or None
    sev = severity or None
    return {
        "events": storage.query_outages(
            remote_id=rid,
            min_duration_ms=min_duration_ms,
            status=st,
            severity=sev,
            start_ts=start_ts,
            end_ts=end_ts,
            flight_id=flight_id,
            limit=limit,
        ),
        "summary": storage.query_outage_summary(
            remote_id=rid,
            min_duration_ms=min_duration_ms,
            status=st,
            severity=sev,
            start_ts=start_ts,
            end_ts=end_ts,
            flight_id=flight_id,
        ),
    }


@app.get("/api/timeseries")
def api_timeseries(
    remote_id: Optional[str] = Query(default=None),
    window_seconds: int = Query(default=300, ge=30, le=86400),
    max_points: int = Query(default=900, ge=60, le=3000),
    start_ts: Optional[float] = Query(default=None),
    end_ts: Optional[float] = Query(default=None),
    flight_id: Optional[int] = Query(default=None, ge=1),
):
    assert tracker is not None
    eff_rid = remote_id
    eff_start = start_ts
    eff_end = end_ts
    if flight_id is not None:
        flight = storage.get_flight(flight_id)
        if flight is None:
            raise HTTPException(status_code=404, detail="Flight not found")
        eff_rid = flight["remote_id"]
        eff_start = flight["start_ts"]
        eff_end = flight["end_ts"]
    if not eff_rid:
        raise HTTPException(status_code=400, detail="remote_id or flight_id is required")
    _validate_range(eff_start, eff_end)
    return {
        "remote_id": eff_rid,
        "flight_id": flight_id,
        "samples": tracker.get_timeseries(
            eff_rid,
            window_seconds,
            max_points=max_points,
            start_ts=eff_start,
            end_ts=eff_end,
        ),
        "markers": storage.query_chart_markers(
            eff_rid,
            window_seconds=window_seconds,
            start_ts=eff_start,
            end_ts=eff_end,
        ),
    }


@app.get("/api/export.csv")
def api_export_csv(
    remote_id: Optional[str] = Query(default=None),
    min_duration_ms: float = Query(default=0.0, ge=0.0),
    status: Optional[str] = Query(default=None),
    severity: Optional[str] = Query(default=None),
    start_ts: Optional[float] = Query(default=None),
    end_ts: Optional[float] = Query(default=None),
    flight_id: Optional[int] = Query(default=None, ge=1),
):
    _validate_range(start_ts, end_ts)
    csv_text = storage.export_outages_csv(
        remote_id=remote_id or None,
        min_duration_ms=min_duration_ms,
        status=status or None,
        severity=severity or None,
        start_ts=start_ts,
        end_ts=end_ts,
        flight_id=flight_id,
    )
    return Response(
        content=csv_text,
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": 'attachment; filename="tdm2421_outages.csv"'},
    )


@app.get("/api/export.log")
def api_export_log(tail: int = Query(default=1000, ge=1, le=20000)):
    if not os.path.exists(settings.event_log_path):
        return PlainTextResponse("", media_type="text/plain; charset=utf-8")
    with open(settings.event_log_path, "r", encoding="utf-8", errors="replace") as f:
        lines = deque(f, maxlen=tail)
    return PlainTextResponse("".join(lines), media_type="text/plain; charset=utf-8")
