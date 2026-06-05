from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from pydantic import ValidationError

from store_intel.config import DB_PATH, LAYOUT_PATH, POS_PATH
from store_intel.db import EventStore
from store_intel.ingest import ingest_all
from store_intel.layout import load_layout, store_ids
from store_intel.metrics import compute_metrics, detect_anomalies, funnel, heatmap, store_metrics_today
from store_intel.models import StoreEvent


logging.basicConfig(level=logging.INFO, format="%(message)s")
logger = logging.getLogger("store_intel")

app = FastAPI(title="Apex Store Intelligence API", version="0.2.0")
event_store = EventStore(DB_PATH)


@app.middleware("http")
async def structured_logging(request: Request, call_next):
    trace_id = request.headers.get("x-trace-id", str(uuid.uuid4()))
    start = time.perf_counter()
    event_count = "-"
    if request.url.path == "/events/ingest":
        try:
            body = await request.body()
            event_count = len(json.loads(body or b"[]"))
            async def receive():
                return {"type": "http.request", "body": body, "more_body": False}
            request = Request(request.scope, receive)
        except Exception:
            event_count = "unknown"

    status_code = 500
    try:
        response = await call_next(request)
        status_code = response.status_code
        response.headers["x-trace-id"] = trace_id
        return response
    finally:
        store_id = request.path_params.get("id") or request.path_params.get("store_id") or "-"
        logger.info(
            json.dumps(
                {
                    "trace_id": trace_id,
                    "store_id": store_id,
                    "endpoint": request.url.path,
                    "latency_ms": round((time.perf_counter() - start) * 1000, 2),
                    "event_count": event_count,
                    "status_code": status_code,
                }
            )
        )


@app.exception_handler(sqlite3.Error)
async def database_exception_handler(request: Request, exc: sqlite3.Error):
    return JSONResponse(
        status_code=503,
        content={
            "error": {
                "code": "DATABASE_UNAVAILABLE",
                "message": "The event store is unavailable.",
                "trace_id": request.headers.get("x-trace-id"),
            }
        },
    )


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    return JSONResponse(
        status_code=422,
        content={"error": {"code": "VALIDATION_ERROR", "details": exc.errors()}},
    )


@app.on_event("startup")
def startup() -> None:
    event_store.init()


@app.get("/health")
def health() -> dict:
    last_by_store = event_store.last_event_timestamps()
    now = datetime.now(timezone.utc)
    stores = {}
    warnings = []
    for store_id, timestamp in last_by_store.items():
        last = parse_dt(timestamp)
        lag_seconds = max((now - last).total_seconds(), 0) if last else None
        status = "OK"
        if lag_seconds is not None and lag_seconds > 600:
            status = "STALE_FEED"
            warnings.append({"store_id": store_id, "code": "STALE_FEED", "lag_seconds": int(lag_seconds)})
        stores[store_id] = {
            "last_event_timestamp": timestamp,
            "lag_seconds": int(lag_seconds) if lag_seconds is not None else None,
            "status": status,
        }
    return {"status": "OK" if not warnings else "WARN", "stores": stores, "warnings": warnings}


@app.post("/events/ingest")
async def ingest_events(request: Request) -> JSONResponse:
    payload = await request.json()
    if not isinstance(payload, list):
        return JSONResponse(
            status_code=422,
            content={"error": {"code": "INVALID_PAYLOAD", "message": "Request body must be a JSON array."}},
        )
    if len(payload) > 500:
        return JSONResponse(
            status_code=413,
            content={"error": {"code": "BATCH_TOO_LARGE", "message": "Maximum batch size is 500 events."}},
        )

    valid: list[StoreEvent] = []
    errors: list[dict[str, Any]] = []
    for index, item in enumerate(payload):
        try:
            valid.append(StoreEvent.model_validate(item))
        except ValidationError as exc:
            errors.append({"index": index, "code": "EVENT_VALIDATION_ERROR", "details": exc.errors()})

    detail = event_store.ingest_detailed(valid)
    status_code = 207 if errors else 200
    return JSONResponse(
        status_code=status_code,
        content={
            "received": len(payload),
            "accepted": len(valid),
            "inserted": detail["inserted"],
            "duplicates": detail["duplicates"],
            "rejected": len(errors),
            "errors": errors,
        },
    )


@app.post("/ingest/events")
async def ingest_events_legacy(request: Request) -> Response:
    return await ingest_events(request)


@app.post("/ingest/run")
def run_detection() -> dict:
    count = ingest_all(DB_PATH, Path.cwd(), LAYOUT_PATH, POS_PATH)
    return {"inserted": count}


@app.get("/events")
def list_events(
    store_id: str | None = None,
    since: datetime | None = None,
    limit: int = Query(default=200, ge=1, le=1000),
) -> list[dict]:
    return event_store.list_events(store_id=store_id, since=since, limit=limit)


@app.get("/stores/{id}/metrics")
def metrics_v2(id: str, from_ts: datetime | None = None, to_ts: datetime | None = None):
    return store_metrics_today(event_store, id, from_ts, to_ts)


@app.get("/stores/{id}/funnel")
def funnel_v2(id: str, from_ts: datetime | None = None, to_ts: datetime | None = None):
    return funnel(event_store, id, from_ts, to_ts)


@app.get("/stores/{id}/heatmap")
def heatmap_v2(id: str, from_ts: datetime | None = None, to_ts: datetime | None = None):
    return heatmap(event_store, id, from_ts, to_ts)


@app.get("/stores/{id}/anomalies")
def anomalies_v2(id: str):
    return detect_anomalies(event_store, id, load_layout(LAYOUT_PATH))


@app.get("/metrics/{store_id}")
def metrics_legacy(store_id: str, from_ts: datetime | None = None, to_ts: datetime | None = None):
    return compute_metrics(event_store, store_id, from_ts, to_ts)


@app.get("/anomalies/{store_id}")
def anomalies_legacy(store_id: str):
    return detect_anomalies(event_store, store_id, load_layout(LAYOUT_PATH))


@app.get("/stores")
def stores() -> dict:
    layout = load_layout(LAYOUT_PATH)
    return {"stores": store_ids(layout)}


@app.get("/stream/{store_id}")
async def stream_metrics(store_id: str):
    async def generator():
        while True:
            payload = store_metrics_today(event_store, store_id)
            yield f"data: {json.dumps(payload)}\n\n"
            await asyncio.sleep(2)

    return StreamingResponse(generator(), media_type="text/event-stream")


def parse_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


@app.get("/", response_class=HTMLResponse)
def dashboard() -> str:
    return """
    <!doctype html>
    <html lang="en">
    <head>
      <meta charset="utf-8">
      <meta name="viewport" content="width=device-width, initial-scale=1">
      <title>Apex Store Intelligence</title>
      <style>
        :root { color-scheme: light; font-family: Inter, ui-sans-serif, system-ui, sans-serif; }
        body { margin: 0; background: #f7f8fb; color: #172033; }
        header { padding: 24px 32px; background: #ffffff; border-bottom: 1px solid #dfe4ee; }
        h1 { margin: 0; font-size: 24px; letter-spacing: 0; }
        main { padding: 28px 32px; display: grid; gap: 18px; grid-template-columns: repeat(auto-fit, minmax(190px, 1fr)); }
        .metric { background: #ffffff; border: 1px solid #dfe4ee; border-radius: 8px; padding: 18px; min-height: 96px; }
        .label { color: #5d687c; font-size: 13px; }
        .value { margin-top: 10px; font-size: 30px; font-weight: 700; }
        .actions { display: flex; gap: 10px; margin-top: 14px; }
        button { border: 1px solid #172033; background: #172033; color: white; border-radius: 6px; padding: 10px 14px; cursor: pointer; }
        button.secondary { background: white; color: #172033; }
        @media (max-width: 520px) { header, main { padding-left: 16px; padding-right: 16px; } }
      </style>
    </head>
    <body>
      <header>
        <h1>Apex Store Intelligence</h1>
        <div class="actions">
          <button onclick="runIngest()">Run detection ingest</button>
          <button class="secondary" onclick="location.reload()">Refresh</button>
        </div>
      </header>
      <main>
        <section class="metric"><div class="label">Store</div><div class="value" id="store">ST1008</div></section>
        <section class="metric"><div class="label">Unique visitors</div><div class="value" id="unique_visitors">0</div></section>
        <section class="metric"><div class="label">Conversion</div><div class="value" id="conversion_rate">0%</div></section>
        <section class="metric"><div class="label">Transactions</div><div class="value" id="transactions">0</div></section>
        <section class="metric"><div class="label">Queue depth</div><div class="value" id="queue_depth">0</div></section>
        <section class="metric"><div class="label">Abandonment</div><div class="value" id="abandonment_rate">0%</div></section>
      </main>
      <script>
        const storeId = "ST1008";
        const source = new EventSource(`/stream/${storeId}`);
        source.onmessage = event => {
          const data = JSON.parse(event.data);
          document.getElementById("store").textContent = data.store_id;
          document.getElementById("unique_visitors").textContent = data.unique_visitors;
          document.getElementById("conversion_rate").textContent = `${Math.round(data.conversion_rate * 100)}%`;
          document.getElementById("transactions").textContent = data.transactions;
          document.getElementById("queue_depth").textContent = data.queue_depth;
          document.getElementById("abandonment_rate").textContent = `${Math.round(data.abandonment_rate * 100)}%`;
        };
        async function runIngest() {
          await fetch("/ingest/run", { method: "POST" });
        }
      </script>
    </body>
    </html>
    """
