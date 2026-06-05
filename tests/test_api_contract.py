from __future__ import annotations

import sqlite3
import uuid
from datetime import datetime, timedelta, timezone

from fastapi.testclient import TestClient

from store_intel import api
from store_intel.db import EventStore
from store_intel.models import EventType, StoreEvent


def make_event(event_type: EventType, visitor_id: str = "VIS_00000001", **kwargs) -> dict:
    now = kwargs.pop("timestamp", datetime.now(timezone.utc) - timedelta(seconds=30))
    event = StoreEvent(
        event_id=str(kwargs.pop("event_id", uuid.uuid4())),
        store_id=kwargs.pop("store_id", "ST1008"),
        camera_id=kwargs.pop("camera_id", "CAM_TEST"),
        visitor_id=visitor_id,
        event_type=event_type,
        timestamp=now,
        zone_id=kwargs.pop("zone_id", None),
        dwell_ms=kwargs.pop("dwell_ms", 0),
        is_staff=kwargs.pop("is_staff", False),
        confidence=kwargs.pop("confidence", 0.9),
        metadata=kwargs.pop("metadata", {"queue_depth": None, "sku_zone": None, "session_seq": 1}),
    )
    return event.model_dump(mode="json")


def client_with_store(tmp_path):
    api.event_store = EventStore(tmp_path / "events.db")
    return TestClient(api.app)


def test_ingest_is_idempotent_and_partial_success(tmp_path):
    client = client_with_store(tmp_path)
    event = make_event(EventType.ENTRY)

    first = client.post("/events/ingest", json=[event, {"bad": "row"}])
    second = client.post("/events/ingest", json=[event])

    assert first.status_code == 207
    assert first.json()["inserted"] == 1
    assert first.json()["rejected"] == 1
    assert first.json()["errors"][0]["index"] == 1
    assert second.status_code == 200
    assert second.json()["inserted"] == 0
    assert second.json()["duplicates"] == 1


def test_ingest_rejects_batches_over_500(tmp_path):
    client = client_with_store(tmp_path)
    payload = [make_event(EventType.ENTRY) for _ in range(501)]

    response = client.post("/events/ingest", json=payload)

    assert response.status_code == 413
    assert response.json()["error"]["code"] == "BATCH_TOO_LARGE"


def test_metrics_exclude_staff_and_handle_zero_purchases(tmp_path):
    client = client_with_store(tmp_path)
    client.post(
        "/events/ingest",
        json=[
            make_event(EventType.ENTRY, "VIS_CUSTOMER"),
            make_event(EventType.ENTRY, "VIS_STAFF", is_staff=True),
            make_event(EventType.ZONE_EXIT, "VIS_CUSTOMER", zone_id="SKINCARE", dwell_ms=60000),
        ],
    )

    response = client.get("/stores/ST1008/metrics")
    body = response.json()

    assert response.status_code == 200
    assert body["unique_visitors"] == 1
    assert body["conversion_rate"] == 0
    assert body["avg_dwell_ms_per_zone"] == {"SKINCARE": 60000}


def test_funnel_counts_session_reentry_once(tmp_path):
    client = client_with_store(tmp_path)
    client.post(
        "/events/ingest",
        json=[
            make_event(EventType.ENTRY, "VIS_REPEAT"),
            make_event(EventType.EXIT, "VIS_REPEAT"),
            make_event(EventType.REENTRY, "VIS_REPEAT"),
            make_event(EventType.ZONE_ENTER, "VIS_REPEAT", zone_id="MAKEUP"),
            make_event(EventType.BILLING_QUEUE_JOIN, "VIS_REPEAT", zone_id="billing", metadata={"queue_depth": 2}),
            make_event(EventType.POS_TRANSACTION, "VIS_REPEAT", metadata={"amount": 250}),
        ],
    )

    steps = client.get("/stores/ST1008/funnel").json()["steps"]

    assert steps == [
        {"step": "Entry", "count": 1, "dropoff_pct": 0.0},
        {"step": "Zone Visit", "count": 1, "dropoff_pct": 0.0},
        {"step": "Billing Queue", "count": 1, "dropoff_pct": 0.0},
        {"step": "Purchase", "count": 1, "dropoff_pct": 0.0},
    ]


def test_heatmap_low_confidence_under_20_sessions(tmp_path):
    client = client_with_store(tmp_path)
    client.post(
        "/events/ingest",
        json=[
            make_event(EventType.ENTRY, "VIS_1"),
            make_event(EventType.ZONE_ENTER, "VIS_1", zone_id="SKINCARE"),
            make_event(EventType.ZONE_EXIT, "VIS_1", zone_id="SKINCARE", dwell_ms=90000),
        ],
    )

    body = client.get("/stores/ST1008/heatmap").json()

    assert body["data_confidence"] == "LOW"
    assert body["zones"][0]["normalised"] == 100


def test_health_reports_stale_feed(tmp_path):
    client = client_with_store(tmp_path)
    stale = datetime.now(timezone.utc) - timedelta(minutes=11)
    client.post("/events/ingest", json=[make_event(EventType.ENTRY, timestamp=stale)])

    body = client.get("/health").json()

    assert body["status"] == "WARN"
    assert body["stores"]["ST1008"]["status"] == "STALE_FEED"


def test_database_unavailable_returns_503(monkeypatch, tmp_path):
    client = client_with_store(tmp_path)

    def broken():
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(api.event_store, "last_event_timestamps", broken)

    response = client.get("/health")

    assert response.status_code == 503
    assert response.json()["error"]["code"] == "DATABASE_UNAVAILABLE"
