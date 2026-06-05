from __future__ import annotations

import json
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone

from store_intel.db import EventStore
from store_intel.detector import camera_events, synthetic_camera_events
from store_intel.ingest import read_jsonl
from store_intel.layout import iter_cameras, load_layout, store_ids
from store_intel.metrics import compute_metrics, detect_anomalies
from store_intel.models import EventType, StoreEvent
from store_intel.pos import parse_pos


def event(event_type: EventType, visitor_id: str = "VIS_1", **kwargs) -> StoreEvent:
    return StoreEvent(
        event_id=str(kwargs.pop("event_id", uuid.uuid4())),
        store_id=kwargs.pop("store_id", "ST1008"),
        camera_id=kwargs.pop("camera_id", "CAM_TEST"),
        visitor_id=visitor_id,
        event_type=event_type,
        timestamp=kwargs.pop("timestamp", datetime.now(timezone.utc) - timedelta(minutes=5)),
        zone_id=kwargs.pop("zone_id", None),
        dwell_ms=kwargs.pop("dwell_ms", 0),
        is_staff=kwargs.pop("is_staff", False),
        confidence=kwargs.pop("confidence", 0.9),
        metadata=kwargs.pop("metadata", {"queue_depth": None, "sku_zone": None, "session_seq": 1}),
    )


def test_layout_helpers(tmp_path):
    path = tmp_path / "layout.json"
    path.write_text(
        json.dumps(
            {
                "stores": [
                    {
                        "store_id": "ST1008",
                        "cameras": [{"camera_id": "CAM_1", "file": "missing.mp4"}],
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    layout = load_layout(path)

    assert store_ids(layout) == ["ST1008"]
    assert list(iter_cameras(layout))[0]["store_id"] == "ST1008"
    assert load_layout(tmp_path / "missing.json") == {"stores": []}


def test_detector_fallback_emits_required_catalogue(tmp_path):
    camera = {
        "store_id": "ST1008",
        "camera_id": "main_floor",
        "file": "missing.mp4",
        "role": "zone",
        "coverage": ["SKINCARE"],
    }

    events = synthetic_camera_events(tmp_path / "missing.mp4", camera, datetime.now(timezone.utc))
    event_types = {item.event_type for item in events}

    assert EventType.ZONE_ENTER in event_types
    assert EventType.ZONE_DWELL in event_types
    assert EventType.ZONE_EXIT in event_types
    assert all(item.visitor_id.startswith("VIS_") for item in events)
    assert all(item.metadata["session_seq"] == 0 for item in events)


def test_camera_events_assigns_session_sequence_and_synthetic_for_missing_video(tmp_path):
    layout = {
        "stores": [
            {
                "store_id": "ST1008",
                "cameras": [
                    {"camera_id": "entry", "file": "nope.mp4", "role": "entry", "coverage": ["entrance"]}
                ],
            }
        ]
    }

    events = camera_events(tmp_path, layout, datetime.now(timezone.utc))

    assert events
    assert max(item.metadata["session_seq"] for item in events) >= 1


def test_parse_pos_and_read_jsonl(tmp_path):
    pos_path = tmp_path / "pos.csv"
    pos_path.write_text(
        "order_id,order_date,order_time,store_id,product_id,brand_name,total_amount\n"
        "1,10-04-2026,12:15:05,ST1008,SKU1,Brand,123.45\n",
        encoding="utf-8",
    )

    pos_events = parse_pos(pos_path)
    jsonl_path = tmp_path / "events.jsonl"
    jsonl_path.write_text(pos_events[0].model_dump_json() + "\n", encoding="utf-8")

    assert pos_events[0].event_type == EventType.POS_TRANSACTION
    assert pos_events[0].metadata["amount"] == 123.45
    assert read_jsonl(jsonl_path)[0].event_id == pos_events[0].event_id
    assert parse_pos(tmp_path / "missing.csv") == []


def test_db_migrates_old_schema_as_legacy(tmp_path):
    db_path = tmp_path / "legacy.db"
    conn = sqlite3.connect(db_path)
    conn.execute("CREATE TABLE events (event_id TEXT PRIMARY KEY, ts TEXT)")
    conn.commit()
    conn.close()

    EventStore(db_path)
    conn = sqlite3.connect(db_path)
    tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    conn.close()

    assert "events" in tables
    assert "events_legacy" in tables


def test_compute_metrics_and_anomalies_cover_operational_branches(tmp_path):
    store = EventStore(tmp_path / "events.db")
    now = datetime.now(timezone.utc)
    old = now - timedelta(days=1)
    store.ingest(
        [
            event(EventType.ENTRY, "VIS_1", timestamp=now - timedelta(minutes=5)),
            event(EventType.ZONE_ENTER, "VIS_1", zone_id="SKINCARE", timestamp=now - timedelta(minutes=5)),
            event(EventType.BILLING_QUEUE_JOIN, "VIS_1", zone_id="billing", timestamp=now - timedelta(minutes=1), metadata={"queue_depth": 13}),
            event(EventType.POS_TRANSACTION, "VIS_1", timestamp=old, metadata={"amount": 200}),
            event(EventType.ENTRY, "VIS_2", timestamp=old),
            event(EventType.POS_TRANSACTION, "VIS_2", timestamp=old, metadata={"amount": 200}),
        ]
    )
    layout = {
        "stores": [
            {
                "store_id": "ST1008",
                "zones": [{"zone_id": "SKINCARE"}, {"zone_id": "DEAD"}],
            }
        ]
    }

    metrics = compute_metrics(store, "ST1008", now - timedelta(hours=1), now)
    anomalies = detect_anomalies(store, "ST1008", layout, now)

    assert metrics.queue_depth == 13
    assert {item.kind for item in anomalies} >= {"QUEUE_SPIKE", "CONVERSION_DROP", "DEAD_ZONE"}
