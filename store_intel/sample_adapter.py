from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from store_intel.models import EventType, StoreEvent


def read_events_jsonl(path: Path) -> list[StoreEvent]:
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                rows.append(json.loads(line))
    events: list[StoreEvent] = []
    legacy_rows: list[dict[str, Any]] = []
    for row in rows:
        try:
            events.append(StoreEvent.model_validate(row))
        except ValidationError:
            legacy_rows.append(row)
    if legacy_rows:
        events.extend(normalize_sample_rows(legacy_rows))
    return events


def normalize_sample_rows(rows: list[dict[str, Any]]) -> list[StoreEvent]:
    events: list[StoreEvent] = []
    zone_enters: dict[tuple[str, str], datetime] = {}
    seq: dict[str, int] = {}

    for row in rows:
        kind = row.get("event_type")
        if kind in {"entry", "exit"}:
            store_id = normalize_store_id(row.get("store_id") or row.get("store_code"))
            visitor_id = normalize_visitor(row.get("id_token"))
            event_type = EventType.ENTRY if kind == "entry" else EventType.EXIT
            events.append(
                make_event(
                    row,
                    store_id=store_id,
                    camera_id=str(row.get("camera_id") or "CAM_ENTRY"),
                    visitor_id=visitor_id,
                    event_type=event_type,
                    timestamp=parse_ts(row.get("event_timestamp")),
                    zone_id="entrance",
                    seq=seq,
                )
            )
        elif kind in {"zone_entered", "zone_exited"}:
            store_id = normalize_store_id(row.get("store_id") or row.get("store_code"))
            visitor_id = visitor_from_track(row)
            zone_id = str(row.get("zone_id") or "unknown")
            timestamp = parse_ts(row.get("event_time"))
            if kind == "zone_entered":
                zone_enters[(visitor_id, zone_id)] = timestamp
                events.append(
                    make_event(
                        row,
                        store_id=store_id,
                        camera_id=str(row.get("camera_id") or "CAM_ZONE"),
                        visitor_id=visitor_id,
                        event_type=EventType.ZONE_ENTER,
                        timestamp=timestamp,
                        zone_id=zone_id,
                        seq=seq,
                    )
                )
            else:
                entered_at = zone_enters.get((visitor_id, zone_id), timestamp)
                dwell_ms = max(int((timestamp - entered_at).total_seconds() * 1000), 0)
                for elapsed_ms in range(30000, dwell_ms + 1, 30000):
                    events.append(
                        make_event(
                            row,
                            store_id=store_id,
                            camera_id=str(row.get("camera_id") or "CAM_ZONE"),
                            visitor_id=visitor_id,
                            event_type=EventType.ZONE_DWELL,
                            timestamp=entered_at + timedelta(milliseconds=elapsed_ms),
                            zone_id=zone_id,
                            dwell_ms=elapsed_ms,
                            seq=seq,
                        )
                    )
                events.append(
                    make_event(
                        row,
                        store_id=store_id,
                        camera_id=str(row.get("camera_id") or "CAM_ZONE"),
                        visitor_id=visitor_id,
                        event_type=EventType.ZONE_EXIT,
                        timestamp=timestamp,
                        zone_id=zone_id,
                        dwell_ms=dwell_ms,
                        seq=seq,
                    )
                )
        elif kind in {"queue_completed", "queue_abandoned"}:
            store_id = normalize_store_id(row.get("store_id") or row.get("store_code"))
            visitor_id = visitor_from_track(row)
            zone_id = str(row.get("zone_id") or "billing")
            join_ts = parse_ts(row.get("queue_join_ts"))
            queue_depth = int(row.get("queue_position_at_join") or 1)
            events.append(
                make_event(
                    row,
                    store_id=store_id,
                    camera_id=str(row.get("camera_id") or "CAM_BILLING"),
                    visitor_id=visitor_id,
                    event_type=EventType.BILLING_QUEUE_JOIN,
                    timestamp=join_ts,
                    zone_id=zone_id,
                    metadata_extra={"queue_depth": queue_depth},
                    seq=seq,
                )
            )
            if kind == "queue_abandoned" or row.get("abandoned"):
                exit_ts = parse_ts(row.get("queue_exit_ts"))
                events.append(
                    make_event(
                        row,
                        store_id=store_id,
                        camera_id=str(row.get("camera_id") or "CAM_BILLING"),
                        visitor_id=visitor_id,
                        event_type=EventType.BILLING_QUEUE_ABANDON,
                        timestamp=exit_ts,
                        zone_id=zone_id,
                        dwell_ms=max(int((exit_ts - join_ts).total_seconds() * 1000), 0),
                        metadata_extra={"queue_depth": queue_depth, "pos_correlated": False},
                        seq=seq,
                    )
                )
    return events


def make_event(
    source: dict[str, Any],
    store_id: str,
    camera_id: str,
    visitor_id: str,
    event_type: EventType,
    timestamp: datetime,
    zone_id: str | None,
    seq: dict[str, int],
    dwell_ms: int = 0,
    metadata_extra: dict[str, Any] | None = None,
) -> StoreEvent:
    seq[visitor_id] = seq.get(visitor_id, 0) + 1
    raw_id = source.get("queue_event_id") or json.dumps(source, sort_keys=True, default=str)
    event_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{event_type}:{raw_id}:{seq[visitor_id]}"))
    metadata = {
        "queue_depth": None,
        "sku_zone": source.get("zone_name") or zone_id,
        "session_seq": seq[visitor_id],
        "source_schema": "sample_events",
    }
    metadata.update(metadata_extra or {})
    return StoreEvent(
        event_id=event_id,
        store_id=store_id,
        camera_id=camera_id.upper(),
        visitor_id=visitor_id,
        event_type=event_type,
        timestamp=timestamp,
        zone_id=zone_id,
        dwell_ms=dwell_ms,
        is_staff=bool(source.get("is_staff", False)),
        confidence=0.9,
        metadata=metadata,
    )


def parse_ts(value: str | None) -> datetime:
    if not value:
        return datetime.now(timezone.utc)
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def normalize_store_id(value: str | None) -> str:
    if not value:
        return "UNKNOWN"
    text = str(value).upper()
    if text.startswith("STORE_"):
        return f"ST{text.split('_', 1)[1]}"
    return text


def normalize_visitor(value: Any) -> str:
    text = str(value or "ANON").upper().replace("ID_", "")
    return f"VIS_{text}"


def visitor_from_track(row: dict[str, Any]) -> str:
    known = {
        "101": "VIS_60001",
        "102": "VIS_60002",
        "103": "VIS_60003",
    }
    track = str(row.get("track_id") or "ANON")
    return known.get(track, f"VIS_TRACK_{track}")
