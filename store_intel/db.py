from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

from store_intel.models import StoreEvent


SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    event_id TEXT PRIMARY KEY,
    store_id TEXT NOT NULL,
    camera_id TEXT NOT NULL,
    visitor_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    timestamp TEXT NOT NULL,
    zone_id TEXT,
    dwell_ms INTEGER NOT NULL,
    is_staff INTEGER NOT NULL,
    confidence REAL NOT NULL,
    metadata TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_events_store_ts ON events(store_id, timestamp);
CREATE INDEX IF NOT EXISTS idx_events_type_ts ON events(event_type, timestamp);
CREATE INDEX IF NOT EXISTS idx_events_visitor ON events(visitor_id);
"""


def iso(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat()


class EventStore:
    def __init__(self, path: Path | str):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.init()

    @contextmanager
    def connect(self):
        conn = sqlite3.connect(self.path)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        finally:
            conn.close()

    def init(self) -> None:
        with self.connect() as conn:
            existing = conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='events'"
            ).fetchone()
            if existing:
                columns = {row["name"] for row in conn.execute("PRAGMA table_info(events)").fetchall()}
                required = {
                    "event_id",
                    "store_id",
                    "camera_id",
                    "visitor_id",
                    "event_type",
                    "timestamp",
                    "zone_id",
                    "dwell_ms",
                    "is_staff",
                    "confidence",
                    "metadata",
                }
                if not required.issubset(columns):
                    conn.execute("ALTER TABLE events RENAME TO events_legacy")
            conn.executescript(SCHEMA)

    def ingest(self, events: Iterable[StoreEvent]) -> int:
        rows = [
            (
                event.event_id,
                event.store_id,
                event.camera_id,
                event.visitor_id,
                event.event_type.value,
                iso(event.timestamp),
                event.zone_id,
                event.dwell_ms,
                1 if event.is_staff else 0,
                event.confidence,
                json.dumps(event.metadata, separators=(",", ":")),
            )
            for event in events
        ]
        if not rows:
            return 0
        with self.connect() as conn:
            before = conn.total_changes
            conn.executemany(
                """
                INSERT OR IGNORE INTO events
                (event_id, store_id, camera_id, visitor_id, event_type, timestamp, zone_id, dwell_ms, is_staff, confidence, metadata)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
            return conn.total_changes - before

    def ingest_detailed(self, events: Iterable[StoreEvent]) -> dict:
        items = list(events)
        rows = [
            (
                event.event_id,
                event.store_id,
                event.camera_id,
                event.visitor_id,
                event.event_type.value,
                iso(event.timestamp),
                event.zone_id,
                event.dwell_ms,
                1 if event.is_staff else 0,
                event.confidence,
                json.dumps(event.metadata, separators=(",", ":")),
            )
            for event in items
        ]
        if not rows:
            return {"received": 0, "inserted": 0, "duplicates": 0}
        with self.connect() as conn:
            before = conn.total_changes
            conn.executemany(
                """
                INSERT OR IGNORE INTO events
                (event_id, store_id, camera_id, visitor_id, event_type, timestamp, zone_id, dwell_ms, is_staff, confidence, metadata)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
            inserted = conn.total_changes - before
        return {"received": len(rows), "inserted": inserted, "duplicates": len(rows) - inserted}

    def list_events(
        self,
        store_id: str | None = None,
        since: datetime | None = None,
        limit: int = 200,
    ) -> list[dict]:
        clauses: list[str] = []
        params: list[object] = []
        if store_id:
            clauses.append("store_id = ?")
            params.append(store_id)
        if since:
            clauses.append("timestamp >= ?")
            params.append(iso(since))
        where = "WHERE " + " AND ".join(clauses) if clauses else ""
        with self.connect() as conn:
            rows = conn.execute(
                f"SELECT * FROM events {where} ORDER BY timestamp DESC LIMIT ?",
                [*params, limit],
            ).fetchall()
        return [row_to_dict(row) for row in rows]

    def last_event_timestamps(self) -> dict[str, str]:
        with self.connect() as conn:
            rows = conn.execute(
                """
                SELECT store_id, MAX(timestamp) AS last_timestamp
                FROM events
                GROUP BY store_id
                """
            ).fetchall()
        return {row["store_id"]: row["last_timestamp"] for row in rows}

    def query_events(
        self,
        store_id: str,
        from_ts: datetime | None = None,
        to_ts: datetime | None = None,
        include_staff: bool = False,
    ) -> list[dict]:
        clauses = ["store_id = ?"]
        params: list[object] = [store_id]
        if not include_staff:
            clauses.append("is_staff = 0")
        if from_ts:
            clauses.append("timestamp >= ?")
            params.append(iso(from_ts))
        if to_ts:
            clauses.append("timestamp <= ?")
            params.append(iso(to_ts))
        with self.connect() as conn:
            rows = conn.execute(
                f"SELECT * FROM events WHERE {' AND '.join(clauses)} ORDER BY timestamp ASC",
                params,
            ).fetchall()
        return [row_to_dict(row) for row in rows]


def row_to_dict(row: sqlite3.Row) -> dict:
    item = dict(row)
    item["is_staff"] = bool(item["is_staff"])
    item["metadata"] = json.loads(item["metadata"] or "{}")
    return item
