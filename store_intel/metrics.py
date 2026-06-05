from __future__ import annotations

from collections import defaultdict
from datetime import datetime, time, timedelta, timezone

from store_intel.db import EventStore, iso
from store_intel.layout import load_layout
from store_intel.models import Anomaly, MetricsResponse


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def today_window(now: datetime | None = None) -> tuple[datetime, datetime]:
    current = now or utc_now()
    start = datetime.combine(current.date(), time.min, tzinfo=timezone.utc)
    return start, current


def compute_metrics(
    store: EventStore,
    store_id: str,
    from_ts: datetime | None = None,
    to_ts: datetime | None = None,
) -> MetricsResponse:
    if from_ts is None and to_ts is None:
        from_ts, to_ts = today_window()

    clauses = ["store_id = ?", "is_staff = 0"]
    params: list[object] = [store_id]
    if from_ts:
        clauses.append("timestamp >= ?")
        params.append(iso(from_ts))
    if to_ts:
        clauses.append("timestamp <= ?")
        params.append(iso(to_ts))
    where = " AND ".join(clauses)

    with store.connect() as conn:
        counts = conn.execute(
            f"""
            SELECT event_type, COUNT(DISTINCT visitor_id) AS n
            FROM events
            WHERE {where}
            GROUP BY event_type
            """,
            params,
        ).fetchall()
        revenue = conn.execute(
            f"""
            SELECT
                COUNT(*) AS transactions,
                COALESCE(SUM(CAST(json_extract(metadata, '$.amount') AS REAL)), 0) AS revenue
            FROM events
            WHERE {where} AND event_type = 'POS_TRANSACTION'
            """,
            params,
        ).fetchone()
        dwell = conn.execute(
            f"""
            SELECT COALESCE(AVG(dwell_ms / 1000.0), 0) AS avg_dwell
            FROM events
            WHERE {where} AND event_type IN ('ZONE_DWELL', 'ZONE_EXIT')
            """,
            params,
        ).fetchone()
        queue = conn.execute(
            f"""
            SELECT COALESCE(CAST(json_extract(metadata, '$.queue_depth') AS INTEGER), 0) AS depth
            FROM events
            WHERE {where} AND event_type = 'BILLING_QUEUE_JOIN'
            ORDER BY timestamp DESC
            LIMIT 1
            """,
            params,
        ).fetchone()

    by_type = {row["event_type"]: row["n"] for row in counts}
    visitors_in = len(entry_sessions(store, store_id, from_ts, to_ts))
    visitors_out = by_type.get("EXIT", 0)
    transactions = int(revenue["transactions"])
    total_revenue = float(revenue["revenue"])

    return MetricsResponse(
        store_id=store_id,
        from_ts=from_ts,
        to_ts=to_ts,
        visitors_in=visitors_in,
        visitors_out=visitors_out,
        current_occupancy=max(visitors_in - visitors_out, 0),
        transactions=transactions,
        revenue=round(total_revenue, 2),
        conversion_rate=round(transactions / visitors_in, 4) if visitors_in else 0.0,
        avg_order_value=round(total_revenue / transactions, 2) if transactions else 0.0,
        avg_dwell_seconds=round(float(dwell["avg_dwell"] or 0), 2),
        queue_depth=int(queue["depth"] if queue else 0),
    )


def store_metrics_today(
    store: EventStore,
    store_id: str,
    from_ts: datetime | None = None,
    to_ts: datetime | None = None,
) -> dict:
    if from_ts is None and to_ts is None:
        start, end = today_window()
    else:
        start = from_ts
        end = to_ts or utc_now()
    events = store.query_events(store_id, start, end)
    visitors = entry_sessions_from_events(events)
    purchases = [item for item in events if item["event_type"] == "POS_TRANSACTION"]
    queue_joins = [item for item in events if item["event_type"] == "BILLING_QUEUE_JOIN"]
    abandons = [item for item in events if item["event_type"] == "BILLING_QUEUE_ABANDON"]

    dwell_by_zone: dict[str, list[int]] = defaultdict(list)
    for item in events:
        if item["event_type"] in {"ZONE_DWELL", "ZONE_EXIT"} and item["zone_id"]:
            dwell_by_zone[item["zone_id"]].append(int(item["dwell_ms"]))

    avg_dwell_per_zone = {
        zone_id: round(sum(values) / len(values), 2)
        for zone_id, values in sorted(dwell_by_zone.items())
        if values
    }
    queue_depth = latest_queue_depth(events)
    purchase_count = len(purchases)

    return {
        "store_id": store_id,
        "window": {"from": start.isoformat() if start else None, "to": end.isoformat() if end else None},
        "unique_visitors": len(visitors),
        "conversion_rate": round(purchase_count / len(visitors), 4) if visitors else 0.0,
        "avg_dwell_ms_per_zone": avg_dwell_per_zone,
        "queue_depth": queue_depth,
        "abandonment_rate": round(len(abandons) / len(queue_joins), 4) if queue_joins else 0.0,
        "transactions": purchase_count,
    }


def funnel(store: EventStore, store_id: str, from_ts: datetime | None = None, to_ts: datetime | None = None) -> dict:
    if from_ts is None and to_ts is None:
        from_ts, to_ts = today_window()
    events = store.query_events(store_id, from_ts, to_ts)
    entry = entry_sessions_from_events(events)
    zone = visitor_set(events, {"ZONE_ENTER", "ZONE_DWELL", "ZONE_EXIT"})
    billing = visitor_set(events, {"BILLING_QUEUE_JOIN"})
    purchase = purchase_sessions(events, billing, len(entry))

    steps = [
        ("Entry", len(entry)),
        ("Zone Visit", len(entry & zone)),
        ("Billing Queue", len(entry & billing)),
        ("Purchase", purchase),
    ]
    output = []
    previous = None
    for name, count in steps:
        dropoff = 0.0 if previous in (None, 0) else round((previous - count) / previous, 4)
        output.append({"step": name, "count": count, "dropoff_pct": dropoff})
        previous = count

    return {
        "store_id": store_id,
        "window": {"from": from_ts.isoformat() if from_ts else None, "to": to_ts.isoformat() if to_ts else None},
        "unit": "session",
        "steps": output,
    }


def heatmap(store: EventStore, store_id: str, from_ts: datetime | None = None, to_ts: datetime | None = None) -> dict:
    if from_ts is None and to_ts is None:
        from_ts, to_ts = today_window()
    events = store.query_events(store_id, from_ts, to_ts)
    sessions = entry_sessions_from_events(events)

    visits_by_zone: dict[str, set[str]] = defaultdict(set)
    dwell_by_zone: dict[str, list[int]] = defaultdict(list)
    for item in events:
        zone_id = item["zone_id"]
        if not zone_id:
            continue
        if item["event_type"] in {"ZONE_ENTER", "ZONE_DWELL", "ZONE_EXIT", "BILLING_QUEUE_JOIN"}:
            visits_by_zone[zone_id].add(item["visitor_id"])
        if item["event_type"] in {"ZONE_DWELL", "ZONE_EXIT"}:
            dwell_by_zone[zone_id].append(int(item["dwell_ms"]))

    max_visits = max((len(value) for value in visits_by_zone.values()), default=0)
    zones = []
    for zone_id in sorted(set(visits_by_zone) | set(dwell_by_zone)):
        visit_count = len(visits_by_zone.get(zone_id, set()))
        dwell_values = dwell_by_zone.get(zone_id, [])
        zones.append(
            {
                "zone_id": zone_id,
                "visit_frequency": visit_count,
                "avg_dwell_ms": round(sum(dwell_values) / len(dwell_values), 2) if dwell_values else 0.0,
                "normalised": round((visit_count / max_visits) * 100, 2) if max_visits else 0.0,
            }
        )
    return {
        "store_id": store_id,
        "window": {"from": from_ts.isoformat() if from_ts else None, "to": to_ts.isoformat() if to_ts else None},
        "data_confidence": "LOW" if len(sessions) < 20 else "HIGH",
        "zones": zones,
    }


def detect_anomalies(
    store: EventStore,
    store_id: str,
    layout: dict | None = None,
    now: datetime | None = None,
) -> list[Anomaly]:
    current = now or utc_now()
    current_start = current - timedelta(minutes=30)
    week_start = current - timedelta(days=7)
    current_events = store.query_events(store_id, current_start, current)
    week_events = store.query_events(store_id, week_start, current_start)
    today = store_metrics_today(store, store_id)
    anomalies: list[Anomaly] = []

    queue_depth = latest_queue_depth(current_events)
    historical_depths = [
        int(item["metadata"].get("queue_depth") or 0)
        for item in week_events
        if item["event_type"] == "BILLING_QUEUE_JOIN"
    ]
    queue_baseline = sum(historical_depths) / len(historical_depths) if historical_depths else 0
    queue_threshold = max(8, queue_baseline * 2)
    if queue_depth > queue_threshold:
        anomalies.append(
            Anomaly(
                kind="QUEUE_SPIKE",
                severity="CRITICAL" if queue_depth >= 12 else "WARN",
                store_id=store_id,
                timestamp=current,
                message="Billing queue is materially above the recent baseline.",
                value=queue_depth,
                threshold=queue_threshold,
                suggested_action="Open another billing counter or move floor staff to checkout.",
            )
        )

    today_conversion = float(today["conversion_rate"])
    week_entry = entry_sessions_from_events(week_events)
    week_purchases = len([item for item in week_events if item["event_type"] == "POS_TRANSACTION"])
    week_conversion = week_purchases / len(week_entry) if week_entry else 0.0
    if week_conversion > 0 and today_conversion < week_conversion * 0.6:
        anomalies.append(
            Anomaly(
                kind="CONVERSION_DROP",
                severity="WARN",
                store_id=store_id,
                timestamp=current,
                message="Today's conversion is below the seven-day baseline.",
                value=today_conversion,
                threshold=round(week_conversion * 0.6, 4),
                suggested_action="Check product availability, offer quality, and staff coverage near high-intent zones.",
            )
        )

    for zone_id in configured_zones(layout or {}, store_id):
        has_recent_visit = any(
            item["zone_id"] == zone_id
            and item["event_type"] in {"ZONE_ENTER", "ZONE_DWELL", "ZONE_EXIT", "BILLING_QUEUE_JOIN"}
            for item in current_events
        )
        if not has_recent_visit:
            anomalies.append(
                Anomaly(
                    kind="DEAD_ZONE",
                    severity="INFO",
                    store_id=store_id,
                    timestamp=current,
                    message=f"No customer visits detected in zone {zone_id} for 30 minutes.",
                    value=0,
                    threshold=1,
                    suggested_action="Verify camera coverage and consider rotating staff or offers into this zone.",
                )
            )

    return anomalies


def entry_sessions(store: EventStore, store_id: str, from_ts: datetime | None, to_ts: datetime | None) -> set[str]:
    return entry_sessions_from_events(store.query_events(store_id, from_ts, to_ts))


def entry_sessions_from_events(events: list[dict]) -> set[str]:
    return visitor_set(events, {"ENTRY", "REENTRY"})


def visitor_set(events: list[dict], event_types: set[str]) -> set[str]:
    return {
        item["visitor_id"]
        for item in events
        if item["event_type"] in event_types and item["visitor_id"] != "POS_ANON"
    }


def purchase_sessions(events: list[dict], billing_sessions: set[str], entry_count: int) -> int:
    concrete = visitor_set(events, {"POS_TRANSACTION"})
    if concrete:
        return len(concrete)
    transactions = len([item for item in events if item["event_type"] == "POS_TRANSACTION"])
    return min(transactions, len(billing_sessions) or entry_count)


def latest_queue_depth(events: list[dict]) -> int:
    for item in reversed(events):
        if item["event_type"] == "BILLING_QUEUE_JOIN":
            return int(item["metadata"].get("queue_depth") or 0)
    return 0


def configured_zones(layout: dict, store_id: str) -> list[str]:
    for store in layout.get("stores", []):
        if store.get("store_id") == store_id:
            return [zone["zone_id"] for zone in store.get("zones", [])]
    return []


def load_layout_for_anomalies(path) -> dict:
    return load_layout(path)
