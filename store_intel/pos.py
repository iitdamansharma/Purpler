from __future__ import annotations

import csv
import hashlib
import uuid
from datetime import datetime
from pathlib import Path

from store_intel.models import EventType, StoreEvent


def parse_pos(path: Path) -> list[StoreEvent]:
    if not path.exists():
        return []

    events: list[StoreEvent] = []
    with path.open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            ts = datetime.strptime(
                f"{row['order_date']} {row['order_time']}",
                "%d-%m-%Y %H:%M:%S",
            )
            raw_id = row.get("order_id") or hashlib.sha1(str(row).encode()).hexdigest()
            events.append(
                StoreEvent(
                    event_id=str(uuid.uuid5(uuid.NAMESPACE_URL, f"pos:{raw_id}:{row['store_id']}")),
                    event_type=EventType.POS_TRANSACTION,
                    store_id=row["store_id"],
                    camera_id="POS",
                    visitor_id="POS_ANON",
                    zone_id="billing",
                    timestamp=ts,
                    dwell_ms=0,
                    is_staff=False,
                    confidence=1.0,
                    metadata={
                        "order_id": raw_id,
                        "amount": float(row.get("total_amount") or 0),
                        "product_id": row.get("product_id"),
                        "brand_name": row.get("brand_name"),
                    },
                )
            )
    return events
