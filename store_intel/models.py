from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class EventType(StrEnum):
    ENTRY = "ENTRY"
    EXIT = "EXIT"
    ZONE_ENTER = "ZONE_ENTER"
    ZONE_EXIT = "ZONE_EXIT"
    ZONE_DWELL = "ZONE_DWELL"
    BILLING_QUEUE_JOIN = "BILLING_QUEUE_JOIN"
    BILLING_QUEUE_ABANDON = "BILLING_QUEUE_ABANDON"
    REENTRY = "REENTRY"
    POS_TRANSACTION = "POS_TRANSACTION"


class StoreEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(pattern=r"^[0-9a-fA-F-]{36}$")
    store_id: str
    camera_id: str
    visitor_id: str
    event_type: EventType
    timestamp: datetime
    zone_id: str | None = None
    dwell_ms: int = Field(default=0, ge=0)
    is_staff: bool = False
    confidence: float = Field(default=1.0, ge=0.0, le=1.0)
    metadata: dict[str, Any] = Field(default_factory=dict)


class MetricsResponse(BaseModel):
    store_id: str
    from_ts: datetime | None = None
    to_ts: datetime | None = None
    visitors_in: int
    visitors_out: int
    current_occupancy: int
    transactions: int
    revenue: float
    conversion_rate: float
    avg_order_value: float
    avg_dwell_seconds: float
    queue_depth: int


class Anomaly(BaseModel):
    kind: str
    severity: str
    store_id: str
    timestamp: datetime
    message: str
    value: float
    threshold: float
    suggested_action: str
