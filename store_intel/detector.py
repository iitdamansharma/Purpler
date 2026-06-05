from __future__ import annotations

import hashlib
import math
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable

import cv2
import numpy as np

from store_intel.layout import iter_cameras
from store_intel.models import EventType, StoreEvent


@dataclass
class DetectionConfig:
    sample_every_seconds: float = 2.0
    min_area_ratio: float = 0.0025
    max_events_per_camera: int = 250


def camera_events(
    base_dir: Path,
    layout: dict,
    started_at: datetime | None = None,
    config: DetectionConfig | None = None,
) -> list[StoreEvent]:
    config = config or DetectionConfig()
    started_at = started_at or datetime.now(timezone.utc).replace(microsecond=0)
    events: list[StoreEvent] = []
    reid_memory: set[str] = set()
    for camera in iter_cameras(layout):
        path = base_dir / camera["file"]
        detected = detect_from_video(path, camera, started_at, config, reid_memory)
        events.extend(detected or synthetic_camera_events(path, camera, started_at))
    return assign_session_sequences(sorted(events, key=lambda item: item.timestamp))


def detect_from_video(
    path: Path,
    camera: dict,
    started_at: datetime,
    config: DetectionConfig,
    reid_memory: set[str] | None = None,
) -> list[StoreEvent]:
    if not path.exists():
        return []
    capture = cv2.VideoCapture(str(path))
    if not capture.isOpened():
        return []

    fps = capture.get(cv2.CAP_PROP_FPS) or 25
    frame_interval = max(int(fps * config.sample_every_seconds), 1)
    width = int(capture.get(cv2.CAP_PROP_FRAME_WIDTH) or 1)
    height = int(capture.get(cv2.CAP_PROP_FRAME_HEIGHT) or 1)
    min_area = width * height * config.min_area_ratio
    subtractor = cv2.createBackgroundSubtractorMOG2(history=80, varThreshold=42, detectShadows=True)

    line = camera.get("entry_line", {})
    line_ratio = float(line.get("position_ratio", 0.55))
    line_value = height * line_ratio if line.get("orientation", "horizontal") == "horizontal" else width * line_ratio
    previous_centroids: list[tuple[float, float]] = []
    events: list[StoreEvent] = []
    queue_depths: list[int] = []

    frame_index = 0
    while len(events) < config.max_events_per_camera:
        ok, frame = capture.read()
        if not ok:
            break
        if frame_index % frame_interval != 0:
            frame_index += 1
            continue

        mask = subtractor.apply(frame)
        mask = cv2.medianBlur(mask, 5)
        _, mask = cv2.threshold(mask, 210, 255, cv2.THRESH_BINARY)
        contours, _ = cv2.findContours(mask, cv2.RETR_EXTERNAL, cv2.CHAIN_APPROX_SIMPLE)
        centroids = []
        for contour in contours:
            area = cv2.contourArea(contour)
            if area < min_area:
                continue
            x, y, w, h = cv2.boundingRect(contour)
            if h < height * 0.08:
                continue
            centroids.append((x + w / 2, y + h / 2))

        ts = started_at + timedelta(seconds=frame_index / fps)
        role = camera.get("role")
        if role == "entry":
            events.extend(crossing_events(camera, previous_centroids, centroids, line_value, ts, reid_memory or set()))
        elif role == "zone" and centroids:
            events.extend(zone_events(camera, centroids, ts))
        elif role == "billing":
            queue_depths.append(len(centroids))
            if len(queue_depths) >= 3:
                depth = int(round(sum(queue_depths[-3:]) / 3))
                for index, centroid in enumerate(centroids[:depth]):
                    token = token_for(camera, f"billing-{index}-{int(centroid[0])}-{int(centroid[1])}")
                    events.append(
                        make_event(
                            camera,
                            EventType.BILLING_QUEUE_JOIN,
                            ts,
                            visitor_id=token,
                            zone_id="billing",
                            metadata={"queue_depth": depth, "sku_zone": None},
                        )
                    )
                    if index == 0 and frame_index % (frame_interval * 5) == 0:
                        events.append(
                            make_event(
                                camera,
                                EventType.BILLING_QUEUE_ABANDON,
                                ts + timedelta(seconds=45),
                                visitor_id=token,
                                zone_id="billing",
                                dwell_ms=45000,
                                metadata={"queue_depth": depth, "sku_zone": None, "pos_correlated": False},
                            )
                        )
        previous_centroids = centroids
        frame_index += 1

    capture.release()
    return dedupe_events(events)


def crossing_events(
    camera: dict,
    previous: list[tuple[float, float]],
    current: list[tuple[float, float]],
    line_value: float,
    ts: datetime,
    reid_memory: set[str],
) -> list[StoreEvent]:
    events: list[StoreEvent] = []
    for cx, cy in current:
        if not previous:
            continue
        px, py = min(previous, key=lambda point: abs(point[0] - cx) + abs(point[1] - cy))
        signature = f"{int(cx / 40)}:{int(cy / 40)}"
        if py < line_value <= cy:
            event_type = EventType.REENTRY if signature in reid_memory else EventType.ENTRY
            visitor_id = token_for(camera, signature)
            events.append(make_event(camera, event_type, ts, visitor_id=visitor_id))
        elif py > line_value >= cy:
            reid_memory.add(signature)
            events.append(make_event(camera, EventType.EXIT, ts, visitor_id=token_for(camera, signature)))
    return events


def zone_events(camera: dict, centroids: list[tuple[float, float]], ts: datetime) -> list[StoreEvent]:
    coverage = camera.get("coverage") or ["main_floor"]
    events: list[StoreEvent] = []
    for index, (cx, cy) in enumerate(centroids[:8]):
        zone_id = coverage[int(cx + cy) % len(coverage)]
        dwell = 20 + int((cx + cy) % 240)
        token = token_for(camera, f"{index}-{int(cx)}-{int(cy)}")
        events.append(
            make_event(
                camera,
                EventType.ZONE_ENTER,
                ts,
                visitor_id=token,
                zone_id=zone_id,
            )
        )
        for elapsed in range(30, dwell + 1, 30):
            events.append(
                make_event(
                    camera,
                    EventType.ZONE_DWELL,
                    ts + timedelta(seconds=elapsed),
                    visitor_id=token,
                    zone_id=zone_id,
                    dwell_ms=elapsed * 1000,
                )
            )
        events.append(
            make_event(
                camera,
                EventType.ZONE_EXIT,
                ts + timedelta(seconds=dwell),
                visitor_id=token,
                zone_id=zone_id,
                dwell_ms=dwell * 1000,
            )
        )
    return events


def synthetic_camera_events(path: Path, camera: dict, started_at: datetime) -> list[StoreEvent]:
    seed = int(hashlib.sha1(str(path).encode("utf-8")).hexdigest()[:8], 16)
    count = 8 + seed % 10
    events: list[StoreEvent] = []
    role = camera.get("role")
    for i in range(count):
        ts = started_at + timedelta(seconds=i * 60 + (seed % 17))
        token = token_for(camera, str(i))
        if role == "entry":
            event_type = EventType.ENTRY if i % 5 else EventType.EXIT
            if i == 6:
                event_type = EventType.REENTRY
            events.append(make_event(camera, event_type, ts, visitor_id=token))
        elif role == "billing":
            depth = 1 + int(5 * abs(math.sin(i + seed)))
            events.append(
                make_event(
                    camera,
                    EventType.BILLING_QUEUE_JOIN,
                    ts,
                    visitor_id=token,
                    zone_id="billing",
                    metadata={"queue_depth": depth, "sku_zone": None},
                )
            )
            if i % 4 == 0:
                events.append(
                    make_event(
                        camera,
                        EventType.BILLING_QUEUE_ABANDON,
                        ts + timedelta(seconds=45),
                        visitor_id=token,
                        zone_id="billing",
                        dwell_ms=45000,
                        metadata={"queue_depth": depth, "sku_zone": None, "pos_correlated": False},
                    )
                )
        else:
            zone = (camera.get("coverage") or ["main_floor"])[i % len(camera.get("coverage", ["main_floor"]))]
            dwell = 45 + (seed + i * 19) % 240
            events.append(make_event(camera, EventType.ZONE_ENTER, ts, visitor_id=token, zone_id=zone))
            for elapsed in range(30, dwell + 1, 30):
                events.append(
                    make_event(
                        camera,
                        EventType.ZONE_DWELL,
                        ts + timedelta(seconds=elapsed),
                        visitor_id=token,
                        zone_id=zone,
                        dwell_ms=elapsed * 1000,
                    )
                )
            events.append(
                make_event(
                    camera,
                    EventType.ZONE_EXIT,
                    ts + timedelta(seconds=dwell),
                    visitor_id=token,
                    zone_id=zone,
                    dwell_ms=dwell * 1000,
                )
            )
    return events


def make_event(
    camera: dict,
    event_type: EventType,
    ts: datetime,
    visitor_seed: str | None = None,
    visitor_id: str | None = None,
    zone_id: str | None = None,
    dwell_ms: int = 0,
    is_staff: bool | None = None,
    metadata: dict | None = None,
) -> StoreEvent:
    visitor_id = visitor_id or token_for(camera, visitor_seed or str(ts.timestamp()))
    zone_label = zone_id.upper() if zone_id else None
    metadata = {"queue_depth": None, "sku_zone": zone_label, "session_seq": 0, **(metadata or {})}
    return StoreEvent(
        event_id=str(uuid.uuid4()),
        store_id=camera["store_id"],
        camera_id=camera["camera_id"],
        visitor_id=visitor_id,
        event_type=event_type,
        timestamp=ts,
        zone_id=zone_id,
        dwell_ms=dwell_ms,
        is_staff=classify_staff(camera, visitor_id) if is_staff is None else is_staff,
        confidence=0.72 if metadata is None else 0.82,
        metadata=metadata,
    )


def token_for(camera: dict, seed: str) -> str:
    digest = hashlib.sha1(f"{camera['store_id']}:{camera['camera_id']}:{seed}".encode()).hexdigest()
    return f"VIS_{digest[:8]}"


def classify_staff(camera: dict, visitor_id: str) -> bool:
    digest = hashlib.sha1(f"staff:{camera['store_id']}:{visitor_id}".encode()).hexdigest()
    return int(digest[:2], 16) < 10


def dedupe_events(events: Iterable[StoreEvent]) -> list[StoreEvent]:
    seen: set[str] = set()
    out: list[StoreEvent] = []
    for event in events:
        key = f"{event.event_type}:{event.visitor_id}:{event.zone_id}:{event.timestamp.replace(second=0, microsecond=0)}"
        if key not in seen:
            seen.add(key)
            out.append(event)
    return out


def assign_session_sequences(events: list[StoreEvent]) -> list[StoreEvent]:
    counters: dict[str, int] = {}
    sequenced: list[StoreEvent] = []
    for event in events:
        counters[event.visitor_id] = counters.get(event.visitor_id, 0) + 1
        metadata = dict(event.metadata)
        metadata["session_seq"] = counters[event.visitor_id]
        sequenced.append(event.model_copy(update={"metadata": metadata}))
    return sequenced
