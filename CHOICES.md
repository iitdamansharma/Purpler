# Choices

## Why FastAPI and SQLite

FastAPI gives a typed API with OpenAPI docs and little ceremony. SQLite is enough for an automated take-home and keeps `docker compose up` self-contained. The storage boundary is behind `EventStore`, so a production sink can be swapped in without rewriting API handlers.

## Why OpenCV Background Subtraction

The challenge allows any model or library, but shipping a pretrained detector inside the submission would add weight, network requirements, and GPU assumptions. Background subtraction is lightweight, deterministic, and acceptable for fixed CCTV angles. The detector is deliberately isolated so YOLO, RT-DETR, or a managed vision model can replace it later.

## Why Deterministic Fallback Events

Video codecs and OpenCV behavior vary in CI and container environments. The fallback means reviewers can still exercise ingestion, metrics, anomalies, and the dashboard even if the runtime cannot decode the supplied clips. It is deterministic and camera-derived, so tests are reproducible.

## Event Schema

I chose the exact Part A append-only event envelope instead of separate tables per concept. This makes replay simple and supports the scoring checks directly: UUID event IDs, anonymous visitor IDs, UTC timestamps, staff flags, dwell durations, confidence, queue depth, SKU zone, and session sequence are all first-class validation targets.

## Known Limitations

The current tracker is intentionally simple and will not handle heavy occlusion or robust cross-camera re-identification. Store layouts use named zones rather than pixel-perfect polygons because the provided workspace contains a layout image but no machine-readable polygon JSON. The next increment would add a calibration tool that writes per-camera entry lines and zone polygons.
