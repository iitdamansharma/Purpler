# Design

## Architecture

The system is split into four stages:

1. Detection layer: `store_intel.detector` opens raw CCTV clips with OpenCV, samples frames, uses background subtraction to find moving person-sized blobs, emits entry, exit, zone enter, zone exit, 30-second dwell ticks, billing queue joins, billing queue abandons, and reentry events. If a clip cannot be opened in the runtime environment, the detector emits deterministic synthetic events from the same camera metadata so the rest of the pipeline remains testable.
2. Event stream: events are Pydantic objects that match the Part A schema: `event_id`, `store_id`, `camera_id`, `visitor_id`, `event_type`, `timestamp`, `zone_id`, `dwell_ms`, `is_staff`, `confidence`, and `metadata`. In this take-home implementation the stream sink is SQLite; the API also accepts event batches at `POST /ingest/events`, so replacing SQLite ingestion with Kafka, Kinesis, or Pub/Sub is localized.
3. Intelligence API: FastAPI exposes health, ingest, event listing, metrics, funnel, heatmap, anomalies, stores, and SSE endpoints. Metrics are computed from event facts, not cached counters, which makes replay and backfill straightforward.
4. Dashboard: the root route serves a compact web dashboard that subscribes to `/stream/ST1008` and updates live as events are ingested.

## Data Model

Events are append-only. The API derives:

- Footfall from `ENTRY`, `REENTRY`, and `EXIT`, excluding events flagged as staff.
- Occupancy from entries minus exits.
- Dwell time from `ZONE_DWELL` and `ZONE_EXIT` `dwell_ms`.
- Queue depth from the latest `BILLING_QUEUE_JOIN.metadata.queue_depth`.
- Revenue and conversion from `POS_TRANSACTION.metadata.amount` joined by `store_id` and time window.

Visitor IDs are anonymous per-session tokens generated from camera/store/track seeds. They are not customer identities. A lightweight staff classifier marks a small deterministic slice of tracks as `is_staff=true`; production would replace that with uniform/re-ID rules or a reviewed staff allowlist.

## Production Notes

For production, I would replace the SQLite sink with an event log, run detection workers independently from the API, and store derived aggregates in a low-latency OLAP store. The event schema can stay the contract between those services. Camera calibration should be persisted per store so line-crossing and zone polygons are human-reviewable.

## Part B API Semantics

`POST /events/ingest` accepts up to 500 raw event dictionaries and validates them one by one. Valid rows are stored with `INSERT OR IGNORE`, making repeated payloads idempotent by `event_id`. Invalid rows are returned in a structured `errors` array with their input index, while valid rows still commit.

`GET /stores/{id}/metrics` computes today's unique visitors, conversion, average dwell by zone, latest queue depth, and queue abandonment rate. Staff events are excluded at query time.

`GET /stores/{id}/funnel` uses visitor sessions, not raw event counts. `REENTRY` with the same `visitor_id` does not double-count the entry step.

`GET /stores/{id}/heatmap` returns per-zone visit frequency, average dwell, and a 0-100 normalized score. It marks `data_confidence` as `LOW` when fewer than 20 sessions are present in the window.

`GET /stores/{id}/anomalies` evaluates active queue spikes, conversion drops versus the seven-day baseline before the active window, and dead zones with no visits for 30 minutes. Each anomaly includes `severity` and `suggested_action`.

`GET /health` is intended for operators: it reports the last event timestamp per store and emits `STALE_FEED` when lag exceeds 10 minutes.

## Part C Operations

Every HTTP request emits a JSON log with `trace_id`, `store_id`, `endpoint`, `latency_ms`, `event_count`, and `status_code`. SQLite errors are converted to HTTP 503 responses with a structured body and no raw stack trace. The test suite covers idempotency, partial ingest, malformed payloads, all-staff data, zero-purchase stores, reentry funnel behavior, heatmap confidence, stale feeds, and database unavailability.
