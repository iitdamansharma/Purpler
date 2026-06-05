from __future__ import annotations

import argparse
from pathlib import Path

from store_intel.config import BASE_DIR, DB_PATH, LAYOUT_PATH, POS_PATH
from store_intel.db import EventStore
from store_intel.detector import camera_events
from store_intel.layout import load_layout
from store_intel.pos import parse_pos
from store_intel.sample_adapter import read_events_jsonl


def ingest_all(
    db_path: Path = DB_PATH,
    base_dir: Path = BASE_DIR,
    layout_path: Path = LAYOUT_PATH,
    pos_path: Path = POS_PATH,
    sample_events_path: Path | None = None,
) -> int:
    store = EventStore(db_path)
    layout = load_layout(layout_path)
    events = camera_events(base_dir, layout)
    events.extend(parse_pos(pos_path))
    sample_path = sample_events_path or discover_sample_events(base_dir)
    if sample_path and sample_path.exists():
        events.extend(read_events_jsonl(sample_path))
    return store.ingest(events)


def read_jsonl(path: Path):
    return read_events_jsonl(path)


def discover_sample_events(base_dir: Path) -> Path | None:
    matches = sorted(base_dir.glob("sample_events*.jsonl"))
    return matches[0] if matches else None


def main() -> None:
    parser = argparse.ArgumentParser(description="Process CCTV and POS data into Store Intelligence events.")
    parser.add_argument("--db", type=Path, default=DB_PATH)
    parser.add_argument("--base-dir", type=Path, default=BASE_DIR)
    parser.add_argument("--layout", type=Path, default=LAYOUT_PATH)
    parser.add_argument("--pos", type=Path, default=POS_PATH)
    parser.add_argument("--sample-events", type=Path)
    args = parser.parse_args()
    count = ingest_all(args.db, args.base_dir, args.layout, args.pos, args.sample_events)
    print(f"ingested_events={count}")


if __name__ == "__main__":
    main()
