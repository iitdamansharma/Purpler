from __future__ import annotations

import json
from pathlib import Path
from typing import Any


def load_layout(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {"stores": []}
    with path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def iter_cameras(layout: dict[str, Any]):
    for store in layout.get("stores", []):
        for camera in store.get("cameras", []):
            merged = dict(camera)
            merged["store_id"] = store["store_id"]
            yield merged


def store_ids(layout: dict[str, Any]) -> list[str]:
    return [store["store_id"] for store in layout.get("stores", [])]
