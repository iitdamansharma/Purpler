from __future__ import annotations

import os
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parent.parent
DB_PATH = Path(os.getenv("STORE_INTEL_DB", BASE_DIR / "store_intel.db"))
LAYOUT_PATH = Path(os.getenv("STORE_LAYOUT_PATH", BASE_DIR / "data" / "store_layout.json"))
POS_PATH = Path(os.getenv("POS_PATH", BASE_DIR / "POS - sample transactionsb1e826f.csv"))

