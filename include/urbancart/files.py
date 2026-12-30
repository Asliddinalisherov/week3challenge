from __future__ import annotations

import csv
import datetime as dt
import re
from pathlib import Path

_SALES_FILE_RE = re.compile(r"^([A-Za-z0-9-]+?)(?:_v([1-9]\d*))?\.csv$", re.IGNORECASE)


def list_sales_files(landing_dir, business_date: dt.date) -> dict[str, Path]:
    day_dir = Path(landing_dir) / "sales" / business_date.isoformat()
    if not day_dir.is_dir():
        return {}
    chosen: dict[str, tuple[int, Path]] = {}
    for entry in sorted(day_dir.iterdir(), key=lambda p: p.name.lower()):
        if not entry.is_file():
            continue
        match = _SALES_FILE_RE.match(entry.name)
        if not match:
            continue
        if entry.stat().st_size == 0:
            continue
        store_id = match.group(1).upper()
        version = int(match.group(2)) if match.group(2) else 1
        prev = chosen.get(store_id)
        if prev is None or version > prev[0]:
            chosen[store_id] = (version, entry)
    return {store_id: chosen[store_id][1] for store_id in sorted(chosen)}


def expected_stores(landing_dir, business_date: dt.date) -> list[str]:
    stores_path = Path(landing_dir) / "stores.csv"
    result: list[str] = []
    with open(stores_path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            opened_on = dt.date.fromisoformat(row["opened_on"].strip())
            closed_raw = (row.get("closed_on") or "").strip()
            closed_on = dt.date.fromisoformat(closed_raw) if closed_raw else None
            if opened_on <= business_date and (closed_on is None or business_date < closed_on):
                result.append(row["store_id"].strip().upper())
    return sorted(result)


def sales_ready(landing_dir, business_date: dt.date, min_share: float) -> bool:
    expected = set(expected_stores(landing_dir, business_date))
    if not expected:
        return True
    found = list_sales_files(landing_dir, business_date)
    arrived = len(expected & found.keys())
    return (arrived / len(expected)) >= min_share
