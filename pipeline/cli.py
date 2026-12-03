"""Command-line entry points, so each stage can be run by hand (Airflow calls the same functions).

    python -m pipeline.cli extract-land --hour 2026-12-02T10:00Z
    python -m pipeline.cli extract-land --hour 2026-12-02T00:00Z --hours 24
    python -m pipeline.cli show --hour 2026-12-02T10:00Z

Settings come from env vars (the Makefile sets local-dev values; compose sets them in Airflow).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import time
from datetime import datetime, timedelta

from pipeline.extract import CrmClient
from pipeline.land import land_batch, read_manifest
from pipeline.storage import S3Store
from pipeline.timeutil import floor_hour, parse_utc


def raw_store() -> S3Store:
    store = S3Store(os.getenv("RAW_BUCKET", "raw"))
    store.ensure_bucket()
    return store


def extract_and_land(hour: datetime, store: S3Store) -> dict:
    """One hour, end to end: fetch [hour, hour+1h) from the API, land it, return the manifest."""
    start, end = hour, hour + timedelta(hours=1)
    client = CrmClient(os.getenv("CRM_API_URL", "http://localhost:8000"))
    result = asyncio.run(client.fetch_range(start, end, window=timedelta(minutes=15)))
    stats = {
        "requests": result.stats.requests,
        "pages": result.stats.pages,
        "retries": result.stats.retries,
        "status_counts": {str(k): v for k, v in result.stats.status_counts.items()},
    }
    return land_batch(
        store, hour, result.records, window_start=start, window_end=end, extract_stats=stats
    )


def main() -> None:
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(name)s: %(message)s")
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    el = sub.add_parser("extract-land", help="extract hour(s) from the API and land them raw")
    el.add_argument("--hour", required=True, help="first logical hour, e.g. 2026-12-02T10:00Z")
    el.add_argument("--hours", type=int, default=1, help="how many consecutive hours")
    sh = sub.add_parser("show", help="print an hour's manifest")
    sh.add_argument("--hour", required=True)
    args = p.parse_args()

    store = raw_store()
    first = floor_hour(parse_utc(args.hour))
    if args.cmd == "show":
        print(json.dumps(read_manifest(store, first), indent=2))
        return
    for i in range(args.hours):
        hour = first + timedelta(hours=i)
        t0 = time.perf_counter()
        m = extract_and_land(hour, store)
        size = sum(f["bytes"] for f in m["files"])
        print(
            f"{hour:%Y-%m-%d %H}:00  {m['record_count']:>5} records  {size / 1024:6.1f} KiB  "
            f"{m['extract_stats']['requests']:>2} requests  {m['extract_stats']['retries']} retries"
            f"  {time.perf_counter() - t0:4.1f}s  run {m['run_id']}"
        )


if __name__ == "__main__":
    main()
