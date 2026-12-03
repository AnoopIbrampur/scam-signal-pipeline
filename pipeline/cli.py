"""Command-line entry points, so each stage can be run by hand (Airflow calls the same functions).

    python -m pipeline.cli extract-land --hour 2026-12-02T10:00Z
    python -m pipeline.cli extract-land --hour 2026-12-02T00:00Z --hours 24
    python -m pipeline.cli show --hour 2026-12-02T10:00Z
    python -m pipeline.cli load --hour 2026-12-02T00:00Z --hours 24   # incremental runs
    python -m pipeline.cli reprocess --hour 2026-12-02T10:00Z         # redo from S3 only
    python -m pipeline.cli full-reload --since 2026-12-01T00:00Z --until 2026-12-03T00:00Z
    python -m pipeline.cli state                                      # watermark + recent runs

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

from pipeline import warehouse as wh
from pipeline.incremental import full_reload, run_hour
from pipeline.land import land_batch, read_manifest
from pipeline.storage import S3Store
from pipeline.tasks import crm_client
from pipeline.timeutil import floor_hour, parse_utc


def raw_store() -> S3Store:
    store = S3Store(os.getenv("RAW_BUCKET", "raw"))
    store.ensure_bucket()
    return store


def extract_and_land(hour: datetime, store: S3Store) -> dict:
    """One hour, end to end: fetch [hour, hour+1h) from the API, land it, return the manifest."""
    start, end = hour, hour + timedelta(hours=1)
    client = crm_client()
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


def print_state(conn: wh.psycopg.Connection) -> None:
    print(f"watermark: {wh.get_watermark(conn)}")
    rows = conn.execute(
        "SELECT run_id, mode, status, rows_extracted, rows_valid, rows_quarantined, "
        "rows_inserted, rows_updated, rows_unchanged, watermark_after, "
        "EXTRACT(EPOCH FROM finished_at - started_at), left(error, 80) "
        "FROM ops.load_runs ORDER BY started_at DESC LIMIT 10"
    ).fetchall()
    print(
        f"{'run':<28} {'mode':<11} {'status':<7} {'extr':>6} {'valid':>6} {'quar':>5} "
        f"{'ins':>6} {'upd':>5} {'same':>5}  secs  watermark after / error"
    )
    for r in rows:
        secs = f"{r[10]:5.1f}" if r[10] is not None else "    -"
        tail = r[11] or (r[9].strftime("%Y-%m-%d %H:%M:%S") if r[9] else "")
        nums = " ".join(
            f"{(v if v is not None else '-'):>{w}}"
            for v, w in zip(r[3:9], (6, 6, 5, 6, 5, 5), strict=True)
        )
        print(f"{r[0]:<28} {r[1]:<11} {r[2]:<7} {nums} {secs}  {tail}")


def main() -> None:
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(name)s: %(message)s")
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    el = sub.add_parser("extract-land", help="extract hour(s) from the API and land them raw")
    el.add_argument("--hour", required=True, help="first logical hour, e.g. 2026-12-02T10:00Z")
    el.add_argument("--hours", type=int, default=1, help="how many consecutive hours")
    sh = sub.add_parser("show", help="print an hour's manifest")
    sh.add_argument("--hour", required=True)
    ld = sub.add_parser("load", help="incremental run(s): extract, land, validate, merge")
    ld.add_argument("--hour", required=True)
    ld.add_argument("--hours", type=int, default=1)
    rp = sub.add_parser("reprocess", help="re-validate and re-merge an hour from S3 only")
    rp.add_argument("--hour", required=True)
    fr = sub.add_parser("full-reload", help="rebuild the target from the API (comparison)")
    fr.add_argument("--since", required=True)
    fr.add_argument("--until", required=True)
    sub.add_parser("state", help="show the watermark and recent runs")
    sub.add_parser(
        "init-watermark", help="after a full reload: set the watermark to core's newest row"
    )
    args = p.parse_args()

    if args.cmd in ("load", "reprocess", "full-reload", "state", "init-watermark"):
        conn = wh.connect()
        wh.apply_schema(conn)
        if args.cmd == "init-watermark":
            newest = conn.execute("SELECT MAX(updated_at) FROM core.customer_interactions")
            value = newest.fetchone()[0]
            if value is None:
                print("core is empty: nothing to hand off; the first run starts at its own hour")
            else:
                print(f"watermark: {wh.advance_watermark(conn, value, 'init-watermark')}")
        elif args.cmd == "state":
            print_state(conn)
        elif args.cmd == "full-reload":
            t0 = time.perf_counter()
            out = full_reload(conn, crm_client(), parse_utc(args.since), parse_utc(args.until))
            print(f"full reload: {out} in {time.perf_counter() - t0:.1f}s")
        else:
            store, first = raw_store(), floor_hour(parse_utc(args.hour))
            n = args.hours if args.cmd == "load" else 1
            for i in range(n):
                t0 = time.perf_counter()
                s = run_hour(
                    first + timedelta(hours=i),
                    store=store,
                    conn=conn,
                    client=crm_client(),
                    reprocess=args.cmd == "reprocess",
                )
                c = s.counts
                print(
                    f"{s.hour:%Y-%m-%d %H}:00 {s.mode:<11} extracted {s.extracted:>6}  "
                    f"quarantined {s.quarantined}  inserted {c.inserted:>6}  "
                    f"updated {c.updated:>4}  unchanged {c.unchanged:>4}  "
                    f"watermark {s.watermark_after:%Y-%m-%d %H:%M:%S}  "
                    f"{time.perf_counter() - t0:4.1f}s"
                )
        return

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
