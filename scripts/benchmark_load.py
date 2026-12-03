"""Benchmark: hourly incremental loads vs full reloads, on the real stack and 2M-record dataset.

Uses its own database (warehouse_bench) and bucket (raw-bench), so it never touches the
main warehouse. It drives the mock CRM's clock so each hourly run sees the API as it was
5 minutes after that hour ended, like a real hourly schedule would. Resets the clock after.

    uv run python scripts/benchmark_load.py            # writes a docs/benchmarks.md section
"""

from __future__ import annotations

import os
import statistics
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import psycopg

from pipeline import warehouse as wh
from pipeline.extract import CrmClient
from pipeline.incremental import RunConfig, full_reload, run_hour
from pipeline.storage import S3Store

BASE = os.getenv("CRM_API_URL", "http://localhost:8000")
ADMIN_DSN = os.getenv("PG_ADMIN_DSN", "postgresql://postgres:postgres@localhost:5434/postgres")
BENCH_DSN = "postgresql://warehouse:warehouse@localhost:5434/warehouse_bench"
DOC = Path(__file__).resolve().parent.parent / "docs" / "benchmarks.md"
START_MARK, END_MARK = "<!-- load:start -->", "<!-- load:end -->"
HOURS = 48
RUN_DELAY = timedelta(minutes=5)  # each run happens 5 minutes after its hour ends


def set_clock(when: datetime) -> None:
    httpx.post(f"{BASE}/admin/clock", json={"now": when.isoformat()}).raise_for_status()


def fresh_setup() -> tuple[psycopg.Connection, S3Store]:
    with psycopg.connect(ADMIN_DSN, autocommit=True) as c:
        if not c.execute("SELECT 1 FROM pg_database WHERE datname='warehouse_bench'").fetchone():
            c.execute("CREATE DATABASE warehouse_bench OWNER warehouse")
    conn = wh.connect(BENCH_DSN)
    for schema in ("staging", "core", "ops"):
        conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    wh.apply_schema(conn)
    store = S3Store("raw-bench")
    store.ensure_bucket()
    store.delete(store.list(""))
    return conn, store


def snapshot(conn: psycopg.Connection) -> dict[str, datetime]:
    return dict(conn.execute("SELECT record_id, updated_at FROM core.customer_interactions"))


def main() -> None:
    meta = httpx.get(f"{BASE}/admin/state").json()["dataset"]
    anchor = datetime.fromisoformat(meta["anchor"]).replace(tzinfo=UTC)
    timeline_start = datetime.fromisoformat(meta["timeline_start"]).replace(tzinfo=UTC)
    start, end = anchor - timedelta(hours=HOURS), anchor
    conn, store = fresh_setup()
    client = CrmClient(BASE)
    httpx.post(f"{BASE}/admin/config", json={"fail_rate": 0, "rate_limit_rps": 0})
    try:
        # 1. hourly incremental runs
        secs, totals = [], {"extracted": 0, "inserted": 0, "updated": 0, "unchanged": 0}
        for h in range(HOURS):
            hour = start + timedelta(hours=h)
            set_clock(hour + timedelta(hours=1) + RUN_DELAY)
            t0 = time.perf_counter()
            s = run_hour(hour, store=store, conn=conn, client=client)
            secs.append(time.perf_counter() - t0)
            totals["extracted"] += s.extracted
            totals["inserted"] += s.counts.inserted
            totals["updated"] += s.counts.updated
            totals["unchanged"] += s.counts.unchanged
        incremental = snapshot(conn)
        print(f"incremental: {HOURS} runs, median {statistics.median(secs):.2f}s, {totals}")

        # 2. full reload of the same span, seeing the API at the same moment as the last run
        t0 = time.perf_counter()
        same = full_reload(conn, client, since=start - RunConfig().lookback, until=end)
        same_secs = time.perf_counter() - t0
        rebuilt = snapshot(conn)
        missing = set(rebuilt) - set(incremental)
        extra = set(incremental) - set(rebuilt)
        differ = {k for k in set(rebuilt) & set(incremental) if rebuilt[k] != incremental[k]}
        print(
            f"full reload same span: {same} in {same_secs:.1f}s; "
            f"missing {len(missing)}, extra {len(extra)}, different {len(differ)}"
        )

        # 3. full reload of the whole history up to the same point
        t0 = time.perf_counter()
        whole = full_reload(conn, client, since=timeline_start, until=end)
        whole_secs = time.perf_counter() - t0
        print(f"full reload whole history: {whole} in {whole_secs:.1f}s")
    finally:
        httpx.post(f"{BASE}/admin/clock", json={"mode": "wall"})
        httpx.post(f"{BASE}/admin/reset")

    write_doc(start, end, secs, totals, same, same_secs, missing, extra, differ, whole, whole_secs)


def write_doc(  # noqa: PLR0913 - a reporting helper; plain arguments keep it readable
    start: datetime,
    end: datetime,
    secs: list[float],
    totals: dict[str, int],
    same: dict,
    same_secs: float,
    missing: set[str],
    extra: set[str],
    differ: set[str],
    whole: dict,
    whole_secs: float,
) -> None:
    per_run_rows = totals["extracted"] / len(secs)
    lines = [
        START_MARK,
        "## Incremental vs full reload (Phase 4)",
        "",
        f"Measured {datetime.now(UTC):%Y-%m-%d} with `make benchmark-load`: the full "
        "stack (mock API → S3 → contract → Postgres MERGE), random API failures off. Each hourly "
        "run sees the API as it was 5 minutes after its hour ended.",
        "",
        "| what | rows read from API | rows in target | seconds |",
        "|---|---:|---:|---:|",
        f"| one hourly incremental run (median of {len(secs)}) | {per_run_rows:,.0f} (avg) | – | "
        f"{statistics.median(secs):.2f} (p95 {sorted(secs)[int(0.95 * len(secs))]:.2f}) |",
        f"| all {len(secs)} hourly runs ({start:%Y-%m-%d %H:%M} → {end:%Y-%m-%d %H:%M} UTC) | "
        f"{totals['extracted']:,} | {totals['inserted']:,} | {sum(secs):.1f} |",
        f"| full reload, same {len(secs)} hours | {same['extracted']:,} | "
        f"{same['target_rows']:,} | {same_secs:.1f} |",
        f"| full reload, whole history (30 days) | {whole['extracted']:,} | "
        f"{whole['target_rows']:,} | {whole_secs:.1f} |",
        "",
        f"Across the {len(secs)} incremental runs the MERGE inserted {totals['inserted']:,}, "
        f"updated {totals['updated']:,} and left {totals['unchanged']:,} unchanged (rows re-read "
        "by the 15-minute lookback that the target already had).",
        "",
        f"Incremental result vs the full reload of the same span: {len(missing)} records only in "
        f"the full reload, {len(extra)} only in the incremental table, {len(differ)} with a "
        "different version. Records only in the incremental table are the ones whose newer version "
        "was stamped in the 5 minutes between the cut-off and the run: at that moment the API no "
        "longer shows their old version and the new one is outside the window, so a one-off "
        "rebuild can't see them at all, while the incremental table keeps the old version until "
        "the next hourly run picks up the new one.",
        END_MARK,
    ]
    section = "\n".join(lines)
    text = DOC.read_text()
    if START_MARK in text:
        text = (
            text[: text.index(START_MARK)] + section + text[text.index(END_MARK) + len(END_MARK) :]
        )
    else:
        text = text.rstrip() + "\n\n" + section + "\n"
    DOC.write_text(text)
    print(f"wrote {DOC}")


if __name__ == "__main__":
    main()
