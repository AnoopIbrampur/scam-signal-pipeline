"""The pipeline as task-sized steps: one function per Airflow task, no Airflow imports.

    extract            API -> part files in the hour's S3 partition (not yet visible)
    land_raw           write the manifest: the hour's partition now IS this batch
    validate           contract check; rejects -> quarantine partition; >5% fails the run
    load_staging       committed raw batch -> staging table (tagged with the run's id)
    merge              staging -> core with MERGE, refusing staging rows of another run
    advance_watermark  only after the MERGE committed, only to what was actually loaded

The DAG (dags/crm_customers_hourly.py) wraps each of these in a task; `incremental.run_hour`
calls them in a row, so the CLI, the tests and Airflow all run exactly the same code.

Each step reads its input from durable storage (S3 or the warehouse), never from the
previous step's memory. Only small facts travel between tasks (counts, timestamps, file
names), which is what makes any single task safe to retry or clear on its own.
"""

from __future__ import annotations

import asyncio
import hashlib
import os
from datetime import datetime, timedelta

import psycopg

from pipeline import quality
from pipeline import warehouse as wh
from pipeline.contract import check_quarantine_rate, validate_records
from pipeline.extract import CrmClient, buggy_swallow_errors
from pipeline.land import (
    SUMMARY_KEYS,
    NoBatchError,
    commit_manifest,
    read_batch,
    read_manifest,
    summarise,
    write_parts,
)
from pipeline.logs import get_logger
from pipeline.storage import ObjectStore
from pipeline.timeutil import floor_hour, parse_utc

log = get_logger(__name__)
QUARANTINE = "quarantine/crm/customers"


class StagingOwnershipError(RuntimeError):
    """The staging table holds another run's rows: merging them would be the wrong data."""


def load_run_id(hour: datetime, dag_run_id: str) -> str:
    """One id per (hour, DAG run), the same on every retry of every task in that run.

    The failure callback uses this too, so it marks the right ops.load_runs row as failed.
    """
    digest = hashlib.sha1(dag_run_id.encode()).hexdigest()[:8]
    return f"{floor_hour(hour):%Y%m%dT%H%M}Z-{digest}"


def crm_client() -> CrmClient:
    return CrmClient(
        os.getenv("CRM_API_URL", "http://localhost:8000"),
        max_attempts=int(os.getenv("CRM_MAX_ATTEMPTS", "6")),
    )


# ---------------------------------------------------------------- extract + land


def extraction_window(
    watermark: datetime | None, hour: datetime, lookback: timedelta
) -> tuple[datetime, datetime]:
    """[start, end) to ask the API for.

    start = min(watermark, start of the hour) - lookback
    end   = end of the logical hour

    Normal hourly run: the watermark is just before the hour, so it starts there.
    After an outage: the watermark is hours behind, so the run catches up everything missed.
    Backfill of an old hour (watermark already past it): the hour's own window. Without the
    min(), the window would be empty and the run would load nothing and still go green,
    which is exactly the silent failure this project reproduces.
    The lookback re-reads a few minutes we already have, to pick up late-written records.
    """
    hour = floor_hour(hour)
    start = min(watermark or hour, hour) - lookback
    return start, hour + timedelta(hours=1)


def extract(
    store: ObjectStore,
    client: CrmClient,
    conn: psycopg.Connection,
    hour: datetime,
    run_id: str,
    attempt: str,
    lookback: timedelta,
) -> dict:
    """Fetch the hour's window and write it as part files. Returns a pending batch (no records).

    If the hour already has a committed batch (a re-run: Airflow "clear", a retry after
    land_raw), re-fetch the SAME window it recorded. Recomputing it from today's watermark
    would give a shorter or empty window, and landing that would replace the hour's data.

    Part file names include `attempt`, so a retry never overwrites a file that the current
    manifest still points at.
    """
    hour = floor_hour(hour)
    try:
        previous = read_manifest(store, hour)
        start, end = parse_utc(previous["window_start"]), parse_utc(previous["window_end"])
    except NoBatchError:
        start, end = extraction_window(wh.get_watermark(conn), hour, lookback)
    result = asyncio.run(client.fetch_range(start, end, window=timedelta(hours=1)))
    files = write_parts(store, hour, result.records, f"{run_id}-{attempt}")
    log.info(
        "extracted",
        records=len(result.records),
        window_start=start.isoformat(),
        window_end=end.isoformat(),
        requests=result.stats.requests,
        retries=result.stats.retries,
    )
    return {
        "run_id": run_id,
        "logical_hour": hour.isoformat(),
        "window_start": start.isoformat(),
        "window_end": end.isoformat(),
        "files": files,
        **summarise(result.records),
        "extract_stats": {
            "requests": result.stats.requests,
            "pages": result.stats.pages,
            "retries": result.stats.retries,
            "status_counts": {str(k): v for k, v in result.stats.status_counts.items()},
        },
    }


def land_raw(store: ObjectStore, pending: dict) -> dict:
    """Commit the pending batch: one manifest PUT, then delete files it doesn't list."""
    return commit_manifest(
        store,
        parse_utc(pending["logical_hour"]),
        pending["files"],
        run_id=pending["run_id"],
        window_start=parse_utc(pending["window_start"]),
        window_end=parse_utc(pending["window_end"]),
        summary={k: pending[k] for k in SUMMARY_KEYS},
        extract_stats=pending["extract_stats"],
    )


# ---------------------------------------------------------------- validate + load


def validate(store: ObjectStore, hour: datetime, run_id: str, max_quarantine_rate: float) -> dict:
    """Apply the contract to the hour's committed batch. Returns counts only.

    Rejects always go to the quarantine partition for this hour (an empty one if none were
    rejected, so a successful re-run clears stale rejects). THEN the rate check may fail the
    run, with the evidence already saved.
    """
    hour = floor_hour(hour)
    _, records = read_batch(store, hour)
    valid, rejected = validate_records(records)
    files = write_parts(store, hour, rejected, run_id, source=QUARANTINE)
    commit_manifest(
        store,
        hour,
        files,
        run_id=run_id,
        window_start=hour,
        window_end=hour + timedelta(hours=1),
        summary=summarise(rejected),
        source=QUARANTINE,
    )
    if rejected:
        log.warning(
            "records quarantined",
            quarantined=len(rejected),
            total=len(records),
            first_reason=rejected[0]["reason"],
        )
    log.info("validated", total=len(records), valid=len(valid), quarantined=len(rejected))
    check_quarantine_rate(len(records), len(rejected), max_quarantine_rate)
    return {"total": len(records), "valid": len(valid), "quarantined": len(rejected)}


def load_staging(store: ObjectStore, conn: psycopg.Connection, hour: datetime, run_id: str) -> int:
    """Replace the staging table's contents with this hour's valid rows, tagged with run_id.

    Re-reads and re-validates the raw batch rather than receiving rows from `validate`:
    validation is deterministic, and passing 50k rows through XCom (Airflow's metadata DB)
    is exactly what XCom is not for.
    """
    _, records = read_batch(store, floor_hour(hour))
    valid, _ = validate_records(records)
    with conn.transaction():
        return wh.load_staging(conn, valid, run_id)


def merge(conn: psycopg.Connection, run_id: str, expected_rows: int) -> dict:
    """MERGE staging into core, in one transaction, after checking staging is ours.

    Staging is one shared table. If someone clears only this task on an older run, staging
    holds a NEWER run's rows; merging them under the old run's name would mislabel the
    load. So: refuse unless every staged row carries this run's id and the count matches.
    """
    with conn.transaction():
        staged, foreign = conn.execute(
            "SELECT COUNT(*), COUNT(*) FILTER (WHERE _run_id <> %s) "
            "FROM staging.customer_interactions",
            (run_id,),
        ).fetchone()
        if foreign or staged != expected_rows:
            raise StagingOwnershipError(
                f"staging has {staged} rows ({foreign} from another run), expected "
                f"{expected_rows} from {run_id}. Clear from load_staging downstream, "
                "not merge alone."
            )
        max_updated = conn.execute(
            "SELECT MAX(updated_at) FROM staging.customer_interactions"
        ).fetchone()[0]
        counts = wh.merge(conn)
    log.info(
        "merged",
        inserted=counts.inserted,
        updated=counts.updated,
        unchanged=counts.unchanged,
        batch_duplicates=counts.batch_duplicates,
    )
    return {
        "staged": counts.staged,
        "batch_duplicates": counts.batch_duplicates,
        "inserted": counts.inserted,
        "updated": counts.updated,
        "unchanged": counts.unchanged,
        "max_updated_at": max_updated.isoformat() if max_updated else None,
    }


def advance_watermark(
    conn: psycopg.Connection,
    run_id: str,
    max_updated_at: str | None,
    window_end: str | None = None,
) -> dict:
    """Move the watermark to the newest updated_at actually LOADED, never to the window end.

    An empty batch (outage, silent failure) therefore leaves the watermark where it was,
    and the next run's window starts from there: nothing is skipped.
    """
    before = wh.get_watermark(conn)
    after = before
    if buggy_swallow_errors() and window_end is not None:
        # INCIDENT 1 REPRODUCTION (demo only): the original moved the watermark to the end of
        # the window it ASKED for, whatever came back. An empty batch skipped that window forever.
        log.error("buggy mode: watermark set to window end", window_end=window_end)
        after = wh.advance_watermark(conn, parse_utc(window_end), run_id)
    elif max_updated_at is not None:
        after = wh.advance_watermark(conn, parse_utc(max_updated_at), run_id)
    log.info("watermark", before=str(before), after=str(after))
    return {
        "watermark_before": before.isoformat() if before else None,
        "watermark_after": after.isoformat() if after else None,
    }


# ---------------------------------------------------------------- after the load


def data_quality_checks(
    conn: psycopg.Connection,
    run_id: str,
    interval_start: datetime,
    interval_end: datetime,
    max_staleness: timedelta,
) -> list[quality.CheckResult]:
    """Run the checks (pipeline/quality.py) for this run's hour. Returns all results; the
    caller pushes them as metrics, then `quality.enforce` fails the task on any error.

    Freshness is judged against the run's data_interval_end, not "now": a backfill of last
    Tuesday asks "was the data fresh as of last Tuesday?", the only question a re-run of last
    Tuesday can answer.
    """
    return quality.run_checks(conn, run_id, interval_start, interval_end, max_staleness)


DataQualityError = quality.DataQualityError
