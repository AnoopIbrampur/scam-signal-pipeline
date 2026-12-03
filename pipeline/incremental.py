"""One incremental run for a logical hour, plus the full-reload comparison path.

`run_hour` calls the task functions in pipeline/tasks.py in order, exactly as the Airflow
DAG does (one task each), so the CLI, the tests and Airflow share one implementation:

    extract -> land_raw -> validate -> load_staging -> merge -> advance_watermark

The raw partition, not the API response, is what gets validated and loaded. So any hour
can be re-done later from S3 alone (reprocess=True), without asking the API again.
"""

from __future__ import annotations

import asyncio
import os
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta

import psycopg

from pipeline import tasks
from pipeline import warehouse as wh
from pipeline.contract import check_quarantine_rate, validate_records
from pipeline.extract import CrmClient
from pipeline.land import new_run_id
from pipeline.logs import get_logger
from pipeline.storage import ObjectStore
from pipeline.tasks import QUARANTINE  # noqa: F401  (re-exported for callers and tests)
from pipeline.timeutil import floor_hour, parse_utc

log = get_logger(__name__)


@dataclass(frozen=True)
class RunConfig:
    lookback: timedelta = timedelta(minutes=15)  # re-read this much before the watermark
    max_quarantine_rate: float = 0.05  # fail the run if more than 5% of rows break the contract

    @classmethod
    def from_env(cls) -> RunConfig:
        """LOOKBACK_MINUTES and MAX_QUARANTINE_RATE override the defaults (Airflow sets them)."""
        return cls(
            lookback=timedelta(minutes=float(os.getenv("LOOKBACK_MINUTES", "15"))),
            max_quarantine_rate=float(os.getenv("MAX_QUARANTINE_RATE", "0.05")),
        )


def extraction_window(
    watermark: datetime | None, hour: datetime, cfg: RunConfig
) -> tuple[datetime, datetime]:
    return tasks.extraction_window(watermark, hour, cfg.lookback)


@dataclass
class RunSummary:
    run_id: str
    hour: datetime
    mode: str
    window_start: datetime | None
    window_end: datetime | None
    extracted: int
    valid: int
    quarantined: int
    counts: wh.MergeCounts
    watermark_before: datetime | None
    watermark_after: datetime | None


def run_hour(
    hour: datetime,
    *,
    store: ObjectStore,
    conn: psycopg.Connection,
    client: CrmClient | None = None,
    cfg: RunConfig | None = None,
    reprocess: bool = False,
    run_id: str | None = None,
) -> RunSummary:
    """One full run for a logical hour. reprocess=True skips extraction and reuses S3."""
    cfg = cfg or RunConfig.from_env()
    hour = floor_hour(hour)
    run_id = run_id or new_run_id(hour)
    mode = "reprocess" if reprocess else "incremental"
    wm_before = wh.get_watermark(conn)
    wh.start_run(conn, run_id, mode, logical_hour=hour, watermark_before=wm_before)
    window: tuple[datetime | None, datetime | None] = (None, None)
    try:
        if not reprocess:
            if client is None:
                raise ValueError("an incremental run needs a CRM client")
            pending = tasks.extract(store, client, conn, hour, run_id, "1", cfg.lookback)
            manifest = tasks.land_raw(store, pending)
            window = (parse_utc(manifest["window_start"]), parse_utc(manifest["window_end"]))
        checked = tasks.validate(store, hour, run_id, cfg.max_quarantine_rate)
        tasks.load_staging(store, conn, hour, run_id)
        merged = tasks.merge(conn, run_id, checked["valid"])  # committed when this returns
        wm = tasks.advance_watermark(
            conn, run_id, merged["max_updated_at"], window[1].isoformat() if window[1] else None
        )
    except Exception as exc:
        wh.finish_run(
            conn,
            run_id,
            "failed",
            error=f"{type(exc).__name__}: {exc}"[:2000],
            window_start=window[0],
            window_end=window[1],
        )
        raise

    counts = wh.MergeCounts(
        **{k: merged[k] for k in ("staged", "batch_duplicates", "inserted", "updated", "unchanged")}
    )
    wm_after = parse_utc(wm["watermark_after"]) if wm["watermark_after"] else None
    summary = RunSummary(
        run_id,
        hour,
        mode,
        *window,
        checked["total"],
        checked["valid"],
        checked["quarantined"],
        counts,
        wm_before,
        wm_after,
    )
    wh.finish_run(
        conn,
        run_id,
        "success",
        window_start=window[0],
        window_end=window[1],
        rows_extracted=checked["total"],
        rows_valid=checked["valid"],
        rows_quarantined=checked["quarantined"],
        rows_inserted=counts.inserted,
        rows_updated=counts.updated,
        rows_unchanged=counts.unchanged,
        batch_duplicates=counts.batch_duplicates,
        watermark_after=wm_after,
    )
    return summary


def full_reload(
    conn: psycopg.Connection,
    client: CrmClient,
    since: datetime,
    until: datetime,
    cfg: RunConfig | None = None,
    chunk: timedelta = timedelta(days=1),
) -> dict:
    """The comparison path: rebuild the whole target from the API, ignoring the watermark.

    Streams one day at a time into staging (so memory stays small), then swaps the target's
    contents in the same transaction. Doesn't touch S3 or the watermark.
    """
    cfg = cfg or RunConfig.from_env()
    run_id = new_run_id(until) + "-full"
    wh.start_run(conn, run_id, "full_reload", window_start=since, window_end=until)
    total = n_valid = n_rejected = 0
    try:
        with conn.transaction():
            conn.execute("TRUNCATE staging.customer_interactions")
            a = since
            while a < until:
                b = min(a + chunk, until)
                result = asyncio.run(client.fetch_range(a, b, window=timedelta(hours=6)))
                valid, rejected = validate_records(result.records)
                wh.load_staging(conn, valid, run_id, truncate=False)
                total, n_valid, n_rejected = (
                    total + len(result.records),
                    n_valid + len(valid),
                    n_rejected + len(rejected),
                )
                a = b
            check_quarantine_rate(total, n_rejected, cfg.max_quarantine_rate)
            rows = wh.replace_target_from_staging(conn)
    except Exception as exc:
        wh.finish_run(conn, run_id, "failed", error=f"{type(exc).__name__}: {exc}"[:2000])
        raise
    wh.finish_run(
        conn,
        run_id,
        "success",
        rows_extracted=total,
        rows_valid=n_valid,
        rows_quarantined=n_rejected,
        rows_inserted=rows,
    )
    return {"run_id": run_id, "extracted": total, "valid": n_valid, "target_rows": rows}


def summary_dict(s: RunSummary) -> dict:
    d = asdict(s)
    d["counts"] = asdict(s.counts)
    return d
