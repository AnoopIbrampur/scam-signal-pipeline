"""One incremental run, step by step. The Airflow DAG (Phase 6) calls these same steps.

    extract_to_raw      watermark - lookback .. end of the logical hour  ->  S3 raw partition
    validate_partition  read the partition back, apply the contract, quarantine rejects
    load_and_merge      staging table -> MERGE into core, in ONE transaction
    advance_watermark   only after the MERGE has committed

The raw partition, not the API response, is what gets validated and loaded. So any hour
can be re-done later from S3 alone (`reprocess_hour`), without asking the API again.
"""

from __future__ import annotations

import asyncio
import logging
import os
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta

import psycopg

from pipeline import warehouse as wh
from pipeline.contract import check_quarantine_rate, validate_records
from pipeline.extract import CrmClient
from pipeline.land import NoBatchError, land_batch, new_run_id, read_batch, read_manifest
from pipeline.storage import ObjectStore
from pipeline.timeutil import floor_hour

log = logging.getLogger(__name__)
QUARANTINE = "quarantine/crm/customers"


@dataclass(frozen=True)
class RunConfig:
    lookback: timedelta = timedelta(minutes=15)  # re-read this much before the watermark
    max_quarantine_rate: float = 0.05  # fail the run if more than 5% of rows break the contract
    extract_window: timedelta = timedelta(hours=1)  # unit of concurrency when catching up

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
    """[start, end) to ask the API for.

    start = watermark - lookback   (first ever run: the start of its own hour - lookback)
    end   = end of the logical hour

    Starting from the watermark, not from `hour`, means a run after an outage automatically
    catches up everything it missed. The lookback re-reads a few minutes we already have,
    to pick up records that were written late with an earlier updated_at.
    """
    end = floor_hour(hour) + timedelta(hours=1)
    start = (watermark or floor_hour(hour)) - cfg.lookback
    return min(start, end), end


def extract_to_raw(
    store: ObjectStore,
    client: CrmClient,
    hour: datetime,
    watermark: datetime | None,
    run_id: str,
    cfg: RunConfig,
) -> dict:
    """Fetch this hour's window from the API and commit it as the hour's raw partition.

    If the hour already has a committed batch (a re-run: Airflow "clear task", a retry),
    re-fetch the SAME window it recorded. Recomputing it from today's watermark would give a
    shorter or empty window, and landing that would replace the hour's real data.
    """
    try:
        previous = read_manifest(store, hour)
        start = datetime.fromisoformat(previous["window_start"])
        end = datetime.fromisoformat(previous["window_end"])
    except NoBatchError:
        start, end = extraction_window(watermark, hour, cfg)
    result = asyncio.run(client.fetch_range(start, end, window=cfg.extract_window))
    stats = {
        "requests": result.stats.requests,
        "pages": result.stats.pages,
        "retries": result.stats.retries,
        "status_counts": {str(k): v for k, v in result.stats.status_counts.items()},
    }
    return land_batch(
        store,
        hour,
        result.records,
        window_start=start,
        window_end=end,
        run_id=run_id,
        extract_stats=stats,
    )


def validate_partition(
    store: ObjectStore, hour: datetime, run_id: str, cfg: RunConfig
) -> tuple[list[dict], list[dict], int]:
    """Validate the hour's committed raw batch. Returns (valid rows, rejected, total).

    Rejects always go to the quarantine partition for this hour (an empty one if none were
    rejected, so a successful re-run clears stale rejects). Then the rate check may fail
    the run, with the evidence already saved.
    """
    _, records = read_batch(store, hour)
    valid, rejected = validate_records(records)
    land_batch(
        store,
        hour,
        rejected,
        window_start=hour,
        window_end=hour + timedelta(hours=1),
        run_id=run_id,
        source=QUARANTINE,
    )
    if rejected:
        log.warning(
            "%d/%d records quarantined; first reason: %s",
            len(rejected),
            len(records),
            rejected[0]["reason"],
        )
    check_quarantine_rate(len(records), len(rejected), cfg.max_quarantine_rate)
    return valid, rejected, len(records)


def load_and_merge(conn: psycopg.Connection, valid: list[dict], run_id: str) -> wh.MergeCounts:
    """Staging + MERGE as one transaction: either both happen or neither does."""
    with conn.transaction():
        wh.load_staging(conn, valid, run_id)
        return wh.merge(conn)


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
) -> RunSummary:
    """One full run for a logical hour. reprocess=True skips extraction and reuses S3."""
    cfg = cfg or RunConfig.from_env()
    hour = floor_hour(hour)
    run_id = new_run_id(hour)
    mode = "reprocess" if reprocess else "incremental"
    wm_before = wh.get_watermark(conn)
    wh.start_run(conn, run_id, mode, logical_hour=hour, watermark_before=wm_before)
    window: tuple[datetime | None, datetime | None] = (None, None)
    try:
        if not reprocess:
            if client is None:
                raise ValueError("an incremental run needs a CRM client")
            manifest = extract_to_raw(store, client, hour, wm_before, run_id, cfg)
            window = (
                datetime.fromisoformat(manifest["window_start"]),
                datetime.fromisoformat(manifest["window_end"]),
            )
        valid, rejected, total = validate_partition(store, hour, run_id, cfg)
        counts = load_and_merge(conn, valid, run_id)  # committed when this returns

        # Advance to the newest updated_at actually LOADED, never to the window end.
        # An empty batch (outage, silent failure) therefore leaves the watermark alone.
        wm_after = wm_before
        if valid:
            wm_after = wh.advance_watermark(conn, max(r["updated_at"] for r in valid), run_id)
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

    summary = RunSummary(
        run_id, hour, mode, *window, total, len(valid), len(rejected), counts, wm_before, wm_after
    )
    wh.finish_run(
        conn,
        run_id,
        "success",
        window_start=window[0],
        window_end=window[1],
        rows_extracted=total,
        rows_valid=len(valid),
        rows_quarantined=len(rejected),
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
