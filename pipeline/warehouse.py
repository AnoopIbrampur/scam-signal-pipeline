"""Warehouse operations: staging load, MERGE, watermark, run log, and the full-reload path.

Postgres stands in for Snowflake. Every statement here is either plain SQL that ports
directly, or noted where Snowflake differs (LEARNING.md, Phase 4).
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import psycopg

SQL_DIR = Path(__file__).resolve().parent.parent / "sql" / "warehouse"
SOURCE = "crm.customers"
COLUMNS = [
    "record_id",
    "customer_id",
    "customer_phone",
    "channel",
    "agent_id",
    "region",
    "message_length",
    "num_links",
    "contains_payment_request",
    "account_age_days",
    "reported_by_customer",
    "is_scam",
    "created_at",
    "updated_at",
]


def connect(dsn: str | None = None) -> psycopg.Connection:
    dsn = dsn or os.getenv(
        "WAREHOUSE_DSN", "postgresql://warehouse:warehouse@localhost:5434/warehouse"
    )
    # autocommit: every statement commits on its own UNLESS it runs inside an explicit
    # `with conn.transaction():` block. That makes every transaction boundary visible in code.
    return psycopg.connect(dsn, autocommit=True)


def apply_schema(conn: psycopg.Connection) -> None:
    with conn.transaction():
        conn.execute((SQL_DIR / "001_schema.sql").read_text())


# ---------------------------------------------------------------- staging + MERGE


@dataclass(frozen=True)
class MergeCounts:
    staged: int
    batch_duplicates: int  # same record_id more than once in this batch
    inserted: int
    updated: int
    unchanged: int  # already had this version (or newer): the overlap from the lookback


def load_staging(
    conn: psycopg.Connection, rows: list[dict], run_id: str, *, truncate: bool = True
) -> int:
    """Put this run's rows in the staging table (bulk COPY), replacing what was there."""
    if truncate:
        conn.execute("TRUNCATE staging.customer_interactions")
    cols = ", ".join([*COLUMNS, "_run_id"])
    with conn.cursor().copy(f"COPY staging.customer_interactions ({cols}) FROM STDIN") as copy:
        for r in rows:
            copy.write_row([*(r[c] for c in COLUMNS), run_id])
    return len(rows)


COUNT_SQL = """
WITH ranked AS (
    SELECT record_id, updated_at,
           ROW_NUMBER() OVER (PARTITION BY record_id ORDER BY updated_at DESC) AS rn
    FROM staging.customer_interactions
)
SELECT
    (SELECT COUNT(*) FROM staging.customer_interactions)                     AS staged,
    COUNT(*) FILTER (WHERE t.record_id IS NULL)                              AS inserted,
    COUNT(*) FILTER (WHERE t.record_id IS NOT NULL AND s.updated_at > t.updated_at)  AS updated,
    COUNT(*) FILTER (WHERE t.record_id IS NOT NULL AND s.updated_at <= t.updated_at) AS unchanged,
    COUNT(*)                                                                 AS distinct_ids
FROM ranked AS s
LEFT JOIN core.customer_interactions AS t ON t.record_id = s.record_id
WHERE s.rn = 1
"""


def merge(conn: psycopg.Connection) -> MergeCounts:
    """MERGE staging into core. Runs inside the caller's transaction.

    Counts are computed just before the MERGE, in the same transaction, so they describe
    exactly what the MERGE does. (Postgres 17 / Snowflake can return them from MERGE itself.)
    """
    staged, inserted, updated, unchanged, distinct_ids = conn.execute(COUNT_SQL).fetchone()
    cur = conn.execute((SQL_DIR / "merge_customer_interactions.sql").read_text())
    if cur.rowcount != inserted + updated:  # sanity check: our counts match what MERGE did
        raise RuntimeError(f"MERGE touched {cur.rowcount} rows, expected {inserted + updated}")
    capture_first_seen(conn)
    return MergeCounts(staged, staged - distinct_ids, inserted, updated, unchanged)


def capture_first_seen(conn: psycopg.Connection) -> None:
    """Record the earliest version of each staged record (sql/warehouse/capture_first_seen.sql).
    Called by merge(), inside the same transaction."""
    conn.execute((SQL_DIR / "capture_first_seen.sql").read_text())


# ---------------------------------------------------------------- watermark


def get_watermark(conn: psycopg.Connection, source: str = SOURCE) -> datetime | None:
    row = conn.execute(
        "SELECT watermark FROM ops.pipeline_state WHERE source = %s", (source,)
    ).fetchone()
    return row[0] if row else None


def advance_watermark(
    conn: psycopg.Connection, new_value: datetime, run_id: str, source: str = SOURCE
) -> datetime:
    """Move the watermark forward to `new_value`. It never moves backwards (GREATEST).

    Call this only AFTER the MERGE has committed. If the process dies in between, the
    watermark is merely behind: the next run re-reads some rows and the MERGE ignores
    the ones it already has. The reverse order could skip rows forever.
    """
    with conn.transaction():
        row = conn.execute(
            """
            INSERT INTO ops.pipeline_state (source, watermark, last_run_id, updated_at)
            VALUES (%s, %s, %s, now())
            ON CONFLICT (source) DO UPDATE SET
                watermark   = GREATEST(ops.pipeline_state.watermark, EXCLUDED.watermark),
                last_run_id = EXCLUDED.last_run_id,
                updated_at  = now()
            RETURNING watermark
            """,
            (source, new_value, run_id),
        ).fetchone()
    return row[0]


# ---------------------------------------------------------------- run log


# Results of a previous attempt, cleared when a run (re)starts so a retry can't show stale counts.
RESULT_COLUMNS = (
    "window_start",
    "window_end",
    "rows_extracted",
    "rows_valid",
    "rows_quarantined",
    "rows_inserted",
    "rows_updated",
    "rows_unchanged",
    "batch_duplicates",
    "watermark_after",
)


def start_run(conn: psycopg.Connection, run_id: str, mode: str, **fields: object) -> None:
    """Record a run as running. An upsert: an Airflow retry re-starts the SAME run_id."""
    cols = ["run_id", "source", "mode", "status", *fields]
    vals = [run_id, SOURCE, mode, "running", *fields.values()]
    updates = ", ".join(
        [f"{c} = EXCLUDED.{c}" for c in ["mode", *fields]]
        + [f"{c} = NULL" for c in RESULT_COLUMNS if c not in fields]
    )
    with conn.transaction():
        conn.execute(
            f"INSERT INTO ops.load_runs ({', '.join(cols)}) "
            f"VALUES ({', '.join(['%s'] * len(cols))}) "
            f"ON CONFLICT (run_id) DO UPDATE SET status = 'running', error = NULL, "
            f"finished_at = NULL, started_at = now(), {updates}",
            vals,
        )


def finish_run(conn: psycopg.Connection, run_id: str, status: str, **fields: object) -> None:
    sets = ", ".join(f"{k} = %s" for k in fields)
    with conn.transaction():
        conn.execute(
            f"UPDATE ops.load_runs SET status = %s, finished_at = now()"
            f"{', ' + sets if sets else ''} WHERE run_id = %s",
            [status, *fields.values(), run_id],
        )


# ---------------------------------------------------------------- full reload (comparison)


def replace_target_from_staging(conn: psycopg.Connection) -> int:
    """Empty the target and rebuild it from whatever is in staging. Caller holds the transaction.

    Snowflake equivalent: INSERT OVERWRITE INTO core.customer_interactions SELECT ...
    """
    conn.execute("TRUNCATE core.customer_interactions")
    merge(conn)  # into an empty table: every distinct record becomes an insert
    return conn.execute("SELECT COUNT(*) FROM core.customer_interactions").fetchone()[0]
