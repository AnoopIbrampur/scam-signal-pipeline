"""Data-quality checks after every run: "is the data right?", not just "did the job run?".

Plain SQL, one query per check, results saved to ops.dq_results and pushed as metrics.
Why not Great Expectations or Soda: they add a big dependency, their own config format and
a docs site, which pays off with hundreds of tables and non-engineers writing checks. Here there
are six checks on one table, and each is a SELECT anyone can read and run by hand.

Severity decides what a failure does:
    error  the DAG task fails (red in Airflow, failure alert)
    warn   logged, recorded, pushed as a metric; Prometheus decides whether to alert

Freshness is an ERROR: stale data is the incident this project reproduces. Low volume is a
WARNING inside the DAG: one quiet hour can be real (a holiday, a night), so the alert rule
waits for two empty runs in a row before paging anyone.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timedelta

import psycopg

from pipeline.logs import get_logger

log = get_logger(__name__)

KEY_COLUMNS = ("customer_id", "customer_phone", "channel", "agent_id", "region")
CHANNELS = ("call", "chat", "email", "sms")
REGIONS = ("northeast", "southeast", "midwest", "southwest", "west", "northwest", "mountain")
HOURLY_MODES = ("airflow", "incremental", "reprocess")  # runs that each own one hour


@dataclass(frozen=True)
class CheckResult:
    check: str
    severity: str  # "error" | "warn"
    passed: bool
    observed: float | None
    threshold: str
    detail: str = ""


class DataQualityError(RuntimeError):
    """An error-severity check failed: the data is there but can't be trusted (or isn't fresh)."""


# One row per logical hour: its latest hourly run. Backfills, dag-tests and reruns repeat
# hours, and the 30-day full reload is one giant row; none of them belong in a trailing average.
LATEST_PER_HOUR = f"""
    SELECT DISTINCT ON (logical_hour) logical_hour, rows_valid, status
    FROM ops.load_runs
    WHERE mode IN {HOURLY_MODES!r} AND logical_hour IS NOT NULL
      AND status IN ('success', 'post_load_failed')
    ORDER BY logical_hour, started_at DESC
"""


def consecutive_empty_runs(conn: psycopg.Connection) -> int:
    """How many of the most recent hours (latest run each) loaded zero valid rows in a row."""
    rows = conn.execute(
        f"SELECT rows_valid FROM ({LATEST_PER_HOUR}) h ORDER BY logical_hour DESC LIMIT 48"
    ).fetchall()
    n = 0
    for (valid,) in rows:
        if valid:
            break
        n += 1
    return n


def check_freshness(
    conn: psycopg.Connection, interval_end: datetime, max_lag: timedelta
) -> CheckResult:
    """Newest updated_at in core within max_lag of the end of the run's hour.

    Reads the data itself (MAX of core), not the watermark: the watermark is our own
    bookkeeping, and a check should test what consumers actually see.
    """
    newest = conn.execute("SELECT MAX(updated_at) FROM core.customer_interactions").fetchone()[0]
    lag = (interval_end - newest).total_seconds() if newest else None
    return CheckResult(
        "freshness",
        "error",
        lag is not None and lag <= max_lag.total_seconds(),
        lag,
        f"lag <= {max_lag.total_seconds():.0f}s",
        f"newest updated_at {newest}, hour ends {interval_end}",
    )


def check_volume(
    conn: psycopg.Connection, run_id: str, logical_hour: datetime
) -> list[CheckResult]:
    """This run's valid rows: not zero, and not wildly off the trailing 24-hour average."""
    (valid,) = conn.execute(
        "SELECT rows_valid FROM ops.load_runs WHERE run_id = %s", (run_id,)
    ).fetchone() or (None,)
    history = [
        r[0]
        for r in conn.execute(
            f"SELECT rows_valid FROM ({LATEST_PER_HOUR}) h "
            "WHERE logical_hour < %s AND rows_valid > 0 ORDER BY logical_hour DESC LIMIT 24",
            (logical_hour,),
        )
    ]
    results = [CheckResult("volume_nonzero", "warn", bool(valid), valid, "> 0")]
    if len(history) >= 6 and valid:
        avg = sum(history) / len(history)
        ratio = valid / avg
        results.append(
            CheckResult(
                "volume_vs_trailing_avg",
                "warn",
                0.25 <= ratio <= 4,
                round(ratio, 3),
                "0.25 <= rows / trailing avg <= 4",
                f"{valid} rows vs average {avg:.0f} over {len(history)} hours",
            )
        )
    return results


def check_duplicates(conn: psycopg.Connection) -> CheckResult:
    """No record_id twice in core or in the fact. The primary keys should make this
    impossible; the check is cheap insurance in case a key is ever dropped or a load
    path bypasses it."""
    dupes = conn.execute(
        "SELECT (SELECT COUNT(*) - COUNT(DISTINCT record_id) FROM core.customer_interactions)"
        " + (SELECT COUNT(*) - COUNT(DISTINCT record_id) FROM star.fact_customer_interaction)"
    ).fetchone()[0]
    return CheckResult("no_duplicate_record_ids", "error", dupes == 0, dupes, "= 0")


def check_nulls_and_values(
    conn: psycopg.Connection, start: datetime, end: datetime, max_null_rate: float = 0.01
) -> list[CheckResult]:
    """Over the rows whose current version falls in this run's hour."""
    null_exprs = ", ".join(f"AVG(({c} IS NULL)::int)" for c in KEY_COLUMNS)
    row = conn.execute(
        f"SELECT COUNT(*), {null_exprs}, "
        "COUNT(*) FILTER (WHERE channel <> ALL(%s) OR region <> ALL(%s) "
        "OR is_scam NOT IN (true, false)) "
        "FROM core.customer_interactions WHERE updated_at >= %s AND updated_at < %s",
        (list(CHANNELS), list(REGIONS), start, end),
    ).fetchone()
    n, rates, bad = row[0], row[1 : 1 + len(KEY_COLUMNS)], row[-1]
    worst = max(
        ((float(r or 0), c) for r, c in zip(rates, KEY_COLUMNS, strict=True)), default=(0, "")
    )
    return [
        CheckResult(
            "null_rate_key_columns",
            "error",
            worst[0] <= max_null_rate,
            worst[0],
            f"<= {max_null_rate}",
            f"worst column {worst[1]!r} over {n} rows",
        ),
        CheckResult(
            "accepted_values", "error", bad == 0, bad, "= 0", f"channel/region/is_scam, {n} rows"
        ),
    ]


def check_star_matches_core(conn: psycopg.Connection) -> CheckResult:
    star_rows, core_rows = conn.execute(
        "SELECT (SELECT COUNT(*) FROM star.fact_customer_interaction), "
        "(SELECT COUNT(*) FROM core.customer_interactions)"
    ).fetchone()
    return CheckResult(
        "star_fact_matches_core",
        "error",
        star_rows == core_rows,
        star_rows - core_rows,
        "= 0",
        f"fact {star_rows}, core {core_rows}",
    )


def run_checks(
    conn: psycopg.Connection,
    run_id: str,
    interval_start: datetime,
    interval_end: datetime,
    max_lag: timedelta,
) -> list[CheckResult]:
    """Run every check, save the results to ops.dq_results, log failures. Never raises:
    the caller pushes the results as metrics first, then calls `enforce`."""
    results = [
        check_freshness(conn, interval_end, max_lag),
        *check_volume(conn, run_id, interval_start),
        check_duplicates(conn),
        *check_nulls_and_values(conn, interval_start, interval_end),
        check_star_matches_core(conn),
    ]
    with conn.transaction():
        conn.execute("DELETE FROM ops.dq_results WHERE run_id = %s", (run_id,))
        with conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO ops.dq_results (run_id, logical_hour, check_name, severity, passed,"
                " observed, threshold, detail) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                [
                    (
                        run_id,
                        interval_start,
                        r.check,
                        r.severity,
                        r.passed,
                        r.observed,
                        r.threshold,
                        r.detail,
                    )
                    for r in results
                ],
            )
    for r in results:
        if not r.passed:
            log.warning("dq check failed", **asdict(r))
    log.info("dq checks", passed=sum(r.passed for r in results), total=len(results))
    return results


def enforce(results: list[CheckResult]) -> None:
    """Fail the task if any error-severity check failed. Warnings never fail it."""
    errors = [r for r in results if not r.passed and r.severity == "error"]
    if errors:
        raise DataQualityError(
            "; ".join(f"{r.check}: observed {r.observed}, expected {r.threshold}" for r in errors)
        )
