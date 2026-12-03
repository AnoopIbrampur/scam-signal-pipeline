"""crm_customers_hourly: one run per hour of CRM data, every hour, forever.

    extract -> land_raw -> validate -> load_staging -> merge -> advance_watermark
            -> build_star_schema -> data_quality_checks

Every task is a thin wrapper around a function in pipeline/tasks.py (no Airflow there, so it
is unit-tested without Airflow). The hour a run is responsible for is its data interval
[data_interval_start, data_interval_end), never "now": a run for 10:00 that executes at
15:00 (a retry, a backfill, a clear) still loads 10:00. That is what makes re-runs safe.

All settings are synthetic local-dev defaults; see docker-compose.yml.
"""

from __future__ import annotations

import logging
import os
from datetime import UTC, datetime, timedelta

from airflow.sdk import DAG, SyncCallback, get_current_context, task
from airflow.sdk.definitions.deadline import DeadlineAlert, DeadlineReference
from airflow.sdk.exceptions import AirflowFailException
from airflow.timetables.interval import CronDataIntervalTimetable

from pipeline import alerts, logs, metrics, quality, star
from pipeline import tasks as t
from pipeline import warehouse as wh
from pipeline.contract import ContractViolation
from pipeline.extract import buggy_swallow_errors
from pipeline.incremental import RunConfig
from pipeline.storage import S3Store
from pipeline.timeutil import parse_utc

log = logging.getLogger(__name__)
DAG_ID = "crm_customers_hourly"

# Fixed per environment, never computed from "now" at parse time (Airflow re-parses this file
# every ~30 s; a moving start_date makes the schedule move with it). `make up` writes it to
# .env on first setup, a few hours in the past, so the first catchup is short.
START = parse_utc(os.getenv("CRM_DAG_START_DATE", "2026-12-03T06:00:00+00:00"))
MAX_STALENESS = timedelta(hours=float(os.getenv("MAX_STALENESS_HOURS", "2")))
DEADLINE = timedelta(minutes=float(os.getenv("DAGRUN_DEADLINE_MINUTES", "45")))


# ---------------------------------------------------------------- run context helpers


def _hour() -> datetime:
    """The hour this run owns. data_interval_start, not logical_date: in Airflow 3 a
    manually triggered run may have no logical date at all."""
    start = get_current_context()["data_interval_start"]
    if start is None:
        raise ValueError("this run has no data interval; clear a scheduled run instead")
    return start


def _run_id() -> str:
    """The load run id for this (hour, DAG run). Also tags every log line from here on
    (one task = one process, so setting it once is enough)."""
    ctx = get_current_context()
    run_id = t.load_run_id(_hour(), ctx["dag_run"].run_id)
    logs.set_run_context(run_id, _hour())
    return run_id


def _store() -> S3Store:
    store = S3Store(os.getenv("RAW_BUCKET", "raw"))
    store.ensure_bucket()
    return store


def on_task_failure(context: dict) -> None:
    """Called once a task has failed for good (after its last retry)."""
    ti, dag_run = context["ti"], context["dag_run"]
    hour = context["data_interval_start"]
    exc = context.get("exception")
    alerts.task_failed(
        dag_id=ti.dag_id,
        task_id=ti.task_id,
        logical_hour=hour.isoformat() if hour else "unknown",
        load_run_id=t.load_run_id(hour, dag_run.run_id) if hour else "unknown",
        error=f"{type(exc).__name__}: {exc}" if exc else "unknown error",
        log_url=getattr(ti, "log_url", ""),
    )


default_args = {
    "owner": "data-eng",
    "retries": int(os.getenv("CRM_TASK_RETRIES", "3")),  # the incident demos set 0, for speed
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": 2.0,  # 1, 2, 4 min (+ jitter), in Airflow 3.3 a multiplier
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=10),
    "on_failure_callback": on_task_failure,
}

with DAG(
    dag_id=DAG_ID,
    description="Synthetic CRM customer interactions: API -> S3 raw -> warehouse -> star",
    # Explicit data-interval timetable: each run covers [hh:00, hh+1:00). Airflow 3's plain
    # cron default gives runs no interval (start == end), which an hourly batch can't use.
    schedule=CronDataIntervalTimetable("0 * * * *", timezone="UTC"),
    start_date=START,
    catchup=True,  # missed hours (downtime, a new start_date) get their own runs, in order
    max_active_runs=1,  # one hour at a time, oldest first, so the watermark only moves forward
    dagrun_timeout=timedelta(minutes=50),  # a stuck run fails before the next hour is due
    # Airflow 3 removed SLAs; a DeadlineAlert is the replacement: "tell me if a run hasn't
    # finished N minutes after it was queued". It alerts; it doesn't stop anything.
    # DAGRUN_DEADLINE_MINUTES=0 turns it off: `airflow dags test` in 3.3.2 crashes at the end
    # of a run that has a deadline (scheduler runs are fine), so `make dag-test` sets it to 0.
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=DEADLINE,
        callback=SyncCallback("pipeline.alerts.deadline_missed"),
    )
    if DEADLINE
    else None,
    default_args=default_args,
    tags=["crm", "synthetic"],
    doc_md=__doc__,
) as dag:

    @task(execution_timeout=timedelta(minutes=20))  # > the client's own worst-case retrying
    def extract() -> dict:
        run_id, hour = _run_id(), _hour()
        conn = wh.connect()
        wh.apply_schema(conn)  # idempotent (CREATE ... IF NOT EXISTS): new tables appear on deploy
        wh.start_run(
            conn, run_id, "airflow", logical_hour=hour, watermark_before=wh.get_watermark(conn)
        )
        attempt = str(get_current_context()["ti"].try_number)
        return t.extract(
            _store(), t.crm_client(), conn, hour, run_id, attempt, RunConfig.from_env().lookback
        )

    @task
    def land_raw(pending: dict) -> dict:
        _run_id()  # sets the log context
        m = t.land_raw(_store(), pending)
        codes = m["extract_stats"].get("status_counts", {})
        return {
            **{k: m[k] for k in ("window_start", "window_end", "record_count", "run_id")},
            "api_errors": sum(n for code, n in codes.items() if code != "200"),
        }

    @task
    def validate(landed: dict) -> dict:
        try:
            return t.validate(
                _store(), _hour(), _run_id(), RunConfig.from_env().max_quarantine_rate
            )
        except ContractViolation as exc:
            # Retrying can't fix bad data: the same batch fails the same way every time.
            # Fail now (no retries) so the alert goes out immediately, not 7 minutes later.
            raise AirflowFailException(str(exc)) from exc

    @task
    def load_staging(checked: dict) -> int:
        return t.load_staging(_store(), wh.connect(), _hour(), _run_id())

    @task
    def merge(staged: int, checked: dict) -> dict:
        return t.merge(wh.connect(), _run_id(), checked["valid"])

    @task
    def advance_watermark(merged: dict, checked: dict, landed: dict) -> dict:
        conn, run_id = wh.connect(), _run_id()
        wm = t.advance_watermark(conn, run_id, merged["max_updated_at"], landed["window_end"])
        wh.finish_run(
            conn,
            run_id,
            "success",
            window_start=parse_utc(landed["window_start"]),
            window_end=parse_utc(landed["window_end"]),
            rows_extracted=checked["total"],
            rows_valid=checked["valid"],
            rows_quarantined=checked["quarantined"],
            rows_inserted=merged["inserted"],
            rows_updated=merged["updated"],
            rows_unchanged=merged["unchanged"],
            batch_duplicates=merged["batch_duplicates"],
            watermark_after=parse_utc(wm["watermark_after"]) if wm["watermark_after"] else None,
        )
        stored = wh.get_watermark(conn)  # after GREATEST: never an old hour's value
        newest = conn.execute("SELECT MAX(updated_at) FROM core.customer_interactions").fetchone()[
            0
        ]
        metrics.safe(
            metrics.push_load,
            logical_hour_ts=_hour().timestamp(),
            extracted=checked["total"],
            valid=checked["valid"],
            quarantined=checked["quarantined"],
            inserted=merged["inserted"],
            updated=merged["updated"],
            api_errors=landed["api_errors"],
            watermark_ts=stored.timestamp() if stored else None,
            newest_record_ts=newest.timestamp() if newest else None,
            consecutive_empty=quality.consecutive_empty_runs(conn),
        )
        return wm

    @task
    def build_star_schema(wm: dict) -> dict:
        _run_id()
        return star.build_star(wh.connect())

    @task
    def data_quality_checks(built: dict) -> dict:
        ctx = get_current_context()
        run_id = _run_id()
        conn = wh.connect()
        results = t.data_quality_checks(
            conn, run_id, _hour(), ctx["data_interval_end"], MAX_STALENESS
        )
        metrics.safe(metrics.push_dq, results)  # pushed BEFORE failing, so Grafana sees why
        if buggy_swallow_errors():
            # INCIDENT 1 REPRODUCTION: the original pipeline had no data checks at all.
            log.warning("buggy mode: data-quality results recorded but not enforced")
        else:
            quality.enforce(results)  # raises on any error-severity check
        # Duration from when extract started this load (ops.load_runs). Not dag_run.start_date:
        # `airflow dags test` sets that to the logical date, which can be in the future.
        started = conn.execute(
            "SELECT started_at FROM ops.load_runs WHERE run_id = %s", (run_id,)
        ).fetchone()[0]
        metrics.safe(metrics.push_success, (datetime.now(UTC) - started).total_seconds())
        return {r.check: r.passed for r in results}

    pending = extract()
    landed = land_raw(pending)
    checked = validate(landed)
    staged = load_staging(checked)
    merged = merge(staged, checked)
    wm = advance_watermark(merged, checked, landed)
    data_quality_checks(build_star_schema(wm))
