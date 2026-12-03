"""Pipeline metrics, pushed to the Prometheus Pushgateway.

Why push and not a /metrics endpoint: an Airflow task lives for seconds. Prometheus scrapes
every 15 s, so it would usually find nobody home. The task pushes its numbers to the
Pushgateway (a small always-on service that keeps the LAST value pushed), and Prometheus
scrapes the gateway. The mock CRM API, a long-running server, does the opposite: it exposes
/metrics and Prometheus scrapes it directly. Rule of thumb: services get scraped, batch jobs push.

Each push uses its own grouping key ("kind"), because a push REPLACES everything previously
pushed under the same key. Three groups:

    load     after advance_watermark: row counts, API errors, watermark, empty-run streak
    dq       after data_quality_checks: one 0/1 gauge per check
    success  only when a whole run succeeded: its timestamp and duration
    failure  (pipeline/alerts.py) when a task fails for good

Everything is a gauge ("the value for the latest run"). Prometheus samples it every 15 s, so
the history over time is still there for graphs; the alert rules only need the latest value.
"""

from __future__ import annotations

import os
import time
from collections.abc import Callable
from typing import Any

from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

from pipeline.logs import get_logger

log = get_logger(__name__)
JOB = "crm_pipeline"


def push(kind: str, gauges: dict[str, tuple[str, float]], labelled: list | None = None) -> None:
    """Push gauges {name: (help, value)} under grouping key kind=<kind>. No-op without
    PUSHGATEWAY_URL (tests, the CLI on the host).

    labelled: optional [(name, help, {label: value, ...}, value), ...] for labelled gauges.
    """
    url = os.getenv("PUSHGATEWAY_URL")
    if not url:
        return
    registry = CollectorRegistry()
    for name, (help_text, value) in gauges.items():
        Gauge(name, help_text, registry=registry).set(value)
    made: dict[str, Gauge] = {}
    for name, help_text, labels, value in labelled or []:
        if name not in made:
            made[name] = Gauge(name, help_text, list(labels), registry=registry)
        made[name].labels(**labels).set(value)
    push_to_gateway(url, job=JOB, registry=registry, grouping_key={"kind": kind}, timeout=5)


def push_load(
    *,
    logical_hour_ts: float,
    extracted: int,
    valid: int,
    quarantined: int,
    inserted: int,
    updated: int,
    api_errors: int,
    watermark_ts: float | None,
    newest_record_ts: float | None,
    consecutive_empty: int,
) -> None:
    """After the load.

    newest_record_ts is MAX(updated_at) in core: what consumers actually have. The freshness
    alert uses this, NOT the watermark. The watermark is the pipeline's own claim about how far
    it got, and incident 1 was exactly a watermark that moved while no data arrived.
    watermark_ts is still pushed (read back after GREATEST) for the "bookkeeping" panel.
    """
    gauges = {
        "crm_run_logical_hour_timestamp_seconds": ("Hour the latest load covered", logical_hour_ts),
        "crm_run_rows_extracted": ("Records read from the API by the latest run", extracted),
        "crm_run_rows_valid": ("Records that passed the contract (loaded to staging)", valid),
        "crm_run_rows_quarantined": ("Records rejected by the contract", quarantined),
        "crm_run_quarantine_ratio": (
            "Quarantined / extracted for the latest run",
            quarantined / extracted if extracted else 0.0,
        ),
        "crm_run_rows_inserted": ("New records MERGEd into core", inserted),
        "crm_run_rows_updated": ("Records MERGE updated to a newer version", updated),
        "crm_run_api_errors": ("Non-200 API responses (incl. 429s), latest run", api_errors),
        "crm_consecutive_empty_runs": (
            "Most recent hours in a row (latest run each) that loaded zero valid rows",
            consecutive_empty,
        ),
    }
    if newest_record_ts is not None:
        gauges["crm_newest_record_timestamp_seconds"] = (
            "Newest updated_at actually present in core: freshness of the DATA",
            newest_record_ts,
        )
    if watermark_ts is not None:
        gauges["crm_watermark_timestamp_seconds"] = (
            "Newest updated_at loaded into core (the stored watermark)",
            watermark_ts,
        )
    push("load", gauges)


def push_dq(results: list) -> None:
    push(
        "dq",
        {},
        [
            (
                "crm_dq_check_passed",
                "1 if the data-quality check passed on the latest run, else 0",
                {"check": r.check, "severity": r.severity},
                1.0 if r.passed else 0.0,
            )
            for r in results
        ],
    )


def push_success(duration_s: float) -> None:
    push(
        "success",
        {
            "crm_last_success_timestamp_seconds": ("Unix time a run last succeeded", time.time()),
            "crm_run_duration_seconds": ("Duration of that successful run", duration_s),
        },
    )


def safe(fn: Callable[..., None], *args: Any, **kwargs: Any) -> None:
    """Metrics must never fail a load: a down Pushgateway costs a data point, not an hour."""
    try:
        fn(*args, **kwargs)
    except Exception:
        log.exception("metrics push failed", kind=getattr(fn, "__name__", "?"))
