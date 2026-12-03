"""What happens when a task gives up (after all its retries): tell someone, loudly.

Three channels, each independent, so one broken channel can't silence the others:

    1. log         always; shows up in the task log in the Airflow UI
    2. metric      pushed to the Prometheus Pushgateway; Grafana/alerts read it (Phase 7)
    3. Slack       only if SLACK_WEBHOOK_URL is set (it isn't, by default)

Plus: mark the hour's row in ops.load_runs as failed, so the warehouse's own run log agrees
with Airflow.

This is the one place in the pipeline that deliberately swallows exceptions. A callback that
crashes would replace the real error in the logs with its own. The incident this project
reproduces was caused by swallowed errors; here swallowing is correct because the original
failure has ALREADY been raised and recorded. We only lose a notification, never data.
"""

from __future__ import annotations

import os
import time
from typing import Any

import httpx
from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

from pipeline.logs import get_logger
from pipeline.timeutil import parse_utc

log = get_logger(__name__)
JOB = "crm_pipeline"


def push_failure_metric(dag_id: str, task_id: str, logical_hour: str) -> None:
    """Gauges, not counters: the Pushgateway keeps the LAST pushed value per group.

    "When did this task last fail" is a gauge that never decreases, which is exactly what an
    alert rule like `time() - crm_task_last_failure_timestamp_seconds < 3600` needs.
    """
    url = os.getenv("PUSHGATEWAY_URL")
    if not url:
        return
    registry = CollectorRegistry()
    labels = ["dag_id", "task_id"]
    last = Gauge(
        "crm_task_last_failure_timestamp_seconds",
        "Unix time a task last failed after all retries",
        labels,
        registry=registry,
    )
    hour = Gauge(
        "crm_task_last_failure_logical_hour_seconds",
        "The logical hour (data interval start) of that failed run",
        labels,
        registry=registry,
    )
    last.labels(dag_id, task_id).set(time.time())
    hour.labels(dag_id, task_id).set(parse_utc(logical_hour).timestamp())
    push_to_gateway(
        url,
        job=JOB,
        registry=registry,
        grouping_key={"dag_id": dag_id, "task_id": task_id, "kind": "failure"},
        timeout=5,
    )


def post_slack(text: str) -> None:
    url = os.getenv("SLACK_WEBHOOK_URL")
    if url:
        httpx.post(url, json={"text": text}, timeout=5).raise_for_status()


# Tasks after advance_watermark: by then the rows ARE merged and the watermark has moved, so
# the run log must not just say "failed" (that would suggest the hour wasn't loaded).
POST_LOAD_TASKS = {"build_star_schema", "data_quality_checks"}


def mark_load_failed(load_run_id: str, task_id: str, error: str) -> None:
    from pipeline import warehouse as wh

    status = "post_load_failed" if task_id in POST_LOAD_TASKS else "failed"
    with wh.connect() as conn:
        wh.finish_run(conn, load_run_id, status, error=f"{task_id}: {error}"[:2000])


def task_failed(
    *, dag_id: str, task_id: str, logical_hour: str, load_run_id: str, error: str, log_url: str
) -> list[str]:
    """Run every channel; return the ones that themselves failed (for the log, and tests)."""
    log.error(
        "ALERT %s.%s failed for hour %s (load run %s): %s | %s",
        dag_id,
        task_id,
        logical_hour,
        load_run_id,
        error,
        log_url,
    )
    broken = []
    steps: list[tuple[str, Any]] = [
        ("metric", lambda: push_failure_metric(dag_id, task_id, logical_hour)),
        ("load_runs", lambda: mark_load_failed(load_run_id, task_id, error)),
        (
            "slack",
            lambda: post_slack(
                f":rotating_light: `{dag_id}.{task_id}` failed for hour {logical_hour}: "
                f"{error[:300]}\n{log_url}"
            ),
        ),
    ]
    for name, step in steps:
        try:
            step()
        except Exception:  # see module docstring: never let an alert mask the failure
            log.exception("alert channel %s failed", name)
            broken.append(name)
    return broken


def deadline_missed(**kwargs: object) -> None:
    """DeadlineAlert callback: the run is still going (or queued) long after it should be."""
    log.error("ALERT deadline missed: %s", kwargs)
    try:
        url = os.getenv("PUSHGATEWAY_URL")
        if url:
            registry = CollectorRegistry()
            g = Gauge(
                "crm_dagrun_last_deadline_miss_timestamp_seconds",
                "Unix time a DAG run last missed its deadline",
                registry=registry,
            )
            g.set(time.time())
            push_to_gateway(
                url, job=JOB, registry=registry, grouping_key={"kind": "deadline"}, timeout=5
            )
        post_slack(f":hourglass: crm_customers_hourly missed its deadline: {kwargs}")
    except Exception:
        log.exception("deadline alert channel failed")
