"""Shared plumbing for the incident demos (`make demo-silent-failure`, `demo-schema-drift`).

What it gives the demos:
- An isolated sandbox: database `warehouse_demo` and bucket `raw-demo`, wiped at the start of
  each scenario. The main warehouse, its watermark and its S3 data are never touched; every demo
  starts by recording the main warehouse's state and ends by checking it didn't change.
- Real Airflow runs: each hour is `airflow dags test` inside the Airflow container, with
  environment overrides pointing the DAG at the sandbox. Same DAG file, same tasks, same
  callbacks and metrics as production.
- The mock CRM's clock: before each hour, the CRM's clock is set to 5 minutes after the hour
  ends, as if the scheduler had just fired.
- Cleanup in `finally`: wall clock, chaos settings and the main DAG's pause state restored even
  if the demo crashes or you press Ctrl-C.

Demo hours are in the FUTURE (the mock's synthetic timeline runs two weeks past "today"), for two
reasons: they are always after the DAG's start date, even right after `make up`; and after the
demo, the metrics it pushed look newer than real time, so no freshness alert is left firing.
The main DAG's next run overwrites them.
"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import psycopg

from pipeline import warehouse as wh
from pipeline.extract import CrmClient
from pipeline.storage import S3Store

ROOT = Path(__file__).resolve().parent.parent
BASE = os.getenv("CRM_API_URL", "http://localhost:8000")
PROM = os.getenv("PROMETHEUS_URL", "http://localhost:9090")
ADMIN_DSN = os.getenv("PG_ADMIN_DSN", "postgresql://postgres:postgres@localhost:5434/postgres")
MAIN_DSN = os.getenv("WAREHOUSE_DSN", "postgresql://warehouse:warehouse@localhost:5434/warehouse")
DEMO_DB = "warehouse_demo"
DEMO_DSN_HOST = f"postgresql://warehouse:warehouse@localhost:5434/{DEMO_DB}"
DEMO_DSN_DOCKER = f"postgresql://warehouse:warehouse@postgres:5432/{DEMO_DB}"
DEMO_BUCKET = "raw-demo"
DAG = "crm_customers_hourly"
RUN_DELAY = timedelta(minutes=5)

# Every demo run: sandbox warehouse + bucket, no deadline (it crashes `dags test`), and no Airflow
# retries so a failing hour fails in seconds instead of ~15 minutes of backoff.
BASE_ENV = {
    "WAREHOUSE_DSN": DEMO_DSN_DOCKER,
    "RAW_BUCKET": DEMO_BUCKET,
    "DAGRUN_DEADLINE_MINUTES": "0",
    "CRM_TASK_RETRIES": "0",
    "CRM_MAX_ATTEMPTS": "2",
}

failures: list[str] = []


# ---------------------------------------------------------------- output


def say(text: str = "") -> None:
    print(text, flush=True)


def step(text: str) -> None:
    say(f"\n== {text}")


def check(ok: bool, text: str) -> bool:
    """A self-check: printed as PASS/FAIL, and any FAIL makes the demo exit non-zero."""
    say(f"   [{'PASS' if ok else 'FAIL'}] {text}")
    if not ok:
        failures.append(text)
    return ok


def finish(name: str) -> None:
    if failures:
        say(f"\n{name}: {len(failures)} check(s) FAILED:")
        for f in failures:
            say(f"  - {f}")
        sys.exit(1)
    say(f"\n{name}: all checks passed.")


# ---------------------------------------------------------------- the mock CRM


def crm_state() -> dict:
    return httpx.get(f"{BASE}/admin/state", timeout=10).json()


def crm_config(**patch: object) -> None:
    httpx.post(f"{BASE}/admin/config", json=patch, timeout=10).raise_for_status()


def crm_clock(when: datetime) -> None:
    httpx.post(f"{BASE}/admin/clock", json={"now": when.isoformat()}, timeout=10).raise_for_status()


def crm_requests() -> int:
    return int(crm_state()["counts"].get("requests", 0))


# ---------------------------------------------------------------- Airflow


def airflow(*args: str, env: dict[str, str] | None = None) -> subprocess.CompletedProcess:
    cmd = ["docker", "compose", "exec", "-T"]
    for k, v in (env or {}).items():
        cmd += ["-e", f"{k}={v}"]
    cmd += ["airflow", "airflow", *args]
    return subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)


def dag_paused() -> bool:
    out = airflow("dags", "details", DAG, "-o", "json").stdout
    start = out.find("[")
    if start < 0:
        raise RuntimeError(f"could not read the DAG's pause state: {out[-500:]}")
    # the CLI prints is_paused as the STRING "False"/"True"; bool("False") would be True
    return str(json.loads(out[start:])[0]["is_paused"]).lower() == "true"


_seq = [int(time.time()) % 1000]


def run_hour(hour: datetime, extra_env: dict[str, str] | None = None) -> str:
    """Run the DAG for `hour` (the interval [hour, hour+1h)) and return the run's state.

    A manual run covers the last complete interval before its logical date, so the logical date
    is hour+1h plus some seconds. The seconds differ on every call: Airflow allows one run per
    logical date, and the demos replay the same hours more than once.
    """
    crm_clock(hour + timedelta(hours=1) + RUN_DELAY)
    _seq[0] += 7
    logical = hour + timedelta(hours=1, seconds=1 + _seq[0] % 3500)
    res = airflow("dags", "test", DAG, logical.isoformat(), env={**BASE_ENV, **(extra_env or {})})
    # The run's final state from Airflow's own database. (Grepping the test output for
    # "state=success" is wrong: every task that succeeded prints that too.)
    window = (
        "-s",
        (logical - timedelta(minutes=1)).isoformat(),
        "-e",
        (logical + timedelta(minutes=1)).isoformat(),
    )  # filter, so a long run history can't push this run off the list
    out = airflow("dags", "list-runs", DAG, *window, "-o", "json").stdout
    runs = json.loads(out[out.find("[") :]) if "[" in out else []
    for run in runs:
        if run["logical_date"] == logical.isoformat():
            return run["state"]
    (ROOT / "scratch-demo-last.log").write_text(res.stdout + res.stderr)
    return f"unknown (exit {res.returncode}; output in scratch-demo-last.log)"


# ---------------------------------------------------------------- warehouses


def demo_hours(count: int) -> list[datetime]:
    """`count` consecutive hours starting at the next full hour + 1 h (in the future)."""
    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    first = now + timedelta(hours=2)
    return [first + timedelta(hours=i) for i in range(count)]


def fresh_sandbox() -> tuple[psycopg.Connection, S3Store]:
    with psycopg.connect(ADMIN_DSN, autocommit=True) as c:
        if not c.execute("SELECT 1 FROM pg_database WHERE datname=%s", (DEMO_DB,)).fetchone():
            c.execute(f"CREATE DATABASE {DEMO_DB} OWNER warehouse")
    conn = wh.connect(DEMO_DSN_HOST)
    for schema in ("staging", "core", "ops", "star", "star_next"):
        conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    wh.apply_schema(conn)
    store = S3Store(DEMO_BUCKET)
    store.ensure_bucket()
    store.delete(store.list(""))
    return conn, store


def main_fingerprint() -> tuple:
    """Enough of the main warehouse's state to prove a demo didn't write to it. On a fresh clone
    the tables may not exist yet (the first load creates them): that's a state too."""
    with psycopg.connect(MAIN_DSN) as c:
        if c.execute("SELECT to_regclass('ops.load_runs')").fetchone()[0] is None:
            return ("no ops schema yet",)
        runs = c.execute("SELECT count(*), max(started_at) FROM ops.load_runs").fetchone()
        state = c.execute("SELECT * FROM ops.pipeline_state ORDER BY 1").fetchall()
    return runs, state


def wait_for_main_runs(timeout_s: int = 1800) -> None:
    """Pausing stops NEW runs, not one already going. A demo moves the shared mock CRM's clock,
    so it must not start while a scheduled or backfill run of the main DAG is in flight."""
    t0 = time.monotonic()
    while True:
        busy = []
        for state in ("queued", "running"):
            out = airflow("dags", "list-runs", DAG, "--state", state, "-o", "json").stdout
            runs = json.loads(out[out.find("[") :]) if "[" in out else []
            busy += [r["run_id"] for r in runs if not r["run_id"].startswith("manual__")]
        if not busy:
            return
        if time.monotonic() - t0 > timeout_s:
            raise RuntimeError(f"main DAG runs still in flight after {timeout_s} s: {busy}")
        say(f"   waiting for the main DAG's run(s) in flight to finish: {busy}")
        time.sleep(20)


def watermark(conn: psycopg.Connection) -> datetime | None:
    return wh.get_watermark(conn)


def rows_per_hour(conn: psycopg.Connection, hours: list[datetime]) -> dict[datetime, int]:
    """Records in core whose newest version falls in each hour."""
    out = {}
    for h in hours:
        out[h] = conn.execute(
            "SELECT count(*) FROM core.customer_interactions"
            " WHERE updated_at >= %s AND updated_at < %s",
            (h, h + timedelta(hours=1)),
        ).fetchone()[0]
    return out


def record_versions(conn: psycopg.Connection) -> set[tuple[str, datetime]]:
    return set(conn.execute("SELECT record_id, updated_at FROM core.customer_interactions"))


def newest_record(conn: psycopg.Connection) -> datetime | None:
    return conn.execute("SELECT max(updated_at) FROM core.customer_interactions").fetchone()[0]


def duplicates(conn: psycopg.Connection) -> int:
    return conn.execute(
        "SELECT count(*) - count(DISTINCT record_id) FROM core.customer_interactions"
    ).fetchone()[0]


def api_latest(start: datetime, end: datetime) -> dict[str, dict]:
    """Straight from the API, no pipeline: the newest version of every record updated in
    [start, end), as of the mock's current clock. The yardstick for "no data lost"."""
    result = asyncio.run(CrmClient(BASE, max_attempts=6).fetch_range(start, end))
    newest: dict[str, dict] = {}
    for r in result.records:
        if r["updated_at"] > newest.get(r["record_id"], {}).get("updated_at", ""):
            newest[r["record_id"]] = r
    return newest


def _ts(value: str) -> datetime:
    return datetime.strptime(value, "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC)


def api_truth(start: datetime, end: datetime) -> set[tuple[str, datetime]]:
    return {(rid, _ts(r["updated_at"])) for rid, r in api_latest(start, end).items()}


# The business columns compared between the API (v1 shape) and the warehouse.
COMPARED = ("record_id", "customer_phone", "is_scam", "created_at", "updated_at", "channel")


def api_rows(start: datetime, end: datetime) -> set[tuple]:
    """api_latest as comparable tuples. Needs the mock serving schema v1."""
    return {
        (
            rid,
            r["customer_phone"],
            bool(r["is_scam"]),
            _ts(r["created_at"]),
            _ts(r["updated_at"]),
            r["channel"],
        )
        for rid, r in api_latest(start, end).items()
    }


def core_rows(conn: psycopg.Connection) -> set[tuple]:
    return set(conn.execute(f"SELECT {', '.join(COMPARED)} FROM core.customer_interactions"))


def compare_with_api(conn: psycopg.Connection, start: datetime, end: datetime) -> dict:
    """The warehouse vs the API, as of the mock's current clock (end of window + RUN_DELAY).

    One subtlety: a record updated in the window AND again after `end` (but before the clock)
    is, correctly, in the warehouse at its older version: the newer one is the next hour's job.
    The API only serves current versions, so it no longer lists that record for this window.
    Those show up as "extra"; they're accepted only if the API confirms a version after `end`.
    """
    truth, have = api_rows(start, end), core_rows(conn)
    newer_after_end = set(api_latest(end, end + RUN_DELAY))
    extra = have - truth
    return {
        "truth": len(truth),
        "have": len(have),
        "missing": len(truth - have),
        "extra": len(extra),
        "extra_explained": all(row[0] in newer_after_end for row in extra),
    }


# ---------------------------------------------------------------- Prometheus


def prom_value(expr: str) -> float | None:
    r = httpx.get(f"{PROM}/api/v1/query", params={"query": expr}, timeout=10).json()
    result = r["data"]["result"]
    return float(result[0]["value"][1]) if result else None


def alert_state(name: str) -> str | None:
    alerts = httpx.get(f"{PROM}/api/v1/alerts", timeout=10).json()["data"]["alerts"]
    states = {a["state"] for a in alerts if a["labels"]["alertname"] == name}
    return "firing" if "firing" in states else ("pending" if states else None)


def wait_for_alert(name: str, timeout_s: int = 240) -> float | None:
    """Seconds until `name` is firing, or None on timeout."""
    t0 = time.monotonic()
    last = None
    while time.monotonic() - t0 < timeout_s:
        state = alert_state(name)
        if state != last:
            say(f"   {name}: {state or 'inactive'} (t+{time.monotonic() - t0:.0f}s)")
            last = state
        if state == "firing":
            return time.monotonic() - t0
        time.sleep(5)
    return None


def wait_for_clear(name: str, timeout_s: int = 180) -> float | None:
    """Seconds until `name` is no longer pending or firing, or None on timeout."""
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout_s:
        if alert_state(name) is None:
            say(f"   {name}: resolved (t+{time.monotonic() - t0:.0f}s)")
            return time.monotonic() - t0
        time.sleep(5)
    return None


# ---------------------------------------------------------------- setup / teardown


@contextmanager
def demo_session(
    name: str,
    banner: str = "a reproduction on SYNTHETIC data (no real customers, no company code).",
) -> Iterator[None]:
    """Pause the main DAG, quiet the mock's random chaos, and restore everything afterwards."""
    say(f"{name}: {banner}")
    was_paused = dag_paused()
    before = main_fingerprint()
    chaos_before = crm_state()["chaos"]
    if not was_paused:
        airflow("dags", "pause", DAG)
    wait_for_main_runs()
    # deterministic source: no random 500s, no rate limit (the client handles those; not the point)
    crm_config(fail_rate=0.0, rate_limit_rps=0.0, outage=False, schema_version=1)
    try:
        yield
    finally:
        step("Cleanup")
        restore = {k: chaos_before[k] for k in ("fail_rate", "rate_limit_rps", "schema_version")}
        crm_config(**restore, outage=False, return_empty_on_error=False)
        httpx.post(f"{BASE}/admin/clock", json={"mode": "wall"}, timeout=10).raise_for_status()
        if not was_paused:
            airflow("dags", "unpause", DAG)
        say(
            "   mock CRM back on the wall clock, chaos settings restored,"
            f" main DAG {'left paused' if was_paused else 'unpaused again'}"
        )
        check(main_fingerprint() == before, "main warehouse untouched (load_runs, watermark)")
