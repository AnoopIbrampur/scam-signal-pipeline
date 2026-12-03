"""Incremental load against a real Postgres: upsert, idempotency, watermark safety.

Uses a throwaway database `warehouse_test` on the compose Postgres (skipped if it isn't up).
"""

import os
from datetime import UTC, datetime, timedelta

import httpx
import psycopg
import pytest

from mock_crm.app import create_app
from mock_crm.generate import generate
from pipeline import tasks
from pipeline import warehouse as wh
from pipeline.contract import ContractViolation
from pipeline.extract import CrmClient, TransientAPIError
from pipeline.incremental import QUARANTINE, RunConfig, extraction_window, full_reload, run_hour
from pipeline.land import read_batch, read_manifest
from pipeline.storage import MemoryStore

ADMIN_DSN = os.getenv("TEST_PG_ADMIN_DSN", "postgresql://postgres:postgres@localhost:5434/postgres")
TEST_DSN = os.getenv(
    "TEST_WAREHOUSE_DSN", "postgresql://warehouse:warehouse@localhost:5434/warehouse_test"
)
ANCHOR = datetime(2025, 7, 15)
DAY_START = datetime(2025, 7, 14, tzinfo=UTC)


def pg_available():
    try:
        with psycopg.connect(ADMIN_DSN, autocommit=True, connect_timeout=2) as c:
            if not c.execute("SELECT 1 FROM pg_database WHERE datname='warehouse_test'").fetchone():
                c.execute("CREATE DATABASE warehouse_test OWNER warehouse")
        return True
    except Exception:
        return False


pytestmark = pytest.mark.skipif(not pg_available(), reason="Postgres not running (make up)")


@pytest.fixture
def conn():
    c = wh.connect(TEST_DSN)
    for schema in ("staging", "core", "ops", "star", "star_next"):
        c.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    wh.apply_schema(c)
    yield c
    c.close()


@pytest.fixture(scope="module")
def db(tmp_path_factory):
    path = tmp_path_factory.mktemp("crm") / "crm.sqlite"
    generate(path, 6000, seed=5, history_days=2, future_days=1, anchor=ANCHOR)
    return path


@pytest.fixture
def api(db, monkeypatch):
    for var in ("FAIL_RATE", "RATE_LIMIT_RPS", "SCHEMA_VERSION", "OUTAGE", "LATENCY_MS"):
        monkeypatch.delenv(var, raising=False)
    return create_app(db, seed=2)


def client(api):
    return CrmClient("http://crm", transport=httpx.ASGITransport(app=api), page_size=500)


def at(api, when):
    api.state.clock.set(when.replace(tzinfo=None))


def row(i, updated="2025-07-15 10:00:00", **kw):
    r = {
        "record_id": f"rec_{i:09d}",
        "customer_id": "cus_1",
        "customer_phone": "+1-000-555-0000",
        "channel": "chat",
        "agent_id": "agt_1",
        "region": "west",
        "message_length": 10,
        "num_links": 0,
        "contains_payment_request": False,
        "account_age_days": 5,
        "reported_by_customer": False,
        "is_scam": False,
        "created_at": datetime(2025, 7, 15, 9, tzinfo=UTC),
        "updated_at": datetime.fromisoformat(updated).replace(tzinfo=UTC),
    }
    return {**r, **kw}


def merge_rows(conn, rows, run_id="t"):
    with conn.transaction():
        wh.load_staging(conn, rows, run_id)
        return wh.merge(conn)


def target(conn):
    return conn.execute(
        "SELECT record_id, updated_at, message_length FROM core.customer_interactions ORDER BY 1"
    ).fetchall()


# ------------------------------------------------------------------ MERGE semantics


def test_upsert_updates_instead_of_duplicating(conn):
    merge_rows(conn, [row(1), row(2)])
    counts = merge_rows(conn, [row(1, "2025-07-15 12:00:00", message_length=99), row(3)])
    assert (counts.inserted, counts.updated, counts.unchanged) == (1, 1, 0)
    assert [(r[0], r[2]) for r in target(conn)] == [
        ("rec_000000001", 99),
        ("rec_000000002", 10),
        ("rec_000000003", 10),
    ]


def test_same_batch_twice_is_a_no_op(conn):
    merge_rows(conn, [row(1), row(2)])
    before = target(conn)
    counts = merge_rows(conn, [row(1), row(2)])
    assert (counts.inserted, counts.updated, counts.unchanged) == (0, 0, 2)
    assert target(conn) == before


def test_older_version_never_overwrites_newer(conn):
    merge_rows(conn, [row(1, "2025-07-15 12:00:00", message_length=99)])
    counts = merge_rows(conn, [row(1, "2025-07-15 10:00:00", message_length=1)])
    assert counts.unchanged == 1
    assert target(conn)[0][2] == 99


def test_duplicates_inside_one_batch_keep_the_newest(conn):
    counts = merge_rows(
        conn,
        [
            row(1, "2025-07-15 10:00:00", message_length=1),
            row(1, "2025-07-15 11:00:00", message_length=2),
        ],
    )
    assert counts.batch_duplicates == 1 and counts.inserted == 1
    assert target(conn)[0][2] == 2


# ------------------------------------------------------------------ watermark


def test_watermark_never_moves_backwards(conn):
    late = datetime(2025, 7, 15, 12, tzinfo=UTC)
    wh.advance_watermark(conn, late, "a")
    assert wh.advance_watermark(conn, late - timedelta(hours=5), "b") == late


def test_extraction_window_uses_watermark_minus_lookback():
    hour = datetime(2025, 7, 15, 10, tzinfo=UTC)
    cfg = RunConfig(lookback=timedelta(minutes=15))
    assert extraction_window(None, hour, cfg) == (
        hour - timedelta(minutes=15),
        hour + timedelta(hours=1),
    )
    wm = datetime(2025, 7, 15, 6, 40, tzinfo=UTC)  # 3 hours behind: catch up from there
    assert extraction_window(wm, hour, cfg)[0] == datetime(2025, 7, 15, 6, 25, tzinfo=UTC)
    ahead = datetime(2025, 7, 16, 0, 0, tzinfo=UTC)  # a backfill: watermark already past it
    assert extraction_window(ahead, hour, cfg)[0] == hour - timedelta(minutes=15)


def test_backfilling_an_hour_behind_the_watermark_loads_its_data(conn, api):
    """An hour that never ran, with the watermark already past it, must fetch its own window
    (not an empty one) and load its rows."""
    store = MemoryStore()
    at(api, DAY_START + timedelta(hours=5))
    run_hour(DAY_START + timedelta(hours=3), store=store, conn=conn, client=client(api))
    wm = wh.get_watermark(conn)
    s = run_hour(DAY_START + timedelta(hours=1), store=store, conn=conn, client=client(api))
    assert s.extracted > 0 and s.counts.inserted > 0
    assert s.window_start == DAY_START + timedelta(minutes=45)
    assert wh.get_watermark(conn) == wm  # GREATEST: the backfill didn't move it back


def test_failed_merge_does_not_advance_watermark(conn, api, monkeypatch):
    store = MemoryStore()
    at(api, DAY_START + timedelta(hours=2))
    run_hour(DAY_START, store=store, conn=conn, client=client(api))
    wm = wh.get_watermark(conn)
    rows_before = len(target(conn))

    def boom(conn):
        raise RuntimeError("warehouse went away mid-MERGE")

    monkeypatch.setattr(wh, "merge", boom)
    with pytest.raises(RuntimeError):
        run_hour(DAY_START + timedelta(hours=1), store=store, conn=conn, client=client(api))
    assert wh.get_watermark(conn) == wm
    assert len(target(conn)) == rows_before  # staging rolled back with the failed transaction
    status = conn.execute(
        "SELECT status, error FROM ops.load_runs ORDER BY started_at DESC"
    ).fetchone()
    assert status[0] == "failed" and "mid-MERGE" in status[1]


def test_empty_batch_leaves_watermark_alone(conn, api):
    store = MemoryStore()
    at(api, DAY_START + timedelta(hours=2))
    run_hour(DAY_START, store=store, conn=conn, client=client(api))
    wm = wh.get_watermark(conn)
    api.state.chaos.outage = True
    api.state.chaos.return_empty_on_error = True  # the silent trap: 200 OK, no data
    s = run_hour(DAY_START + timedelta(hours=1), store=store, conn=conn, client=client(api))
    assert s.extracted == 0
    assert wh.get_watermark(conn) == wm  # didn't jump to the window end


def test_schema_drift_fails_loudly_and_loads_nothing(conn, api, monkeypatch):
    """Before the fix (adapter off): v2 breaks the contract, nothing is loaded."""
    monkeypatch.setenv("SCHEMA_V2_ADAPTER", "0")
    store = MemoryStore()
    at(api, DAY_START + timedelta(hours=2))
    run_hour(DAY_START, store=store, conn=conn, client=client(api))
    wm, rows_before = wh.get_watermark(conn), len(target(conn))
    api.state.chaos.schema_version = 2
    with pytest.raises(ContractViolation):
        run_hour(DAY_START + timedelta(hours=1), store=store, conn=conn, client=client(api))
    assert wh.get_watermark(conn) == wm
    assert len(target(conn)) == rows_before
    quarantined = [k for k in store.list("quarantine/") if k.endswith(".jsonl.gz")]
    assert quarantined  # the evidence is saved
    q = read_manifest(store, DAY_START + timedelta(hours=1), source=QUARANTINE)
    assert set(q["schema_versions"]) == {"2"}  # describes the original records, all v2


# ------------------------------------------------------------------ end to end


def test_rerunning_an_hour_changes_nothing(conn, api):
    store = MemoryStore()
    at(api, DAY_START + timedelta(hours=3))
    for h in range(3):
        run_hour(DAY_START + timedelta(hours=h), store=store, conn=conn, client=client(api))
    hour1 = DAY_START + timedelta(hours=1)
    before_manifest, before_records = read_batch(store, hour1)
    before = target(conn)

    s = run_hour(hour1, store=store, conn=conn, client=client(api))  # watermark is past hour 1

    after_manifest, after_records = read_batch(store, hour1)
    assert target(conn) == before
    assert s.counts.inserted == 0 and s.counts.updated == 0
    # the rerun re-fetched the SAME window, so the raw partition still holds the same data
    assert after_manifest["window_start"] == before_manifest["window_start"]
    assert after_manifest["window_end"] == before_manifest["window_end"]
    assert len(after_records) == len(before_records) > 0
    assert s.counts.unchanged == len(before_records)


SNAPSHOT_COLS = (
    "SELECT record_id, updated_at, is_scam, reported_by_customer, message_length "
    "FROM core.customer_interactions ORDER BY 1"
)


def incremental_vs_full(conn, api, lookback):
    """24 hourly runs, then one full rebuild over the same span. Returns both tables.

    Each run sees the API one second before the end of its hour. (At exactly the boundary,
    a record whose new version is stamped 00:00:00 would be hidden from BOTH sides of the
    window: the old version is superseded, the new one is outside it.)
    """
    store, cfg = MemoryStore(), RunConfig(lookback=lookback)
    for h in range(24):
        hour = DAY_START + timedelta(hours=h)
        at(api, hour + timedelta(hours=1, seconds=-1))
        run_hour(hour, store=store, conn=conn, client=client(api), cfg=cfg)
    incremental = conn.execute(SNAPSHOT_COLS).fetchall()
    full_reload(
        conn, client(api), since=DAY_START - lookback, until=DAY_START + timedelta(hours=24)
    )
    return incremental, conn.execute(SNAPSHOT_COLS).fetchall()


def test_hourly_incremental_equals_full_reload(conn, api):
    incremental, rebuilt = incremental_vs_full(conn, api, timedelta(minutes=15))
    assert len(incremental) > 1000
    assert incremental == rebuilt
    unchanged = conn.execute(
        "SELECT SUM(rows_unchanged) FROM ops.load_runs WHERE mode='incremental'"
    ).fetchone()[0]
    assert unchanged > 0  # the lookback overlap happened, and MERGE absorbed it


def test_without_lookback_late_arrivals_are_lost_forever(conn, api, db):
    """~1% of versions commit minutes after their updated_at. With no lookback, a run whose
    watermark has already passed their timestamp never asks for them again."""
    incremental, rebuilt = incremental_vs_full(conn, api, timedelta(0))
    lost = {r[0] for r in rebuilt} - {r[0] for r in incremental}
    assert lost, "expected some late-arriving records to be missed"
    import sqlite3

    with sqlite3.connect(db) as lite:
        late = {
            rid
            for (rid,) in lite.execute(
                "SELECT record_id FROM record_versions WHERE visible_at > updated_at"
            )
        }
    assert lost <= late  # every lost record is a late arrival, nothing else


# ------------------------------------------------------------------ task-sized steps (Phase 6)


def test_merge_refuses_another_runs_staging(conn, api):
    """Clearing only `merge` on an older run must not merge a newer run's staging rows."""
    store = MemoryStore()
    at(api, DAY_START + timedelta(hours=3))
    for h, rid in ((0, "run-a"), (1, "run-b")):
        hour = DAY_START + timedelta(hours=h)
        pending = tasks.extract(store, client(api), conn, hour, rid, "1", timedelta(minutes=15))
        tasks.land_raw(store, pending)
        checked = tasks.validate(store, hour, rid, 0.05)
        tasks.load_staging(store, conn, hour, rid)
    with pytest.raises(tasks.StagingOwnershipError, match="Clear from load_staging"):
        tasks.merge(conn, "run-a", checked["valid"])
    assert target(conn) == []  # nothing merged
    assert tasks.merge(conn, "run-b", checked["valid"])["inserted"] == checked["valid"]


def test_extract_retry_leaves_only_the_committed_attempts_files(conn, api):
    store = MemoryStore()
    at(api, DAY_START + timedelta(hours=2))
    lookback = timedelta(minutes=15)
    tasks.extract(store, client(api), conn, DAY_START, "r", "1", lookback)  # then "crashed"
    pending = tasks.extract(store, client(api), conn, DAY_START, "r", "2", lookback)
    manifest = tasks.land_raw(store, pending)
    parts = [k for k in store.list("crm/") if k.endswith(".jsonl.gz")]
    assert parts and all("-r-2-" in k for k in parts)  # attempt 1's orphans were cleaned up
    assert manifest["record_count"] == len(read_batch(store, DAY_START)[1])


def test_start_run_is_an_upsert_for_retries(conn):
    wh.start_run(conn, "same", "airflow")
    wh.finish_run(conn, "same", "failed", error="boom", rows_extracted=5)
    wh.start_run(conn, "same", "airflow")  # Airflow retry: same run id
    assert conn.execute(
        "SELECT status, error, finished_at, rows_extracted FROM ops.load_runs WHERE run_id='same'"
    ).fetchone() == ("running", None, None, None)


def test_load_run_id_is_stable_per_dag_run():
    hour = datetime(2025, 7, 15, 10, 30, tzinfo=UTC)
    a = tasks.load_run_id(hour, "scheduled__2025-07-15T10:00:00+00:00")
    assert a == tasks.load_run_id(hour, "scheduled__2025-07-15T10:00:00+00:00")
    assert a.startswith("20250715T1000Z-")
    assert a != tasks.load_run_id(hour, "manual__2025-07-15T11:02:00+00:00")


def test_rerun_a_day_later_keeps_core_but_raw_shows_todays_api_view(conn, api):
    """Re-extracting an hour asks the API what it holds NOW for that window. Records that got
    a newer version since then no longer show their old version, so the raw partition can
    shrink. Core is unaffected: MERGE never lets an older version replace a newer one."""
    store = MemoryStore()
    at(api, DAY_START + timedelta(hours=3))
    for h in range(3):
        run_hour(DAY_START + timedelta(hours=h), store=store, conn=conn, client=client(api))
    hour1 = DAY_START + timedelta(hours=1)
    _, before_records = read_batch(store, hour1)
    before = target(conn)

    at(api, DAY_START + timedelta(hours=27))  # a day later: more records have newer versions
    s = run_hour(hour1, store=store, conn=conn, client=client(api))

    _, after_records = read_batch(store, hour1)
    assert len(after_records) <= len(before_records)
    assert s.counts.inserted == 0 and s.counts.updated == 0
    assert target(conn) == before


def test_after_the_fix_drifted_hours_reprocess_from_s3_to_the_same_rows(conn, api, monkeypatch):
    """Incident 2 end to end: drift fails the run, the fix is deployed, the failed hour is
    reprocessed from S3 alone, and the warehouse matches what v1 would have loaded."""
    hour = DAY_START + timedelta(hours=1)
    at(api, DAY_START + timedelta(hours=2))
    # what a v1 load of these two hours looks like
    run_hour(DAY_START, store=MemoryStore(), conn=conn, client=client(api))
    run_hour(hour, store=MemoryStore(), conn=conn, client=client(api))
    expected = conn.execute(SNAPSHOT_COLS).fetchall()
    conn.execute("TRUNCATE core.customer_interactions")
    conn.execute("TRUNCATE ops.pipeline_state")

    store = MemoryStore()
    monkeypatch.setenv("SCHEMA_V2_ADAPTER", "0")  # the code before the fix
    run_hour(DAY_START, store=store, conn=conn, client=client(api))
    api.state.chaos.schema_version = 2
    with pytest.raises(ContractViolation):
        run_hour(hour, store=store, conn=conn, client=client(api))

    monkeypatch.setenv("SCHEMA_V2_ADAPTER", "1")  # deploy the fix
    requests_before = api.state.counts["requests"]
    s = run_hour(hour, store=store, conn=conn, reprocess=True)  # from S3, no client at all
    assert api.state.counts["requests"] == requests_before
    assert s.quarantined == 0 and s.valid > 0
    assert conn.execute(SNAPSHOT_COLS).fetchall() == expected  # same rows, no duplicates


def test_buggy_mode_reproduces_the_silent_failure(conn, api, monkeypatch):
    """BUGGY_SWALLOW_ERRORS=1: an outage gives green runs, a watermark that jumps forward,
    and a permanent hole once the API recovers. The fixed code raises instead."""
    store = MemoryStore()
    at(api, DAY_START + timedelta(hours=1, minutes=5))
    run_hour(DAY_START, store=store, conn=conn, client=client(api))

    api.state.chaos.outage = True  # HTTP 500s
    fast = CrmClient("http://crm", transport=httpx.ASGITransport(app=api), max_attempts=2)
    with pytest.raises(TransientAPIError):  # the fixed code: the outage is an error
        run_hour(DAY_START + timedelta(hours=1), store=MemoryStore(), conn=conn, client=fast)

    monkeypatch.setenv("BUGGY_SWALLOW_ERRORS", "1")
    at(api, DAY_START + timedelta(hours=2, minutes=5))
    s = run_hour(DAY_START + timedelta(hours=1), store=store, conn=conn, client=fast)
    assert s.extracted == 0  # "success" with nothing
    assert wh.get_watermark(conn) == DAY_START + timedelta(hours=2)  # jumped to window end

    api.state.chaos.outage = False
    at(api, DAY_START + timedelta(hours=3, minutes=5))
    run_hour(DAY_START + timedelta(hours=2), store=store, conn=conn, client=client(api))
    hole = conn.execute(
        "SELECT COUNT(*) FROM core.customer_interactions "
        "WHERE updated_at >= %s AND updated_at < %s",
        (DAY_START + timedelta(hours=1), DAY_START + timedelta(hours=1, minutes=45)),
    ).fetchone()[0]
    assert hole == 0  # the outage hour's records never arrive (the lookback only covers 15 min)
