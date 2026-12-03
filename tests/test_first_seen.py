"""core.interaction_first_seen keeps the EARLIEST version of each record, whatever the order."""

from datetime import UTC, datetime, timedelta

import pytest

from pipeline import warehouse as wh
from tests.test_load import conn, pg_available  # noqa: F401

pytestmark = pytest.mark.skipif(not pg_available(), reason="Postgres not running (make up)")

T = datetime(2026, 11, 10, 9, tzinfo=UTC)


def version(updated_at: datetime, length: int, reported: bool = False) -> dict:
    return {
        "record_id": "rec_1",
        "customer_id": "cus_1",
        "customer_phone": "+1-000-000-0001",
        "channel": "sms",
        "agent_id": "agt_0001",
        "region": "west",
        "message_length": length,
        "num_links": 1,
        "contains_payment_request": False,
        "account_age_days": 10,
        "reported_by_customer": reported,
        "is_scam": True,
        "created_at": T,
        "updated_at": updated_at,
    }


def load(c, rows: list[dict], run_id: str) -> None:
    with c.transaction():
        wh.load_staging(c, rows, run_id)
        wh.merge(c)


def first_seen(c) -> tuple:
    return c.execute(
        "SELECT version_updated_at, message_length, reported_by_customer, _run_id"
        " FROM core.interaction_first_seen WHERE record_id = 'rec_1'"
    ).fetchone()


def core_length(c) -> int:
    return c.execute("SELECT message_length FROM core.customer_interactions").fetchone()[0]


def test_a_later_version_updates_core_but_not_first_seen(conn):  # noqa: F811
    load(conn, [version(T, 120)], "run1")
    load(conn, [version(T + timedelta(hours=5), 900, reported=True)], "run2")
    assert core_length(conn) == 900  # core: newest version
    assert first_seen(conn) == (T, 120, False, "run1")  # first seen: as it was at first contact


def test_running_an_hour_twice_changes_nothing(conn):  # noqa: F811
    load(conn, [version(T, 120)], "run1")
    load(conn, [version(T, 120)], "run1-again")
    assert first_seen(conn) == (T, 120, False, "run1")


def test_an_older_hour_reprocessed_after_a_newer_one_wins(conn):  # noqa: F811
    load(conn, [version(T + timedelta(hours=5), 900)], "newer-hour")
    load(conn, [version(T, 120)], "older-hour-reprocessed")
    assert core_length(conn) == 900  # MERGE never rolls core back
    assert first_seen(conn) == (T, 120, False, "older-hour-reprocessed")


def test_two_versions_in_one_batch_keep_the_older(conn):  # noqa: F811
    load(conn, [version(T + timedelta(minutes=30), 300), version(T, 120)], "run1")
    assert first_seen(conn)[:2] == (T, 120)
    assert core_length(conn) == 300
