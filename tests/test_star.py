"""Star schema: every fact resolves, SCD2 history is correct, rebuilds are stable and safe."""

from datetime import timedelta
from pathlib import Path

import psycopg
import pytest

from pipeline import star
from pipeline.incremental import run_hour
from pipeline.storage import MemoryStore
from tests.test_load import DAY_START, api, at, client, conn, db, pg_available  # noqa: F401

pytestmark = pytest.mark.skipif(not pg_available(), reason="Postgres not running (make up)")


@pytest.fixture
def loaded(conn, api):  # noqa: F811
    """Load 2 days of hourly runs into core, then build the star."""
    store = MemoryStore()
    for h in range(-24, 24):
        hour = DAY_START + timedelta(hours=h)
        at(api, hour + timedelta(hours=1, minutes=5))
        run_hour(hour, store=store, conn=conn, client=client(api))
    star.build_star(conn)
    return conn


def one(c, sql):
    return c.execute(sql).fetchone()[0]


def test_one_fact_row_per_interaction(loaded):
    assert one(loaded, "SELECT COUNT(*) FROM star.fact_customer_interaction") == one(
        loaded, "SELECT COUNT(*) FROM core.customer_interactions"
    )


def test_no_fact_falls_back_to_the_unknown_member(loaded):
    for key in ("customer_key", "channel_key", "agent_key", "region_key"):
        n = one(loaded, f"SELECT COUNT(*) FROM star.fact_customer_interaction WHERE {key} = -1")
        assert n == 0, key


def test_scd2_versions_are_contiguous_with_one_current(loaded):
    changed = one(loaded, "SELECT COUNT(*) FROM star.dim_customer WHERE version > 1")
    assert changed > 0, "test data should contain phone changes"
    gaps = one(
        loaded,
        """
        SELECT COUNT(*) FROM (
            SELECT valid_to, lead(valid_from) OVER (PARTITION BY customer_id ORDER BY version) nxt
            FROM star.dim_customer WHERE customer_key <> -1) v
        WHERE nxt IS NOT NULL AND nxt <> valid_to""",
    )
    assert gaps == 0
    not_one_current = one(
        loaded,
        """
        SELECT COUNT(*) FROM (SELECT customer_id FROM star.dim_customer
                              GROUP BY customer_id HAVING SUM(is_current::int) <> 1) x""",
    )
    assert not_one_current == 0


def test_each_fact_points_at_the_phone_valid_at_that_time(loaded):
    wrong = one(
        loaded,
        """
        SELECT COUNT(*)
        FROM star.fact_customer_interaction f
        JOIN star.dim_customer d USING (customer_key)
        JOIN core.customer_interactions c USING (record_id)
        WHERE d.customer_phone <> c.customer_phone""",
    )
    assert wrong == 0


def test_rebuild_keeps_surrogate_keys_stable(loaded):
    keys = loaded.execute(
        "SELECT customer_key, customer_id, version FROM star.dim_customer ORDER BY 1"
    ).fetchall()
    star.build_star(loaded)
    assert (
        loaded.execute(
            "SELECT customer_key, customer_id, version FROM star.dim_customer ORDER BY 1"
        ).fetchall()
        == keys
    )


def test_failed_build_leaves_the_previous_star_in_place(loaded, tmp_path, monkeypatch):
    before = one(loaded, "SELECT COUNT(*) FROM star.fact_customer_interaction")
    for f in sorted(star.STAR_DIR.glob("*.sql")):
        (tmp_path / f.name).write_text(f.read_text())
    (tmp_path / "07_fact.sql").write_text("SELECT this_is_not_valid_sql FROM nowhere;")
    monkeypatch.setattr(star, "STAR_DIR", Path(tmp_path))
    with pytest.raises(psycopg.Error):
        star.build_star(loaded)
    assert one(loaded, "SELECT COUNT(*) FROM star.fact_customer_interaction") == before
