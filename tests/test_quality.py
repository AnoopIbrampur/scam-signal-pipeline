"""Data-quality checks: they pass on good data and catch stale, empty and invalid data."""

from datetime import timedelta

import pytest

from pipeline import quality, star
from pipeline.incremental import full_reload, run_hour
from pipeline.storage import MemoryStore
from tests.test_load import DAY_START, api, at, client, conn, db, pg_available  # noqa: F401

pytestmark = pytest.mark.skipif(not pg_available(), reason="Postgres not running (make up)")
TWO_HOURS = timedelta(hours=2)


def run(conn, api, store, h):  # noqa: F811
    hour = DAY_START + timedelta(hours=h)
    at(api, hour + timedelta(hours=1, minutes=5))
    return run_hour(hour, store=store, conn=conn, client=client(api))


@pytest.fixture
def eight_hours(conn, api):  # noqa: F811
    store = MemoryStore()
    summaries = [run(conn, api, store, h) for h in range(8)]
    star.build_star(conn)
    return store, summaries


def checks_for(conn, s, end_offset=timedelta(hours=1)):  # noqa: F811
    return {
        r.check: r
        for r in quality.run_checks(conn, s.run_id, s.hour, s.hour + end_offset, TWO_HOURS)
    }


def test_all_checks_pass_on_good_data(conn, eight_hours):  # noqa: F811
    _, summaries = eight_hours
    results = checks_for(conn, summaries[-1])
    assert set(results) == {
        "freshness",
        "volume_nonzero",
        "volume_vs_trailing_avg",
        "no_duplicate_record_ids",
        "null_rate_key_columns",
        "accepted_values",
        "star_fact_matches_core",
    }
    assert all(r.passed for r in results.values()), [r for r in results.values() if not r.passed]
    quality.enforce(list(results.values()))  # doesn't raise
    saved = conn.execute("SELECT COUNT(*), bool_and(passed) FROM ops.dq_results").fetchone()
    assert saved == (7, True)
    checks_for(conn, summaries[-1])  # re-running a run's checks replaces its rows
    assert conn.execute("SELECT COUNT(*) FROM ops.dq_results").fetchone()[0] == 7


def test_stale_data_is_an_error(conn, eight_hours):  # noqa: F811
    _, summaries = eight_hours
    results = checks_for(conn, summaries[-1], end_offset=timedelta(hours=4))
    assert not results["freshness"].passed
    with pytest.raises(quality.DataQualityError, match="freshness"):
        quality.enforce(list(results.values()))


def test_an_empty_hour_warns_but_does_not_fail_the_run(conn, api, eight_hours):  # noqa: F811
    store, _ = eight_hours
    api.state.chaos.outage = True
    api.state.chaos.return_empty_on_error = True  # the silent trap: 200 OK, no rows
    s = run(conn, api, store, 8)
    star.build_star(conn)
    results = checks_for(conn, s)
    assert results["volume_nonzero"].passed is False
    assert results["volume_nonzero"].severity == "warn"
    quality.enforce(list(results.values()))  # one quiet hour: still green; alerting decides
    assert quality.consecutive_empty_runs(conn) == 1
    run(conn, api, store, 9)
    assert quality.consecutive_empty_runs(conn) == 2  # -> the Prometheus alert fires


def test_consecutive_empty_ignores_reloads_and_resets_on_data(conn, api, eight_hours):  # noqa: F811
    store, _ = eight_hours
    api.state.chaos.outage = api.state.chaos.return_empty_on_error = True
    run(conn, api, store, 8)
    api.state.chaos.outage = api.state.chaos.return_empty_on_error = False
    full_reload(conn, client(api), DAY_START, DAY_START + timedelta(hours=2))  # not hourly
    assert quality.consecutive_empty_runs(conn) == 1
    run(conn, api, store, 8)  # rerun of the empty hour, now with data: latest run per hour wins
    assert quality.consecutive_empty_runs(conn) == 0


def test_invalid_values_are_caught(conn, eight_hours):  # noqa: F811
    _, summaries = eight_hours
    s = summaries[-1]
    conn.execute(
        "UPDATE core.customer_interactions SET channel = 'fax' WHERE record_id = "
        "(SELECT record_id FROM core.customer_interactions WHERE updated_at >= %s "
        "AND updated_at < %s LIMIT 1)",
        (s.hour, s.hour + timedelta(hours=1)),
    )
    results = checks_for(conn, s)
    assert results["accepted_values"].passed is False
    assert results["accepted_values"].observed == 1
