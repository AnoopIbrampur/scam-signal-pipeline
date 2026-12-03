"""Behaviour of the mock CRM API: pagination, simulated clock, record versions, chaos knobs."""

import sqlite3
from datetime import datetime

import pytest
from fastapi.testclient import TestClient

from mock_crm.app import create_app
from mock_crm.generate import generate

SIZE = 3000
ANCHOR = datetime(2025, 7, 15, 0, 0, 0)
END = "2025-07-16 00:00:00"  # anchor + future_days=1


@pytest.fixture(scope="module")
def db(tmp_path_factory):
    path = tmp_path_factory.mktemp("crm") / "crm.sqlite"
    generate(path, SIZE, seed=7, history_days=2, future_days=1, anchor=ANCHOR)
    return path


@pytest.fixture
def client(db, monkeypatch):
    for var in ("FAIL_RATE", "RATE_LIMIT_RPS", "SCHEMA_VERSION", "OUTAGE", "LATENCY_MS"):
        monkeypatch.delenv(var, raising=False)
    c = TestClient(create_app(db, seed=1))
    c.post("/admin/clock", json={"now": END})
    return c


def sql(db, query, *args):
    with sqlite3.connect(db) as conn:
        return conn.execute(query, args).fetchall()


def fetch_all(client, **params):
    rows, cursor = [], None
    while True:
        resp = client.get("/customers", params={**params, "limit": 250, "cursor": cursor})
        assert resp.status_code == 200, resp.text
        body = resp.json()
        rows += body["data"]
        cursor = body["next_cursor"]
        if cursor is None:
            return rows


def test_pagination_returns_every_record_once_in_order(client):
    rows = fetch_all(client, updated_since="2000-01-01")
    ids = [r["record_id"] for r in rows]
    assert len(ids) == SIZE
    assert len(set(ids)) == SIZE
    keys = [(r["updated_at"], r["record_id"]) for r in rows]
    assert keys == sorted(keys)


def test_clock_hides_records_from_the_future(client, db):
    client.post("/admin/clock", json={"now": "2025-07-15 00:00:00"})
    rows = fetch_all(client)
    # a record is visible if any of its versions has become visible by then
    expected = sql(
        db,
        "SELECT COUNT(DISTINCT record_id) FROM record_versions WHERE visible_at <= ?",
        "2025-07-15 00:00:00",
    )[0][0]
    assert len(rows) == expected
    assert 0 < expected < SIZE


def test_updated_record_shows_the_version_current_at_now(client, db):
    rec_id, v1_ts, v2_ts = sql(
        db,
        "SELECT a.record_id, a.updated_at, b.updated_at FROM record_versions a "
        "JOIN record_versions b ON a.record_id=b.record_id AND b.version=2 "
        "WHERE a.version=1 AND a.updated_at < '2025-07-14' LIMIT 1",
    )[0]

    client.post("/admin/clock", json={"now": v1_ts})
    before = [r for r in fetch_all(client, updated_since=v1_ts) if r["record_id"] == rec_id]
    client.post("/admin/clock", json={"now": v2_ts})
    after = [r for r in fetch_all(client, updated_since=v1_ts) if r["record_id"] == rec_id]

    assert [r["updated_at"] for r in before] == [v1_ts]
    assert [r["updated_at"] for r in after] == [v2_ts]  # one row: latest version only


def test_updated_since_and_before_bound_the_window(client):
    rows = fetch_all(
        client, updated_since="2025-07-14T10:00:00Z", updated_before="2025-07-14T11:00:00Z"
    )
    assert rows
    assert all("2025-07-14 10:00:00" <= r["updated_at"] < "2025-07-14 11:00:00" for r in rows)


def test_schema_v2_drifts_format_names_and_types(client):
    client.post("/admin/config", json={"schema_version": 2})
    row = client.get("/customers", params={"limit": 1}).json()["data"][0]
    assert row["updated_at"].endswith("Z") and "T" in row["updated_at"]
    assert "phone_number" in row and "customer_phone" not in row
    assert isinstance(row["is_scam"], bool)
    assert row["created_at"].count(" ") == 1  # only updated_at drifted


def test_schema_v1_shape(client):
    row = client.get("/customers", params={"limit": 1}).json()["data"][0]
    assert row["is_scam"] in (0, 1) and not isinstance(row["is_scam"], bool)
    assert row["customer_phone"].startswith("+1-000-")  # area code 000: never a real number


def test_outage_returns_500(client):
    client.post("/admin/config", json={"outage": True})
    assert client.get("/customers").status_code == 500


def test_return_empty_on_error_hides_the_outage(client):
    client.post("/admin/config", json={"outage": True, "return_empty_on_error": True})
    resp = client.get("/customers")
    assert resp.status_code == 200
    assert resp.json() == {"data": [], "next_cursor": None}
    assert client.get("/admin/state").json()["counts"]["empty_200"] == 1


def test_rate_limit_returns_429_with_retry_after(client):
    client.post("/admin/config", json={"rate_limit_rps": 0.5, "rate_limit_burst": 2})
    codes = [client.get("/customers", params={"limit": 1}).status_code for _ in range(3)]
    assert codes == [200, 200, 429]
    resp = client.get("/customers", params={"limit": 1})
    assert int(resp.headers["Retry-After"]) >= 1


def test_bad_inputs_are_rejected(client):
    assert client.get("/customers", params={"cursor": "garbage!"}).status_code == 400
    assert client.get("/customers", params={"updated_since": "yesterday"}).status_code == 400
    assert client.get("/customers", params={"limit": 5000}).status_code == 422


def test_new_records_arriving_mid_pagination_cause_no_skips(client):
    """Why keyset pagination: offset paging would shift when rows are added mid-scan."""
    client.post("/admin/clock", json={"now": "2025-07-15 00:00:00"})
    first = client.get("/customers", params={"limit": 500}).json()
    client.post("/admin/clock", json={"advance_minutes": 120})  # new records + updates appear

    cont, cursor = [], first["next_cursor"]
    while cursor:
        body = client.get("/customers", params={"limit": 500, "cursor": cursor}).json()
        cont += body["data"]
        cursor = body["next_cursor"]
    seen = first["data"] + cont
    fresh = fetch_all(client)  # a brand-new scan at the new time

    # No skips: everything a fresh scan sees, the interrupted scan also saw.
    assert {r["record_id"] for r in fresh} <= {r["record_id"] for r in seen}
    # A record can appear twice only if it was UPDATED in between (newer updated_at).
    # That's correct API behaviour; the warehouse MERGE (Phase 4) keeps the newest.
    by_id: dict[str, list[str]] = {}
    for r in seen:
        by_id.setdefault(r["record_id"], []).append(r["updated_at"])
    for stamps in by_id.values():
        assert len(stamps) == len(set(stamps))


def test_health(client, tmp_path):
    assert client.get("/health").status_code == 200
    assert TestClient(create_app(tmp_path / "missing.sqlite")).get("/health").status_code == 503


def test_metrics_endpoint_reports_responses_and_source_clock(tmp_path):
    from datetime import datetime

    from fastapi.testclient import TestClient

    from mock_crm.app import create_app

    db = tmp_path / "crm.sqlite"
    generate(db, 200, seed=1, history_days=1, future_days=1, anchor=datetime(2025, 7, 15))
    app = create_app(db, seed=1)
    create_app(db, seed=2)  # a second app must not clash in the registry
    c = TestClient(app)
    app.state.clock.set(datetime(2025, 7, 15, 10))
    c.get("/customers", params={"limit": 5})
    body = c.get("/metrics").text
    assert 'crm_api_responses_total{outcome="200"}' in body
    assert "crm_source_now_timestamp_seconds 1.7525736e+09" in body
