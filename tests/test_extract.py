"""Extraction client: completeness under chaos, 429 handling, no swallowed errors."""

import asyncio
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from mock_crm.app import create_app
from mock_crm.generate import generate
from pipeline.extract import CrmClient, PermanentAPIError, TransientAPIError, split_range

ANCHOR = datetime(2025, 7, 15)
START = datetime(2025, 7, 13, tzinfo=UTC)
END = datetime(2025, 7, 16, tzinfo=UTC)


@pytest.fixture(scope="module")
def db(tmp_path_factory):
    path = tmp_path_factory.mktemp("crm") / "crm.sqlite"
    generate(path, 4000, seed=3, history_days=2, future_days=1, anchor=ANCHOR)
    return path


@pytest.fixture
def app(db, monkeypatch):
    for var in ("FAIL_RATE", "RATE_LIMIT_RPS", "SCHEMA_VERSION", "OUTAGE", "LATENCY_MS"):
        monkeypatch.delenv(var, raising=False)
    app = create_app(db, seed=11)
    app.state.clock.set(ANCHOR + timedelta(days=1))  # see the whole timeline
    return app


class FakeSleep:
    """Records requested waits instead of sleeping, so retry tests run instantly."""

    def __init__(self):
        self.waits: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.waits.append(seconds)


def client_for(app, **kw):
    kw.setdefault("sleep", FakeSleep())
    return CrmClient("http://crm", transport=httpx.ASGITransport(app=app), page_size=200, **kw)


def run(coro):
    return asyncio.run(coro)


def ids(result):
    return [r["record_id"] for r in result.records]


def test_split_range_tiles_without_gaps_or_overlap():
    w = split_range(START, START + timedelta(minutes=150), timedelta(hours=1))
    assert [(a.minute, b.minute) for a, b in w] == [(0, 0), (0, 0), (0, 30)]
    assert all(w[i][1] == w[i + 1][0] for i in range(len(w) - 1))


def test_fetches_every_record_exactly_once(app):
    result = run(client_for(app).fetch_range(START, END))
    assert len(ids(result)) == 4000
    assert len(set(ids(result))) == 4000
    assert result.stats.retries == 0


def test_concurrency_level_does_not_change_the_result(app):
    one = run(client_for(app, concurrency=1).fetch_range(START, END))
    many = run(client_for(app, concurrency=16).fetch_range(START, END))
    assert sorted(ids(one)) == sorted(ids(many))


def test_random_500s_are_retried_and_nothing_is_lost(app):
    app.state.chaos.fail_rate = 0.3
    result = run(client_for(app, max_attempts=10).fetch_range(START, END))
    assert len(set(ids(result))) == 4000
    assert result.stats.retries > 0
    assert result.stats.status_counts[500] == result.stats.retries


def test_429_waits_for_retry_after():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(429, headers={"Retry-After": "7"})
        return httpx.Response(200, json={"data": [{"record_id": "r1"}], "next_cursor": None})

    sleep = FakeSleep()
    client = CrmClient("http://crm", transport=httpx.MockTransport(handler), sleep=sleep)
    result = run(client.fetch_range(START, START + timedelta(hours=1)))
    assert ids(result) == ["r1"]
    assert sleep.waits == [7.0]  # waited exactly what the server asked


def test_outage_raises_after_max_attempts_instead_of_returning_nothing(app):
    app.state.chaos.outage = True
    with pytest.raises(TransientAPIError):
        run(client_for(app, max_attempts=3).fetch_range(START, START + timedelta(hours=1)))


def test_permanent_errors_are_not_retried():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(400, json={"error": "bad"})

    client = CrmClient("http://crm", transport=httpx.MockTransport(handler), sleep=FakeSleep())
    with pytest.raises(PermanentAPIError):
        run(client.fetch_range(START, START + timedelta(hours=1)))
    assert calls["n"] == 1


def test_backoff_grows_between_retries():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503)

    sleep = FakeSleep()
    client = CrmClient(
        "http://crm", transport=httpx.MockTransport(handler), sleep=sleep, max_attempts=5
    )
    with pytest.raises(TransientAPIError):
        run(client.fetch_range(START, START + timedelta(hours=1)))
    assert len(sleep.waits) == 4
    assert sleep.waits[-1] > sleep.waits[0]
