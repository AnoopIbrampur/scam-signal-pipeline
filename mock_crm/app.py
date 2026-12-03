"""Mock CRM API (FastAPI). Serves SYNTHETIC customer-interaction records.

    GET  /customers?updated_since=<ts>&updated_before=<ts>&cursor=<c>&limit=<n>
    GET  /health
    GET  /admin/state          current chaos settings, clock, request counters
    POST /admin/config         change chaos settings at runtime (partial JSON)
    POST /admin/clock          set / advance / un-freeze the simulated clock
    POST /admin/reset          back to env-var defaults, counters cleared

Run locally:  CRM_DB_PATH=data/crm.sqlite uv run uvicorn mock_crm.app:app --port 8000
"""

from __future__ import annotations

import asyncio
import os
import random
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, generate_latest
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily
from pydantic import BaseModel

from mock_crm.chaos import Chaos, SimClock, TokenBucket
from mock_crm.generate import TS_FORMAT
from mock_crm.store import Cursor, InvalidCursorError, dataset_meta, fetch_page

BOOL_FIELDS = ("contains_payment_request", "reported_by_customer")


def parse_ts(value: str, name: str) -> str:
    """Accept any ISO-8601-ish timestamp from clients; normalise to stored UTC format."""
    try:
        dt = datetime.fromisoformat(value)
    except ValueError as exc:
        raise HTTPException(400, f"{name} is not a valid timestamp: {value!r}") from exc
    if dt.tzinfo is not None:
        dt = dt.astimezone(UTC).replace(tzinfo=None)
    return dt.strftime(TS_FORMAT)


def serialize(row: dict, schema_version: int) -> dict:
    """Shape a stored row as the API returns it.

    v1 (original):  updated_at "2025-07-15 14:30:00", customer_phone, is_scam 0/1
    v2 (drifted):   updated_at "2025-07-15T14:30:00Z", phone_number,  is_scam true/false
    v2 is unannounced: same endpoint, same 200 OK, no version field. Like the real incident.
    """
    out = dict(row)
    for f in BOOL_FIELDS:
        out[f] = bool(out[f])
    if schema_version == 2:
        out["updated_at"] = out["updated_at"].replace(" ", "T") + "Z"
        out["phone_number"] = out.pop("customer_phone")
        out["is_scam"] = bool(out["is_scam"])
    return out


class ConfigPatch(BaseModel):
    fail_rate: float | None = None
    rate_limit_rps: float | None = None
    rate_limit_burst: int | None = None
    latency_ms: int | None = None
    schema_version: Literal[1, 2] | None = None
    outage: bool | None = None
    return_empty_on_error: bool | None = None


class ClockChange(BaseModel):
    mode: Literal["wall", "manual"] | None = None
    now: str | None = None  # set a specific time (implies manual)
    advance_minutes: float | None = None  # move a manual clock forward


class _ApiCollector:
    """Turns the app's own state into Prometheus metrics at scrape time.

    A custom collector on a per-app registry (not module-level Counters on the default
    registry), so tests can create many apps without "duplicated timeseries" errors.
    """

    def __init__(self, state: object) -> None:
        self.state = state

    def collect(self) -> object:
        st = self.state
        c = CounterMetricFamily(
            "crm_api_responses",
            "Responses served by the mock CRM API, by outcome",
            labels=["outcome"],
        )
        for outcome, n in sorted(st.counts.items()):
            if outcome != "requests":
                c.add_metric([outcome], n)
        yield c
        # The source system's idea of "now". In wall mode this is real time; demos switch the
        # clock to manual and jump it forward, and the freshness alert follows (Phase 8).
        yield GaugeMetricFamily(
            "crm_source_now_timestamp_seconds",
            "Current time in the CRM (simulated clock; equals real time in wall mode)",
            value=st.clock.now().replace(tzinfo=UTC).timestamp(),
        )
        yield GaugeMetricFamily(
            "crm_api_schema_version",
            "Payload schema version being served",
            value=st.chaos.schema_version,
        )
        yield GaugeMetricFamily(
            "crm_api_outage", "1 while the simulated outage is on", value=float(st.chaos.outage)
        )


def create_app(db_path: Path | None = None, seed: int | None = None) -> FastAPI:
    db = db_path or Path(os.getenv("CRM_DB_PATH", "data/crm.sqlite"))
    app = FastAPI(title="Mock CRM API (synthetic data)")
    state = app.state
    state.rng = random.Random(seed)
    # ONE thread for all SQLite reads. Measured in this container: 8 threads querying SQLite
    # at once dropped throughput ~18x (python -m mock_crm.sqlite_contention), mostly from
    # per-row GIL hand-offs inside sqlite3. One thread avoids that; the event loop still
    # never blocks on the DB.
    db_thread = ThreadPoolExecutor(max_workers=1, thread_name_prefix="sqlite")

    def reset() -> None:
        state.chaos = Chaos.from_env()
        state.bucket = TokenBucket(state.chaos.rate_limit_rps or 1, state.chaos.rate_limit_burst)
        state.clock = SimClock()
        state.counts = Counter()

    reset()
    registry = CollectorRegistry()
    registry.register(_ApiCollector(state))

    @app.get("/metrics")
    def metrics() -> Response:
        return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)

    @app.get("/health")
    def health() -> JSONResponse:
        if not db.exists():
            return JSONResponse({"status": "no dataset yet"}, status_code=503)
        return JSONResponse({"status": "ok"})

    @app.get("/customers")
    async def customers(
        updated_since: str | None = None,
        updated_before: str | None = None,
        cursor: str | None = None,
        limit: int = Query(500, ge=1, le=1000),
    ) -> JSONResponse:
        chaos: Chaos = state.chaos
        state.counts["requests"] += 1

        if chaos.latency_ms:
            # asyncio.sleep yields to the event loop: other requests keep being served.
            # time.sleep here would freeze the whole server (see LEARNING.md, Phase 2).
            await asyncio.sleep(chaos.latency_ms / 1000)

        if chaos.rate_limit_rps > 0:
            wait = state.bucket.take()
            if wait > 0:
                state.counts["429"] += 1
                retry_after = str(max(1, round(wait)))
                return JSONResponse(
                    {"error": "rate limit exceeded"}, 429, headers={"Retry-After": retry_after}
                )

        if chaos.outage or state.rng.random() < chaos.fail_rate:
            if chaos.return_empty_on_error:
                state.counts["empty_200"] += 1
                return JSONResponse({"data": [], "next_cursor": None})  # the silent trap
            state.counts["500"] += 1
            return JSONResponse({"error": "internal server error"}, 500)

        try:
            cur = Cursor.decode(cursor) if cursor else None
        except InvalidCursorError as exc:
            raise HTTPException(400, str(exc)) from exc
        since = parse_ts(updated_since, "updated_since") if updated_since else None
        before = parse_ts(updated_before, "updated_before") if updated_before else None

        # SQLite calls block, so run them on the DB thread and keep the event loop free.
        query = partial(fetch_page, db, state.clock.now_str(), since, before, cur, limit)
        page = await asyncio.get_running_loop().run_in_executor(db_thread, query)
        state.counts["200"] += 1
        data = [serialize(r, chaos.schema_version) for r in page.rows]
        return JSONResponse({"data": data, "next_cursor": page.next_cursor})

    @app.get("/admin/state")
    def admin_state() -> dict:
        return {
            "chaos": state.chaos.as_dict(),
            "clock": {"mode": state.clock.mode, "now": state.clock.now_str()},
            "counts": dict(state.counts),
            "dataset": dataset_meta(db) if db.exists() else None,
        }

    @app.post("/admin/config")
    def admin_config(patch: ConfigPatch) -> dict:
        for key, value in patch.model_dump(exclude_none=True).items():
            setattr(state.chaos, key, value)
        state.bucket = TokenBucket(state.chaos.rate_limit_rps or 1, state.chaos.rate_limit_burst)
        return state.chaos.as_dict()

    @app.post("/admin/clock")
    def admin_clock(change: ClockChange) -> dict:
        clock: SimClock = state.clock
        if change.now:
            clock.set(datetime.strptime(parse_ts(change.now, "now"), TS_FORMAT))
        elif change.mode == "manual":
            clock.set(clock.now())  # freeze at the current moment
        elif change.mode == "wall":
            clock.mode, clock.manual_now = "wall", None
        if change.advance_minutes:
            clock.advance(change.advance_minutes)
        return {"mode": clock.mode, "now": clock.now_str()}

    @app.post("/admin/reset")
    def admin_reset() -> dict:
        reset()
        return {"status": "reset"}

    @app.exception_handler(HTTPException)
    async def http_error(_: Request, exc: HTTPException) -> JSONResponse:
        return JSONResponse({"error": exc.detail}, exc.status_code)

    return app


app = create_app()
