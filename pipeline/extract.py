"""Extract records from the CRM API: async, concurrent, with retries that respect 429s.

How a range is fetched:
  1. Split [start, end) into windows (default 1 hour).
  2. Each window is paged through with the cursor, one page after another, because
     you can't ask for page N+1 before page N has told you its cursor.
  3. Windows run concurrently, at most `concurrency` at a time (an asyncio.Semaphore).

Errors are never swallowed. Transient ones (429, 5xx, timeouts, dropped connections) are
retried with backoff; anything else, or running out of attempts, raises. The caller
(the Airflow task) then fails, which is the point: a red task is better than a green one
with no data.
"""

from __future__ import annotations

import asyncio
import os
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

import httpx
from tenacity import (
    AsyncRetrying,
    RetryCallState,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
    wait_random,
)

from pipeline.logs import get_logger


def buggy_swallow_errors() -> bool:
    """Replays incident 1's bugs (demo only; see tasks.advance_watermark too)."""
    return os.getenv("BUGGY_SWALLOW_ERRORS") == "1"


log = get_logger(__name__)


class TransientAPIError(Exception):
    """Worth retrying: the same request may well succeed later."""

    def __init__(self, status: int, retry_after: float | None = None) -> None:
        super().__init__(f"transient API error: HTTP {status}")
        self.status = status
        self.retry_after = retry_after


class PermanentAPIError(Exception):
    """Not worth retrying (400, 401, 404...): a bug or a config problem. Fail now."""


RETRYABLE = (TransientAPIError, httpx.TransportError)  # TransportError covers timeouts too

# 0.5s, 1s, 2s, 4s ... capped at 30s, plus up to 0.5s of random jitter so many clients don't
# retry in lockstep. (Built from two old, stable pieces rather than wait_exponential_jitter,
# whose arguments changed between tenacity versions: Airflow's constraints pin an older one.)
_backoff = wait_exponential(multiplier=0.5, max=30) + wait_random(0, 0.5)


def wait_for_retry(state: RetryCallState) -> float:
    """Honour the server's Retry-After on a 429; otherwise exponential backoff with jitter.

    Backoff: ~0.5s, 1s, 2s, 4s... plus random jitter, so many clients that failed at the same
    moment don't all retry at the same moment too (a "thundering herd").
    """
    exc = state.outcome.exception() if state.outcome else None
    if isinstance(exc, TransientAPIError) and exc.retry_after is not None:
        return exc.retry_after
    return _backoff(state)


def to_api_ts(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def split_range(
    start: datetime, end: datetime, window: timedelta
) -> list[tuple[datetime, datetime]]:
    """Half-open windows [a, b) that tile [start, end) with no gaps and no overlap."""
    windows = []
    a = start
    while a < end:
        b = min(a + window, end)
        windows.append((a, b))
        a = b
    return windows


@dataclass
class ExtractStats:
    requests: int = 0
    pages: int = 0
    records: int = 0
    retries: int = 0
    status_counts: Counter = field(default_factory=Counter)

    @property
    def api_errors(self) -> int:
        return sum(n for s, n in self.status_counts.items() if s != 200)


@dataclass
class ExtractResult:
    pages: list[list[dict]]  # raw API pages, kept as pages so they can be landed as-is (Phase 3)
    stats: ExtractStats

    @property
    def records(self) -> list[dict]:
        return [r for page in self.pages for r in page]


class CrmClient:
    """Async client for the CRM's GET /customers endpoint."""

    def __init__(
        self,
        base_url: str,
        *,
        concurrency: int = 8,
        page_size: int = 1000,
        max_attempts: int = 6,
        timeout_s: float = 30.0,
        transport: httpx.AsyncBaseTransport | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self.base_url = base_url
        self.concurrency = concurrency
        self.page_size = page_size
        self.max_attempts = max_attempts
        self.timeout_s = timeout_s
        self.transport = transport  # tests pass the FastAPI app in-process here
        self.sleep = sleep  # tests pass a fake sleep so retries don't actually wait

    async def fetch_range(
        self, start: datetime, end: datetime, window: timedelta = timedelta(hours=1)
    ) -> ExtractResult:
        stats = ExtractStats()
        semaphore = asyncio.Semaphore(self.concurrency)
        async with httpx.AsyncClient(
            base_url=self.base_url, timeout=self.timeout_s, transport=self.transport
        ) as client:

            async def one_window(a: datetime, b: datetime) -> list[list[dict]]:
                async with semaphore:  # at most `concurrency` windows in flight
                    try:
                        return await self._fetch_window(client, a, b, stats)
                    except Exception as exc:
                        if not buggy_swallow_errors():
                            raise
                        # INCIDENT 1 REPRODUCTION (BUGGY_SWALLOW_ERRORS=1, demo only): the
                        # original code logged the error and carried on with no rows, so the
                        # run "succeeded". Never enable this outside `make demo-silent-failure`.
                        log.error("window failed; continuing with no rows", error=repr(exc))
                        return []

            # gather runs all windows concurrently and raises if ANY of them fails.
            results = await asyncio.gather(
                *(one_window(a, b) for a, b in split_range(start, end, window))
            )
        pages = [page for window_pages in results for page in window_pages]
        stats.records = sum(len(p) for p in pages)
        return ExtractResult(pages, stats)

    async def _fetch_window(
        self, client: httpx.AsyncClient, start: datetime, end: datetime, stats: ExtractStats
    ) -> list[list[dict]]:
        params: dict[str, str | int] = {
            "updated_since": to_api_ts(start),
            "updated_before": to_api_ts(end),
            "limit": self.page_size,
        }
        pages: list[list[dict]] = []
        while True:
            body = await self._get_with_retry(client, params, stats)
            if body["data"]:
                pages.append(body["data"])
            stats.pages += 1
            if not body.get("next_cursor"):
                return pages
            params["cursor"] = body["next_cursor"]

    async def _get_with_retry(
        self, client: httpx.AsyncClient, params: dict, stats: ExtractStats
    ) -> dict:
        def count_retry(state: RetryCallState) -> None:
            stats.retries += 1
            log.warning(
                "retrying after %s (attempt %d/%d)",
                state.outcome.exception() if state.outcome else "?",
                state.attempt_number,
                self.max_attempts,
            )

        retrying = AsyncRetrying(
            retry=retry_if_exception_type(RETRYABLE),
            wait=wait_for_retry,
            stop=stop_after_attempt(self.max_attempts),
            before_sleep=count_retry,
            sleep=self.sleep,
            reraise=True,  # after the last attempt, raise the real error, not a RetryError
        )
        async for attempt in retrying:
            with attempt:
                return await self._get_once(client, params, stats)
        raise AssertionError("unreachable")  # pragma: no cover

    async def _get_once(self, client: httpx.AsyncClient, params: dict, stats: ExtractStats) -> dict:
        stats.requests += 1
        resp = await client.get("/customers", params=params)
        stats.status_counts[resp.status_code] += 1
        if resp.status_code == 429:
            retry_after = float(resp.headers.get("Retry-After", "1"))
            raise TransientAPIError(429, retry_after)
        if resp.status_code >= 500:
            raise TransientAPIError(resp.status_code)
        if resp.status_code != 200:
            raise PermanentAPIError(f"HTTP {resp.status_code}: {resp.text[:200]}")
        return resp.json()
