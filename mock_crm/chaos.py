"""Knobs that make the mock CRM misbehave like real APIs do, plus its simulated clock.

Every knob has an env var default (set in docker-compose.yml) and can be changed at runtime
through the /admin endpoints, so demos can break the API mid-run without a restart.
"""

from __future__ import annotations

import os
import time
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta

from mock_crm.generate import TS_FORMAT


def _env_bool(name: str) -> bool:
    return os.getenv(name, "0").lower() in ("1", "true", "yes")


@dataclass
class Chaos:
    fail_rate: float = 0.0  # chance any request returns HTTP 500
    rate_limit_rps: float = 0.0  # sustained requests/second allowed; 0 = no limit
    rate_limit_burst: int = 10  # requests allowed in a quick burst before limiting kicks in
    latency_ms: int = 0  # artificial delay per request (makes concurrency visible, Phase 2)
    schema_version: int = 1  # 2 = drifted payload format
    outage: bool = False  # every request fails (500)
    return_empty_on_error: bool = False  # failures become "200 OK, no data": the silent trap

    @classmethod
    def from_env(cls) -> Chaos:
        return cls(
            fail_rate=float(os.getenv("FAIL_RATE", "0")),
            rate_limit_rps=float(os.getenv("RATE_LIMIT_RPS", "0")),
            rate_limit_burst=int(os.getenv("RATE_LIMIT_BURST", "10")),
            latency_ms=int(os.getenv("LATENCY_MS", "0")),
            schema_version=int(os.getenv("SCHEMA_VERSION", "1")),
            outage=_env_bool("OUTAGE"),
            return_empty_on_error=_env_bool("RETURN_EMPTY_ON_ERROR"),
        )

    def as_dict(self) -> dict:
        return asdict(self)


@dataclass
class TokenBucket:
    """Classic rate limiter. The bucket holds up to `burst` tokens and refills at `rate`/sec.

    Each request takes one token; an empty bucket means 429 Too Many Requests.
    No lock needed: it runs on the asyncio event loop, and there is no `await` between
    checking and taking a token, so no other request can sneak in between.
    """

    rate: float
    burst: int
    tokens: float = field(init=False)
    last: float = field(init=False)

    def __post_init__(self) -> None:
        self.tokens = float(self.burst)
        self.last = time.monotonic()

    def take(self) -> float:
        """Take a token. Returns 0 if allowed, else seconds until a token is available."""
        now = time.monotonic()
        self.tokens = min(self.burst, self.tokens + (now - self.last) * self.rate)
        self.last = now
        if self.tokens >= 1:
            self.tokens -= 1
            return 0.0
        return (1 - self.tokens) / self.rate


@dataclass
class SimClock:
    """What time it is inside the CRM.

    wall   : real UTC time. The dataset is generated around "now", so new records keep
             appearing hour by hour, which is what a real hourly pipeline sees.
    manual : frozen at `manual_now` until changed. Tests and demos use this to replay
             exact hours.
    """

    mode: str = "wall"
    manual_now: datetime | None = None

    def now(self) -> datetime:
        if self.mode == "manual" and self.manual_now is not None:
            return self.manual_now
        return datetime.now(UTC).replace(tzinfo=None, microsecond=0)

    def now_str(self) -> str:
        return self.now().strftime(TS_FORMAT)

    def set(self, now: datetime) -> None:
        self.mode, self.manual_now = "manual", now

    def advance(self, minutes: float) -> None:
        self.set(self.now() + timedelta(minutes=minutes))
