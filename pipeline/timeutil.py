"""Timestamp handling. Everything inside the pipeline is timezone-aware UTC."""

from __future__ import annotations

from datetime import UTC, datetime


def parse_utc(value: str) -> datetime:
    """Parse the timestamp formats the CRM has been seen to send, returning aware UTC.

    "2025-07-15 14:30:00"    (schema v1: no zone, documented as UTC)
    "2025-07-15T14:30:00Z"   (schema v2: ISO 8601 with Z)
    "2025-07-15T16:30:00+02:00" (any explicit offset, converted to UTC)

    Raises ValueError on anything else, so a new format fails loudly instead of being guessed.
    """
    dt = datetime.fromisoformat(value)  # Python 3.11+ accepts all three forms above
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def floor_hour(dt: datetime) -> datetime:
    return dt.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
