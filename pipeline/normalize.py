"""The fix for incident 2: map the CRM's v2 payload onto the v1 shape the contract expects.

What changed in v2 (unannounced: same endpoint, same 200 OK, no version field):
    updated_at       "2025-07-15 14:30:00"  ->  "2025-07-15T14:30:00Z"
    customer_phone   renamed to phone_number
    is_scam          0/1  ->  true/false

The contract stays strict and stays v1: one canonical shape inside the warehouse. This adapter
is an explicit mapping for ONE known version, applied before validation. Anything it doesn't
recognise (a v3, a half-v2 record with both phone fields) passes through unchanged and the
contract rejects it, loudly, as before. "Accept whatever comes" would not be a fix.

SCHEMA_V2_ADAPTER=0 turns it off, to replay the pipeline as it was before the fix
(`make demo-schema-drift` does that for its first half).
"""

from __future__ import annotations

import os
from datetime import datetime

V1_TS = "%Y-%m-%d %H:%M:%S"
V2_TS = "%Y-%m-%dT%H:%M:%SZ"


def adapter_enabled() -> bool:
    return os.getenv("SCHEMA_V2_ADAPTER", "1") != "0"


def _v2_ts_to_v1(value: object) -> object:
    if isinstance(value, str):
        try:
            return datetime.strptime(value, V2_TS).strftime(V1_TS)
        except ValueError:
            return value  # not a v2 timestamp: leave it for the contract to judge
    return value


def is_v2(record: dict) -> bool:
    return "phone_number" in record and "customer_phone" not in record


def normalize(record: dict) -> dict:
    """Return the record in v1 shape if it is a v2 record; otherwise unchanged."""
    if not is_v2(record):
        return record
    out = dict(record)
    out["customer_phone"] = out.pop("phone_number")
    for field in ("created_at", "updated_at"):
        if field in out:
            out[field] = _v2_ts_to_v1(out[field])
    if isinstance(out.get("is_scam"), bool):
        out["is_scam"] = int(out["is_scam"])
    return out
