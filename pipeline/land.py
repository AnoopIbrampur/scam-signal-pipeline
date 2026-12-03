"""Raw landing zone: write each run's records to S3 exactly as received, partitioned by hour.

Layout (one partition per logical hour, i.e. per scheduled run):

    s3://raw/crm/customers/dt=2026-12-02/hour=10/part-<run_id>-00000.jsonl.gz
    s3://raw/crm/customers/dt=2026-12-02/hour=10/part-<run_id>-00001.jsonl.gz
    s3://raw/crm/customers/dt=2026-12-02/hour=10/_manifest.json      <- the commit marker

The manifest decides what the partition contains. Readers only read files the manifest lists.
That gives us an all-or-nothing write on S3, which has no "rename" and no transactions:

    1. write the part files (new names, containing this run's id: nothing current is touched)
    2. write _manifest.json   <- a single PUT is atomic: from this moment the new data is live
    3. delete any file under the partition that the manifest doesn't list (old runs, crashes)

Crash after 1: the old manifest still points at the old files, so readers see the old batch.
Crash after 2: the new batch is live; leftover files get cleaned up by the next run.
Re-run the hour: same partition, new manifest, old files removed. Never duplicated.

Landing never judges the data (that's validation's job, Phase 4). It records what arrived.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import uuid
from collections import Counter
from collections.abc import Iterable
from datetime import UTC, datetime

from pipeline.storage import ObjectStore
from pipeline.timeutil import floor_hour, parse_utc

SOURCE = "crm/customers"
MANIFEST = "_manifest.json"
PART_RECORDS = 50_000  # records per part file: big enough to avoid thousands of tiny files


class NoBatchError(LookupError):
    """No committed batch (manifest) exists for this hour."""


class IntegrityError(RuntimeError):
    """A part file doesn't match what the manifest says it should contain."""


def partition_prefix(logical_hour: datetime, source: str = SOURCE) -> str:
    h = floor_hour(logical_hour)
    return f"{source}/dt={h:%Y-%m-%d}/hour={h:%H}/"


def new_run_id(logical_hour: datetime) -> str:
    return f"{floor_hour(logical_hour):%Y%m%dT%H%M}Z-{uuid.uuid4().hex[:8]}"


def detect_schema_version(record: dict) -> int:
    """Which payload shape is this? 0 = neither shape we know."""
    if "phone_number" in record:
        return 2
    if "customer_phone" in record:
        return 1
    return 0


SUMMARY_KEYS = (
    "record_count",
    "min_updated_at",
    "max_updated_at",
    "unparseable_updated_at",
    "schema_versions",
)


def summarise(records: list[dict]) -> dict:
    # Quarantine entries wrap the original: {"reason": ..., "record": {...}}. Describe the
    # original records, so a quarantine manifest shows e.g. "schema_versions": {"2": 1200}.
    records = [r["record"] if set(r) == {"reason", "record"} else r for r in records]
    versions = Counter(str(detect_schema_version(r)) for r in records)
    stamps, unparseable = [], 0
    for r in records:
        try:
            stamps.append(parse_utc(r["updated_at"]))
        except (KeyError, TypeError, ValueError):
            unparseable += 1  # noted, not rejected: landing keeps everything
    return {
        "record_count": len(records),
        "min_updated_at": min(stamps).isoformat() if stamps else None,
        "max_updated_at": max(stamps).isoformat() if stamps else None,
        "unparseable_updated_at": unparseable,
        "schema_versions": dict(sorted(versions.items())),
    }


def _encode(records: list[dict]) -> bytes:
    lines = "".join(json.dumps(r, separators=(",", ":")) + "\n" for r in records)
    return gzip.compress(lines.encode(), mtime=0)  # mtime=0: same input -> same bytes


def write_parts(
    store: ObjectStore,
    logical_hour: datetime,
    records: list[dict],
    batch_id: str,
    source: str = SOURCE,
) -> list[dict]:
    """Step 1: write part files under new names (containing batch_id). Nothing is live yet."""
    prefix = partition_prefix(logical_hour, source)
    files = []
    for n, i in enumerate(range(0, len(records), PART_RECORDS)):
        data = _encode(records[i : i + PART_RECORDS])
        key = f"{prefix}part-{batch_id}-{n:05d}.jsonl.gz"
        store.put(key, data)
        files.append(
            {
                "key": key,
                "records": len(records[i : i + PART_RECORDS]),
                "bytes": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
            }
        )
    return files  # an empty batch has no part files, only (later) a manifest


def commit_manifest(
    store: ObjectStore,
    logical_hour: datetime,
    files: list[dict],
    *,
    run_id: str,
    window_start: datetime,
    window_end: datetime,
    summary: dict,
    extract_stats: dict | None = None,
    source: str = SOURCE,
) -> dict:
    """Steps 2 and 3: one atomic manifest PUT makes `files` the partition, then clean up."""
    prefix = partition_prefix(logical_hour, source)
    manifest = {
        "source": source,
        "synthetic_data": True,
        "run_id": run_id,
        "logical_hour": floor_hour(logical_hour).isoformat(),
        "window_start": window_start.astimezone(UTC).isoformat(),
        "window_end": window_end.astimezone(UTC).isoformat(),
        "landed_at": datetime.now(UTC).isoformat(timespec="seconds"),
        **summary,
        "files": files,
        "extract_stats": extract_stats or {},
    }
    # 2. commit: one atomic PUT makes the new batch the partition's contents
    store.put(prefix + MANIFEST, json.dumps(manifest, indent=2).encode())

    # 3. clean up anything the manifest doesn't list (previous runs, crashed attempts)
    keep = {f["key"] for f in files} | {prefix + MANIFEST}
    stale = [k for k in store.list(prefix) if k not in keep]
    if stale:
        store.delete(stale)
    return manifest


def land_batch(
    store: ObjectStore,
    logical_hour: datetime,
    records: Iterable[dict],
    *,
    window_start: datetime,
    window_end: datetime,
    run_id: str | None = None,
    extract_stats: dict | None = None,
    source: str = SOURCE,
) -> dict:
    """All three steps at once (the Airflow DAG runs step 1 and steps 2-3 as separate tasks)."""
    records = list(records)
    run_id = run_id or new_run_id(logical_hour)
    files = write_parts(store, logical_hour, records, run_id, source)
    return commit_manifest(
        store,
        logical_hour,
        files,
        run_id=run_id,
        window_start=window_start,
        window_end=window_end,
        summary=summarise(records),
        extract_stats=extract_stats,
        source=source,
    )


def read_manifest(store: ObjectStore, logical_hour: datetime, source: str = SOURCE) -> dict:
    key = partition_prefix(logical_hour, source) + MANIFEST
    if not store.exists(key):
        raise NoBatchError(f"no committed batch at {key}")
    return json.loads(store.get(key))


def read_batch(
    store: ObjectStore, logical_hour: datetime, source: str = SOURCE
) -> tuple[dict, list[dict]]:
    """Read the committed batch for an hour: only the files its manifest lists, verified."""
    manifest = read_manifest(store, logical_hour, source)
    records: list[dict] = []
    for f in manifest["files"]:
        data = store.get(f["key"])
        if hashlib.sha256(data).hexdigest() != f["sha256"]:
            raise IntegrityError(f"{f['key']}: checksum does not match manifest")
        rows = [json.loads(line) for line in gzip.decompress(data).splitlines()]
        if len(rows) != f["records"]:
            raise IntegrityError(f"{f['key']}: {len(rows)} records, manifest says {f['records']}")
        records += rows
    return manifest, records
