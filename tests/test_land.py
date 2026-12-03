"""Raw landing zone: partition layout, idempotent re-runs, crash safety, manifest contents."""

import gzip
import json
import os
import uuid
from datetime import UTC, datetime, timedelta

import pytest

from pipeline.land import (
    MANIFEST,
    IntegrityError,
    NoBatchError,
    land_batch,
    partition_prefix,
    read_batch,
    read_manifest,
)
from pipeline.storage import MemoryStore, S3Store

HOUR = datetime(2025, 7, 15, 14, tzinfo=UTC)
WINDOW = {"window_start": HOUR, "window_end": HOUR + timedelta(hours=1)}


def recs(n, start=0, fmt="v1"):
    out = []
    for i in range(start, start + n):
        ts = f"2025-07-15 14:{i % 60:02d}:00"
        r = {"record_id": f"rec_{i:09d}", "updated_at": ts, "customer_phone": "+1-000-200-0000"}
        if fmt == "v2":
            r["updated_at"] = ts.replace(" ", "T") + "Z"
            r["phone_number"] = r.pop("customer_phone")
        out.append(r)
    return out


def test_partition_path_uses_the_logical_hour():
    assert partition_prefix(HOUR + timedelta(minutes=59)) == "crm/customers/dt=2025-07-15/hour=14/"


def test_round_trip_and_manifest(monkeypatch):
    store = MemoryStore()
    monkeypatch.setattr("pipeline.land.PART_RECORDS", 40)
    m = land_batch(store, HOUR, recs(100), run_id="r1", **WINDOW)
    manifest, records = read_batch(store, HOUR)
    assert records == recs(100)
    assert manifest == m
    assert m["record_count"] == 100
    assert len(m["files"]) == 3  # 40 + 40 + 20
    assert m["min_updated_at"] == "2025-07-15T14:00:00+00:00"
    assert m["max_updated_at"] == "2025-07-15T14:59:00+00:00"
    assert m["schema_versions"] == {"1": 100}


def test_rerunning_an_hour_replaces_it_and_never_duplicates():
    store = MemoryStore()
    land_batch(store, HOUR, recs(100), run_id="first", **WINDOW)
    land_batch(store, HOUR, recs(70, start=500), run_id="second", **WINDOW)
    _, records = read_batch(store, HOUR)
    assert [r["record_id"] for r in records] == [r["record_id"] for r in recs(70, start=500)]
    keys = store.list(partition_prefix(HOUR))
    assert not any("first" in k for k in keys)  # old run's files were cleaned up
    assert len(keys) == 2  # one part + manifest


def test_same_input_twice_gives_identical_contents():
    store = MemoryStore()
    a = land_batch(store, HOUR, recs(50), run_id="a", **WINDOW)
    b = land_batch(store, HOUR, recs(50), run_id="b", **WINDOW)
    assert a["files"][0]["sha256"] == b["files"][0]["sha256"]


class CrashBeforeCommit(MemoryStore):
    def put(self, key, data):
        if key.endswith(MANIFEST) and b'"crashing"' in data:
            raise ConnectionError("network died before the manifest was written")
        super().put(key, data)


def test_crash_before_manifest_leaves_previous_batch_intact():
    store = CrashBeforeCommit()
    land_batch(store, HOUR, recs(100), run_id="good", **WINDOW)
    with pytest.raises(ConnectionError):
        land_batch(store, HOUR, recs(30, start=900), run_id="crashing", **WINDOW)
    manifest, records = read_batch(store, HOUR)
    assert manifest["run_id"] == "good"
    assert len(records) == 100  # readers never see a half-written mix
    # the crashed run's orphan part exists, and the next successful run removes it
    assert any("crashing" in k for k in store.list(partition_prefix(HOUR)))
    land_batch(store, HOUR, recs(10), run_id="retry", **WINDOW)
    assert not any("crashing" in k for k in store.list(partition_prefix(HOUR)))


def test_empty_batch_still_commits_a_manifest():
    store = MemoryStore()
    m = land_batch(store, HOUR, [], run_id="empty", **WINDOW)
    assert m["record_count"] == 0 and m["files"] == []
    assert read_batch(store, HOUR)[1] == []  # "ran and got nothing" != "never ran"


def test_missing_hour_raises():
    with pytest.raises(NoBatchError):
        read_manifest(MemoryStore(), HOUR)


def test_mixed_schema_versions_are_counted_not_rejected():
    store = MemoryStore()
    batch = recs(30) + recs(20, start=30, fmt="v2") + [{"record_id": "x", "updated_at": "15/07/25"}]
    m = land_batch(store, HOUR, batch, run_id="mixed", **WINDOW)
    assert m["schema_versions"] == {"0": 1, "1": 30, "2": 20}
    assert m["unparseable_updated_at"] == 1
    assert m["record_count"] == 51


def test_tampered_part_file_is_detected():
    store = MemoryStore()
    m = land_batch(store, HOUR, recs(10), run_id="r", **WINDOW)
    key = m["files"][0]["key"]
    store.put(key, gzip.compress(b'{"record_id":"evil"}\n'))
    with pytest.raises(IntegrityError):
        read_batch(store, HOUR)


def test_part_files_are_gzipped_json_lines():
    store = MemoryStore()
    m = land_batch(store, HOUR, recs(3), run_id="r", **WINDOW)
    lines = gzip.decompress(store.get(m["files"][0]["key"])).decode().splitlines()
    assert [json.loads(line)["record_id"] for line in lines] == [r["record_id"] for r in recs(3)]


def s3_available():
    try:
        endpoint = os.getenv("S3_ENDPOINT_URL", "http://localhost:8333")
        S3Store("probe", endpoint).client.list_buckets()
        return True
    except Exception:
        return False


@pytest.mark.skipif(not s3_available(), reason="local S3 not running (make up)")
def test_against_real_s3_api():
    store = S3Store(f"test-{uuid.uuid4().hex[:8]}", "http://localhost:8333")
    store.ensure_bucket()
    try:
        land_batch(store, HOUR, recs(100), run_id="one", **WINDOW)
        land_batch(store, HOUR, recs(60, start=200), run_id="two", **WINDOW)
        _, records = read_batch(store, HOUR)
        assert len(records) == 60
        assert len(store.list(partition_prefix(HOUR))) == 2
    finally:
        store.delete(store.list(""))
        store.client.delete_bucket(Bucket=store.bucket)
