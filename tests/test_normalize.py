"""The incident-2 fix: v2 payloads map exactly onto v1; anything else still fails the contract."""

from datetime import datetime

import pytest
from fastapi.testclient import TestClient

from mock_crm.app import create_app
from mock_crm.generate import generate
from pipeline.contract import validate_records
from pipeline.normalize import normalize


@pytest.fixture(scope="module")
def both_versions(tmp_path_factory):
    db = tmp_path_factory.mktemp("crm") / "crm.sqlite"
    generate(db, 3000, seed=4, history_days=1, future_days=1, anchor=datetime(2025, 7, 15))
    app = create_app(db, seed=1)
    app.state.chaos.fail_rate = 0
    app.state.chaos.rate_limit_rps = 0
    app.state.clock.set(datetime(2025, 7, 15, 12))
    c = TestClient(app)
    params = {"updated_since": "2025-07-14 18:00:00", "limit": 1000}  # API max page size
    v1 = c.get("/customers", params=params).json()["data"]
    app.state.chaos.schema_version = 2
    v2 = c.get("/customers", params=params).json()["data"]
    return v1, v2


def test_every_v2_record_normalises_to_its_v1_record(both_versions):
    v1, v2 = both_versions
    assert len(v1) == len(v2) > 500
    assert v2[0] != v1[0]  # the payloads really differ
    assert [normalize(r) for r in v2] == v1


def test_v2_batch_passes_the_contract_with_the_adapter(both_versions, monkeypatch):
    v1, v2 = both_versions
    monkeypatch.setenv("SCHEMA_V2_ADAPTER", "1")
    valid_v2, rejected = validate_records(v2)
    assert rejected == []
    assert valid_v2 == validate_records(v1)[0]  # identical rows reach the warehouse


def test_without_the_adapter_v2_is_rejected(both_versions, monkeypatch):
    _, v2 = both_versions
    monkeypatch.setenv("SCHEMA_V2_ADAPTER", "0")
    valid, rejected = validate_records(v2[:50])
    assert valid == [] and len(rejected) == 50


def test_unknown_shapes_still_fail(both_versions):
    v1, v2 = both_versions
    mixed = {**v2[0], "customer_phone": v1[0]["customer_phone"]}  # both phone fields
    assert normalize(mixed) is mixed  # not recognised as v2: left alone
    v3 = {**v2[0], "updated_at": "15/07/2025 14:30"}
    _, rejected = validate_records([mixed, v3])
    assert len(rejected) == 2
