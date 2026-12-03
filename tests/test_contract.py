"""Schema contract: what passes, what's quarantined, and why."""

from datetime import UTC, datetime

import pytest

from mock_crm.app import serialize
from pipeline.contract import ContractViolation, check_quarantine_rate, validate_records

STORED = {  # a record as the mock CRM stores it
    "record_id": "rec_000000042",
    "customer_id": "cus_0000007",
    "customer_phone": "+1-000-555-0101",
    "channel": "sms",
    "agent_id": "agt_0012",
    "region": "west",
    "message_length": 120,
    "num_links": 2,
    "contains_payment_request": 1,
    "account_age_days": 3,
    "reported_by_customer": 0,
    "is_scam": 1,
    "created_at": "2025-07-15 14:30:00",
    "updated_at": "2025-07-15 16:00:00",
}
V1 = serialize(STORED, 1)
V2 = serialize(STORED, 2)


def test_v1_record_passes_and_is_normalised():
    valid, rejected = validate_records([V1])
    assert rejected == []
    row = valid[0]
    assert row["updated_at"] == datetime(2025, 7, 15, 16, 0, tzinfo=UTC)
    assert row["is_scam"] is True
    assert row["contains_payment_request"] is True


def test_v2_record_is_quarantined_with_every_reason(monkeypatch):
    """The contract itself, without the incident-2 adapter (pipeline/normalize.py)."""
    monkeypatch.setenv("SCHEMA_V2_ADAPTER", "0")
    valid, rejected = validate_records([V2])
    assert valid == []
    reason = rejected[0]["reason"]
    assert "updated_at" in reason and "YYYY-MM-DD HH:MM:SS" in reason
    assert "customer_phone: Field required" in reason
    assert "phone_number: Extra inputs are not permitted" in reason
    assert "is_scam" in reason
    assert rejected[0]["record"] == V2  # the original is kept for reprocessing


@pytest.mark.parametrize(
    "change, field",
    [
        ({"is_scam": True}, "is_scam"),
        ({"is_scam": "1"}, "is_scam"),
        ({"is_scam": 2}, "is_scam"),
        ({"channel": "fax"}, "channel"),
        ({"message_length": -5}, "message_length"),
        ({"num_links": "3"}, "num_links"),
        ({"record_id": "42"}, "record_id"),
        ({"updated_at": "2025-07-15T16:00:00Z"}, "updated_at"),
        ({"updated_at": None}, "updated_at"),
        ({"updated_at": "2025-07-15 10:00:00"}, "earlier than created_at"),
    ],
)
def test_each_contract_rule(change, field):
    _, rejected = validate_records([{**V1, **change}])
    assert len(rejected) == 1
    assert field in rejected[0]["reason"]


def test_missing_field_is_rejected():
    rec = {k: v for k, v in V1.items() if k != "region"}
    _, rejected = validate_records([rec])
    assert "region: Field required" in rejected[0]["reason"]


def test_quarantine_threshold():
    check_quarantine_rate(100, 5, max_rate=0.05)  # exactly at the limit: OK
    check_quarantine_rate(0, 0, max_rate=0.05)  # empty batch: nothing to judge
    with pytest.raises(ContractViolation, match="6/100"):
        check_quarantine_rate(100, 6, max_rate=0.05)
