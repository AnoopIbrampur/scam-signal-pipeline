"""The schema contract: what a CRM record must look like before it may enter the warehouse.

This is the shape we agreed with the source (schema v1). It is deliberately strict:
  * unknown fields are rejected (extra="forbid"), so a renamed column can't slip through
  * types are strict (is_scam must be the integer 0 or 1, not true/false, not "1")
  * timestamps must be in the v1 format, "YYYY-MM-DD HH:MM:SS" (UTC)

Anything that fails goes to quarantine with the reason. If too many rows fail, the run fails
loudly instead of loading a fraction of the data.

Supporting a NEW source format is a separate, explicit step: an adapter that maps it onto
this contract. Phase 8 adds one for schema v2. Until then, v2 records are rejected, which is
exactly the behaviour you want the first time a source changes without telling you.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Annotated, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictInt,
    StrictStr,
    ValidationError,
    field_validator,
    model_validator,
)

from pipeline import normalize

V1_TS_FORMAT = "%Y-%m-%d %H:%M:%S"
NonNegInt = Annotated[StrictInt, Field(ge=0)]


class ContractViolation(RuntimeError):
    """Too many records broke the contract: stop the run."""


def parse_v1_timestamp(value: object) -> datetime:
    """'2025-07-15 14:30:00' -> aware UTC datetime. Anything else is a contract break."""
    if not isinstance(value, str):
        raise ValueError(f"expected a string timestamp, got {type(value).__name__}")
    try:
        return datetime.strptime(value, V1_TS_FORMAT).replace(tzinfo=UTC)
    except ValueError:
        raise ValueError(f"timestamp {value!r} is not in format YYYY-MM-DD HH:MM:SS") from None


class CustomerInteraction(BaseModel):
    """One CRM interaction record, as it must look to be loaded."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    record_id: Annotated[StrictStr, Field(pattern=r"^rec_\d{9}$")]
    customer_id: Annotated[StrictStr, Field(pattern=r"^cus_\d+$")]
    customer_phone: Annotated[StrictStr, Field(min_length=7)]
    channel: Literal["call", "chat", "email", "sms"]
    agent_id: Annotated[StrictStr, Field(pattern=r"^agt_\d+$")]
    region: Annotated[StrictStr, Field(min_length=1)]
    message_length: NonNegInt
    num_links: NonNegInt
    contains_payment_request: StrictBool
    account_age_days: NonNegInt
    reported_by_customer: StrictBool
    is_scam: Literal[0, 1]  # see validator: bools are refused even though True == 1
    created_at: datetime
    updated_at: datetime

    @field_validator("is_scam", mode="before")
    @classmethod
    def _is_scam_int(cls, v: object) -> object:
        if isinstance(v, bool):  # bool is a subclass of int in Python; be explicit
            raise ValueError("is_scam must be 0 or 1, got a boolean")
        return v

    @field_validator("created_at", "updated_at", mode="before")
    @classmethod
    def _v1_timestamps(cls, v: object) -> datetime:
        return parse_v1_timestamp(v)

    @model_validator(mode="after")
    def _updated_after_created(self) -> CustomerInteraction:
        if self.updated_at < self.created_at:
            raise ValueError("updated_at is earlier than created_at")
        return self

    def to_row(self) -> dict:
        """Normalised form for the warehouse: aware UTC datetimes, is_scam as a boolean."""
        row = self.model_dump()
        row["is_scam"] = bool(row["is_scam"])
        return row


def _reason(exc: ValidationError) -> str:
    parts = []
    for err in exc.errors():
        loc = ".".join(str(p) for p in err["loc"]) or "record"
        parts.append(f"{loc}: {err['msg']}")
    return "; ".join(parts)


def validate_records(records: list[dict]) -> tuple[list[dict], list[dict]]:
    """Split a batch into (valid normalised rows, rejected entries with reasons).

    Known older/newer payload versions are mapped to v1 first (pipeline/normalize.py, the fix
    for incident 2). Rejected entries keep the record exactly as it arrived.
    """
    adapt = normalize.adapter_enabled()
    valid, rejected = [], []
    for rec in records:
        try:
            shaped = normalize.normalize(rec) if adapt else rec
            valid.append(CustomerInteraction.model_validate(shaped).to_row())
        except ValidationError as exc:
            rejected.append({"reason": _reason(exc), "record": rec})
    return valid, rejected


def check_quarantine_rate(n_total: int, n_rejected: int, max_rate: float) -> None:
    """Fail loudly if more than `max_rate` of the batch broke the contract."""
    if n_total and n_rejected / n_total > max_rate:
        raise ContractViolation(
            f"{n_rejected}/{n_total} records ({n_rejected / n_total:.1%}) failed the schema "
            f"contract, above the {max_rate:.0%} limit. Nothing was loaded. See quarantine."
        )
