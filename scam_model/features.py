"""Features for the scam classifier, read from the warehouse's star schema.

The rule that shapes this file: a feature must be something we KNEW AT FIRST CONTACT, when the
model would score the interaction. The warehouse's `core` table keeps the LATEST version of each
record, and later versions change two fields (measured on the loaded warehouse, 1.38M records):

    reported_by_customer  set when a customer comes back and reports the scam: 69% of reported
                          records are scams vs 2.9% overall. It's the label wearing a disguise.
    message_length        grows as a conversation continues (11.6% of records were updated).

Neither is safe as stored. The fix is a point-in-time table, core.interaction_first_seen: the
earliest version the warehouse received, written with every MERGE (for history, backfilled by
replaying the mock's clock: mock-only, see scripts/backfill_first_seen.py). The model uses
`message_length_first` from there. The current-state columns appear only in a clearly
labelled leakage ablation. `reported_by_customer` stays out of every real model even at first
contact: in this synthetic data it's set at creation with a 0.20 vs 0.004 split, a label proxy
no real CRM would hand you at the moment of contact.

Point-in-time feature from the SCD2 customer dimension (Phase 5): days since the customer's
current phone number was first seen, as of the interaction. The fact table already joins each
interaction to the dim_customer version valid at that moment, so this uses no future data.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

import numpy as np
import psycopg

CHANNELS = ("call", "chat", "email", "sms")
REGIONS = ("northeast", "southeast", "midwest", "southwest", "west", "northwest", "mountain")

# Known at first contact and never rewritten by later versions.
CATEGORICAL = ("channel", "region", "hour", "dow")
NUMERIC = ("num_links", "contains_payment_request", "account_age_days", "days_since_phone_change")
IMMUTABLE = CATEGORICAL + NUMERIC
# As first seen (core.interaction_first_seen): known at first contact.
FIRST_CONTACT = ("message_length_first",)
SAFE = IMMUTABLE + FIRST_CONTACT
# Changed after first contact (see the module docstring): leakage ablation only.
LEAKY = ("message_length", "reported_by_customer")

QUERY = """
SELECT f.record_id,
       f.created_at,
       ch.channel_name,
       rg.region_name,
       f.time_key                                           AS hour,
       EXTRACT(ISODOW FROM f.created_at AT TIME ZONE 'UTC')::INT - 1 AS dow,
       f.num_links,
       f.contains_payment_request,
       f.account_age_days,
       CASE WHEN dc.version > 1                     -- version 1 = the first number we saw
            THEN EXTRACT(EPOCH FROM f.created_at - dc.valid_from) / 86400.0 END
                                                            AS days_since_phone_change,
       fs.message_length                                    AS message_length_first,
       f.message_length,
       f.reported_by_customer,
       f.is_scam
FROM star.fact_customer_interaction f
JOIN star.dim_channel  ch ON ch.channel_key  = f.channel_key
JOIN star.dim_region   rg ON rg.region_key   = f.region_key
JOIN star.dim_customer dc ON dc.customer_key = f.customer_key
LEFT JOIN core.interaction_first_seen fs ON fs.record_id = f.record_id
WHERE f.created_at >= %(start)s AND f.created_at < %(end)s
ORDER BY f.created_at, f.record_id
"""


@dataclass
class Dataset:
    """One time slice. Columns of X follow `columns`; categoricals are small integer codes."""

    X: np.ndarray
    y: np.ndarray
    created_at: np.ndarray  # datetime64, for checking the split
    columns: tuple[str, ...]

    def __len__(self) -> int:
        return len(self.y)

    @property
    def prevalence(self) -> float:
        return float(self.y.mean()) if len(self.y) else 0.0

    def select(self, columns: tuple[str, ...]) -> np.ndarray:
        return self.X[:, [self.columns.index(c) for c in columns]]


def encode(rows: list[tuple]) -> Dataset:
    """Query rows -> Dataset. Unknown categories become -1 (never silently a real category)."""
    columns = SAFE + LEAKY
    ch = {c: i for i, c in enumerate(CHANNELS)}
    rg = {r: i for i, r in enumerate(REGIONS)}
    X = np.empty((len(rows), len(columns)), dtype=np.float64)
    y = np.empty(len(rows), dtype=np.int8)
    created = np.empty(len(rows), dtype="datetime64[s]")
    for i, r in enumerate(rows):
        (
            _,
            created_at,
            channel,
            region,
            hour,
            dow,
            links,
            pay,
            age,
            days,
            length_first,
            length,
            reported,
            scam,
        ) = r
        X[i] = (
            ch.get(channel, -1),
            rg.get(region, -1),
            hour,
            dow,
            links,
            pay,
            age,
            np.nan if days is None else float(days),
            np.nan if length_first is None else length_first,
            length,
            reported,
        )
        y[i] = scam
        created[i] = np.datetime64(created_at.replace(tzinfo=None), "s")
    return Dataset(X, y, created, columns)


def load(
    conn: psycopg.Connection, start: datetime, end: datetime, min_coverage: float = 0.99
) -> Dataset:
    with conn.cursor() as cur:
        cur.execute(QUERY, {"start": start, "end": end})
        ds = encode(cur.fetchall())
    covered = float(np.mean(~np.isnan(ds.select(FIRST_CONTACT)[:, 0]))) if len(ds) else 1.0
    if covered < min_coverage:
        raise RuntimeError(
            f"core.interaction_first_seen covers {covered:.1%} of {start:%Y-%m-%d}..{end:%Y-%m-%d}"
            f" (need {min_coverage:.0%}). Run `make backfill-first-seen` (mock only) first."
        )
    return ds


# ---------------------------------------------------------------- time-based split


@dataclass(frozen=True)
class Split:
    """[train) [valid) [test), then a gap of the newest data left out entirely.

    Why the gap: labels keep changing after first contact (an investigation flips ~3% of
    labels, typically about a day later). The newest records' labels aren't final yet, so
    scoring on them would grade the model against wrong answers.
    """

    train: tuple[datetime, datetime]
    valid: tuple[datetime, datetime]
    test: tuple[datetime, datetime]


def make_split(
    timeline_start: datetime,
    train_days: int = 20,
    valid_days: int = 4,
    test_days: int = 4,
) -> Split:
    """Pinned to the dataset's own start, not to "now": the hourly DAG keeps adding data, and a
    window that moved with the clock would change the numbers on every run."""
    a = timeline_start
    b = a + timedelta(days=train_days)
    c = b + timedelta(days=valid_days)
    d = c + timedelta(days=test_days)
    return Split(train=(a, b), valid=(b, c), test=(c, d))


def timeline_start(conn: psycopg.Connection) -> datetime:
    """The first full hour of the data (the synthetic timeline starts on an hour)."""
    first = conn.execute("SELECT min(created_at) FROM star.fact_customer_interaction").fetchone()[0]
    if first is None:
        raise RuntimeError("the star schema is empty: load the warehouse first (see README)")
    return first.replace(minute=0, second=0, microsecond=0)
