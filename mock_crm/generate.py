"""Generate the mock CRM's synthetic dataset into a SQLite file.

ALL DATA IS SYNTHETIC. No real people, phone numbers or companies.

Why SQLite? A real CRM keeps records in a database and the API queries it. Holding 2 million
Python dicts in memory would need ~2 GB; SQLite keeps it on disk with an index, so the API can
answer "what changed since T?" quickly, just like the real thing.

Why versions? Records change after they are created (a customer reports a message, an
investigation relabels it). We store every version with the time it became current
(`updated_at`) and the time it was replaced (`superseded_at`). The API then shows each record as
it looked at the simulated "now", so a run at 10:00 sees version 1 and a run at 14:00 sees
version 2. That is what makes upserts (Phase 4) matter.

Usage:
    python -m mock_crm.generate --db data/crm.sqlite --size 20000
"""

from __future__ import annotations

import argparse
import math
import random
import sqlite3
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

TS_FORMAT = "%Y-%m-%d %H:%M:%S"  # schema v1 timestamp format, always UTC

CHANNELS = ["call", "chat", "email", "sms"]
CHANNEL_WEIGHTS = [0.35, 0.30, 0.20, 0.15]
REGIONS = ["northeast", "southeast", "midwest", "southwest", "west", "northwest", "mountain"]
# Synthetic per-region risk, so "top risky regions" (Phase 5) has a real answer to find.
REGION_RISK = {"southeast": 0.5, "southwest": 0.3, "west": 0.2}
UPDATE_FRACTION = 0.12  # share of records that get a second version later
PHONE_CHANGE_FRACTION = 0.03  # share of customers whose phone number changes mid-timeline
# Late arrivals: a version stamped updated_at=10:58 that only becomes visible (commits) at
# 11:04, like a long database transaction in the real CRM. 1% of versions, 1-10 minutes late.
LATE_FRACTION = 0.01

SCHEMA_SQL = """
CREATE TABLE record_versions (
    record_id                TEXT    NOT NULL,
    version                  INTEGER NOT NULL,
    customer_id              TEXT    NOT NULL,
    customer_phone           TEXT    NOT NULL,
    channel                  TEXT    NOT NULL,
    agent_id                 TEXT    NOT NULL,
    region                   TEXT    NOT NULL,
    message_length           INTEGER NOT NULL,
    num_links                INTEGER NOT NULL,
    contains_payment_request INTEGER NOT NULL,
    account_age_days         INTEGER NOT NULL,
    reported_by_customer     INTEGER NOT NULL,
    is_scam                  INTEGER NOT NULL,
    created_at               TEXT    NOT NULL,
    updated_at               TEXT    NOT NULL,  -- the timestamp the record carries
    visible_at               TEXT    NOT NULL,  -- when the API can first see it (late commits)
    superseded_at            TEXT,              -- when the next version became visible
    PRIMARY KEY (record_id, version)
);
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
"""
# Built after the bulk insert (much faster than maintaining it row by row).
INDEX_SQL = "CREATE INDEX ix_versions_updated ON record_versions (updated_at, record_id);"


@dataclass(frozen=True)
class Customer:
    customer_id: str
    phone: str
    account_created: datetime
    # A few customers switch phone number partway through (SCD type 2 in Phase 5).
    new_phone: str | None = None
    phone_changed_at: datetime | None = None

    def phone_at(self, when: datetime) -> str:
        if self.phone_changed_at is not None and when >= self.phone_changed_at:
            return self.new_phone or self.phone
        return self.phone

    def days_since_phone_change(self, when: datetime) -> float | None:
        if self.phone_changed_at is None or when < self.phone_changed_at:
            return None
        return (when - self.phone_changed_at).total_seconds() / 86_400


def fake_phone(rng: random.Random) -> str:
    """Area code 000 is never assigned in North America, so this can't be a real number."""
    return f"+1-000-{rng.randint(200, 999)}-{rng.randint(0, 9999):04d}"


def diurnal_weight(hour: int) -> float:
    """More contacts in the (US) daytime, fewer at night: peaks mid-afternoon UTC-ish."""
    return 0.35 + 0.65 * (0.5 + 0.5 * math.sin((hour - 9) / 24 * 2 * math.pi))


def random_time(rng: random.Random, start: datetime, span_s: float) -> datetime:
    """A random moment in [start, start+span), shaped by the daily traffic pattern."""
    while True:  # rejection sampling: keep a uniform draw with probability = its hour's weight
        t = start + timedelta(seconds=rng.random() * span_s)
        if rng.random() < diurnal_weight(t.hour):
            return t.replace(microsecond=0)


def scam_probability(
    channel: str,
    region: str,
    num_links: int,
    payment: int,
    account_age_days: int,
    days_since_phone_change: float | None = None,
) -> float:
    """Synthetic ground truth: a logistic model, so a classifier (Phase 9) has signal to find.

    Intercept tuned so the overall scam rate lands around 3%.
    """
    z = -4.65
    z += 1.6 * payment
    z += 0.45 * min(num_links, 6)
    z += 1.0 if account_age_days < 30 else 0.0
    z += 0.7 if channel in ("sms", "email") else 0.0
    z += REGION_RISK.get(region, 0.0)
    # Account takeover pattern: contact soon after the phone number on the account changed.
    if days_since_phone_change is not None and days_since_phone_change < 7:
        z += 1.5
    return 1 / (1 + math.exp(-z))


def make_customers(
    rng: random.Random, n: int, timeline_start: datetime, span_s: float
) -> list[Customer]:
    customers = []
    for i in range(n):
        # Accounts opened up to ~5 years before the timeline; a slice are brand new.
        days_before = rng.choice([rng.randint(0, 20), rng.randint(0, 5 * 365)])
        changes = rng.random() < PHONE_CHANGE_FRACTION
        customers.append(
            Customer(
                customer_id=f"cus_{i:07d}",
                phone=fake_phone(rng),
                account_created=timeline_start - timedelta(days=days_before),
                new_phone=fake_phone(rng) if changes else None,
                phone_changed_at=(
                    timeline_start + timedelta(seconds=rng.random() * span_s) if changes else None
                ),
            )
        )
    return customers


def visible_after(rng: random.Random, updated_at: str) -> str:
    """Most versions are visible the moment they're stamped; a few commit minutes later."""
    if rng.random() >= LATE_FRACTION:
        return updated_at
    late = datetime.strptime(updated_at, TS_FORMAT) + timedelta(seconds=rng.randint(60, 600))
    return late.strftime(TS_FORMAT)


def make_record(rng: random.Random, i: int, created: datetime, cust: Customer) -> dict:
    channel = rng.choices(CHANNELS, CHANNEL_WEIGHTS)[0]
    region = rng.choice(REGIONS)
    num_links = min(int(rng.expovariate(1.6)), 12)
    payment = 1 if rng.random() < 0.08 else 0
    age = max(0, (created - cust.account_created).days)
    p_scam = scam_probability(
        channel, region, num_links, payment, age, cust.days_since_phone_change(created)
    )
    is_scam = 1 if rng.random() < p_scam else 0
    # Scams tend to be short texts with a link, legit contacts longer conversations.
    base_len = rng.randint(40, 400) if is_scam else rng.randint(80, 3000)
    return {
        "record_id": f"rec_{i:09d}",
        "version": 1,
        "customer_id": cust.customer_id,
        "customer_phone": cust.phone_at(created),
        "channel": channel,
        "agent_id": f"agt_{rng.randint(1, 500):04d}",
        "region": region,
        "message_length": base_len,
        "num_links": num_links,
        "contains_payment_request": payment,
        "account_age_days": age,
        "reported_by_customer": 1 if rng.random() < (0.20 if is_scam else 0.004) else 0,
        "is_scam": is_scam,
        "created_at": created.strftime(TS_FORMAT),
        "updated_at": created.strftime(TS_FORMAT),
        "visible_at": visible_after(rng, created.strftime(TS_FORMAT)),
        "superseded_at": None,
    }


def make_update(rng: random.Random, rec: dict, created: datetime) -> dict:
    """A later version of a record: what changes in real CRMs after first contact."""
    # Most updates land within hours, some days later (exponential, mean ~1 day, min 5 min).
    delay = timedelta(minutes=5) + timedelta(seconds=rng.expovariate(1 / 86_400))
    new = dict(rec, version=2, updated_at=(created + delay).strftime(TS_FORMAT))
    new["visible_at"] = visible_after(rng, new["updated_at"])
    if rec["is_scam"] and rng.random() < 0.6:
        new["reported_by_customer"] = 1  # the customer came back and reported it
    elif rng.random() < 0.03:
        new["is_scam"] = 1 - rec["is_scam"]  # investigation corrected the label
    else:
        new["message_length"] = rec["message_length"] + rng.randint(20, 600)  # conversation grew
    rec["superseded_at"] = new["visible_at"]
    return new


COLUMNS = [
    "record_id",
    "version",
    "customer_id",
    "customer_phone",
    "channel",
    "agent_id",
    "region",
    "message_length",
    "num_links",
    "contains_payment_request",
    "account_age_days",
    "reported_by_customer",
    "is_scam",
    "created_at",
    "updated_at",
    "visible_at",
    "superseded_at",
]
INSERT_SQL = (
    f"INSERT INTO record_versions ({', '.join(COLUMNS)}) VALUES ({', '.join('?' for _ in COLUMNS)})"
)


def generate(
    db_path: Path,
    size: int,
    seed: int = 42,
    history_days: int = 30,
    future_days: int = 14,
    anchor: datetime | None = None,
) -> dict[str, str]:
    """Write `size` records (plus their later versions) to a fresh SQLite file.

    Timeline: records are spread over [anchor - history_days, anchor + future_days].
    `anchor` defaults to "now" rounded down to the hour, so with a wall clock the API has
    `history_days` of backlog to load on the first run and new records arriving every hour
    for the next `future_days`.
    """
    rng = random.Random(seed)
    anchor = anchor or datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    anchor = anchor.replace(tzinfo=None)  # stored as naive UTC strings
    start = anchor - timedelta(days=history_days)
    span_s = (history_days + future_days) * 86_400

    db_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = db_path.with_suffix(".tmp")
    tmp.unlink(missing_ok=True)
    conn = sqlite3.connect(tmp)
    conn.executescript("PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;" + SCHEMA_SQL)

    customers = make_customers(rng, max(10, size // 10), start, span_s)
    batch: list[tuple] = []
    versions = 0
    for i in range(size):
        created = random_time(rng, start, span_s)
        rec = make_record(rng, i, created, rng.choice(customers))
        rows = [rec]
        if rng.random() < UPDATE_FRACTION:
            rows.append(make_update(rng, rec, created))
        for r in rows:
            batch.append(tuple(r[c] for c in COLUMNS))
        versions += len(rows)
        if len(batch) >= 50_000:
            conn.executemany(INSERT_SQL, batch)
            batch.clear()
    conn.executemany(INSERT_SQL, batch)
    conn.execute(INDEX_SQL)

    meta = {
        "size": str(size),
        "versions": str(versions),
        "seed": str(seed),
        "anchor": anchor.strftime(TS_FORMAT),
        "timeline_start": start.strftime(TS_FORMAT),
        "timeline_end": (start + timedelta(seconds=span_s)).strftime(TS_FORMAT),
        "generated_at": datetime.now(UTC).strftime(TS_FORMAT),
        "synthetic": "true",
    }
    conn.executemany("INSERT INTO meta VALUES (?, ?)", meta.items())
    conn.commit()
    conn.close()
    tmp.replace(db_path)  # atomic: the API never sees a half-written file
    return meta


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--db", type=Path, default=Path("data/crm.sqlite"))
    p.add_argument("--size", type=int, default=2_000_000, help="number of records")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--history-days", type=int, default=30)
    p.add_argument("--future-days", type=int, default=14)
    p.add_argument("--if-missing", action="store_true", help="do nothing if --db already exists")
    args = p.parse_args()

    if args.if_missing and args.db.exists():
        print(f"{args.db} exists, skipping generation")
        return
    t0 = time.perf_counter()
    meta = generate(args.db, args.size, args.seed, args.history_days, args.future_days)
    print(
        f"generated {meta['size']} records ({meta['versions']} versions) in "
        f"{time.perf_counter() - t0:.1f}s -> {args.db}"
    )
    print(f"timeline {meta['timeline_start']} .. {meta['timeline_end']} (anchor {meta['anchor']})")


if __name__ == "__main__":
    main()
