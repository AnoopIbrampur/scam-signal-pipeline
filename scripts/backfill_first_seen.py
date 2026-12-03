"""One-off backfill of core.interaction_first_seen by replaying the MOCK CRM's clock.

    make backfill-first-seen        (needs `make up` and a loaded warehouse; ~5 minutes)

MOCK-ONLY. A real CRM API can't show you the past: it serves records as they are now. In
production core.interaction_first_seen starts filling on the day it's deployed (the hourly
MERGE writes it), and a model can only train on interactions from that day on. This repo's
mock has a simulated clock, so it can be asked "what did you serve at 10:05 on Nov 12?", which
lets the warehouse's history get the table too. That's the only reason this script exists.

For each hour of the timeline: set the mock's clock to 5 minutes after the hour ends (when the
hourly run would have fired), fetch records updated in that hour (plus the pipeline's 15-minute
lookback, for late commits), validate them with the same contract, and keep the earliest version
of each record. Writes only this table: no S3, no core rows, no watermark, no run log.
"""

from __future__ import annotations

import asyncio
import os
from datetime import UTC, datetime, timedelta

import demo_common as d

from pipeline import contract
from pipeline import warehouse as wh
from pipeline.extract import CrmClient

LOOKBACK = timedelta(minutes=15)
CAPTURE_SQL = (wh.SQL_DIR / "capture_first_seen.sql").read_text()
COLUMNS = [*wh.COLUMNS, "_run_id"]
RUN_ID = "backfill-first-seen"


def write(conn: object, rows: list[dict]) -> None:
    """The same SQL the MERGE uses, pointed at a temp table instead of the shared staging."""
    with conn.transaction():
        conn.execute(
            "CREATE TEMP TABLE IF NOT EXISTS fs_batch"
            " (LIKE staging.customer_interactions) ON COMMIT DELETE ROWS"
        )
        with conn.cursor().copy(f"COPY fs_batch ({', '.join(COLUMNS)}) FROM STDIN") as copy:
            for r in rows:
                copy.write_row([*(r[c] for c in wh.COLUMNS), RUN_ID])
        conn.execute(CAPTURE_SQL.replace("staging.customer_interactions", "fs_batch"))


def main() -> None:
    conn = wh.connect(os.getenv("WAREHOUSE_DSN"))
    wh.apply_schema(conn)  # creates the table if the DAG hasn't yet
    first, last = conn.execute(
        "SELECT min(created_at), max(created_at) FROM core.customer_interactions"
    ).fetchone()
    start = first.replace(minute=0, second=0, microsecond=0)
    end = min(last, datetime.now(UTC)).replace(minute=0, second=0, microsecond=0)
    hours = int((end - start).total_seconds() // 3600) + 1
    client = CrmClient(d.BASE, max_attempts=6)
    with d.demo_session("backfill-first-seen", "MOCK-ONLY replay of the CRM's clock."):
        d.say(f"   replaying {hours} hours, {start:%Y-%m-%d %H:%M} .. {end:%Y-%m-%d %H:%M} UTC")
        batch: list[dict] = []
        rejected = 0
        for i in range(hours):
            hour = start + timedelta(hours=i)
            d.crm_clock(hour + timedelta(hours=1) + d.RUN_DELAY)
            result = asyncio.run(client.fetch_range(hour - LOOKBACK, hour + timedelta(hours=1)))
            valid, bad = contract.validate_records(result.records)
            batch += valid
            rejected += len(bad)
            if (i + 1) % 24 == 0 or i == hours - 1:
                write(conn, batch)
                d.say(f"   {hour:%m-%d %H:00}  +{len(batch):>6} versions")
                batch = []

        d.step("Checks (all but the last replayed hour)")
        # The last hour is still open: a record updated between its end and the replay's
        # +5 min clock is served only as its new version, which belongs to the NEXT hour.
        # Mid-history the next hour's replay catches it; at the live edge, the DAG's next run.
        n_core, n_fs, exact, same_len, first_version = conn.execute(
            """
            SELECT count(*), count(f.record_id),
                   count(*) FILTER (WHERE c.updated_at = c.created_at),
                   count(*) FILTER (WHERE c.updated_at = c.created_at
                                    AND f.message_length = c.message_length),
                   count(*) FILTER (WHERE f.version_updated_at = c.created_at)
            FROM core.customer_interactions c
            LEFT JOIN core.interaction_first_seen f USING (record_id)
            WHERE c.created_at >= %s AND c.created_at < %s
            """,
            (start, end),
        ).fetchone()
        d.check(rejected == 0, f"every replayed record passed the contract ({rejected} rejected)")
        d.check(n_fs / n_core > 0.999, f"first-seen coverage {n_fs:,} of {n_core:,} records")
        d.check(
            same_len == exact,
            f"never-updated records: first-seen length equals core's ({same_len:,}/{exact:,})",
        )
        d.say(
            f"   captured version is the first-contact version for {first_version / n_core:.2%}"
            " (the rest were updated within minutes, before the hourly run saw them)"
        )
    d.finish("backfill-first-seen")


if __name__ == "__main__":
    main()
