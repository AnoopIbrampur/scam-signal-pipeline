"""Build the star schema from core.customer_interactions.

Plain SQL files in sql/star/, run in order into a scratch schema `star_next`, then swapped in
as `star` in one short transaction. A failed build leaves the previous `star` untouched.

Full rebuild every run: simple and always consistent. It takes seconds at this size; see
LEARNING.md (Phase 5) for when you'd switch to incremental models.
"""

from __future__ import annotations

import time
from pathlib import Path

import psycopg

STAR_DIR = Path(__file__).resolve().parent.parent / "sql" / "star"
TABLES = [
    "dim_date",
    "dim_time",
    "dim_channel",
    "dim_region",
    "dim_agent",
    "dim_customer",
    "fact_customer_interaction",
]


def build_star(conn: psycopg.Connection) -> dict[str, float | int]:
    """Rebuild every dimension and the fact table, then swap them in. Returns timings/counts."""
    t0 = time.perf_counter()
    for sql_file in sorted(STAR_DIR.glob("*.sql")):
        with conn.transaction():
            conn.execute(sql_file.read_text())
    for table in TABLES:
        conn.execute(f"ANALYZE star_next.{table}")  # fresh statistics for the query planner
    built = time.perf_counter() - t0

    # The swap: readers see the old schema until this commits, then the new one.
    # Snowflake: ALTER TABLE ... SWAP WITH ... (or ALTER SCHEMA ... SWAP WITH ...).
    with conn.transaction():
        conn.execute("DROP SCHEMA IF EXISTS star CASCADE")
        conn.execute("ALTER SCHEMA star_next RENAME TO star")

    counts = {t: conn.execute(f"SELECT COUNT(*) FROM star.{t}").fetchone()[0] for t in TABLES}
    return {"build_seconds": round(built, 2), **counts}
