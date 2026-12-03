"""Benchmark: the same business questions on the flat core table vs the star schema.

Needs data in the main warehouse (e.g. `make full-reload ...`). Rebuilds the star schema
(timed), then runs each pair in sql/examples/ (star) and sql/benchmark/raw/ (flat), checks
both return the same answer, and records median timings in docs/benchmarks.md.

    uv run python scripts/benchmark_queries.py
"""

from __future__ import annotations

import statistics
import time
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from pipeline import warehouse as wh
from pipeline.star import build_star

ROOT = Path(__file__).resolve().parent.parent
DOC = ROOT / "docs" / "benchmarks.md"
START_MARK, END_MARK = "<!-- queries:start -->", "<!-- queries:end -->"
REPEATS = 7


def normalise(rows: list[tuple]) -> list[tuple]:
    """Make results comparable: dates/decimals as strings, so 1.50 == Decimal('1.50')."""
    return [tuple(str(v) if isinstance(v, Decimal) else v for v in r) for r in rows]


def timed(conn: wh.psycopg.Connection, sql: str) -> tuple[float, list[tuple]]:
    conn.execute(sql).fetchall()  # warm-up: caches loaded, plan prepared
    times, rows = [], []
    for _ in range(REPEATS):
        t0 = time.perf_counter()
        rows = conn.execute(sql).fetchall()
        times.append(time.perf_counter() - t0)
    return statistics.median(times), rows


def size(conn: wh.psycopg.Connection, tables: list[str]) -> int:
    return sum(
        conn.execute("SELECT pg_total_relation_size(%s)", (t,)).fetchone()[0] for t in tables
    )


def main() -> None:
    conn = wh.connect()
    # After a bulk load, Postgres still has housekeeping to do (visibility map, hint bits).
    # Doing it first means we time the queries, not leftover vacuum work.
    conn.execute("VACUUM ANALYZE core.customer_interactions")
    built = build_star(conn)
    conn.execute("VACUUM ANALYZE star.fact_customer_interaction")
    print(f"star build: {built}")

    results = []
    for star_file in sorted((ROOT / "sql" / "examples").glob("*.sql")):
        raw_file = ROOT / "sql" / "benchmark" / "raw" / star_file.name
        t_star, r_star = timed(conn, star_file.read_text())
        t_raw, r_raw = timed(conn, raw_file.read_text())
        same = normalise(r_star) == normalise(r_raw)
        results.append((star_file.stem, t_raw, t_star, same, len(r_star)))
        print(
            f"{star_file.stem:<45} raw {t_raw * 1000:8.1f} ms  star {t_star * 1000:8.1f} ms  "
            f"same answer: {same}"
        )

    core_rows = conn.execute("SELECT COUNT(*) FROM core.customer_interactions").fetchone()[0]
    core_size = size(conn, ["core.customer_interactions"])
    fact_size = size(conn, ["star.fact_customer_interaction"])
    dims_size = size(conn, [f"star.{t}" for t in built if t.startswith("dim_")])
    write_doc(built, results, core_rows, core_size, fact_size, dims_size)


def write_doc(
    built: dict,
    results: list[tuple],
    core_rows: int,
    core_size: int,
    fact_size: int,
    dims_size: int,
) -> None:
    mb = 1024 * 1024
    lines = [
        START_MARK,
        "## Raw table vs star schema (Phase 5)",
        "",
        f"Measured {datetime.now(UTC):%Y-%m-%d} with `make benchmark-queries` on "
        f"{core_rows:,} interactions (30 days), Postgres 16 in Docker. Median of {REPEATS} runs "
        "after one warm-up; each pair is checked to return the same answer.",
        "",
        f"Star build (all dimensions + fact, then swap): **{built['build_seconds']} s**. "
        f"dim_customer has {built['dim_customer']:,} rows "
        f"(customers × phone versions), fact {built['fact_customer_interaction']:,}.",
        "",
        "| question | flat core table (ms) | star schema (ms) | star vs flat | same answer |",
        "|---|---:|---:|---:|---|",
    ]
    for name, t_raw, t_star, same, _ in results:
        ratio = t_raw / t_star
        verdict = f"{ratio:.1f}x faster" if ratio >= 1 else f"{1 / ratio:.1f}x slower"
        lines.append(
            f"| `{name}` | {t_raw * 1000:.0f} | {t_star * 1000:.0f} | {verdict} | "
            f"{'yes' if same else '**NO**'} |"
        )
    lines += [
        "",
        f"Storage: flat core table {core_size / mb:.0f} MB; star fact {fact_size / mb:.0f} MB "
        f"+ dimensions {dims_size / mb:.0f} MB (all including indexes).",
        END_MARK,
    ]
    section = "\n".join(lines)
    text = DOC.read_text()
    if START_MARK in text:
        text = (
            text[: text.index(START_MARK)] + section + text[text.index(END_MARK) + len(END_MARK) :]
        )
    else:
        text = text.rstrip() + "\n\n" + section + "\n"
    DOC.write_text(text)
    print(f"wrote {DOC}")


if __name__ == "__main__":
    main()
