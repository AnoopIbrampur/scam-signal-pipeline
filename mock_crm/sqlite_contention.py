"""Measure SQLite read throughput: N threads in one process vs N processes.

Runs inside the mock-crm container, against the real 2M-record dataset:
    docker compose exec mock-crm python -m mock_crm.sqlite_contention

This is why the API funnels all DB reads through ONE thread (see app.py).
"""

from __future__ import annotations

import sqlite3
import time
from concurrent.futures import Executor, ProcessPoolExecutor, ThreadPoolExecutor

DB = "/data/crm.sqlite"
SQL = (
    "SELECT * FROM record_versions WHERE updated_at >= ? AND updated_at < ? "
    "ORDER BY updated_at, record_id LIMIT ?"
)
ROWS = 501  # set per run in main; module-level so worker processes see it via the initializer


def set_rows(n: int) -> None:
    global ROWS
    ROWS = n


def query(i: int) -> int:
    conn = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    day = conn.execute("SELECT value FROM meta WHERE key='timeline_start'").fetchone()[0][:10]
    h = i % 24
    rows = conn.execute(SQL, (f"{day} {h:02d}:00:00", f"{day} {h:02d}:30:00", ROWS)).fetchall()
    conn.close()
    return len(rows)


def rate(executor: type[Executor], n: int, rows: int, total: int = 192) -> float:
    set_rows(rows)
    with executor(n, initializer=set_rows, initargs=(rows,)) as ex:
        list(ex.map(query, range(n)))  # warm up workers
        t0 = time.perf_counter()
        list(ex.map(query, range(total)))
        return total / (time.perf_counter() - t0)


if __name__ == "__main__":
    # Python's sqlite3 releases and re-takes the GIL around every row it steps through.
    # Comparing 501-row and 1-row queries separates "per-row GIL hand-offs" (collapse shrinks
    # with fewer rows) from "lock contention per query" (collapse stays).
    print("| rows per query | workers | threads (queries/s) | processes (queries/s) |")
    print("|---:|---:|---:|---:|")
    for rows in (501, 1):
        for n in (1, 4, 8):
            t = rate(ThreadPoolExecutor, n, rows)
            p = rate(ProcessPoolExecutor, n, rows)
            print(f"| {rows} | {n} | {t:.0f} | {p:.0f} |")
