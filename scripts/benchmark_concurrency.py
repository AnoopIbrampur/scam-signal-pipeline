"""Benchmark: sequential vs threads vs asyncio (I/O-bound), threads vs processes (CPU-bound).

Needs the stack running (`make up`). It temporarily turns off the mock CRM's random failures
and rate limit and sets an artificial latency, so we time concurrency, not retries; then it
resets the API to its defaults.

    uv run python scripts/benchmark_concurrency.py          # writes docs/benchmarks.md section
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import platform
import re
import statistics
import time
from collections.abc import Callable
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import requests

from pipeline.extract import CrmClient, split_range, to_api_ts

BASE = os.getenv("CRM_API_URL", "http://localhost:8000")
DOC = Path(__file__).resolve().parent.parent / "docs" / "benchmarks.md"
START_MARK, END_MARK = "<!-- concurrency:start -->", "<!-- concurrency:end -->"

# ----------------------------------------------------------------- I/O-bound fetchers
# All of them fetch the same windows, each window paged with the cursor, so the only
# difference is HOW the waiting is overlapped.


def fetch_window_requests(session: requests.Session, a: datetime, b: datetime, limit: int) -> list:
    params: dict = {"updated_since": to_api_ts(a), "updated_before": to_api_ts(b), "limit": limit}
    rows: list = []
    while True:
        resp = session.get(f"{BASE}/customers", params=params, timeout=60)
        resp.raise_for_status()
        body = resp.json()
        rows += body["data"]
        if not body["next_cursor"]:
            return rows
        params["cursor"] = body["next_cursor"]


def run_sequential(windows: list, limit: int, _: int) -> list:
    with requests.Session() as s:
        return [r for a, b in windows for r in fetch_window_requests(s, a, b, limit)]


def run_threads(windows: list, limit: int, workers: int) -> list:
    # requests.Session isn't guaranteed thread-safe, so each call gets its own session.
    def job(w: tuple) -> list:
        with requests.Session() as s:
            return fetch_window_requests(s, *w, limit)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        return [r for rows in pool.map(job, windows) for r in rows]


def run_asyncio(windows: list, limit: int, concurrency: int) -> list:
    """The real pipeline client (pipeline/extract.py)."""
    client = CrmClient(BASE, concurrency=concurrency, page_size=limit)
    start, end = windows[0][0], windows[-1][1]
    window = windows[0][1] - windows[0][0]
    return asyncio.run(client.fetch_range(start, end, window)).records


def run_asyncio_blocking(windows: list, limit: int, concurrency: int) -> list:
    """The classic mistake: a blocking call (requests) inside coroutines.

    The code looks concurrent (gather + semaphore), but requests.get never yields to the
    event loop, so each coroutine runs start-to-finish before the next one starts.
    """

    async def main() -> list:
        sem = asyncio.Semaphore(concurrency)

        async def one(a: datetime, b: datetime) -> list:
            async with sem:
                with requests.Session() as s:
                    return fetch_window_requests(s, a, b, limit)  # blocks the whole loop

        results = await asyncio.gather(*(one(a, b) for a, b in windows))
        return [r for rows in results for r in rows]

    return asyncio.run(main())


# ----------------------------------------------------------------- CPU-bound work

LINK = re.compile(r"(https?://|www\.)\S+")
DIGITS = re.compile(r"\d{3,}")


def cpu_score(records: list[dict]) -> int:
    """Pure-Python CPU work: FNV-1a hash every record's JSON several times, plus regex scans.

    Everything here runs Python bytecode (or `re`, which holds the GIL), so only one thread
    can make progress at a time.
    """
    total = 0
    for rec in records:
        text = json.dumps(rec, sort_keys=True)
        h = 0x811C9DC5
        for _ in range(8):
            for byte in text.encode():
                h = ((h ^ byte) * 0x01000193) & 0xFFFFFFFF
        total ^= h
        total += len(LINK.findall(text)) + len(DIGITS.findall(text))
    return total


def sha_blobs(blobs: list[bytes]) -> int:
    """C code that RELEASES the GIL: hashlib on large buffers. Threads can run in parallel."""
    total = 0
    for b in blobs:
        for _ in range(15):  # repeat so the 1-thread baseline is ~1 s, long enough to time
            total += hashlib.sha256(b).digest()[0]
    return total


def chunks(items: list, n: int) -> list[list]:
    size = -(-len(items) // n)
    return [items[i : i + size] for i in range(0, len(items), size)]


def cpu_single(fn: Callable, items: list, _: int) -> object:
    return fn(items)


def cpu_threads(fn: Callable, items: list, workers: int) -> object:
    with ThreadPoolExecutor(workers) as pool:
        return list(pool.map(fn, chunks(items, workers)))


def cpu_processes(fn: Callable, items: list, workers: int) -> object:
    # Each process has its own interpreter and its own GIL. Cost: starting processes and
    # pickling the data across to them.
    with ProcessPoolExecutor(workers) as pool:
        return list(pool.map(fn, chunks(items, workers)))


# ----------------------------------------------------------------- harness


def timed(fn: Callable, *args: object, repeats: int) -> tuple[float, object]:
    times, out = [], None
    for _ in range(repeats):
        t0 = time.perf_counter()
        out = fn(*args)
        times.append(time.perf_counter() - t0)
    return statistics.median(times), out


def admin(path: str, payload: dict | None = None) -> dict:
    resp = httpx.post(f"{BASE}{path}", json=payload or {}, timeout=10)
    resp.raise_for_status()
    return resp.json()


def io_benchmarks(args: argparse.Namespace) -> tuple[list[tuple], list[dict]]:
    # A fixed past range: data there no longer changes, so every variant sees the same rows.
    anchor = datetime.strptime(
        httpx.get(f"{BASE}/admin/state").json()["dataset"]["anchor"], "%Y-%m-%d %H:%M:%S"
    ).replace(tzinfo=UTC)
    start = anchor - timedelta(days=3)
    windows = split_range(
        start, start + timedelta(hours=args.hours), timedelta(minutes=args.window_minutes)
    )
    variants = [
        ("sequential (requests)", run_sequential, 1),
        ("threads (requests)", run_threads, 8),
        ("threads (requests)", run_threads, 32),
        ("asyncio (httpx + semaphore)", run_asyncio, 8),
        ("asyncio (httpx + semaphore)", run_asyncio, 32),
        ("asyncio + blocking call (mistake)", run_asyncio_blocking, 32),
    ]
    rows, sample = [], []
    for latency in args.latencies:
        admin("/admin/config", {"fail_rate": 0, "rate_limit_rps": 0, "latency_ms": latency})
        base_t = None
        expected = None
        for name, fn, conc in variants:
            reps = 1 if fn in (run_sequential, run_asyncio_blocking) and latency else args.repeats
            t, records = timed(fn, windows, args.limit, conc, repeats=reps)
            n = len({r["record_id"] for r in records})
            expected = expected or n
            assert n == expected, f"{name} returned {n} records, expected {expected}"
            base_t = base_t or t
            rows.append((latency, name, conc, n, t, base_t / t))
            print(
                f"latency={latency:>4}ms  {name:<34} conc={conc:<3} {n} rec  "
                f"{t:6.2f}s  x{base_t / t:4.1f}"
            )
            sample = records
    admin("/admin/reset")
    return rows, sample


def cpu_benchmarks(records: list[dict], repeats: int) -> list[tuple]:
    workers = 4  # = performance cores on the M4 this was measured on
    blobs = [os.urandom(4 * 1024 * 1024) for _ in range(32)]  # 32 x 4 MB
    cases = [
        ("pure Python (FNV hash + regex)", cpu_score, records),
        ("C code that releases the GIL (hashlib, 4 MB buffers x15)", sha_blobs, blobs),
    ]
    rows = []
    for label, fn, items in cases:
        base_t = None
        for name, runner in (
            ("1 thread", cpu_single),
            (f"{workers} threads", cpu_threads),
            (f"{workers} processes", cpu_processes),
        ):
            t, _ = timed(runner, fn, items, workers, repeats=repeats)
            base_t = base_t or t
            rows.append((label, name, t, base_t / t))
            print(f"{label:<54} {name:<12} {t:6.2f}s  x{base_t / t:4.1f}")
    return rows


def write_doc(
    io_rows: list[tuple], cpu_rows: list[tuple], args: argparse.Namespace, n_cpu_records: int
) -> None:
    lines = [
        START_MARK,
        "## Concurrency (Phase 2)",
        "",
        f"Measured {datetime.now(UTC):%Y-%m-%d} on {platform.machine()} / "
        f"{platform.platform(terse=True)}, Python {platform.python_version()}, "
        f"{os.cpu_count()} cores (Apple M4: 4 performance + 6 efficiency). "
        f"Reproduce with `make benchmark`.",
        "",
        "### I/O-bound: fetching from the mock CRM API",
        "",
        f"{args.hours} hours of records, split into {args.window_minutes}-minute windows, "
        f"{args.limit} rows per page. Random failures and rate limiting switched off; "
        "`latency` is an artificial per-request delay added by the server. Median of "
        f"{args.repeats} runs (1 run for the slow sequential cases). Speed-up is vs sequential "
        "at the same latency.",
        "",
        "| latency | approach | concurrency | records | seconds | speed-up |",
        "|---:|---|---:|---:|---:|---:|",
    ]
    lines += [
        f"| {lat} ms | {name} | {c} | {n:,} | {t:.2f} | {s:.1f}x |"
        for lat, name, c, n, t, s in io_rows
    ]
    lines += [
        "",
        "### CPU-bound: the GIL",
        "",
        f"Pure-Python work over {n_cpu_records:,} records, and SHA-256 over 32 × 4 MB buffers. "
        f"Median of {args.repeats} runs. Speed-up is vs 1 thread.",
        "",
        "| workload | workers | seconds | speed-up |",
        "|---|---|---:|---:|",
    ]
    lines += [f"| {label} | {name} | {t:.2f} | {s:.1f}x |" for label, name, t, s in cpu_rows]
    lines.append(END_MARK)
    section = "\n".join(lines)

    text = (
        DOC.read_text()
        if DOC.exists()
        else "# Benchmarks\n\nAll numbers are measured by scripts in this repo.\n"
    )
    if START_MARK in text:
        text = (
            text[: text.index(START_MARK)] + section + text[text.index(END_MARK) + len(END_MARK) :]
        )
    else:
        text = text.rstrip() + "\n\n" + section + "\n"
    DOC.write_text(text)
    print(f"\nwrote {DOC}")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--hours", type=int, default=12)
    p.add_argument("--window-minutes", type=int, default=30)
    p.add_argument("--limit", type=int, default=500)
    p.add_argument("--latencies", type=int, nargs="+", default=[100, 0])
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--no-write", action="store_true")
    args = p.parse_args()

    try:
        io_rows, records = io_benchmarks(args)
    finally:
        admin("/admin/reset")
    cpu_rows = cpu_benchmarks(records, args.repeats)
    if not args.no_write:
        write_doc(io_rows, cpu_rows, args, len(records))


if __name__ == "__main__":
    main()
