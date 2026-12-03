# Benchmarks

All numbers are measured by scripts in this repo.

<!-- concurrency:start -->
## Concurrency (Phase 2)

Measured 2026-12-03 on arm64 / macOS-27.0.1, Python 3.12.16, 10 cores (Apple M4: 4 performance + 6 efficiency). Reproduce with `make benchmark`.

### I/O-bound: fetching from the mock CRM API

12 hours of records, split into 30-minute windows, 500 rows per page. Random failures and rate limiting switched off; `latency` is an artificial per-request delay added by the server. Median of 3 runs (1 run for the slow sequential cases). Speed-up is vs sequential at the same latency.

| latency | approach | concurrency | records | seconds | speed-up |
|---:|---|---:|---:|---:|---:|
| 100 ms | sequential (requests) | 1 | 26,701 | 8.19 | 1.0x |
| 100 ms | threads (requests) | 8 | 26,701 | 1.43 | 5.7x |
| 100 ms | threads (requests) | 32 | 26,701 | 1.36 | 6.0x |
| 100 ms | asyncio (httpx + semaphore) | 8 | 26,701 | 1.41 | 5.8x |
| 100 ms | asyncio (httpx + semaphore) | 32 | 26,701 | 1.46 | 5.6x |
| 100 ms | asyncio + blocking call (mistake) | 32 | 26,701 | 8.10 | 1.0x |
| 0 ms | sequential (requests) | 1 | 26,701 | 1.18 | 1.0x |
| 0 ms | threads (requests) | 8 | 26,701 | 1.36 | 0.9x |
| 0 ms | threads (requests) | 32 | 26,701 | 1.30 | 0.9x |
| 0 ms | asyncio (httpx + semaphore) | 8 | 26,701 | 1.32 | 0.9x |
| 0 ms | asyncio (httpx + semaphore) | 32 | 26,701 | 1.38 | 0.9x |
| 0 ms | asyncio + blocking call (mistake) | 32 | 26,701 | 1.52 | 0.8x |

### CPU-bound: the GIL

Pure-Python work over 26,701 records, and SHA-256 over 32 × 4 MB buffers. Median of 3 runs. Speed-up is vs 1 thread.

| workload | workers | seconds | speed-up |
|---|---|---:|---:|
| pure Python (FNV hash + regex) | 1 thread | 9.50 | 1.0x |
| pure Python (FNV hash + regex) | 4 threads | 9.15 | 1.0x |
| pure Python (FNV hash + regex) | 4 processes | 4.04 | 2.3x |
| C code that releases the GIL (hashlib, 4 MB buffers x15) | 1 thread | 1.47 | 1.0x |
| C code that releases the GIL (hashlib, 4 MB buffers x15) | 4 threads | 0.37 | 3.9x |
| C code that releases the GIL (hashlib, 4 MB buffers x15) | 4 processes | 1.37 | 1.1x |
<!-- concurrency:end -->

### What the concurrency numbers show

- **Waiting on the network (100 ms latency):** threads and asyncio both cut 8.2 s to about
  1.4–1.5 s (5.6–6.0x). They're roughly equal: both just overlap the waiting.
- **The floor is the server, not the client.** With no artificial latency, every approach takes
  ~1.2–1.5 s, because the mock server does its database work on one thread. Extra client
  concurrency has nothing left to overlap (Amdahl's law: the serial part caps the speed-up).
- **A blocking call inside asyncio erases the benefit:** `requests.get` inside coroutines with
  `gather` + a semaphore took 8.1 s, the same as plain sequential (8.2 s).
- **CPU-bound pure Python:** 4 threads ≈ 1 thread (the GIL lets only one thread run Python
  bytecode at a time). 4 processes gave 2.3x, not 4x: process start-up, pickling records across,
  and macOS may put some work on the slower efficiency cores.
- **C code that releases the GIL** (hashlib on large buffers) runs in parallel on threads: 3.9x
  with 4 threads. Processes only managed 1.1x there, because copying 128 MB of input to the
  workers ate most of the gain.

## SQLite reads: threads vs processes (Phase 2 finding)

While benchmarking, the mock CRM's throughput *fell* as client concurrency rose. Measured inside
the mock-crm container against the 2M-record file:

```bash
docker compose exec mock-crm python -m mock_crm.sqlite_contention
```

| rows per query | workers | threads (queries/s) | processes (queries/s) |
|---:|---:|---:|---:|
| 501 | 1 | 277 | 305 |
| 501 | 4 | 72 | 509 |
| 501 | 8 | 15 | 723 |
| 1 | 1 | 3708 | 2967 |
| 1 | 4 | 3147 | 4708 |
| 1 | 8 | 1545 | 6132 |

- With 501-row queries, 8 threads were **~18x slower** than 1 thread. With 1-row queries the drop
  was only ~2.4x. Processes scaled in both cases.
- Python's `sqlite3` releases and re-takes the GIL around every row it steps through, so many
  threads end up fighting over the GIL hand-off hundreds of times per query (the "convoy
  effect"). The collapse grows with the number of rows, which points mainly at that, with some
  smaller per-query contention on top.
- This is specific to this Docker container: a quick, unrecorded check on the host Mac didn't
  collapse.
- Fix: the API runs all SQLite reads on a single dedicated thread (`mock_crm/app.py`). Exact
  numbers vary between runs; the pattern is consistent.

<!-- load:start -->
## Incremental vs full reload (Phase 4)

Measured 2026-12-03 with `make benchmark-load`: the full stack (mock API → S3 → contract → Postgres MERGE), random API failures off. Each hourly run sees the API as it was 5 minutes after its hour ended.

| what | rows read from API | rows in target | seconds |
|---|---:|---:|---:|
| one hourly incremental run (median of 48) | 2,632 (avg) | – | 0.27 (p95 0.51) |
| all 48 hourly runs (2026-12-01 06:00 → 2026-12-03 06:00 UTC) | 126,355 | 95,237 | 13.1 |
| full reload, same 48 hours | 95,222 | 95,222 | 4.8 |
| full reload, whole history (30 days) | 1,363,226 | 1,363,226 | 76.8 |

Across the 48 incremental runs the MERGE inserted 95,237, updated 6,190 and left 24,928 unchanged (rows re-read by the 15-minute lookback that the target already had).

Incremental result vs the full reload of the same span: 0 records only in the full reload, 15 only in the incremental table, 0 with a different version. Records only in the incremental table are the ones whose newer version was stamped in the 5 minutes between the cut-off and the run: at that moment the API no longer shows their old version and the new one is outside the window, so a one-off rebuild can't see them at all, while the incremental table keeps the old version until the next hourly run picks up the new one.
<!-- load:end -->

<!-- queries:start -->
## Raw table vs star schema (Phase 5)

Measured 2026-12-03 with `make benchmark-queries` on 1,362,888 interactions (30 days), Postgres 16 in Docker. Median of 7 runs after one warm-up; each pair is checked to return the same answer.

Star build (all dimensions + fact, then swap): **14.91 s**. dim_customer has 202,642 rows (customers × phone versions), fact 1,362,888.

| question | flat core table (ms) | star schema (ms) | star vs flat | same answer |
|---|---:|---:|---:|---|
| `01_weekly_scam_rate_by_channel` | 1102 | 237 | 4.7x faster | yes |
| `02_top_risky_regions` | 480 | 99 | 4.8x faster | yes |
| `03_agents_most_scam_contacts` | 430 | 105 | 4.1x faster | yes |
| `04_scam_rate_by_day_part_and_channel_type` | 688 | 198 | 3.5x faster | yes |
| `05_scams_after_phone_change` | 2851 | 727 | 3.9x faster | yes |

Storage: flat core table 314 MB; star fact 205 MB + dimensions 32 MB (all including indexes).
<!-- queries:end -->

### Why the star schema won here (and where it wouldn't)

The flat queries are written as fairly as we could: the "last 7 days" filters compare the plain
timestamp rather than converting every row to a date. The star still won every question.
`EXPLAIN ANALYZE` shows why:

- **Narrower rows.** The fact table is 205 MB against 314 MB for the flat table: integer keys
  instead of repeated text (phone, region, agent, channel). A full scan reads about a third less.
- **Precomputed attributes beat per-row expressions.** For query 01 the flat table groups by
  `date_trunc('week', created_at)`, a computed expression Postgres has no statistics for. It
  guessed badly and chose a single-threaded sort of all 1.36M rows that spilled 26 MB to disk
  (1.4 s). The star groups by `dim_date.week_start`, a real column in a 31-row table, and got a
  parallel in-memory hash aggregate (0.34 s). (Before `VACUUM ANALYZE` the planner happened to pick
  a faster plan for the flat query, ~215 ms. That's why the benchmark now vacuums first: the
  numbers were unstable without it.)
- **Work done once instead of on every query.** Query 05 needs each customer's phone history. The
  flat version rebuilds it with window functions over every row, every time (~2.9 s). The star
  stores it in `dim_customer` (SCD type 2), built once per run as part of the star build (15–20 s across our runs).

Where this would shrink: Snowflake and other columnar warehouses read only the columns a query
touches and run expressions vectorised, so a flat wide table is often about as fast there. An
expression index or `CREATE STATISTICS` on the flat table would also fix query 01's bad estimate.
The lasting reasons for a star schema are modelling ones: one definition of "week" or "region"
for every team, attributes the source doesn't carry (`is_real_time`, `day_part`), and history
(SCD2) the source can't give you.
