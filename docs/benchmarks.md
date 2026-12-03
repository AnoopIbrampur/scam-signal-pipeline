# Benchmarks

All numbers are measured by scripts in this repo.

<!-- concurrency:start -->
## Concurrency (Phase 2)

Measured 2026-12-03 on arm64 / macOS-27.0.1, Python 3.12.16, 10 cores (Apple M4: 4 performance + 6 efficiency). Reproduce with `make benchmark`.

### I/O-bound: fetching from the mock CRM API

12 hours of records, split into 30-minute windows, 500 rows per page. Random failures and rate limiting switched off; `latency` is an artificial per-request delay added by the server. Median of 3 runs (1 run for the slow sequential cases). Speed-up is vs sequential at the same latency.

| latency | approach | concurrency | records | seconds | speed-up |
|---:|---|---:|---:|---:|---:|
| 100 ms | sequential (requests) | 1 | 26,702 | 8.32 | 1.0x |
| 100 ms | threads (requests) | 8 | 26,702 | 1.35 | 6.2x |
| 100 ms | threads (requests) | 32 | 26,702 | 1.21 | 6.9x |
| 100 ms | asyncio (httpx + semaphore) | 8 | 26,702 | 1.46 | 5.7x |
| 100 ms | asyncio (httpx + semaphore) | 32 | 26,702 | 1.50 | 5.5x |
| 100 ms | asyncio + blocking call (mistake) | 32 | 26,702 | 8.14 | 1.0x |
| 0 ms | sequential (requests) | 1 | 26,702 | 1.49 | 1.0x |
| 0 ms | threads (requests) | 8 | 26,702 | 1.37 | 1.1x |
| 0 ms | threads (requests) | 32 | 26,702 | 1.29 | 1.2x |
| 0 ms | asyncio (httpx + semaphore) | 8 | 26,702 | 1.40 | 1.1x |
| 0 ms | asyncio (httpx + semaphore) | 32 | 26,702 | 1.48 | 1.0x |
| 0 ms | asyncio + blocking call (mistake) | 32 | 26,702 | 1.47 | 1.0x |

### CPU-bound: the GIL

Pure-Python work over 26,702 records, and SHA-256 over 32 × 4 MB buffers. Median of 3 runs. Speed-up is vs 1 thread.

| workload | workers | seconds | speed-up |
|---|---|---:|---:|
| pure Python (FNV hash + regex) | 1 thread | 9.41 | 1.0x |
| pure Python (FNV hash + regex) | 4 threads | 8.91 | 1.1x |
| pure Python (FNV hash + regex) | 4 processes | 3.99 | 2.4x |
| C code that releases the GIL (hashlib, 4 MB buffers) | 1 thread | 0.10 | 1.0x |
| C code that releases the GIL (hashlib, 4 MB buffers) | 4 threads | 0.02 | 4.5x |
| C code that releases the GIL (hashlib, 4 MB buffers) | 4 processes | 0.99 | 0.1x |
<!-- concurrency:end -->

### What the concurrency numbers show

- **Waiting on the network (100 ms latency):** threads and asyncio both cut 8.3 s to about
  1.2–1.5 s (5.5–6.9x). Neither is "faster" in any meaningful way here; both just overlap the
  waiting.
- **The floor is the server, not the client.** With no artificial latency, every approach takes
  ~1.3–1.5 s, because the mock server does its database work on one thread. Adding concurrency
  beyond that floor buys nothing (Amdahl's law: the serial part limits the speed-up).
- **A blocking call inside asyncio erases the benefit:** `requests.get` inside coroutines with
  `gather` + a semaphore ran exactly as slowly as plain sequential code (8.1 s vs 8.3 s).
- **CPU-bound pure Python:** 4 threads ≈ 1 thread (the GIL lets one thread run Python bytecode at
  a time). 4 processes: 2.4x, not 4x, because of process start-up, pickling records across, and
  macOS possibly scheduling some work on the slower efficiency cores.
- **C code that releases the GIL** (hashlib on big buffers) does run in parallel on threads:
  4.5x. Processes were 10x *slower* there: copying 128 MB of input to worker processes cost far
  more than the hashing itself.

## SQLite reads: threads vs processes (Phase 2 finding)

While benchmarking, the mock CRM's throughput fell as client concurrency rose. Measured inside
the mock-crm container, same query, 2M-record file:

```bash
docker compose exec mock-crm python -m mock_crm.sqlite_contention
```

| workers | threads (queries/s) | processes (queries/s) |
|---:|---:|---:|
| 1 | 171 | 353 |
| 4 | 96 | 1296 |
| 8 | 14 | 1154 |

Threads in one process got slower as more were added, while processes scaled. Changing Python's
GIL switch interval made no difference, so this looks like lock contention inside SQLite or the
memory allocator in this container, not the GIL itself. We didn't dig further. Fix applied: the
API runs all SQLite reads on a single dedicated thread (`mock_crm/app.py`). Numbers vary run to
run; the pattern is consistent.
