# LEARNING.md

Plain-English notes on every piece of this pipeline: what it is, why it's there, and the
interview question it answers. All data in this repo is synthetic. The architecture rebuilds
what I worked on during my summer 2025 internship at UnifyCX; none of UnifyCX's code or data is
here, and the repo isn't affiliated with UnifyCX.

---

## Phase 0: the skeleton

### Why Docker Compose?
One file describes every service, its ports, its config and the order it starts in.
`make up` gives anyone the same stack on any laptop, for free.
Compose's `--wait` plus a **healthcheck** on every service means "up" really means "ready":
Airflow won't start until Postgres, S3 and the CRM answer their health endpoints.

> **Q: How do you make a data stack reproducible for a new teammate?**
> Everything as code: services in compose, config files in the repo, pinned image versions,
> healthchecks so startup order is enforced, one command to start it.

### Why pin image versions?
`latest` changes under you. A pipeline that worked yesterday can break because an image moved.
Every image here has an exact tag (`postgres:16-alpine`, `apache/airflow:3.3.2`, ...).
We hit this for real while building Phase 0: the plan said MinIO, but MinIO stopped
publishing community Docker images, so neither `latest` nor a pinned tag can be pulled any more
(see below).

### Stand-ins for the real cloud
Each local service sits behind the same interface the real one uses, so the pipeline code
doesn't know the difference. Only connection settings (env vars in `docker-compose.yml`) change.

| Real | Local | Why this is a fair stand-in |
|---|---|---|
| AWS S3 | **SeaweedFS** (S3 API) | Speaks the S3 API, so `boto3` code is identical; point `endpoint_url` at AWS and it works. |
| Snowflake | **Postgres 16** (`warehouse` db) | Real transactions and a `MERGE` statement close to Snowflake's. |
| CRM | **FastAPI mock** | We control it, so we can make it fail on purpose. |

**Why SeaweedFS, not MinIO?** (Decision made in Phase 0.) The spec asked for MinIO. In
late 2025 MinIO stopped shipping community Docker images; on this machine `minio/minio` no longer
exists on Docker Hub and quay.io refuses unauthenticated pulls. SeaweedFS is Apache-2.0,
single-container, and S3-compatible. Because the code only talks S3 through boto3, swapping
again later means changing one URL. Lesson worth telling: *depend on interfaces, not vendors.*

**Why Postgres, not DuckDB, for the warehouse?** DuckDB is a great analytics engine, but it is
a file that **one process at a time** can write to. Here, Airflow tasks, data-quality checks,
tests and possibly Grafana all open the warehouse, sometimes at once. Postgres is a server built
for concurrent connections, it's already in the stack (Airflow needs it for metadata), and since
v15 it supports `MERGE INTO ... WHEN MATCHED / WHEN NOT MATCHED`, which ports to Snowflake almost
word for word. Trade-off we accept: Postgres stores rows, Snowflake stores columns, so analytic
query timings (Phase 5) won't match Snowflake's. We'll say so when we report them.

> **Q: Why not just test against the real cloud?**
> Cost, speed and control. Locally I can break things on purpose (outages, schema changes)
> and reset in seconds. Keeping S3 and the warehouse behind small interfaces means the same code
> runs against the real services.

### One Postgres, two databases
`airflow` holds Airflow's bookkeeping (which runs happened, task states). `warehouse` holds our
data. Never mix them: Airflow's metadata DB gets migrated and upgraded by Airflow; your data
shouldn't be at risk when that happens.

### Airflow setup: version 3, LocalExecutor, `standalone`
- **Version 3.3.2.** Airflow 2 is end-of-life, so we use 3. Things that changed and matter later:
  the webserver is now an **api-server**, DAG parsing runs in a separate **dag-processor**,
  `catchup` now defaults to **False** (we'll turn it on in Phase 6 for backfills), and **SLA
  misses were removed** (Phase 6 will use task `execution_timeout` plus a freshness check instead,
  and note what replaced SLAs).
- **Executor** = the part that actually runs tasks. `LocalExecutor` runs them as processes on
  the same machine. No Redis, no Celery workers. Enough for one hourly DAG; you'd move to
  Celery/Kubernetes executors when one machine can't keep up.
- **`airflow standalone`** runs scheduler, api-server, dag-processor and triggerer in one
  container. Not how you'd run production, but the lightest setup that uses a real executor
  and a real Postgres metadata DB.
- Our code is **mounted**, not baked into the image, so edits show up without a rebuild. The
  image adds only extra Python packages, installed against Airflow's **constraints file** so we
  can't accidentally upgrade a library Airflow depends on.

> **Q: What does an Airflow executor do, and when would you change it?**
> The scheduler decides *what* should run; the executor decides *where/how* it runs. LocalExecutor
> = parallel processes on one box. CeleryExecutor or KubernetesExecutor when you need many
> machines or isolated task environments.

### Monitoring: why there's a Pushgateway
Prometheus normally **pulls** (scrapes) metrics from long-running services every 15s. An Airflow
task may live 5 seconds, so it could finish before Prometheus ever looks. Batch jobs **push**
their final metrics to the Pushgateway, which holds them for Prometheus to scrape.
Loki (logs) is left out for now: it needs a log shipper and more config. We'll decide in Phase 7
whether structured JSON logs plus `docker compose logs` are enough.

> **Q: How do you monitor a batch job with Prometheus?**
> Push to a Pushgateway at the end of each run (rows processed, duration, last-success
> timestamp), then alert on the *last success timestamp* getting old, which also catches the
> job not running at all.

### Simplifications noted (simpler option picked)
- Local dev credentials are hard-coded in `docker-compose.yml` (`localdev`, `warehouse`, ...).
  Fine for a laptop. In production they come from a secrets manager.
- Airflow and Grafana skip login locally (everyone is admin).
- Postgres is published on host port **5434** to avoid clashing with other local databases.

---

## Phase 1: the mock CRM API

Code: `mock_crm/generate.py` (dataset), `mock_crm/store.py` (queries), `mock_crm/chaos.py`
(failure knobs + clock), `mock_crm/app.py` (FastAPI routes). Tests: `tests/test_mock_crm.py`.

### The synthetic dataset
- 2,000,000 interaction records (~2.24M rows counting later versions), generated on the
  container's first start in ~45 s into a 422 MB SQLite file. `CRM_SIZE=20000 make up` for a tiny
  one.
- ~3% are scams. The label comes from a hidden logistic formula (payment request, many links,
  brand-new account, SMS/email, a few riskier regions), so a classifier in Phase 9 has real
  signal to find, but it's noisy, not trivial.
- **Nothing real.** IDs are `rec_…`, `cus_…`, `agt_…`. Phone numbers use area code **000**,
  which is never assigned in North America, so no generated number can belong to anyone.
  *Decision:* the spec suggested Faker, but there are no name or email fields, so Faker would add
  a dependency and make generating 2M rows much slower for no benefit. Plain `random` with a fixed
  seed is enough and fully reproducible.
- **Why SQLite behind the API?** 2M Python dicts in memory is about 2 GB. A real CRM keeps its
  data in a database and the API runs an indexed query per request. We do the same.

### Records change over time (why upserts will matter)
12% of records get a **second version** later (minutes to days after creation): the customer
reports the message, an investigation corrects the label, or the conversation grows. Every version
is stored with `updated_at` (the timestamp the record carries), `visible_at` (when the API can
first see it) and `superseded_at` (when the next version became visible). Usually `visible_at`
equals `updated_at`, but since Phase 4 about 1% of versions commit 1–10 minutes late, like a long
transaction in a real CRM. That's what the pipeline's lookback window exists for.
The API shows each record **as it looked at "now"**. So the same `record_id` can show up again in
a later hourly run with new values. Appending blindly would give duplicates; Phase 4's MERGE
updates the existing row instead.

### The simulated clock
The data spans 30 days before generation time to 14 days after.
- `wall` mode (default): "now" is the real time. On the first run the pipeline sees a 30-day
  backlog (~1.4M records) to load; after that, ~2,000 new or changed records arrive every real
  hour for two weeks. That's what a real hourly pipeline looks like.
- `manual` mode: `POST /admin/clock {"now": "..."}` freezes time, `{"advance_minutes": 60}`
  moves it. Tests and incident demos use this to replay exact hours.

### `updated_since`: incremental extraction
Instead of downloading all 2M records every hour, the client asks "give me everything that
changed since T". T is the pipeline's **watermark** (Phase 4): the newest `updated_at` it has
loaded. This needs the source to keep a reliable `updated_at` that changes on every edit. Our
API also accepts `updated_before`, so a run can ask for exactly one hour `[start, end)`. That's
what makes re-running a given hour repeatable (Phase 6).

`updated_since` is **inclusive** (`>=`). If it were exclusive, a record written in the same second
as the watermark, but after the last run read the table, would be skipped forever. Inclusive
means we sometimes get a row we already have, which is harmless because the load is an upsert.

> **Q: How do you extract incrementally from an API?**
> Keep a watermark (the max `updated_at` loaded so far), request `updated_since=watermark` (minus a
> small lookback for late records), page through the results, and upsert on the record ID so
> overlaps don't duplicate. Only move the watermark after the load commits.

### Pagination: why a cursor, not page numbers
A response holds at most `limit` rows (max 1000). For more, the client follows `next_cursor` until
it's `null`.
- **Offset pagination** (`?page=3` → `OFFSET 2000`) breaks when data changes mid-scan. If 50 new
  rows land before your position while you're reading, everything shifts by 50: you see some rows
  twice and miss others. Large offsets also get slow, because the DB still walks past every
  skipped row.
- **Cursor (keyset) pagination** says "continue after the row with
  `(updated_at, record_id) = (X, Y)`". The DB jumps straight there using the index, so every page
  costs about the same: we measured ~25–75 ms per 1000-row page on 2M records, whether near the
  start or deep in. New rows don't shift anything.
  `test_new_records_arriving_mid_pagination_cause_no_skips` proves it.
- The sort key needs a **tie-breaker** (`record_id`), because thousands of rows can share the same
  `updated_at` second.
- The cursor is base64 so clients treat it as an opaque token and don't try to build it
  themselves.
- We fetch `limit + 1` rows: if the extra one comes back, there's another page. That avoids a
  separate `COUNT(*)`.

> **Q: Offset vs cursor pagination?**
> Offset is simple but skips or duplicates rows when data changes mid-scan, and gets slower
> the deeper you go. Cursor/keyset resumes after the last key seen, using an index, so it's stable
> and the same speed on every page. Use it for syncing changing data.

### Rate limiting and failures: why real APIs misbehave
An API is shared by many clients. To protect itself it **rate-limits**: here, a **token bucket**
that holds up to 20 tokens (the burst) and refills at 50 per second. Each request takes one token;
an empty bucket returns **429 Too Many Requests** with a `Retry-After` header saying how long to
wait. In a quick check, 200 back-to-back requests got 31 × 200 and 169 × 429. A well-behaved
client waits `Retry-After` seconds and retries (Phase 2).

Servers also just fail sometimes: deploys, timeouts, overloaded databases. That's the random
**HTTP 500** (2% by default). Both kinds are *transient*: retrying later usually works. A 400
(bad request) is *permanent*: retrying the same request will never work, so don't.

> **Q: How should a client handle 429 vs 500 vs 400?**
> 429: wait `Retry-After`, then retry. 500/503/timeouts: retry with exponential backoff plus
> jitter, up to a limit, then fail loudly. 400/401/404: don't retry; it's a bug or a config
> problem, so fail right away.

### The chaos knobs (env var defaults, change live via `POST /admin/config`)
| Knob | What it does | Used for |
|---|---|---|
| `FAIL_RATE` | chance of HTTP 500 per request | retry logic (Phase 2) |
| `RATE_LIMIT_RPS` / `_BURST` | token-bucket limit, 429 + `Retry-After` | backoff (Phase 2) |
| `LATENCY_MS` | artificial delay per request | concurrency benchmark (Phase 2) |
| `SCHEMA_VERSION=2` | `updated_at` → `2025-07-15T14:30:00Z`, `customer_phone` → `phone_number`, `is_scam` 0/1 → true/false | schema-drift incident (Phase 8) |
| `OUTAGE` | every request fails | silent-failure incident (Phase 8) |
| `RETURN_EMPTY_ON_ERROR` | failures become **200 OK with no data** | silent-failure incident (Phase 8) |

`RETURN_EMPTY_ON_ERROR` is the nastiest one: the HTTP layer says everything is fine. Only a
**data** check notices (row count is zero, freshness is going stale). That's why "did the job
succeed?" is not the same question as "is the data right?" (Phase 7).

The v2 drift is **unannounced**: same URL, same 200, no version field. That's how the real
incident happened. Detecting it is the pipeline's job (Phase 4's schema contract). Only
`updated_at` drifts, not `created_at`: a partial change like that is realistic, and a test that only
checked one field would miss it.

### One concurrency detail (preview of Phase 2)
The `/customers` handler is `async`. Artificial latency uses `await asyncio.sleep(...)`, which hands
control back to the event loop so other requests are served meanwhile. The SQLite query blocks,
so it runs off the event loop, on **one dedicated DB thread** (`run_in_executor`). Why only one
thread is a Phase 2 finding: in this container, SQLite slowed down badly with more threads.
Calling `time.sleep()` or a blocking DB call directly inside an `async def` would freeze **every**
request on the server until it finished. The token bucket needs no lock: it runs on the single
event-loop thread, and there is no `await` between "check tokens" and "take a token", so no other
request can sneak in between.

### Simplifications noted
- The rate limit is global, not per client or API key. Real APIs usually limit per key.
- `/admin/*` has no authentication. It's a local test tool.
- The dataset is frozen at generation time; after the 14 future days run out, no new records
  arrive. `make clean && make up` regenerates around the new "now".

---

## Phase 2: extraction + concurrency

Code: `pipeline/extract.py` (the real client), `scripts/benchmark_concurrency.py`,
`mock_crm/sqlite_contention.py`. Tests: `tests/test_extract.py`. Results: `docs/benchmarks.md`.

### How the extractor works
1. Split the requested range into **windows** (default 1 hour) that don't overlap:
   `[10:00, 11:00)`, `[11:00, 12:00)`, ...
2. Inside a window, follow the cursor **page by page**. That part can't be parallel: you
   only learn page 2's cursor from page 1's response.
3. Run several windows **at the same time**, at most `concurrency` (an `asyncio.Semaphore`).
   This is the general trick for speeding up cursor-paginated APIs: split the key space, then
   parallelise across the pieces.
4. `asyncio.gather` waits for all windows and **raises if any one fails**. Nothing is
   swallowed: the Airflow task goes red and retries. (Phase 8's silent-failure incident is what
   happens when someone wraps this in `try/except: log` instead.)

> **Q: The API uses cursor pagination. How do you fetch faster?**
> You can't parallelise one cursor chain, so partition the query (by time window or ID range),
> page through each partition sequentially, and run partitions concurrently with a cap.

### Retries (tenacity)
| Response | What we do | Why |
|---|---|---|
| 429 | wait exactly `Retry-After` seconds, retry | the server told us when to come back |
| 5xx, timeout, dropped connection | exponential backoff with jitter (~0.5, 1, 2, 4 s ... capped at 30 s), up to 6 attempts | transient; jitter stops all clients retrying in sync |
| other 4xx | raise immediately | retrying a bad request just fails again |
| still failing after the last attempt | **raise the real error** (`reraise=True`) | fail loudly; Airflow will retry the task later |

Tested with 30% random 500s: all 4,000 test records arrive, each exactly once, and the number of
retries equals the number of 500s. A fake `sleep` lets the tests check the waits (e.g. exactly 7 s
for `Retry-After: 7`) without actually waiting.

> **Q: How do you make an API extractor reliable?**
> Retry only what's transient (429/5xx/timeouts), back off exponentially with jitter, honour
> `Retry-After`, cap the attempts, then fail loudly. Make the downstream load idempotent so a
> retried or re-run extraction can't create duplicates.

### Threading vs asyncio vs multiprocessing (plain English)
- **Threads**: several workers in one process, scheduled by the **operating system**.
  The OS can pause a thread at *any* moment and switch to another: that's **preemptive**
  scheduling.
- **asyncio**: one thread running an **event loop**. A coroutine runs until it hits `await`
  (e.g. waiting for a network reply), then voluntarily hands control back so the loop can run
  another one. That's **cooperative** scheduling: nobody gets interrupted, they take turns.
- **Processes**: separate Python interpreters, each with its own memory and its own GIL. They
  really do run in parallel on multiple cores, but start-up and passing data between them
  (pickling) cost something.

**The GIL** (Global Interpreter Lock): in standard CPython only one thread at a time can execute
Python bytecode. Threads still help with I/O, because a thread waiting on the network *releases*
the GIL. They don't help with pure-Python computation. C code that releases the GIL (hashlib on
large buffers, NumPy, most of zlib) can run in parallel on threads. (Python 3.13+ has an optional
"free-threaded" build without the GIL; it's still opt-in.)

**What our benchmark actually showed** (`docs/benchmarks.md`):
- I/O with 100 ms latency per request: sequential **8.2 s**, threads **1.4 s**, asyncio
  **1.4–1.5 s**. Both ~6x faster, roughly equal: both overlap the waiting.
- With no latency, every approach took ~1.2–1.5 s. The server's single DB thread is the
  bottleneck, so client-side concurrency had nothing left to overlap (Amdahl's law).
- Pure-Python CPU work: 1 thread 9.5 s, 4 threads 9.2 s (**no gain, the GIL**), 4 processes
  4.0 s (**2.3x**; not 4x because of start-up and pickling costs).
- hashlib on 4 MB buffers: 4 threads **3.9x** faster (that C code releases the GIL), 4 processes
  only **1.1x** (copying 128 MB to the workers ate the gain).
- A surprise we didn't plan, **inside this Docker container**: SQLite queried from 8 threads in
  one process got ~18x slower than from 1 thread, while processes scaled. The drop shrinks to
  ~2.4x when each query returns 1 row instead of 501. So it's mostly the GIL being handed back
  and forth on every row (`sqlite3` releases it per row step): the "convoy effect". Fix: the mock
  API sends all DB reads through one thread. Lesson: **measure; don't assume threads help.**

### Why one blocking call freezes the event loop
The event loop can only switch at an `await`. `requests.get()` or `time.sleep()` inside a
coroutine never awaits; it just sits on the only thread until it's done. Every other coroutine,
and every other request on an async server, waits too. Our "asyncio + blocking call" variant used
`gather` and a semaphore, so it *looks* concurrent, but it ran in **8.1 s, the same as sequential
(8.2 s)**. Fixes: use an async library (`httpx.AsyncClient`, `asyncio.sleep`), or push blocking
work to a thread with `run_in_executor` / `asyncio.to_thread`. That's exactly what the mock
API does for SQLite.

### Race conditions
A race condition is when the result depends on the timing of two workers touching shared state.
Classic: two threads both run `count += 1`, which is really read, add, write. They both read 5
and both write 6, so one increment is lost. With threads, preemption can happen *between* those
steps, so you need a `Lock`. With asyncio, a switch can only happen at an `await`, so code with no
`await` in the middle is safe. That's why the extractor's shared `stats` counters and the mock
API's token bucket need no locks. But a check-then-act split by an `await` (`if x: await ...;
x -= 1`) can still race in asyncio.

### Why FastAPI is async
A web server spends most of its time waiting: on databases, other APIs, the client's network.
With `async def` handlers, one process can keep thousands of requests in flight on one event
loop instead of needing a thread per request. FastAPI runs plain `def` handlers in a threadpool
so they don't block the loop. The trap is writing `async def` and then calling something
blocking inside it.

### When to use which
| Work | Use | Why |
|---|---|---|
| Many network calls / waiting | **asyncio** (or threads) | overlap the waiting; asyncio scales to thousands of connections cheaply |
| Blocking library with no async version | **threads** | lets you overlap I/O without rewriting the library |
| Heavy pure-Python computation | **processes** | bypasses the GIL; only worth it if the work outweighs start-up and data transfer |
| Computation in C that releases the GIL | **threads** | parallel without the copy cost |

### 30-second spoken answer (memorise)
> "Threads are scheduled preemptively by the OS; asyncio is one thread where coroutines take
> turns cooperatively at each `await`; processes are separate interpreters. In CPython the GIL
> lets only one thread run Python code at a time, so threads and asyncio help with **waiting**,
> not computing. In my pipeline's benchmark, fetching from an API with 100 ms latency went from
> 8.2 seconds sequential to about 1.4 with either threads or asyncio. Pure-Python CPU work got no
> gain from 4 threads, but 2.3x from 4 processes. And one blocking call inside async code made it
> exactly as slow as sequential. So: asyncio for lots of I/O, processes for CPU, never block the
> event loop, and measure. In my Docker setup, SQLite reads actually got slower with more
> threads, because of GIL hand-offs on every row."

---

## Phase 3: the raw landing zone (S3)

Code: `pipeline/storage.py` (object-store interface), `pipeline/land.py` (partitions + manifest),
`pipeline/cli.py`. Tests: `tests/test_land.py`. Try it: `make land HOUR=2026-12-01T00:00Z HOURS=24`,
then `make show HOUR=2026-12-01T12:00Z`, or browse
http://localhost:8888/buckets/raw/crm/customers/.

### Why land raw data first
Before validating or loading anything, save **exactly what the API sent** to cheap storage.
- **Replay / reprocessing.** If a bug in validation or loading corrupts the warehouse, fix the
  code and re-run from S3. You don't have to ask the API again, which may not be possible: the
  API only shows the *current* version of each record, so yesterday's versions are gone. This is
  exactly how the schema-drift incident gets fixed in Phase 8.
- **Debugging.** "What did the source actually send at 14:00?" has a precise answer.
- **Decoupling.** Extraction (talking to a flaky external API) and loading (talking to the
  warehouse) can fail and retry independently.
- **Audit.** For fraud data especially, you want a record of what was received and when.

> **Q: Why not load straight from the API into the warehouse?**
> Then the raw data only exists in its transformed form. Any bug downstream is unrecoverable,
> and you can't reprocess without hitting the source again. A raw zone gives you replay,
> debugging and an audit trail for almost no cost.

### Why partition, and by what
Data is stored under `dt=YYYY-MM-DD/hour=HH/` folders (Hive-style `key=value` names that Spark,
Athena, Snowflake external tables etc. understand). Benefits:
- **Pruning:** a job that needs one hour reads one folder, not the whole bucket.
- **Idempotent re-runs:** each run owns exactly one partition, so re-running it just replaces
  that partition.
- **Lifecycle rules:** "move partitions older than 90 days to Glacier" is easy when age is in the
  path.

**Decision: partition by the run's logical hour (the batch), not by each record's own
`updated_at`.** Partition `hour=14` means "what the 14:00 run received". If we partitioned by
event time, a late-arriving record for 09:00 would have to be written into an old partition that
an earlier run already "owns", and re-running one hour would touch many partitions. Batch
partitioning keeps one run ↔ one partition. The manifest still records each batch's
min/max `updated_at`.

### Making S3 writes all-or-nothing: the manifest
S3 has no transactions and no rename. If a run dies halfway, half its files are there. Our fix:
1. Write part files under **new names** that include the run ID
   (`part-20261201T1200Z-4bb4e922-00000.jsonl.gz`), so nothing the current batch uses is overwritten.
2. Write `_manifest.json`. A single PUT is atomic, so **this is the commit**: from this moment, the
   partition's contents are exactly the files it lists.
3. Delete anything in the folder that the manifest doesn't list.

Readers (validation, reprocessing) open the manifest and read **only** the files it lists,
checking each file's SHA-256 and record count. So:
- A crash before step 2: readers still see the previous complete batch. A test simulates exactly
  this crash.
- A crash after step 2: the new batch is live; the next run cleans up leftover files.
- Re-running an hour: new manifest, old files deleted. Checked against the real local S3: the
  12:00 partition went from `part-…168adcd4…` to `part-…4bb4e922…`, still 2,559 records, all
  unique, still two objects in the folder.

This "manifest as commit marker" idea is the core of table formats like Delta Lake and Apache
Iceberg, just much simpler.

> **Q: How do you make writes to S3 idempotent?**
> Write to a deterministic location (the partition for that run's logical time), so a re-run
> replaces it instead of adding to it. Make the swap atomic with a manifest or marker file that
> readers trust, then clean up files the manifest doesn't reference.

### What goes in the manifest
Run ID, logical hour, the extraction window, record count, min/max `updated_at` (normalised to
UTC), how many records look like schema v1 / v2 / unknown, how many had an unparseable
`updated_at`, each file's size and checksum, and the extractor's stats (requests, retries, status
codes). Landing **never rejects data**. A drifted record is counted and stored; deciding what's
valid is Phase 4's job. An empty batch still gets a manifest with `record_count: 0`, because
"the run happened and the API returned nothing" is very different from "the run never happened".
That difference matters for the silent-failure incident.

### File format and size: measured
One real day (2026-12-01, 24 hourly runs) through the full API → S3 path:
- 46,588 records: **16.5 MB** as JSON Lines, **1.54 MB** gzipped (**10.7x** smaller, ~33 bytes per
  record).
- 1,103 to 2,762 records per hour (the daily traffic pattern), one part file per hour.
- 2 of the 24 runs hit a random 500 and retried successfully.

Why **JSON Lines** (one record per line): it's append-friendly, streams line by line, and
warehouses (Snowflake `COPY INTO`, BigQuery, Spark) load it directly. **gzip** because raw JSON
repeats every field name on every line, so it compresses ~10x. Why **50,000 records per part**:
thousands of tiny files are slow to list and process (the "small files problem"), while one
giant file can't be read in parallel. In real lakes you'd aim for files of roughly 100 MB to 1 GB.
At this scale even the backlog run is only a handful of parts.

### What this would cost on real S3
Using AWS list prices for S3 Standard in us-east-1 (roughly $0.023 per GB-month of storage,
$0.005 per 1,000 PUT/LIST requests, $0.0004 per 1,000 GETs; check the AWS pricing page for
current numbers) and our measured sizes:
- **Storage:** 1.54 MB/day ≈ 46 MB/month. Keeping a full year ≈ 0.55 GB ≈ **$0.01/month**.
- **Requests:** each hourly run makes about 4 calls (part PUT, manifest PUT, LIST, HEAD for the
  bucket): 720 runs/month ≈ 2,900 requests ≈ **$0.015/month**.
- Scale it 1,000x (2M records/hour) and it's still roughly $10–20/month for storage plus requests.
  At that scale the real costs are the warehouse's compute, and data transfer if the warehouse
  runs in a different region from the bucket (same region is free).

> **Q: What does it cost to keep raw data in S3?**
> Very little: compressed JSON is tens of bytes per record and storage is about $23 per TB per
> month, falling with lifecycle rules (Infrequent Access, then Glacier). The things to watch are
> request counts from many tiny files and cross-region transfer, not storage.

### Simplifications noted
- Run IDs are random per attempt. In Airflow (Phase 6) they'll include the DAG run so a file can
  be traced back to the run that wrote it.
- No S3 lifecycle rules or encryption settings locally. On AWS you'd turn on default encryption
  (SSE-S3 or KMS), block public access, and add a lifecycle policy.
- `make land` extracts exactly `[hour, hour+1h)`. Phase 4 switches to watermark + lookback.

---

## Phase 4: validation + incremental load (the heart of it)

Code: `pipeline/contract.py`, `pipeline/warehouse.py`, `pipeline/incremental.py`,
`sql/warehouse/001_schema.sql`, `sql/warehouse/merge_customer_interactions.sql`.
Tests: `tests/test_contract.py`, `tests/test_load.py` (real Postgres).
Try it: `make load HOUR=2026-12-01T00:00Z HOURS=6`, then `make state`, then `make psql`.

### The flow of one run
```
watermark W (ops.pipeline_state)
  │  ask the API for [W - 15 min, end of this hour)
  ▼
land raw batch in S3 (Phase 3)
  │  read it BACK from S3: the raw copy is what we validate, so we can redo it later
  ▼
schema contract ── rejects ──► s3://raw/quarantine/crm/customers/dt=…/hour=…/  (+ reason)
  │  too many rejects (> 5%)? → fail the run loudly, load nothing
  ▼
BEGIN
  TRUNCATE + COPY  → staging.customer_interactions
  MERGE staging    → core.customer_interactions   (on record_id)
COMMIT
  │  only now:
  ▼
watermark := GREATEST(W, newest updated_at actually loaded)
```
Every run also writes a row to `ops.load_runs`: counts, watermark before/after, status, error.
That's the run log Phase 7's monitoring reads.

### The schema contract
A contract is the written-down agreement of what the source sends. Ours is a pydantic model
(`CustomerInteraction`), deliberately strict:
- **Unknown fields are rejected** (`extra="forbid"`). A renamed column (`customer_phone` →
  `phone_number`) shows up as "missing field + unexpected field", not as a silently
  null phone number.
- **Strict types.** `is_scam` must be the integer 0 or 1. Not `true` (Python treats `True == 1`,
  so this needs an explicit check), not `"1"`.
- **Timestamps must be in the v1 format** `YYYY-MM-DD HH:MM:SS`. They're converted to
  timezone-aware UTC before loading, and the warehouse column is `TIMESTAMPTZ`, so there is
  never any doubt which zone a time is in.
- **Business rules:** IDs match their patterns, counts can't be negative, `channel` is one of
  four values, `updated_at` can't be before `created_at`.

Rejected rows go to the **quarantine** prefix *with the reason* and the original record, e.g.
`updated_at: timestamp '2025-07-15T16:00:00Z' is not in format YYYY-MM-DD HH:MM:SS;
customer_phone: Field required; phone_number: Extra inputs are not permitted`.
Quarantine is written even when the run then fails, so the evidence is there when someone
investigates.

**Why fail the whole run above 5% instead of loading the good rows?** A few bad rows are noise.
Loading the rest is fine, and they're kept for review. A *lot* of bad rows means something
changed, and loading the 40% that happen to pass would give business teams numbers that look
fine but are quietly wrong. A red run with a clear message is better.

**Decision: pydantic, not pandera.** pydantic is already installed (FastAPI depends on it), it
gives a readable reason per row, and it fits record-by-record JSON. pandera validates whole
DataFrames and would add pandas to the load path for no benefit here.

**Phase 4 only accepts schema v1, on purpose.** When v2 appears (Phase 8), the contract rejects
it and the run fails. The fix is then an explicit *adapter* that maps v2 onto the contract,
followed by reprocessing from S3. Making the contract quietly accept anything ISO-shaped would
have hidden the real incident instead of catching it.

> **Q: How do you stop bad source data reaching the warehouse?**
> A schema contract checked before loading: strict types, required fields, no unknown fields,
> business rules. Failing rows go to quarantine with the reason; if the failure rate passes a
> threshold, the run fails loudly instead of loading a partial batch. The raw copy in S3 lets you
> reprocess once the cause is fixed.

### Watermark
The watermark is the pipeline's bookmark: "everything with `updated_at` up to here is safely in
the warehouse". It lives in `ops.pipeline_state`, one row per source. Each run asks the API for
records changed since `watermark - lookback`.

Three rules, each tested:
1. **Advance only after the MERGE has committed.** It's a separate step after the load
   transaction. `test_failed_merge_does_not_advance_watermark` makes the MERGE crash: the
   watermark stays put, the staging rows roll back, and the run log says `failed`.
2. **Advance to the newest `updated_at` actually loaded, never to "the end of the window".** If
   the API returns nothing (an outage disguised as `200 OK []`), nothing was loaded, so the
   watermark doesn't move. `test_empty_batch_leaves_watermark_alone` checks exactly the
   silent-failure scenario. Deliberately breaking this rule (advance to window end) is caught by
   that test.
3. **Never move backwards** (`GREATEST(old, new)`), so reprocessing an old hour can't rewind it.

**What if the watermark moves on a failed run?** Say the 14:00 run's extraction quietly gets
nothing, but the code sets the watermark to 15:00 anyway. The 15:00 run then asks for "changed
since 15:00 − 15 min". Everything updated between 14:00 and 14:45 is never requested again:
**lost forever, with every task green.** That's incident #1. The safe direction is the opposite:
if the watermark is *behind* (a crash between COMMIT and advancing it), the next run re-reads
some rows and MERGE ignores the ones it already has. **A watermark that's behind costs a little
work. A watermark that's ahead loses data.**

Because each run starts from the watermark rather than from "its own hour", a run after an
outage automatically catches up everything it missed.

**Re-running an hour that's already loaded** (a retry, Airflow's "clear task") re-fetches the
**same window** recorded in that hour's committed manifest. It does *not* recompute the window
from today's watermark. A bug found in review: recomputing it gave the re-run an empty window,
and landing that batch then replaced (deleted) the hour's real raw data. The test now checks the
partition holds the same window and the same records before and after a re-run.

### Lookback window: catching late arrivals
In real databases a row stamped `updated_at = 10:58` might only become **visible** at 11:04: a
long transaction, a replica lagging behind, clock skew between app servers. If the 11:00 run
already moved the watermark to 10:59:30, the next run asks for "since 10:59:30" and never sees
the 10:58 row.

So each run re-reads the last **15 minutes** before the watermark. To prove this matters, the mock
CRM now makes ~1% of versions commit 1–10 minutes after their timestamp.
`test_without_lookback_late_arrivals_are_lost_forever` runs 24 hours with no lookback: records go
missing, and **every missing record is one of those late arrivals**. With the 15-minute lookback
the result exactly matches a full rebuild.

The cost of the lookback is re-reading rows we already have: over 48 real hourly runs, **24,928
of 126,355 rows read (~20%)** were already loaded. That's why the MERGE must be idempotent.

> **Q: Why re-read data you already loaded?**
> Records can become visible after later-stamped ones (long transactions, replication lag,
> clock skew). A lookback window re-reads the last few minutes so they aren't skipped. It's safe
> because the load is an upsert keyed on the record ID: re-reading a row you already have changes
> nothing.

### MERGE (upsert) and idempotency
**Idempotent** = running it twice gives the same result as running it once. The MERGE
(`sql/warehouse/merge_customer_interactions.sql`) is built so that's true:
1. **Dedupe the batch first:** if a `record_id` appears twice, keep the newest. Without that:
   for a record already in the target, two source rows matching one target row is an error
   (Postgres always; Snowflake by default, `ERROR_ON_NONDETERMINISTIC_MERGE`). For a **new**
   record it's worse: Postgres at least fails on the primary key, but Snowflake doesn't enforce
   primary keys, so it would quietly **insert both rows**, and your "unique" table has
   duplicates.
2. **`WHEN NOT MATCHED` → INSERT** new records.
3. **`WHEN MATCHED AND s.updated_at > t.updated_at` → UPDATE.** Only overwrite with something
   *newer*. Re-running a batch changes nothing (`test_same_batch_twice_is_a_no_op`), and
   replaying an old partition can't roll a record back
   (`test_older_version_never_overwrites_newer`). Removing that guard makes 4 tests fail.

**Why a staging table?** Bulk-load with `COPY` (far faster than row-by-row inserts), inspect it
when something goes wrong, and make the MERGE one set-based statement. Staging + MERGE run in
**one transaction**: the target never sees half a batch.

Real numbers over 48 hourly runs (`docs/benchmarks.md`): **95,237 inserted, 6,190 updated**
(records that changed after first load: customer reports, label corrections), **24,928
unchanged** (lookback overlap).

> **Q: How do you make a load idempotent?**
> Write to a deterministic place and upsert on a stable key. Here: MERGE on `record_id`, dedupe
> within the batch, and only update when the incoming version is newer. Re-running any hour, or
> replaying old data, leaves the table unchanged.

### Full reload, for comparison
`make full-reload SINCE=… UNTIL=…` throws the target away and rebuilds it from the API in one
transaction (streamed a day at a time into staging, then swapped). Measured on the real stack:

| | rows | seconds |
|---|---:|---:|
| one hourly incremental run (median) | ~2,600 read | **0.27** |
| full reload of the same 48 hours | 95,222 | 4.8 |
| full reload of the whole 30-day history | 1,363,226 | **76.8** |

Honest reading: for the *same* 48 hours, one full reload (4.8 s) is quicker than 48 separate
incremental runs added up (13.1 s), because it makes fewer round trips. That isn't the
comparison that matters, though. **Every hour**, incremental costs ~0.3 s and stays flat, while
a full reload would cost ~77 s today and grow every hour as history grows. It also hammers the
source API (1.36M rows per run vs ~2,600). Full reloads are still useful: they're simple and
obviously correct, so they're handy for small tables, for recovery, and as a check on
incremental logic. The tests use one as the reference answer, and the 48-hour comparison matched
except for 15 records explained in `docs/benchmarks.md` (a newer version stamped after the
cut-off).

> **Q: Incremental or full reload?**
> Full reload when the table is small or there's no reliable change timestamp: simple and
> self-healing. Incremental when the data is large or the source is rate-limited: cost
> proportional to change, not size, but it needs a watermark, a lookback and an idempotent
> upsert to be correct.

### Postgres vs Snowflake: what would change
| Here (Postgres 16) | Snowflake |
|---|---|
| `PRIMARY KEY (record_id)` is enforced | PK constraints are **not enforced**. The MERGE's dedupe is the only thing keeping `record_id` unique, so it isn't optional |
| `ROW_NUMBER()` in a subquery to dedupe | same, or shorter: `QUALIFY ROW_NUMBER() OVER (...) = 1` |
| MERGE row counts computed just before (PG16 can't return them) | MERGE returns "rows inserted / rows updated" itself (so does PG17 with `RETURNING merge_action()`) |
| `COPY ... FROM STDIN` from the Python process | `COPY INTO staging FROM @stage/...` reading the S3 files directly, often straight from the raw zone |
| `TIMESTAMPTZ`, `now()` | `TIMESTAMP_TZ` (or `TIMESTAMP_NTZ` stored as UTC), `CURRENT_TIMESTAMP()` |
| `TRUNCATE` + reinsert in a transaction for full reload | `INSERT OVERWRITE INTO ... SELECT ...` |
| DDL is transactional | DDL auto-commits, so keep schema changes out of load transactions |

Both knobs are configurable by env var: `LOOKBACK_MINUTES` (default 15) and
`MAX_QUARANTINE_RATE` (default 0.05).

### Simplifications noted
- The staging table is wiped at the start of each run, which assumes one run at a time. Phase 6
  enforces that with `max_active_runs=1`. With parallel runs you'd use a per-run staging table.
- A batch is validated in memory. Fine for hourly batches of a few thousand rows; the full reload
  streams a day at a time (peak ~270 MB for 1.36M rows).
- If the source genuinely goes quiet, the watermark stops moving even though nothing is wrong.
  That's the trade-off for rule 2, and the freshness alert (Phase 7) will notice. Real systems
  sometimes ask the source for its own high-water mark to tell "quiet" from "broken".
- `make load` with today's clock on hours that are days old shows "updated 0": the API only shows
  current versions, so old hours run late already see each record's final version. The benchmark
  drives the mock's clock so every run sees the API as it was 5 minutes after its hour.

---

## Phase 5: the star schema

Code: `sql/star/*.sql` (run in order), `pipeline/star.py` (runner + swap), business queries in
`sql/examples/`, flat equivalents in `sql/benchmark/raw/`. Tests: `tests/test_star.py`.
Try it: `make star`, then `make psql` and paste a query from `sql/examples/`.

### What a star schema is
- A **fact table** holds events, one row per thing that happened, with numbers you add up
  (measures) and keys pointing at dimensions.
- **Dimension tables** hold descriptions: who, what, where, when.
- Drawn out, the fact sits in the middle with dimensions around it, hence "star".

```
              dim_date      dim_time
                  \            /
dim_customer ── fact_customer_interaction ── dim_channel
 (SCD type 2)     /            \
            dim_agent        dim_region
```
Business teams ask questions like "scam rate (measure) by channel (dimension) per week
(dimension)". In a star that's always the same shape: scan the fact, join the dimensions you
need, group by their columns.

### Decisions
**Grain = one row per interaction (`record_id`), its current version.** Decide the grain first;
everything else follows from it. `record_id` stays in the fact as a *degenerate dimension* (an
ID with no table of its own), handy for drilling back to the source.

**Measures:** `message_length`, `num_links`, `account_age_days`, and the flags
`contains_payment_request`, `reported_by_customer`, `is_scam`, stored as 0/1 integers so
`SUM(is_scam)` counts scams and `AVG(is_scam)` is the scam rate.

**Surrogate keys.** Facts point at dimensions with integer keys, not the source's text IDs:
smaller rows, faster joins, and they make SCD2 possible (one customer, several versions, each
with its own key). Keys are a **hash of the natural key** (`ops.hash_key('customer|cus_…|2')`), so
rebuilding gives the *same* keys every time (`test_rebuild_keeps_surrogate_keys_stable`).
Numbering rows 1, 2, 3 would reshuffle whenever a new customer appeared. Exceptions:
`date_key` is a readable "smart key" (`20261203`), and the 4 channels get fixed keys 1–4.

**Unknown member (-1).** Every dimension has a row with key -1. A fact whose lookup fails gets -1
instead of being dropped, and a test asserts that never happens with good data. Dropping it
would make totals silently disagree between reports.

**Attributes the source doesn't have.** `dim_channel.is_real_time`, `dim_time.day_part`,
`dim_date.week_start` / `is_weekend`. Defined once, every team uses the same definition of
"weekend" or "evening".

### Slowly changing dimensions (SCD)
What do you do when a dimension attribute changes, e.g. a customer's phone number?
| Type | What it does | When |
|---|---|---|
| 0 | never change it | values that can't change (date of birth) |
| **1** | overwrite: only the latest value exists | corrections; history doesn't matter |
| **2** | add a new row with `valid_from` / `valid_to`; facts point at the version valid then | history matters |
| 3 | keep "current" and "previous" columns | rarely; only one step of history |

**Decision: type 2 on `customer_phone`, type 1 on `account_created_date`.** For fraud, the phone
history is the point: "which number was on the account when the scam happened?", and **a contact
soon after a phone change is a classic account-takeover sign**. To make this real, the mock CRM
now changes the phone number of ~3% of customers partway through the timeline (and, in the
synthetic ground truth, scams are more likely in the week after a change). The account creation
date has only one true value, so type 1.

How the type-2 rows are built (`sql/star/06_dim_customer.sql`): the CRM only reveals phone numbers
on interactions, so the history is derived from them with **gaps and islands**. Sort each
customer's interactions by time, mark where the phone differs from the previous one, and a
running sum of those marks numbers the versions. Each version gets `valid_from` (first seen),
`valid_to` (next version's start, or infinity) and `is_current`. The fact joins on the range:
`created_at >= valid_from AND created_at < valid_to`. A test changes that join to "current version
only" and the SCD2 test fails, as it should. Limitation: `valid_from` is when we *first saw* the
new number, not when it actually changed; a real CRM's customer table would give the true time.

> **Q: SCD type 1 vs type 2?**
> Type 1 overwrites, so you only know the current value. Simple, but old reports change when you
> rerun them. Type 2 adds a new row per change with a validity range, and facts point at the
> version valid at the time, so history is preserved and reports are reproducible. Use type 2
> when the attribute's history matters to the analysis, like a customer's phone number in fraud
> work.

### dbt or plain SQL? Plain SQL (decision)
dbt would give: `ref()` to work out build order automatically, built-in tests (unique, not null,
relationships), generated docs and lineage, incremental models, and separate dev/prod targets.
For **seven tables with an obvious order**, numbered SQL files plus a ~30-line runner do the job,
with nothing extra to install or learn, and the SQL is exactly what runs. The tests dbt would give
us (unique keys, no orphan facts, valid SCD ranges) are pytest tests here.

I'd switch to dbt when there are many models and several people editing them, when build order
stops being obvious, or when we want incremental models and generated documentation. The SQL would
move over almost unchanged (`star_next.dim_date` becomes `{{ ref('dim_date') }}`).

> **Q: Why use (or not use) dbt?**
> dbt adds dependency ordering, tests, docs and incremental builds on top of SQL. It's worth it
> once a project has many models and contributors. For a handful of tables, plain SQL files keep it
> simpler. The modelling, not the tool, is the hard part.

### Rebuild strategy: full rebuild + atomic swap
Every run rebuilds all dimensions and the fact into a scratch schema `star_next`, then in one tiny
transaction drops `star` and renames `star_next` to `star`. Readers see either the complete old
model or the complete new one, never a half-built one. A test breaks the fact SQL and checks the
old `star` is still there. (Snowflake has a command made for this: `ALTER TABLE … SWAP WITH`.)
- **Cost: 15–20 s for 1.36M facts** across our runs. That's fine for an hourly job, and always
  consistent (no incremental state to drift).
- At 100x the data you'd make the fact **incremental**: only insert/update facts for records the
  MERGE touched, using `_last_loaded_at`. Dimensions usually stay cheap enough to rebuild.

### Business queries (`sql/examples/`)
1. Weekly scam rate by channel (fraud team trend).
2. Top risky regions over the last 7 days, minimum 1,000 contacts (risk team).
3. Agents who handled the most scam contacts in the last 7 days (support ops).
4. Scam rate by time of day × real-time vs async channels.
5. Scam rate soon after a phone change: **9.15% within 7 days of a change vs 3.73% with no change
   seen**. That's the account-takeover pattern planted in the synthetic data, visible only because
   `dim_customer` keeps history.

### Flat table vs star schema: measured (`docs/benchmarks.md`)
| question | flat (ms) | star (ms) |
|---|---:|---:|
| weekly scam rate by channel | 1,102 | 237 |
| top risky regions | 480 | 99 |
| agents with most scam contacts | 430 | 105 |
| by day part × channel type | 688 | 198 |
| scams after phone change | 2,851 | 727 |

Both sides return identical answers (checked every run). The star was 3.5–4.8x faster here, and
`EXPLAIN ANALYZE` says why, honestly:
- **Narrower rows:** 205 MB fact vs 314 MB flat. Integer keys instead of repeated text.
- **Real columns beat per-row expressions:** grouping by `date_trunc('week', created_at)` gave the
  planner no statistics, so it chose a single-threaded sort that spilled to disk. Grouping by
  `dim_date.week_start` got a parallel in-memory hash aggregate.
- **Work done once:** the phone history is computed in the build instead of in every query.
- **Measuring gotcha:** before `VACUUM ANALYZE`, the flat weekly query happened to get a fast plan
  (215 ms); after it, a slow one (1.1 s). The benchmark now vacuums first so runs are comparable.
  Lesson: check the plan before believing a timing.

**Where the gap would shrink:** in Snowflake (columnar, vectorised), a flat wide table only reads
the columns a query needs, so it's often nearly as fast. That's why some teams use "one big table"
models there. The lasting reasons for a star are modelling ones: shared definitions, extra
attributes, and history.

> **Q: Star schema vs one big flat table vs normalised (3NF)?**
> 3NF is for applications writing data: no duplication, many small tables, lots of joins to read.
> A star is for analytics: one fact per business process plus a few wide dimensions. Easy for BI
> tools, consistent definitions, SCD history. One big table is fastest to query in columnar
> warehouses but duplicates attributes and makes history and consistency harder. In my project the
> star was 3.5–4.8x faster in Postgres, mostly from narrower rows and precomputed attributes.

### Simplifications noted
- The star is rebuilt in full every run (fine at 1.36M rows; incremental at larger scale).
- Dates and hours are UTC. A real business might want local time per region, which would be an
  extra attribute on the fact or a region-timezone mapping.
- `dim_agent` has only first/last seen; a real one would carry team, site and hire date from an HR
  system.
- The fact keeps only each interaction's current version. Questions like "how often are labels
  corrected?" would need a separate history fact (or SCD2 on the fact).

## Phase 6: the Airflow DAG

**What I built:** `dags/crm_customers_hourly.py`, one DAG that runs every hour:

```
extract -> land_raw -> validate -> load_staging -> merge -> advance_watermark
        -> build_star_schema -> data_quality_checks
```

Each task is ~5 lines that call a function in `pipeline/tasks.py`. That module has no Airflow
imports, so it's tested with plain pytest, and `run_hour` (the CLI) calls the same functions in
the same order. Airflow decides **when** and **how many times**; my code decides **what**.

### What a DAG is
A DAG (directed acyclic graph) is a list of tasks plus "this runs after that" arrows, with no
loops. Airflow's scheduler creates a **DAG run** for every schedule slot (here: every hour) and
runs each task as its own process. If a task fails it retries just that task, not the whole run.

### Logical date vs wall clock (the key idea)
Every run owns a **data interval**: the run for 10:00 owns `[10:00, 11:00)`. It's scheduled at
11:00 (when that hour is over), but if it's retried at 15:00, or backfilled next week, it still
loads 10:00. The tasks read `data_interval_start` and never call `now()` to decide what to load.
That's what makes reruns safe: same hour in, same result out.

Two gotchas I hit:
- **Airflow 3's plain cron schedule gives runs no interval** (start = end). For an hourly batch you
  need `CronDataIntervalTimetable`, which I set explicitly.
- **A manually triggered run picks the last complete interval before it.** `airflow dags test ...
  02:00` loaded the 01:00 hour. So "rerun 10:00" means *clear* the scheduled 10:00 run
  (`make rerun-hour`), not trigger a new one.
- Run IDs are named after when they were due: `scheduled__...T07:00` is the run for the 06:00 hour.
- `airflow dags test` for a date before the DAG's `start_date` creates a run with **zero tasks**
  and reports success. Another green-but-did-nothing trap.

### Catchup and backfills
- **catchup=True:** if Airflow was down, or the start date is in the past, it creates a run for
  every missed hour, oldest first. On first start mine created 5 runs (02:00–06:00) and ran them in
  order, ~30 s each.
- **Backfill** (`make backfill FROM=... TO=...`, i.e. `airflow backfill create`) re-runs a range on
  purpose, e.g. after fixing a bug. **Clear** re-runs runs that already exist.
  Two things I learned by running it: backfill runs sit in `queued` while the DAG is paused, and a
  backfill has its own `--max-active-runs` (default 10), so my target passes 1. I haven't verified
  whether Airflow stops a backfill run from overlapping the scheduled hourly run. If they overlap,
  the worst case is loud, not wrong: the staging ownership check fails the older run's `merge`,
  and the watermark can't move backwards (GREATEST).
- **A backfill of an hour behind the watermark** must fetch its own hour. My first version computed
  the window as "watermark → end of hour", which for an old hour is empty: the run loaded nothing
  and went green, the exact silent failure this project is about (the reviewer caught it; there's
  now a test). The window now starts at `min(watermark, hour start) - lookback`. The watermark
  window is for catching up *forward*; a backfill of the past fetches its own hour.
- Because each hour's raw partition is replaced (not appended) and the load is a MERGE, running any
  hour again gives the same tables. I checked: core has 1,364,307 rows and 1,364,307 distinct ids.

### Why max_active_runs=1
The watermark is shared state: "loaded everything up to X". If the 10:00 and 11:00 runs ran at
the same time, 11:00 could finish first and move the watermark past 10:00's data, and the staging
table (one shared table) would get both runs' rows. One run at a time, oldest first, keeps the
watermark only ever moving forward. The cost: a slow hour delays the next one, which is why
there's a `dagrun_timeout` (50 min) so a stuck run fails before the next hour is due.

### Making each task safe to retry
| task | if it runs twice |
|---|---|
| extract | writes new part files named with the try number; nothing live is touched |
| land_raw | writes the manifest again; files it doesn't list are deleted |
| validate | rewrites the quarantine partition for that hour |
| load_staging | empties staging and fills it again, tagged with the run's id |
| merge | refuses if staging holds another run's rows; the MERGE itself is idempotent |
| advance_watermark | GREATEST(old, new): can't go backwards |

- **Only small facts travel between tasks** (counts, timestamps, file names) through XCom, which is
  stored in Airflow's metadata database. The 1,700 rows per hour go through S3 and staging, never
  XCom. `load_staging` re-reads and re-validates the raw batch instead of receiving rows.
- **One run id per (hour, DAG run)**, the same on every retry: a hash of Airflow's run id. So a
  retry updates its `ops.load_runs` row instead of adding a new one (the insert became an upsert,
  and it clears the old counts so a failed retry can't show a previous success's numbers).
- **Clearing only `merge` on an old run** fails on purpose ("clear from load_staging downstream"),
  because staging may hold a newer run's rows. There's a test for it.

### Retries: only for things that can get better
- Retries: 3, waits 1, 2, 4 min (exponential, max 10). For a down API or a busy database.
- **Schema drift is not retried.** A batch that breaks the contract fails the same way every time;
  retrying just delays the alert by 7 minutes. `validate` raises `AirflowFailException`, which
  fails the task immediately. Tested: drift → validate failed once, downstream `upstream_failed`,
  alert within seconds.
- `extract` has a 20-minute `execution_timeout`, longer than the HTTP client's own retrying, so
  Airflow never kills a task in the middle of a retry that might succeed.
- Two layers of retry: tenacity retries one HTTP call (seconds); Airflow retries the whole task
  (minutes). Tested with an outage: try 1 failed, I ended the outage, the retry succeeded.

### Alerts
- **on_failure_callback** runs when a task has failed for good: log line, a Pushgateway metric
  (`crm_task_last_failure_timestamp_seconds`), mark the `ops.load_runs` row failed, and Slack if
  `SLACK_WEBHOOK_URL` is set. If the failing task is `build_star_schema` or
  `data_quality_checks`, the row says `post_load_failed` instead: the rows were merged and the
  watermark moved, so plain "failed" would mislead whoever reads the run log.
- The callback is the one place that **swallows exceptions on purpose**. The incident I'm
  reproducing was caused by swallowed errors, so that sounds backwards. The difference: here the
  real failure has already been raised and recorded; if Pushgateway is down we lose a
  notification, not data. A crashing callback would hide the real error.
- **SLAs were removed in Airflow 3.** The replacement is a `DeadlineAlert`: "alert if a run hasn't
  finished 45 minutes after it was queued". I proved it fires by setting it to 12 seconds: it
  fired for all 5 catchup runs and pushed its metric. (`airflow dags test` in 3.3.2 crashes at the
  end of a run that has a deadline; real scheduler runs are fine, so `make dag-test` turns the
  deadline off.)

### The basic freshness check, and its blind spot
`data_quality_checks` fails if the watermark is more than 2 hours behind the run's
`data_interval_end` (not "now", so a backfill of last Tuesday asks "was it fresh as of last
Tuesday?"). It also checks the star fact has the same row count as core.
**Blind spot:** it only runs when the DAG runs. If the scheduler dies, nothing fails and nothing
alerts. That's why Phase 7 adds a freshness alert in Prometheus, which is outside Airflow.

### Things I found while running it
- **Re-extracting an hour returns the API's current view.** A day later, records that got a newer
  version no longer show their old one, so the rerun's raw partition can be smaller (1,744 → 1,741
  here). Core doesn't change because MERGE never lets an older version win. Tested.
- **Handing off from a full reload:** my 30-day reload ended at 06:00 and set no watermark. I
  started the DAG at 02:00, so the first runs overlapped the reload (all "unchanged") and the
  06:00 hour picked up from there: no gap. If the start date were later than the reload, `make
  init-watermark` sets the watermark to core's newest row so the first run starts from there.
- **Airflow's constraints pin an older tenacity**, whose `wait_exponential_jitter` doesn't accept
  `multiplier`. I rebuilt the backoff from two older, stable pieces.

> **Q: What's the difference between the logical date and when a DAG run actually runs?**
> The logical date (data interval start) is the slice of data the run is responsible for; the
> run happens after that slice is over, and maybe much later on a retry or backfill. Tasks should
> only use the interval, never the current time, so rerunning an hour always loads that hour.

> **Q: How do you make an Airflow task idempotent?**
> Write to a location derived from the interval and replace it rather than append (my S3 partition
> plus manifest), load with MERGE on a key, never move a watermark backwards, and keep a stable run
> id across retries so logs update rather than duplicate. Then retries, clears and backfills are
> all just "run it again".

> **Q: Why max_active_runs=1? Doesn't that make backfills slow?**
> Because the runs share state (a watermark and a staging table). Running hours in parallel could
> move the watermark past data that isn't loaded yet. Backfills are slower, yes; the fix if that
> matters is to make each hour fully independent (no shared watermark, per-run staging tables).

> **Q: Which failures should be retried?**
> Transient ones (timeouts, 429, 503, a database restart). Not deterministic ones like bad data or
> a bug: they fail the same way every time, so retrying only delays the alert. My DAG fails
> schema-contract violations immediately.

> **Q: Airflow vs an in-house orchestrator (cron + scripts, or a homegrown scheduler)?**
> Cron runs a command on time and that's it. Everything this phase relied on, you'd have to build
> yourself: per-task retries with backoff, catchup of missed hours, backfills over a range, "one
> run at a time", timeouts, failure callbacks, a UI showing which hour failed at which step, and a
> log per try. An in-house tool can be simpler and fit one team's needs exactly, with no
> scheduler to run, but each of those features becomes code to maintain. Airflow's costs: another
> service with its own database, a scheduler that can itself fail (hence monitoring from outside),
> and DAG files that are parsed every ~30 s, so they must not do work at import time.

### Simplifications noted
- `standalone` mode runs the scheduler, API server and workers in one container with
  LocalExecutor. Production would run them separately (often on Kubernetes or Celery workers).
- The star is rebuilt in full every hour (~17 s). Fine here; at scale it would be incremental.
- The DAG's start date comes from `.env`, written once by `make up` (3 hours back) so a fresh
  clone's first catchup is short.

## Phase 7: data-quality checks and monitoring

**What I built:**
- `pipeline/quality.py`: 7 SQL checks after every run, results saved in `ops.dq_results`.
- `pipeline/metrics.py`: pushes run metrics to the Prometheus Pushgateway.
- A `/metrics` endpoint on the mock CRM, which Prometheus scrapes directly.
- `monitoring/prometheus/rules/crm.yml`: 8 alert rules, each with a promtool unit test.
- A provisioned Grafana dashboard: `monitoring/grafana/dashboards/crm-pipeline.json`.
- `pipeline/logs.py`: JSON log lines carrying the load run id.

### "Did it run?" vs "is the data right?"
The incident was a green DAG with stale data. Airflow answers "did it run?". It said yes, and
it was right: the job ran, and it loaded nothing. "Is the data right?" needs checks on the data
itself:

| check | severity | question |
|---|---|---|
| freshness | error | is the newest `updated_at` in core within 2 h of the run's hour? |
| volume_nonzero | warn | did this run load any rows? |
| volume_vs_trailing_avg | warn | is it between 0.25x and 4x the last 24 hours' average? |
| no_duplicate_record_ids | error | one row per record in core and in the fact? |
| null_rate_key_columns | error | key columns ≤ 1% null for this hour's rows? |
| accepted_values | error | channel, region and is_scam only contain known values? |
| star_fact_matches_core | error | same row count in the fact as in core? |

- **Error vs warn:** an error fails the task (red in Airflow, failure alert). A warning is saved
  and pushed, and Prometheus decides. Stale data is an error because it's the incident. One empty
  hour is only a warning, because a real CRM can have a quiet hour; two in a row pages
  (`CrmZeroRowsTwoRuns`).
- **Freshness reads core, not the watermark.** The watermark is our bookkeeping; the check should
  test what consumers see.
- **The trailing average skips some runs.** The 30-day reload is one 1.36M-row "run", and
  backfills and reruns repeat hours, so the average uses only the latest hourly run for each hour.
- **Why plain SQL, not Great Expectations or Soda:** each check is a SELECT anyone can read and run
  by hand; no new dependency, config format or docs site. Those tools pay off with hundreds of
  tables, many authors and data docs. With 7 checks on one table they'd be mostly ceremony.

### Metrics vs logs vs traces
- **Metrics:** numbers over time (rows loaded, lag in seconds). Cheap to keep and to alert on.
  They tell you *that* something is wrong.
- **Logs:** one line per event, with detail (which run, which reason). They tell you *why*.
- **Traces:** one request followed across services, with timings per step. They tell you
  *where*. A batch pipeline with one process per task doesn't need them; a microservice mesh does.

**Prometheus** scrapes and stores metrics and evaluates alert rules. **Loki** stores logs,
indexed by labels, queried like Prometheus (I skipped it: Airflow already keeps task logs).
**Grafana** draws dashboards from both and doesn't store data itself. The **Pushgateway** holds
metrics pushed by short jobs so Prometheus can scrape them.

### Push or scrape?
An Airflow task lives for seconds and Prometheus scrapes every 15 s, so it would usually miss
it. Batch jobs **push** to the Pushgateway, which keeps the last value. The mock CRM is a
long-running server, so it's **scraped** at `/metrics`. Rule of thumb: services get scraped,
batch jobs push.
Two traps:
- **A push replaces the whole group** with the same grouping key. So load, dq, success and
  failure each push under their own `kind`; otherwise each push would delete the others' metrics.
- **The Pushgateway forgets everything on restart.** It now persists to a volume.

### Missing data never fires an alert
An alert rule is a query; if the metric doesn't exist the query returns nothing and the alert is
silent. That's the silent-failure pattern again, inside monitoring. So the key inputs have "is it
missing?" rules: `CrmFreshnessMetricMissing` (`absent(...)` for 10 min; called
`CrmWatermarkMetricMissing` until Phase 8) and `CrmSourceUnreachable` (`up == 0`). After I
restarted the Pushgateway (before adding persistence), the absent rule went to pending within a
minute, as designed.

### Freshness is measured against the source's clock
`CrmDataFreshnessLagHigh`: `crm:data_lag_seconds` (a recording rule: source "now" minus the
newest `updated_at` actually in `core`) > 2 h for 1 min. The recording rule gives the lag a name
that the alert and the dashboard panels share.
- **Correction made in Phase 8:** in Phase 7 this alert was `CrmWatermarkLagHigh`, based on the
  *watermark*. Building the silent-failure demo showed why that's wrong: in incident 1 the
  buggy code advanced the watermark while no data arrived, so a watermark-based alert stays
  quiet in exactly the incident it exists for. The watermark is the pipeline's claim about its
  own progress; freshness has to be measured on the data. The watermark lag is still on the
  dashboard, next to the data lag: when the two lines split apart, the pipeline is lying.
- **What "source now" is:** the mock CRM exposes its clock as `crm_source_now_timestamp_seconds`.
  In wall-clock mode that's real time, so a dead scheduler is still caught: nothing pushes, the
  clock keeps moving, the lag grows.
- **Why not `time()`:** production would use `time()`. The source clock lets the incident demo
  fast-forward 3 hours instead of waiting 3.
- **Both gauges are read back from the warehouse** (`MAX(updated_at)` of core, and the watermark
  from `ops.pipeline_state` after the GREATEST update), never taken from the run's own max.
  Otherwise a backfill of an old hour would push an old value and page someone for nothing.

### "Did it run?" in Prometheus
`CrmDagTaskFailed` fires when the newest task failure is more recent than the last fully
successful run, and resolves on the next success. The failure metric comes from the Phase 6
failure callback.

### Structured logs, and what I found
Every line our code writes is JSON with `load_run_id`, `logical_hour` and its own fields, e.g.
`{"event":"merged","inserted":1427,"updated":214,"load_run_id":"20261203T0700Z-7bfe863d",...}`.
The run id joins a log line to `ops.load_runs`, the S3 manifest and the metrics.
- **Finding:** Airflow 3 already writes task logs as JSON (via structlog), but its bridge from
  Python's logging **drops `extra=` fields**. My first version passed every unit test and showed
  no fields in the real task log. Airflow's structlog chain does merge structlog *context
  variables* into every line, so the logger binds the fields there too.
- **Every line?** Every line written after the task code starts. Airflow's own startup lines carry
  Airflow's `run_id`, which the load run id is derived from.

### What I verified live (not just in tests)
| scenario | what happened |
|---|---|
| schema drift on a rerun | `validate` failed → `CrmDagTaskFailed` firing ~20 s later |
| API returns empty 200s for 2 hours | both runs **green**; DQ warning on the first, `CrmZeroRowsTwoRuns` on the second; watermark unchanged |
| outage off, rerun both hours | data back, alerts resolved |
| source clock +3 h | freshness alert (then `CrmWatermarkLagHigh`) pending in ~20 s, firing after its 1-minute `for` |

Screenshots: `docs/images/grafana-*.jpg`. During the empty-200 hours the dashboard's **"API
errors" panel showed 0**. The API answered 200 with empty pages, so no error metric moves. Only
volume and freshness checks catch that kind of failure, which is the whole lesson of incident 1.

**Testing the rules:** `make test-alerts` runs `promtool test rules`: fake time series in, expected
alerts out at given times. To check the tests can fail, I raised the lag threshold tenfold in a
copy; the test failed as it should.

> **Q: How would you have caught the silent failure earlier?**
> Monitor the data, not the job. A freshness check (newest record vs now) and a volume check
> (rows per run vs normal) both fail when a job "succeeds" with no data. I'd alert on them from
> outside the scheduler (Prometheus), so they still fire if the scheduler itself dies, and add
> an "is the metric missing?" alert so lost monitoring isn't mistaken for good news.

> **Q: Metrics, logs or traces: which do you reach for?**
> Metrics to know something's wrong and to alert, logs to find out why (searchable by run id),
> traces to see where time goes across services. For a batch pipeline: metrics plus structured
> logs; traces matter more for request-driven microservices.

> **Q: Great Expectations or plain SQL checks?**
> Plain SQL for a handful of checks: readable, no dependency, runs anywhere. GE or Soda when there
> are many tables and authors and you want shared rules, profiling and data docs. The checks
> matter far more than the framework.

> **Q: Why can't you alert on "time since the DAG last succeeded" from inside the DAG?**
> Because if the DAG stops running, the check never runs. Freshness alerting has to live outside
> the thing it watches. Mine is in Prometheus, using the source's clock.

### Simplifications noted
- **No Alertmanager:** Prometheus evaluates the rules and Grafana shows them, but nothing routes
  them to a phone. Production would add Alertmanager (routing, grouping, silences). The Slack hook
  from Phase 6 covers task failures only.
- **No Loki:** logs stay in Airflow's task log files.
- **The load gauges show the latest run.** A backfill of an old hour overwrites the row counts
  until the next hourly run; the watermark gauge is protected (see above).
- **The Pushgateway runs as root** in compose, because the named volume is root-owned. Fine
  locally; production would fix the volume's ownership.
- **The dashboard JSON is generated** by `scripts/make_dashboard.py` and committed.

## Phase 8: reproducing the two incidents

**What I built:**
- `make demo-silent-failure` (`scripts/demo_silent_failure.py`): the same 3-hour API outage,
  played once with the buggy code and once with the fixed code.
- `make demo-schema-drift` (`scripts/demo_schema_drift.py`): the CRM switches to schema v2; the
  run fails loudly; fix; reprocess from S3; compare with the source row for row.
- `scripts/demo_common.py`: the sandbox, the Airflow driver, the Prometheus checks, the cleanup.
- `pipeline/normalize.py`: the v2 adapter (the fix for incident 2).
- `BUGGY_SWALLOW_ERRORS=1`: a demo-only switch that puts the original bug back.
- Postmortems: `docs/incidents/01-silent-failure.md`, `docs/incidents/02-schema-drift.md`, each
  with the full demo output next to it.

Both are **reproductions on synthetic data**. I don't have UnifyCX's code or data; I know
the shape of each incident and rebuilt that shape here.

### Reproducing a bug on purpose
To show a fix works you need the bug too, on the same inputs. `BUGGY_SWALLOW_ERRORS=1` turns
back on exactly two things: the extract swallows errors and returns no rows, and the watermark
moves to the end of the window instead of to the data. The DAG also stops enforcing the data
checks in that mode (the original had none). It's off by default, named so nobody switches it
on by accident, and a unit test pins what it does.

### The demos run real Airflow, in a sandbox
Each hour is a real `airflow dags test` run inside the Airflow container, with environment
variables pointing it at a separate database (`warehouse_demo`) and bucket (`raw-demo`). Same
DAG file, same callbacks, same metrics. Things I had to get right:
- **Prove the sandbox is a sandbox.** The demo fingerprints the main warehouse's `ops.load_runs`
  and watermark first, and checks they're unchanged at the end.
- **One run per logical date.** Airflow refuses a second run with the same logical date, and the
  demos replay the same hours. A manual run covers the last complete hour before its logical
  date, so the demo uses hour + 1 h + a few seconds, different on every call.
- **The run's state from Airflow's database, not its output.** My first version grepped the
  output for "state=success", and called a failed run green: every task that *succeeded* prints
  that too. It now asks `airflow dags list-runs` for the run's real state.
- **Future hours.** The synthetic timeline runs two weeks past today, so the demos use the next
  few hours. They're always after the DAG's start date, even right after `make up`. And the
  metrics they leave behind look newer than real time, so no alert is left firing; the main
  DAG's next run overwrites them.
- **Cleanup in `finally`:** wall clock, chaos settings, the main DAG's pause state. Even Ctrl-C
  restores them.
- **Self-checking:** every claim prints PASS or FAIL, and any FAIL exits non-zero. A demo
  that only prints numbers can be wrong without anyone noticing.

### What the silent-failure demo showed
| | buggy | fixed |
|---|---|---|
| outage runs | 3 green | 3 red |
| watermark after the outage | jumped to 22:00 | held at 18:59:59 |
| records lost (of 12,505) | 6,619 (53%) | 0, row-for-row equal to the API |

Plus `CrmDataFreshnessLagHigh` firing 75 s after the third empty run, while nothing said a task
had failed.

### The finding that changed Phase 7: alert on the data, not the watermark
The Phase 7 freshness alert compared the source's clock with the **watermark**. In the buggy
replay the watermark kept moving, so its "lag" stayed at 5 minutes while the data was 3 hours
old. The alert built for this incident would have stayed silent through it.

The watermark is the pipeline's claim about its own progress. The incident was that claim being
false. So freshness now uses a separate gauge, `crm_newest_record_timestamp_seconds`
(`MAX(updated_at)` in core, read back from the warehouse), and the alert fires on
`crm:data_lag_seconds`. The watermark lag stays on the dashboard next to it. When the two lines
split apart, the pipeline is wrong about itself. A promtool test pins exactly this case: watermark
moving, data stuck, alert must fire.

### A check that was wrong, and why I kept it strict
"Every lost record was updated during the outage" failed on its first run: one lost record was
stamped 17:56, before the outage. The mock CRM commits 1% of versions up to 10 minutes late, like
a long database transaction. That record committed at about 18:07, after the 18:05 run, so it
first became visible *during* the outage, and it really was lost to it. This is the case the
15-minute lookback exists for. I widened the window by the 10-minute maximum lateness, and the
demo now says how many lost records were late arrivals. I didn't drop the check.

### The schema-drift demo
- **Fail, don't quarantine, when everything is bad.** A few bad records: quarantine them and
  load the rest. 100% bad (3,135/3,135): the source changed, and a human must decide what the
  new shape means. Above 5% rejected, the run fails (`AirflowFailException`, no retries, since
  retrying can't fix a format).
- **Raw lands before validation.** The rejected v2 pages were already committed to S3, so the
  failure lost nothing.
- **The fix is an adapter, not a looser contract.** `normalize.py` maps *one known version* to
  the canonical shape. Anything else still fails. "Accept any timestamp format" would hide the
  next change.
- **Reprocess from S3.** The demo counts the mock API's requests around the reprocess: 0.
- **"Correct" checked against the source.** Every record the API (switched back to v1) has for
  those hours is in the warehouse, identical on six business columns. Two records were in the
  warehouse but not in the API's list. Both were updated again just after the window. The
  warehouse correctly has their older versions until the next hourly run, because the API only
  shows current versions. The demo accepts an extra record only if the API confirms that newer
  version.

### Interview questions this answers
> **Q: Tell me about a production incident.**
> Use a postmortem's last section: what happened, how it was detected, root cause, fix,
> prevention. Then: "I reproduced it on synthetic data to prove the fix: same outage, the buggy
> code loses 53% of the records, the fixed code loses none."

> **Q: Your DAG is green but the data is stale. What happened, and how do you prevent it?**
> Errors swallowed somewhere, and state (the watermark) advanced anyway. Prevent it in three
> layers: fail loudly, move the watermark only to data you actually loaded, and alert on the
> data's freshness from outside the scheduler. Not on the watermark: that's the number the bug
> corrupts.

> **Q: An upstream team changed a field's format without telling you. Walk me through it.**
> The contract rejects it and the run fails loudly; nothing bad loads; the raw data is in S3.
> Add an explicit adapter for the new version, reprocess the failed hours from S3 (no API
> calls), and verify against the source. Then the people part: ask for versioning or a
> changelog.

> **Q: How do you know a backfill or reprocess didn't create duplicates?**
> MERGE on the business key keeps one row per record, newest version wins. Then check it: re-run
> an hour and compare the warehouse before and after, and count `record_id`s against distinct
> `record_id`s.

> **Q: How do you test an alert?**
> Unit tests on the rules (promtool, synthetic series) plus a live drill that breaks the real
> thing and waits for the alert to fire. The drill found what the unit tests couldn't: my alert
> was watching the wrong number.

### Simplifications noted
- **The demo's outage is HTTP 500s**, the same in both replays, so the only difference is the
  code. The other silent shape (the API answers `200` with empty pages) is covered by Phase 7's
  `CrmZeroRowsTwoRuns` drill, and the freshness alert catches both.
- **Demo numbers vary slightly between runs**, since the demo uses the next hours of the synthetic
  timeline. The postmortems quote one committed run, and its full output is in the repo.
- **The demos push to the same Pushgateway as the main DAG,** so the dashboard shows the demo
  while it runs. Separate metric namespaces would be cleaner; one dashboard is simpler to watch.
- **Run duration** now comes from `ops.load_runs.started_at`. `airflow dags test` sets a run's
  start date to its logical date, which made the dashboard show a negative duration.

## Phase 9: the scam classifier

**What I built:**
- `scam_model/features.py`: features read from the star schema, a fixed time-based split.
- `core.interaction_first_seen`: a point-in-time table, written with every MERGE.
- `scripts/backfill_first_seen.py`: a mock-only backfill of that table for history.
- `scam_model/models.py`: logistic regression, LightGBM, Isolation Forest, and a reference
  score from the generator itself.
- `scam_model/metrics.py`: PR-AUC, review-queue thresholds, a paired bootstrap.
- `make train-model`: writes `docs/model.md`. Every number below comes from there.
- New dependencies: scikit-learn and LightGBM, both named in the spec. No pandas: numpy arrays
  straight from psycopg are enough, and the disk is nearly full.

**Synthetic labels.** `mock_crm/generate.py` decides who is a scam with a known formula. The
numbers show how the method behaves, not how well anything would do on real scams.

### The data-engineering finding: the warehouse table was wrong for training
`core.customer_interactions` keeps each record's **newest** version. That's right for reports
and wrong for a model that scores an interaction **at first contact**. Later versions rewrite
two fields:
- `reported_by_customer`: set when a customer comes back to report the scam. 69% of reported
  records are scams vs 2.9% overall. It's the label wearing a disguise.
- `message_length`: grows as a conversation continues. 11.6% of records were updated.

The first model, refusing both, scored only 0.098 PR-AUC against a 0.030 baseline. The fix
belonged in the pipeline, not the model: **`core.interaction_first_seen`**, the earliest version
the warehouse ever received.
- It's written in the same transaction as the MERGE, from the same staging rows.
- A later version never overwrites it. An *earlier* one does: a reprocess or backfill of an
  older hour can arrive after a newer one, and "insert if missing" would then keep the wrong
  version. Four tests pin this, including that order.
- **History, mock only:** a real API can't serve the past, so in production this table starts
  the day it ships. The mock's simulated clock can, so `make backfill-first-seen` replays all
  731 hours. Its self-checks: 100% coverage; for records never updated, first-seen length equals
  core's (1,223,491 of 1,223,491); 99.76% of captured versions are the true first version. The
  rest were updated within 5 minutes, before an hourly run could have seen them, which is also
  what production scoring would have seen.

This is the general lesson: **point-in-time correctness**. Training data must look exactly like
what the model will see when it scores. Feature stores exist largely to guarantee this.

### Another point-in-time feature, from Phase 5's SCD2 dimension
"Days since the customer's phone number changed", as of the interaction. The fact table joins
each interaction to the `dim_customer` version valid at that moment, so the feature can't see
the future. A test builds a toy history and checks that a change on day 10 doesn't leak into
an interaction on day 9. It's "first *seen*", not the true change time: we only learn a number
when the customer contacts us.

### Time-based split, and why random would have lied
Train on days 1–20, validate on 21–24, test on 25–28. The newest 2 days are left out because
their labels aren't final: investigations relabel some records about a day later. The windows
are pinned to the dataset's start, not to "now", so the hourly DAG doesn't move the numbers.

The split surfaced real drift. The scam rate falls from 4.12% (train) to 3.27% (valid) to 3.01%
(test). A query shows why: within each group the rate is steady (about 6% for accounts under 30
days old, 2.5% for older ones), but the share of new accounts falls from 51% to 4% as the
generator's brand-new accounts age. A random split mixes all weeks together and hides this.
Production has the same shape: you train on the past and score the future.

### Class imbalance (~3–4% scams)
- **Accuracy is useless:** "never a scam" scores 97%.
- **ROC-AUC flatters:** the immutable-only model has ROC-AUC 0.70 and PR-AUC 0.098. ROC-AUC
  rewards ranking the huge pile of legit records against each other.
- **PR-AUC** (average precision) only asks how clean the flagged list is. Its no-skill baseline
  is the scam rate (0.030 on test), not 0.5.
- **Operating points a team can act on**, with thresholds chosen on validation and applied to
  test:
  - a review queue that looks at the top 2%: LightGBM catches 34% of scams there, and 60% of
    what it flags is a scam;
  - "at least half our flags must be real": 41% of scams caught at 51% precision.
- **Class weights** (`class_weight="balanced"`, `scale_pos_weight`) didn't help ranking. Both
  slightly *lowered* PR-AUC (LR 0.381 → 0.368, LightGBM 0.493 → 0.465). They did ruin
  calibration: the balanced LR's mean score is 0.214 for a 3% event. Weighting moves
  probabilities, not order. If a team needs real probabilities, don't weight, or recalibrate
  afterwards.

### Logistic regression first, then LightGBM
| features | logistic regression | LightGBM |
|---|---|---|
| immutable fields only | 0.084 | 0.098 |
| + first-contact message length | 0.381 | **0.493** |

LightGBM beats LR by +0.112 PR-AUC (95% paired bootstrap interval +0.104 to +0.121), so it's not
noise. Why: the generator draws scam messages from 40–400 characters and legit ones from
80–3,000. That's a step, not a slope. Trees find steps; a linear model on log length can only
draw a smooth curve. Message length carries 87.5% of LightGBM's gain. Always fit the simple
model first: it sets the bar, and the gap tells you what kind of structure the data has.

**The generator reference** is the generator's own probability formula on the observed inputs
(0.096). It is not a ceiling: the generator also draws length from the label, outside that
formula, which is why the real model beats it.

### Leakage ablation
LightGBM on the immutable fields plus the current-state columns:
- `message_length` as stored: 0.490, about the same as first-contact length (0.493). Leakage
  doesn't always inflate a score. Growth mostly lengthens legit conversations, which were
  already long. It's still unusable: at scoring time no later version exists.
- `message_length` + `reported_by_customer` as stored: **0.605**. That's what an evaluation
  that didn't check where its columns came from would have reported.

### Anomaly detection
Isolation Forest, fit without labels, scores 0.119 PR-AUC: better than chance, far below the
classifier. Its job isn't to replace the classifier. It's for what labels can't cover yet: a
new scam pattern that no investigator has labelled, or a source change. In production I'd run
it alongside, send its top anomalies to the review queue as a separate stream, and watch
whether they turn into new labels.

### Why not reinforcement learning?
RL learns a *policy* by acting and getting delayed rewards. Here each interaction is labelled
scam or not later, independently, and our action (flag for review) doesn't change the
interaction itself. That's supervised classification. RL would need a simulator or live
exploration (deliberately letting scams through to learn), and would be slower, harder to debug
and harder to explain to a fraud team. RL-flavoured ideas come up only around the edges, for
example a bandit to split review capacity between the classifier's queue and the anomaly queue.

### The 30-second answer
> "I trained a scam classifier on the pipeline's warehouse, on synthetic data. The interesting
> part was data engineering: the current-state table had later versions baked in, including a
> 'customer reported it' flag that's basically the label, so I added a point-in-time first-seen
> table to the MERGE. With a time-based split and PR-AUC, because scams are about 3%, LightGBM
> reached 0.49 PR-AUC against a 0.03 baseline, beating logistic regression by 0.11 with a
> bootstrap interval that excludes zero. Class weights hurt calibration without helping ranking,
> so I left them out. Isolation Forest runs as a second stream for patterns we have no labels
> for yet."

### Interview questions this answers
> **Q: Why PR-AUC and not ROC-AUC?**
> With rare positives, ROC-AUC is dominated by easy negatives. PR-AUC measures the purity of
> what you flag, which is what a review team experiences. Baseline = prevalence.

> **Q: How do you handle class imbalance?**
> First the right metric and threshold (PR-AUC, a capacity-based queue). Then try class weights
> or resampling, and keep them only if validation PR-AUC improves. Here they didn't, and they
> broke calibration.

> **Q: What's data leakage, and how did you find it?**
> Features that wouldn't exist at prediction time. I asked, for each column, "when does it get
> its value?", measured how often later versions change it, and ran an ablation: the "reported
> by customer" flag pushes PR-AUC from 0.49 to 0.61 without being usable.

> **Q: Why a time-based split?**
> Scoring happens on future data, and the population drifts. Here the share of new accounts fell
> from 51% to 4% over the month. A random split hides that and overstates performance.

> **Q: Logistic regression or gradient boosting?**
> Start with LR as the bar. Move to boosting when the gap is real (bootstrap interval) and you
> can explain it: here a step in message length that trees capture and a linear model can't.

### Simplifications noted
- **One hyperparameter setting per model**, with early stopping. A small search on validation
  would be the next step. Test is never used to tune.
- **No calibration step**: the unweighted models' mean score is close to the rate (LightGBM
  0.031 vs 0.030 on test), but I didn't fit Platt or isotonic scaling.
- **Labels can still change**: an investigation flips about 3% of updated records' labels, and
  the hourly DAG keeps merging. Rerunning later can move the 3rd decimal.
- **No model serving**: training only. Production would score inside the hourly DAG after the
  MERGE, using exactly the features in `features.py`, and monitor score drift.

## Phase 10: tests, CI, README, interview notes

**What I built:**
- `.github/workflows/ci.yml`: three jobs on every push and pull request.
  - **lint-and-test**: ruff (lint and formatting), a compile check of the DAG file, and the
    whole pytest suite against a real Postgres 16 service container on the same port as
    `make up` (5434).
  - **alert-rules**: `make test-alerts`, which runs promtool's syntax check and the alert unit
    tests from Phase 7.
  - **compose**: `docker compose config -q`, so a typo in `docker-compose.yml` fails the build.
- `tests/test_ci.py`: a guard test, explained below.
- `README.md`: a CI badge, a Mermaid architecture diagram, a headline-results table (every
  number links to the script output it came from) and a quickstart tour.
- `make load-history`: a full reload of the mock's whole timeline, so a fresh clone needs no
  dates typed in.
- `docs/interview-notes.md`: the short version of this file. It has the 30-second answers for
  both incidents and the model, the numbers worth remembering, and a one-line answer to each
  question.
- UnifyCX is now named in the README, this file and both postmortems, each time with the note
  that the repo has none of its code or data and isn't affiliated with it.

### The guard test: the silent-failure bug, inside the test suite
The warehouse tests skip when Postgres isn't running, which is right on a laptop (`make test`
before `make up` shouldn't fail every warehouse test). In CI the same rule is dangerous. If the Postgres
service breaks, those tests turn into skips, the build stays green, and nobody notices that
half the suite stopped running. That is Incident 1 again: green, but nothing was checked.

`tests/test_ci.py` fails (not skips) when `REQUIRE_POSTGRES` is set and Postgres can't be
reached. CI sets it. `pytest -rs` also prints every skip with its reason, so the log shows
what didn't run. The first CI run: **105 passed, 1 skipped**. The skip is the test against real
SeaweedFS S3, which needs the whole compose stack.

### What CI does NOT check (and why)
- **The demos and the live stack.** `make demo-silent-failure` needs Airflow, the mock CRM,
  SeaweedFS and Prometheus running, about 8 minutes of real hourly runs. That's too heavy for
  every push. The demos check themselves (PASS/FAIL lines, non-zero exit), so they are the
  integration test, run by hand before a release.
- **The DAG inside Airflow.** CI compiles the DAG file but doesn't install Airflow (a large
  dependency tree) to parse it. The DAG is a thin wrapper around `pipeline/`, which is fully
  tested, and the demos run the real DAG.
- **The model's numbers.** Training needs the loaded warehouse. The model's code (features,
  metrics, models) has unit tests; `docs/model.md` holds one committed run.

### Interview questions this answers
> **Q: What does your CI run, and what doesn't it?**
> Lint, formatting, unit and integration tests against a real Postgres service, alert-rule
> unit tests, and a compose config check, all in a few minutes. The full end-to-end demos are
> self-checking scripts I run before a release, because they need the whole stack and real
> hourly runs.

> **Q: Mock the database in tests, or use a real one?**
> A real one, in a service container. MERGE semantics, constraints and transactions are exactly
> what goes wrong, and a mock would agree with whatever I assumed. Mocks are for things I can't
> run: here the CRM API is a local FastAPI app, and a fake `sleep` lets retry tests skip the
> waiting.

> **Q: How do you stop tests from silently not running?**
> Print skips with reasons (`pytest -rs`), and in CI turn "dependency missing" from a skip into
> a failure with a guard test. A green build should mean the tests ran, not that they were
> skipped.

### Simplifications noted
- **No deployment step.** A real pipeline would build and push the Airflow image and deploy
  DAGs on merge. Here "deploy" is `make up`.
- **No coverage gate.** pytest-cov would be another dependency; the suite's scope is listed per
  phase above instead.
