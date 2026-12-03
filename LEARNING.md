# LEARNING.md

Plain-English notes on every piece of this pipeline: what it is, why it's there, and the
interview question it answers. All data in this repo is synthetic.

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
is stored with `updated_at` (when it became current) and `superseded_at` (when it was replaced).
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
so it runs on a worker thread (`run_in_threadpool`). Calling `time.sleep()` or a blocking DB call
directly inside an `async def` would freeze **every** request on the server until it finished.
The token bucket needs no lock: it runs on the single event-loop thread, and there is no `await`
between "check tokens" and "take a token", so no other request can sneak in between.

### Simplifications noted
- The rate limit is global, not per client or API key. Real APIs usually limit per key.
- `/admin/*` has no authentication. It's a local test tool.
- The dataset is frozen at generation time; after the 14 future days run out, no new records
  arrive. `make clean && make up` regenerates around the new "now".
