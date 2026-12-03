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
