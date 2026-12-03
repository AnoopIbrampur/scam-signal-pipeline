# scam-signal-pipeline

[![CI](https://github.com/AnoopIbrampur/scam-signal-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/AnoopIbrampur/scam-signal-pipeline/actions/workflows/ci.yml)

> **Synthetic data only.** This is a from-scratch learning rebuild of a pipeline architecture
> I worked on during my summer 2025 data-engineering internship at UnifyCX. It contains none of
> UnifyCX's code or data, and isn't affiliated with or endorsed by UnifyCX. Every record here
> is generated.

An hourly pipeline for about 2 million customer-interaction records used for scam detection:
- pulls them from a CRM REST API and lands them raw in S3;
- validates them against a schema contract;
- loads them incrementally into a warehouse (watermark + MERGE, so reruns never duplicate);
- models them as a star schema;
- monitors freshness and quality from outside the scheduler;
- trains a scam classifier on point-in-time features.

The two production incidents I fixed during the internship (a green DAG with stale data, and an
unannounced timestamp-format change) are reproduced here, buggy and fixed, by self-checking demos.

Everything runs locally and free with `docker compose`. Each stand-in is named in the
[services table](#quickstart): Postgres for Snowflake, SeaweedFS for S3, a FastAPI mock for the
CRM. [`LEARNING.md`](LEARNING.md) explains every piece in plain English, with the interview
question it answers. [`docs/interview-notes.md`](docs/interview-notes.md) is the short version.

```mermaid
flowchart LR
    CRM["Mock CRM API<br/>(FastAPI + SQLite, 2M synthetic records,<br/>rate limits, outages, schema v2)"]
    subgraph AF["Airflow: crm_customers_hourly (hourly, retries, catchup)"]
        direction LR
        X[extract<br/>async, backoff] --> L[land_raw<br/>manifest = commit] --> V[validate<br/>schema contract]
        V --> S[load_staging] --> M[MERGE<br/>on record_id] --> W[advance<br/>watermark]
        W --> ST[build star<br/>atomic swap] --> DQ[data-quality<br/>checks]
    end
    CRM -->|"updated_since window<br/>watermark - 15 min"| X
    L --> S3[("S3 raw zone<br/>dt=/hour= partitions")]
    V -.->|rejects| Q[("S3 quarantine")]
    S3 -.->|reprocess, no API calls| V
    M --> CORE[("core: current state")]
    M --> FS[("core: first seen<br/>point-in-time")]
    ST --> STAR[("star schema<br/>fact + SCD2 customer")]
    STAR --> BI["business queries<br/>sql/examples"]
    STAR --> ML["scam classifier<br/>LightGBM"]
    FS --> ML
    AF -->|push metrics| PG[Pushgateway]
    CRM -->|"/metrics"| PR[Prometheus<br/>alert rules]
    PG --> PR --> GF[Grafana]
```

## Headline results

Every number comes from a script in this repo, and its output is committed next to it.

| what | result | source |
|---|---|---|
| one hourly incremental run vs reloading 30 days | 0.27 s (median) vs 76.8 s | [docs/benchmarks.md](docs/benchmarks.md) |
| star schema vs flat table, 5 business questions | 3.5–4.8x faster, identical answers | [docs/benchmarks.md](docs/benchmarks.md) |
| async extraction at 100 ms API latency | 5.8x faster than sequential | [docs/benchmarks.md](docs/benchmarks.md) |
| silent failure, buggy vs fixed code, same 3-hour outage | 53% of records lost vs 0 lost; freshness alert in 75 s | [incident 1](docs/incidents/01-silent-failure.md) |
| schema drift recovery | 0 bad rows loaded; reprocessed from S3 with 0 API calls; 0 duplicates | [incident 2](docs/incidents/02-schema-drift.md) |
| scam classifier (test set, 3.0% scams) | LightGBM PR-AUC 0.493 vs logistic regression 0.381 | [docs/model.md](docs/model.md) |

## Quickstart

Needs Docker and [uv](https://docs.astral.sh/uv/).

```bash
git clone https://github.com/AnoopIbrampur/scam-signal-pipeline.git
cd scam-signal-pipeline
make up      # build + start everything, waits until healthy
make test    # run tests
make down    # stop (make clean also deletes data)
```

A tour, in order (each step is explained further down):

```bash
make load-history                                                   # load the history (~80 s)
make init-watermark && make star && make unpause                    # hand off to the hourly DAG
make demo-silent-failure && make demo-schema-drift                  # the two incidents (~8 min)
make backfill-first-seen && make train-model                        # the classifier (~2 min)
```

| Service | URL | Stands in for |
|---|---|---|
| Mock CRM API | http://localhost:8000/docs | the CRM's REST API |
| Airflow | http://localhost:8080 | Airflow (same thing, LocalExecutor) |
| S3 (SeaweedFS) | API :8333, browse at http://localhost:8888 | AWS S3 |
| Warehouse (Postgres 16) | `localhost:5434`, db `warehouse` | Snowflake |
| Prometheus / Pushgateway | http://localhost:9090 / :9091 | Prometheus |
| Grafana | http://localhost:3000 | Grafana |

## Layout

```
mock_crm/     FastAPI app that fakes the CRM (pagination, rate limits, failures, schema drift)
pipeline/     extract, land, validate, load: plain Python, no Airflow imports
dags/         the Airflow DAG: thin wrapper that calls pipeline/
sql/          warehouse DDL, MERGE, star schema; sql/examples = business queries
monitoring/   Prometheus config, Grafana provisioning + dashboard JSON, alert rules
scripts/      benchmarks and demo drivers
tests/        pytest
docs/         benchmarks, incident postmortems, interview notes
docker/       Dockerfiles and init files
```

## Mock CRM API

```bash
curl "localhost:8000/customers?updated_since=2026-12-01T00:00:00Z&limit=2"
curl localhost:8000/admin/state                      # chaos settings, clock, request counts
curl -X POST localhost:8000/admin/config -H 'content-type: application/json' -d '{"schema_version": 2}'
curl -X POST localhost:8000/admin/clock  -H 'content-type: application/json' -d '{"advance_minutes": 60}'
curl -X POST localhost:8000/admin/reset
```

## Raw landing zone

```bash
make land HOUR=2026-12-01T00:00Z HOURS=24   # extract 24 hours and land them raw
make show HOUR=2026-12-01T12:00Z            # print that hour's manifest
```

Browse files at http://localhost:8888/buckets/raw/crm/customers/

## Incremental load

```bash
make load HOUR=2026-12-01T00:00Z HOURS=6   # extract → land → validate → MERGE → watermark
make state                                 # watermark + last runs
make reprocess HOUR=2026-12-01T03:00Z      # redo an hour from S3 only
make benchmark-load                        # incremental vs full reload (docs/benchmarks.md)
```

## Star schema

```bash
make star                # rebuild dims + fact from core, atomic swap
make benchmark-queries   # flat table vs star, same answers checked (docs/benchmarks.md)
```

Business queries live in `sql/examples/`.

## Airflow DAG

`crm_customers_hourly` runs every hour: extract → land_raw → validate → load_staging → merge →
advance_watermark → build_star_schema → data_quality_checks. It starts paused.

```bash
make dag-check                                       # parse errors + task list
make unpause                                         # start; catches up from CRM_DAG_START_DATE (.env)
make runs                                            # runs and the hour each one owns
make rerun-hour HOUR=2026-12-03T06:00:00+00:00       # clear one hour so it runs again
make backfill FROM=2026-12-03T02:00:00+00:00 TO=2026-12-03T05:00:00+00:00
make state                                           # the warehouse's own run log + watermark
```

Retries 3× with exponential backoff (schema-contract violations fail at once, no retries). A task
that fails for good pushes `crm_task_last_failure_timestamp_seconds` to the Pushgateway, marks the
run failed in `ops.load_runs`, and posts to Slack if `SLACK_WEBHOOK_URL` is set. A DeadlineAlert
fires if a run isn't done 45 minutes after it was queued.

## Data quality and monitoring

After every run, 7 SQL checks (freshness, volume, duplicates, null rates, accepted values, star
vs core) are saved to `ops.dq_results`. Tasks push metrics to the Pushgateway; the mock CRM is
scraped at `/metrics`. Alert rules live in `monitoring/prometheus/rules/crm.yml`:

| alert | fires when |
|---|---|
| CrmDataFreshnessLagHigh | newest record in the warehouse more than 2 h behind the source's clock |
| CrmFreshnessMetricMissing / CrmSourceUnreachable | the inputs to freshness are missing |
| CrmZeroRowsTwoRuns | the last 2 hourly runs loaded zero rows |
| CrmQuarantineRateHigh | more than 1% of a run's records failed the contract |
| CrmDagTaskFailed | a task failed for good and no run has succeeded since |
| CrmDeadlineMissed, CrmDqWarning | warnings |

```bash
make test-alerts   # promtool: check the rules and run their unit tests
```

Dashboard: http://localhost:3000/d/crm-pipeline.

## Scam classifier (synthetic labels)

Scores an interaction at first contact, so it only uses what was known then. The current-state
table had later versions baked in (including a "customer reported it" flag), so the pipeline now
also keeps each record's first-seen version (`core.interaction_first_seen`, written with the
MERGE).

```bash
make backfill-first-seen   # MOCK-ONLY: fills first_seen for history by replaying the CRM's clock
make train-model           # time-based split, LR vs LightGBM vs Isolation Forest -> docs/model.md
```

| test set (scam rate 3.0%) | PR-AUC |
|---|---|
| logistic regression | 0.381 |
| **LightGBM** | **0.493** (+0.112 over LR, 95% bootstrap CI +0.104 .. +0.121) |
| Isolation Forest, no labels | 0.119 |
| leaky columns added back (not usable) | 0.605 |

The top-2% review queue catches 34% of scams, and 60% of what it flags is a scam. Full table:
[docs/model.md](docs/model.md).

## The two incidents, reproduced

Reproductions on synthetic data, not UnifyCX's code or data. Each demo runs real
Airflow runs against a sandbox warehouse (`warehouse_demo`, bucket `raw-demo`), checks its own
results, exits non-zero if any check fails, and proves the main warehouse wasn't touched.

```bash
make demo-silent-failure   # ~5 min: green DAG, stale data. Buggy vs fixed, same 3-hour outage
make demo-schema-drift     # ~3 min: unannounced format change. Fail loudly, fix, reprocess from S3
```

| | result (from the committed demo output) |
|---|---|
| silent failure, buggy code | 3 green runs during the outage; watermark jumped to the end of it; **6,619 of 12,505 records lost (53%)** |
| silent failure, fixed code | 3 red runs; watermark held; first run after the outage caught up; **0 lost**, row-for-row equal to the API |
| freshness alert | `CrmDataFreshnessLagHigh` firing 75 s after the third empty run (data lag 3.08 h, watermark lag 5 min) |
| schema drift | 100% of v2 records rejected → runs failed, 0 bad rows loaded; reprocessed from S3 with **0 API calls**; 0 duplicates after re-running an hour |

Postmortems: [docs/incidents/01-silent-failure.md](docs/incidents/01-silent-failure.md),
[docs/incidents/02-schema-drift.md](docs/incidents/02-schema-drift.md).

![Grafana during the silent-failure demo: freshness alert firing, every Airflow run green](docs/images/grafana-silent-failure-demo.jpg)
