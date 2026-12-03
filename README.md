# scam-signal-pipeline

> **Synthetic data only.** This is a from-scratch learning rebuild of a pipeline architecture
> I worked on during my summer 2025 data-engineering internship at UnifyCX. It contains none of
> UnifyCX's code or data, and isn't affiliated with or endorsed by UnifyCX. Every record here
> is generated.

An hourly pipeline that pulls customer-interaction records from a CRM REST API, lands them raw
in S3, validates them against a schema contract, loads them incrementally into a warehouse
(watermark + MERGE), models them as a star schema, and monitors freshness and quality. The
records feed a scam/spam classifier.

**Status:** Phase 9 (mock CRM API → async extractor → S3 raw zone → schema contract → watermark + MERGE into Postgres → star schema, scheduled hourly by an Airflow DAG, with data-quality checks, Prometheus alerts and a Grafana dashboard; both incidents reproduced with self-checking demos; a scam classifier trained on point-in-time features). Later phases fill in each stage. `LEARNING.md` explains every
piece as it is built.

## Quickstart

Needs Docker and [uv](https://docs.astral.sh/uv/).

```bash
git clone https://github.com/AnoopIbrampur/scam-signal-pipeline.git
cd scam-signal-pipeline
make up      # build + start everything, waits until healthy
make test    # run tests
make down    # stop (make clean also deletes data)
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

Reproductions on synthetic data, not the original company's code or data. Each demo runs real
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
