# crm-pipeline

> **Synthetic data only.** This is a from-scratch learning rebuild of a pipeline architecture
> I worked on during a 2025 data-engineering internship at a customer-service company. It
> contains none of that company's code or data. Every record here is generated.

An hourly pipeline that pulls customer-interaction records from a CRM REST API, lands them raw
in S3, validates them against a schema contract, loads them incrementally into a warehouse
(watermark + MERGE), models them as a star schema, and monitors freshness and quality. The
records feed a scam/spam classifier.

**Status:** Phase 4 (mock CRM API → async extractor → S3 raw zone → schema contract → watermark + MERGE into Postgres → star schema). Later phases fill in each stage. `LEARNING.md` explains every
piece as it is built.

## Quickstart

Needs Docker and [uv](https://docs.astral.sh/uv/).

```bash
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
