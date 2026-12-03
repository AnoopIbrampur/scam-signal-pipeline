# crm-pipeline

> **Synthetic data only.** This is a from-scratch learning rebuild of a pipeline architecture
> I worked on during a 2025 data-engineering internship at a customer-service company. It
> contains none of that company's code or data. Every record here is generated.

An hourly pipeline that pulls customer-interaction records from a CRM REST API, lands them raw
in S3, validates them against a schema contract, loads them incrementally into a warehouse
(watermark + MERGE), models them as a star schema, and monitors freshness and quality. The
records feed a scam/spam classifier.

**Status:** Phase 0 (skeleton). Later phases fill in each stage. `LEARNING.md` explains every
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
