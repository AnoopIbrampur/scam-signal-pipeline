.PHONY: help up down clean ps logs test lint format land show load reprocess full-reload state psql star benchmark-load benchmark-queries backfill-first-seen train-model load-history \
	demo-silent-failure demo-schema-drift benchmark dag-check dag-test init-watermark unpause pause runs rerun-hour backfill test-alerts

# Local-dev settings for commands run on the host (compose sets the same inside containers).
export CRM_API_URL ?= http://localhost:8000
export S3_ENDPOINT_URL ?= http://localhost:8333
export AWS_ACCESS_KEY_ID ?= localdev
export AWS_SECRET_ACCESS_KEY ?= localdev-secret
export AWS_DEFAULT_REGION ?= us-east-1
export RAW_BUCKET ?= raw
export WAREHOUSE_DSN ?= postgresql://warehouse:warehouse@localhost:5434/warehouse
export PYTHONPATH := .

help:  ## List targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-22s %s\n", $$1, $$2}'

up: .env  ## Build and start every service, wait until all are healthy
	docker compose up -d --build --wait
	@echo ""
	@echo "  Mock CRM API   http://localhost:8000/docs"
	@echo "  Airflow        http://localhost:8080"
	@echo "  S3 filer UI    http://localhost:8888   (S3 API on :8333)"
	@echo "  Prometheus     http://localhost:9090"
	@echo "  Pushgateway    http://localhost:9091"
	@echo "  Grafana        http://localhost:3000"
	@echo "  Warehouse      postgresql://warehouse:warehouse@localhost:5434/warehouse"

down:  ## Stop services (keeps data volumes)
	docker compose down

clean:  ## Stop services AND delete all data volumes (and .env: next `make up` picks a new start)
	docker compose down -v
	rm -f .env

ps:  ## Show service status
	docker compose ps

logs:  ## Tail logs from all services
	docker compose logs -f --tail=50

test:  ## Run the test suite
	uv run pytest -q

lint:  ## Lint and check formatting
	uv run ruff check .
	uv run ruff format --check .

format:  ## Auto-fix lint and formatting
	uv run ruff check --fix .
	uv run ruff format .

land:  ## Extract + land raw: make land HOUR=2026-12-02T10:00Z [HOURS=24]
	uv run python -m pipeline.cli extract-land --hour $(HOUR) --hours $(or $(HOURS),1)

show:  ## Print an hour's manifest: make show HOUR=2026-12-02T10:00Z
	uv run python -m pipeline.cli show --hour $(HOUR)

load:  ## Incremental run(s): make load HOUR=2026-12-02T00:00Z [HOURS=24]
	uv run python -m pipeline.cli load --hour $(HOUR) --hours $(or $(HOURS),1)

reprocess:  ## Re-validate + re-merge an hour from S3: make reprocess HOUR=...
	uv run python -m pipeline.cli reprocess --hour $(HOUR)

load-history:  ## Full reload of the mock's whole timeline up to now (fresh clone: run first)
	@SINCE=$$(curl -s $(CRM_API_URL)/admin/state | python3 -c \
		'import sys, json; print(json.load(sys.stdin)["dataset"]["timeline_start"].replace(" ", "T") + "Z")'); \
	UNTIL=$$(date -u +%Y-%m-%dT%H:00Z); \
	echo "full reload $$SINCE .. $$UNTIL"; \
	uv run python -m pipeline.cli full-reload --since $$SINCE --until $$UNTIL

full-reload:  ## Rebuild target from the API: make full-reload SINCE=... UNTIL=...
	uv run python -m pipeline.cli full-reload --since $(SINCE) --until $(UNTIL)

state:  ## Show watermark and recent runs
	uv run python -m pipeline.cli state

star:  ## Rebuild the star schema from core
	uv run python -c "from pipeline import warehouse as wh, star; print(star.build_star(wh.connect()))"

psql:  ## Open a SQL shell on the warehouse
	docker compose exec postgres psql -U warehouse -d warehouse

ENV_SCRIPT = from datetime import datetime, timedelta, UTC; \
	n = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(hours=3); \
	print(f'CRM_DAG_START_DATE={n.isoformat()}')

.env:  ## First setup only: the DAG's start date, 3 hours ago (fixed from then on)
	@python3 -c "$(ENV_SCRIPT)" > .env
	@cat .env

AIRFLOW = docker compose exec -T airflow airflow
DAG = crm_customers_hourly

dag-check:  ## Parse the DAG inside Airflow and show any import errors
	$(AIRFLOW) dags list-import-errors
	$(AIRFLOW) tasks list $(DAG)

dag-test:  ## One run in-process; loads the last full hour before HOUR (after the start date)
	docker compose exec -T -e DAGRUN_DEADLINE_MINUTES=0 airflow airflow dags test $(DAG) $(HOUR)

init-watermark:  ## Hand off from a full reload: start the watermark at core's newest row
	uv run python -m pipeline.cli init-watermark

unpause:  ## Let the scheduler run the DAG (and catch up from its start date)
	$(AIRFLOW) dags unpause $(DAG)

pause:  ## Stop scheduling new runs
	$(AIRFLOW) dags pause $(DAG)

runs:  ## Recent DAG runs and their data intervals
	$(AIRFLOW) dags list-runs $(DAG) -o table

rerun-hour:  ## Clear one run so it runs again: make rerun-hour HOUR=2026-12-03T07:00:00+00:00
	$(AIRFLOW) tasks clear $(DAG) -s $(HOUR) -e $(HOUR) -y

backfill:  ## Re-run a range of hours (DAG must be unpaused): make backfill FROM=... TO=...
	$(AIRFLOW) backfill create --dag-id $(DAG) --from-date $(FROM) --to-date $(TO) \
		--reprocess-behavior completed --max-active-runs 1

PROMTOOL = docker run --rm -v "$(CURDIR)/monitoring/prometheus:/etc/prometheus:ro" \
	-w /etc/prometheus/tests --entrypoint promtool prom/prometheus:v3.5.0

test-alerts:  ## Check the Prometheus alert rules and run their unit tests (promtool)
	$(PROMTOOL) check rules /etc/prometheus/rules/crm.yml
	$(PROMTOOL) test rules crm_rules_test.yml

demo-silent-failure:  ## Reproduce incident 1: green DAG, stale data (needs `make up`, ~5 min)
	uv run python scripts/demo_silent_failure.py

demo-schema-drift:  ## Reproduce incident 2: unannounced schema change (needs `make up`, ~3 min)
	uv run python scripts/demo_schema_drift.py

backfill-first-seen:  ## MOCK-ONLY: fill core.interaction_first_seen for history (~5 min)
	uv run python scripts/backfill_first_seen.py

train-model:  ## Train + compare the scam models, write docs/model.md (needs loaded warehouse)
	uv run python -m scam_model.train

benchmark:  ## Concurrency benchmark (needs `make up`); writes docs/benchmarks.md
	uv run python scripts/benchmark_concurrency.py

benchmark-queries:  ## Flat table vs star schema query timings (needs loaded warehouse)
	uv run python scripts/benchmark_queries.py

benchmark-load:  ## Incremental vs full reload benchmark (needs `make up`, ~2 min)
	uv run python scripts/benchmark_load.py
