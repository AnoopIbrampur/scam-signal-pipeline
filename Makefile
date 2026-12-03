.PHONY: help up down clean ps logs test lint format demo-silent-failure demo-schema-drift benchmark

help:  ## List targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-22s %s\n", $$1, $$2}'

up:  ## Build and start every service, wait until all are healthy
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

clean:  ## Stop services AND delete all data volumes
	docker compose down -v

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

demo-silent-failure:  ## Reproduce incident 1 (Phase 8)
	@echo "Not built yet: arrives in Phase 8."

demo-schema-drift:  ## Reproduce incident 2 (Phase 8)
	@echo "Not built yet: arrives in Phase 8."

benchmark:  ## Concurrency benchmark (needs `make up`); writes docs/benchmarks.md
	PYTHONPATH=. uv run python scripts/benchmark_concurrency.py
