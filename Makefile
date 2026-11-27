PYTHON ?= .venv/bin/python
PYTEST ?= .venv/bin/pytest
RUFF ?= .venv/bin/ruff

.PHONY: help test lint pipeline bench serve mcp docker-up docker-down clean

help:
	@echo "Targets: test, lint, pipeline, bench, serve, mcp, docker-up, docker-down, clean"

lint:
	$(RUFF) check src tests benchmarks

test:
	$(PYTEST) -v

pipeline:
	$(PYTHON) -m streaming_lakehouse_rag.cli run-pipeline --events 500 --duplicate-rate 0.15

bench:
	$(PYTHON) -m streaming_lakehouse_rag.cli benchmark --events 1000 --updates 100

serve:
	.venv/bin/uvicorn streaming_lakehouse_rag.api:app --reload --port 8000

mcp:
	$(PYTHON) -m streaming_lakehouse_rag.mcp_server

docker-up:
	docker compose up -d --build

docker-down:
	docker compose down -v

clean:
	rm -rf data warehouse lancedb_data dbt_project/target dbt_project/logs .pytest_cache .ruff_cache
