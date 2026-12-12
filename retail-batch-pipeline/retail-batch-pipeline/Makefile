.PHONY: setup up down clean run demo test lint

PYTHON ?= python3
LOAD_DATE ?= 2026-11-06
BATCH ?= 1

setup:
	@if [ ! -f .env ]; then cp .env.example .env && echo "Created .env from .env.example"; fi
	$(PYTHON) -m pip install -r requirements.txt

up:
	docker compose --env-file .env up -d --wait

down:
	docker compose down

clean:
	docker compose down -v
	rm -rf .cache dbt_project/target dbt_project/dbt_packages dbt_project/logs

run:
	$(PYTHON) run_pipeline.py --load-date $(LOAD_DATE) --batch $(BATCH)

demo:
	$(PYTHON) run_pipeline.py --demo

test:
	$(PYTHON) -m pytest -v tests/

lint:
	ruff check src/ tests/ run_pipeline.py
