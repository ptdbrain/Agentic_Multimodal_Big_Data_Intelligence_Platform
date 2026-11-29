.PHONY: help up down demo simulate test test-unit acceptance-kafka benchmark health dag metrics reset lint

VOLUME ?= 5000
RATE ?= 0
COMPOSE_ENV ?= $(firstword $(wildcard .env ../.env))
COMPOSE = docker compose $(if $(COMPOSE_ENV),--env-file "$(COMPOSE_ENV)",)

help:
	@echo "SentinelAI Platform Management Commands:"
	@echo "  make up         - Start all Docker infrastructure services"
	@echo "  make down       - Stop all Docker infrastructure services"
	@echo "  make demo       - Execute complete end-to-end data pipeline"
	@echo "  make simulate   - Simulate pushing existing dataset with 3V (VOLUME=5000 RATE=0)"
	@echo "  make test       - Run full pytest verification suite"
	@echo "  make test-unit  - Run isolated unit test suite (pytest -m "unit and not spark and not integration and not live" -v)"
	@echo "  make lint       - Run syntax compilation and ruff static analysis"
	@echo "  make benchmark  - Run 3V Big Data benchmark suite"
	@echo "  make health     - Run infrastructure connectivity health checks"
	@echo "  make dag        - Run Airflow pipeline DAG standalone"
	@echo "  make metrics    - Export Prometheus observability metrics"
	@echo "  make reset      - Clean local data lake and reset database"

up:
	$(COMPOSE) up -d

down:
	$(COMPOSE) down

demo:
	python scripts/run_e2e_pipeline.py

simulate:
	python scripts/simulate_dataset_ingestion.py --volume $(VOLUME) --rate $(RATE)

lint:
	python -m compileall -q .
	ruff check .

test:
	python -m pytest -v

test-unit:
	python -m pytest -m "unit and not spark and not integration and not live" -v

acceptance-kafka:
	python scripts/verify_kafka_bronze_acceptance.py

benchmark:
	python scripts/benchmark.py $(BENCHMARK_ARGS)

health:
	python scripts/health_check.py

dag:
	python orchestration/dags/sentinel_daily_pipeline.py

metrics:
	python monitoring/metrics_exporter.py

reset:
	python -c "import shutil, pathlib; [shutil.rmtree(p, ignore_errors=True) for p in pathlib.Path('storage/datalake').glob('*') if p.is_dir() and p.name != 'quarantine']; print('Data Lake tiers reset.')"


.PHONY: test-spark test-integration test-live
test-spark:
	python -m pytest -m "spark and not integration and not live" -v

test-integration:
	python -m pytest -m "integration and not airflow and not live" -v

test-live:
	python -m pytest -m live -v
