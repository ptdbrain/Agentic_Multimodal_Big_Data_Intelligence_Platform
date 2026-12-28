# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Layout

The Git root holds only repository config (`.github/`, `.env`, `.env.example`, `.gitignore`). All source lives in `btl/` (SentinelAI, an e-commerce big data platform). **Run every command from `btl/`.** CI runs all steps there too (`defaults.run.working-directory: btl`, enforced by `tests/test_repository_layout.py`). `slide/` holds untracked course lecture PDFs, not project code. `btl/AGENTS.md` has the style and commit conventions: scoped Conventional Commits such as `feat(etl): ...` or `fix(operations): ...`.

Config loading (`btl/config/settings.py`) reads `btl/.env` first, then the parent Git root's `.env`. Existing environment variables win. `make up`/`make down` use the same priority. Host endpoints and Docker service endpoints are separate variables (`KAFKA_BOOTSTRAP_SERVERS` vs `*_DOCKER`; Kafka on the host is `localhost:9094`).

## Commands

Supported runtime: Python 3.11, Java 17, Spark 3.5.0 (`pyspark==3.5.0`, `pyarrow==14.0.2`, `numpy<2`). Newer pandas, NumPy or PyArrow versions are not the tested Spark serialization stack.

```bash
pip install -r requirements.txt          # + requirements-airflow.txt for Airflow tests
make lint                                # compileall + ruff (only E9/F63/F7/F82 enabled, line length 120)
make test-unit                           # pytest -m "unit and not spark and not integration and not live"; no JVM/services
make test-spark                          # local JVM; CI sets SPARK_MASTER=local[2] SPARK_LOCAL_IP=127.0.0.1 RUNTIME_MODE=test
make test-integration                    # needs real Kafka, MinIO, PostgreSQL, Elasticsearch
make test-live                           # hits public network sources
pytest tests/integration/test_airflow_execution.py -v   # needs dedicated Airflow metadata DB + LocalExecutor
pytest tests/test_spark_etl.py::test_name -v            # single test
make up / make down / make health        # docker-compose.yml: kafka, minio, spark, postgres, elasticsearch
make demo                                # scripts/run_e2e_pipeline.py (6 stages)
streamlit run dashboard/app.py
```

Pytest markers are `unit`, `spark`, `integration`, `airflow` and `live`. Every new test must carry the right marker, or it will be skipped or misrouted by the Make targets. The `spark_session` fixture fails, rather than skips, when the JVM is unavailable. Do not report excluded gates as passing.

MinIO is built from source (`docker compose build minio`, `docker/minio.Dockerfile`). The build needs network access. `docker-compose.operations.yml` (Prometheus, Alertmanager, Grafana, host networking) and `docker-compose.resilience.yml` (3-broker KRaft + 2 Spark workers for chaos drills) are separate optional stacks.

`make reset` deletes local lake data.

## Runtime modes (central concept)

`RUNTIME_MODE` is one of `integration` (default), `production`, `local` or `test`. It decides the backends through `settings.set_runtime_mode()`:
- `integration`/`production` use MinIO (`storage/minio_backend.py`) and PostgreSQL.
- `local`/`test` use `LocalBackend` under `storage/datalake/` and SQLite.

The codebase **never silently falls back**. A service failure in integration mode must raise. It must not degrade to local storage, synthetic data or an in-memory search index. Local fallbacks such as `SparkGoldBuilder(allow_local_fallback=True)` and `ALLOW_LOCAL_ANALYTICS_FALLBACK` are opt-in, local/test only, and apply only to typed missing-path errors. Keep that behavior when changing I/O code.

The autouse fixture in `tests/conftest.py` resets the global `settings` and `storage` singletons and `os.environ` for each test. Tests run in `test` mode, or `integration` mode when marked, with a per-test `tmp_path` lake and SQLite DB. Code should go through the `storage` singleton (`storage/storage_manager.py`) and `settings`, not hard-coded paths, so this isolation keeps working.

## Data flow

Commerce pipeline, orchestrated by `scripts/run_e2e_pipeline.py` and the Airflow DAG `orchestration/dags/sentinel_daily_pipeline.py` (tasks: start → collect_and_publish → spark_batch → data_quality → gold_analytics → warehouse_upsert → finish):

1. **Ingestion** (`ingestion/`): crawlers (`crawler/registry.py`: tiki, lazada, generic_html, mock), API collector and file loader (JSON/JSONL/CSV/Parquet). Records are validated against JSON Schemas in `data/schemas/` (`validator.py`, `versioning.py`).
2. **Kafka** (`kafka/`): `StreamProducer` wraps payloads in envelopes with a deterministic SHA-256 `event_id` and sends them to `raw.products|reviews|prices|events|articles`. `RawConsumer` writes to Bronze and commits offsets **only after** the write succeeds. Malformed messages go to the DLQ (`scripts/replay_dlq.py`).
3. **Spark batch** (`spark/batch/spark_etl_job.py`, `SparkBatchETLJob`): Bronze → clean/normalize/validate → cross-batch dedup against existing Silver → Silver Parquet. Bad rows go to `quarantine/` with reasons. A pandas twin (`batch_etl_job.py`, `spark/etl/`) must stay semantically identical, including half-up rounding and price/timestamp parsing. Contract tests compare the two engines.
4. **DQ gate** (`spark/quality/`): measured received/valid/duplicate/missing/score fields. Unknown measurements cannot authorize Gold. In integration/production, `build_all` always requires a current run ID and a passing DQ report.
5. **Gold** (`spark/analytics/gold_builder.py`): four daily marts (product, brand, category, price) plus anomaly events. Every mart carries `run_id`, `source_run_id`, `data_as_of` and `time_available`. The group is published under a lock with a generation manifest. Empty results are written as typed empty snapshots.
6. **Serving**: `database/warehouse.py` (`WarehouseManager`) writes all marts in one transaction. Daily marts are full snapshots; DQ and anomaly tables keep history. `dashboard/db_connector.py` holds one read snapshot per connection, so related loaders must share a connection.

Article/web-content pipeline (separate schema, pandas ETL and tables): `scripts/run_article_pipeline.py` → `orchestration/article_pipeline.py` → `spark/batch/article_etl.py`. Streaming: `scripts/run_streaming.py --mode spark|simulator` (`spark/streaming/spark_streaming_job.py` for Kafka Structured Streaming; `streaming_job.py` is a local simulator, not proof of Kafka streaming).

## Invariants to preserve

- **Source provenance**: every record carries `source_group` (`marketplace`, `web_content`, `simulation`, `unverified`) and `acquisition_method` (`ingestion/provenance.py`). Real and generated commerce must not mix in one generation; SQL and Silver guards reject it. Never relabel a snapshot replay or generated data as live collection. The dashboard shows verified real data by default.
- **Clocks**: observation time (`review_date`, `created_at`, price `timestamp`) is kept separate from ingestion time. Invalid values become null with `normalization_errors`; they are not coerced. With `STRICT_ANALYTICS_TIME=true` (the default), untimed reviews are excluded from daily Gold.
- **Unknown ≠ zero**: missing metrics, currency, lag or DQ stay null/NaN/`Unavailable`. There is no implicit VND conversion; commerce marts need one observed currency per namespace.
- **Concurrency**: canonical outputs are written under a durable run lease (`orchestration/run_manifest.py`, `@canonical_writer`) and per-path locks (`storage/write_lock.py`). Do not steal a crashed run's lease. Lakehouse tables (`storage/lakehouse.py`) use a separate SQL catalog (SQLite locally, PostgreSQL with MinIO). This is a custom format, not Delta Lake.
- **Operations tooling** (`operations/`, `scripts/backup_ops.py`, `kafka_maintenance.py`, `migrate_stream_state.py`, `plan_identity_migration.py`, `migrate_lakehouse_metadata.py`) follows a plan → apply/verify → promote/rollback pattern. Plan files are created exclusively and pin SHA-256 inventories, and old checkpoints and evidence are never edited or overwritten. Most commands dry-run by default and need `--apply` or an explicit plan. Benchmark and report scripts refuse existing output paths, so always pass a new output location.

## Docs

`btl/docs/` holds the reference material: `processing_analytics.md` (ETL/Gold/anomaly contracts), `runbook.md`, `operations-*.md` (backup, Kafka, migration, monitoring) and `data_contracts.md`/`data_dictionary/`. `docs/reports/` holds dated verification evidence (JUnit XML/JSON). Add new evidence as new dated files; do not overwrite existing ones.
