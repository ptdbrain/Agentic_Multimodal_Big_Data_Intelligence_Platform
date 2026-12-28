# System Review Remediation & Phase 1 Closeout Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans or superpowers:subagent-driven-development to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Fix all Critical and High reliability, parity, CI/lint, serving, and operational bugs uncovered during the full-system review, close out Phase 1 operational documentation with factual 633-hour evidence for the thesis defense, clean up the Git root, and merge `feat/de-completion` cleanly into `main`.

**Architecture:** Keep SentinelAI's core fail-closed, provenance-isolated, and single-currency invariants intact while repairing boundary defects: decouple Kafka wire polling from JSON deserialization with offset rollback on sink error; mirror DLQ writes to durable lake storage; eliminate pandas `NaN` currency fabrication and PostgreSQL `anomaly_events` overflow/untimed crashes; isolate multi-schema PostgreSQL queries and read-only Prometheus scrapes; complete Airflow stage checkpointing and schema-aware Docker backups; and enforce 100% pytest marker and Ruff coverage in CI.

**Tech Stack:** Python 3.11, Apache Spark 3.5.0 (Java 17), Kafka (`kafka-python` 3.0.11), MinIO, PostgreSQL / SQLite, Elasticsearch, Streamlit, Apache Airflow, Prometheus / Alertmanager, Pytest, Ruff.

**Spec:** `/home/ptdbrain/.gemini/antigravity-cli/brain/eb993892-8b37-419c-ae3d-9873ef18f374/system_review.md`

## Global Constraints

- Run all Python, Make, Ruff, and Pytest commands from `btl/` using `../.runtime/de-project-venv/bin/python` (Python 3.11.17) and `JAVA_HOME=../.runtime/java17` for Spark gates.
- Preserve strict `RUNTIME_MODE` fail-closed behavior (`integration`/`production` never silently fall back to local files, SQLite, synthetic data, or in-memory search).
- Preserve source provenance (`marketplace`, `web_content`, `simulation`, `unverified`), observation-vs-ingestion clock separation, and `Unknown != zero`.
- Never delete or overwrite existing dated files in `btl/docs/reports/`; add new evidence as new dated files.
- Never delete user presentation/report/course files (`slide/`, `*.docx`, `*.pptx`) on disk when cleaning up Git status.
- Follow scoped Conventional Commits (`fix(ci): ...`, `fix(kafka): ...`, `fix(etl): ...`, `fix(serving): ...`, `fix(operations): ...`, `docs(acceptance): ...`).

## Review Focus

1. Malformed non-UTF8 or truncated JSON bytes on a Kafka partition followed by valid messages in the same poll batch must send only the corrupt offset to DLQ, write valid messages to Bronze, and commit offsets past both.
2. Pandas DataFrames containing mixed `None`, `np.nan`, `pd.NA`, and `pd.NaT` in `currency` and optional timestamp fields must produce `None` (never `"NAN"`/`"NAT"` or `NaTType.strftime` errors) identically across `EntityNormalizer`, `require_single_currency`, and `GoldAggregator`.
3. Multi-schema PostgreSQL deployments (`search_path`) where one schema already has `products` and a second schema is completely empty must neither leak column definitions across schemas during `WarehouseManager.upsert_dataframe` nor abort `DashboardDB`'s `REPEATABLE READ` transaction on `get_kpi_summary()`.
4. Airflow `sentinel_daily_pipeline` runs failing mid-DAG (e.g., at `gold_analytics` or `warehouse_upsert`) must have contiguous verified stage checkpoints in `RunManifest` so `plan_recovery(..., action="resume")` + `apply_recovery(...)` resumes at the failed stage rather than restarting from `start`.
5. `scripts/backup_docker_owner.py` and `operations/backup.py` against a single-DB schema-isolated stack (`sentinel_dw?options=-csearch_path%3Dairflow`) must query `airflow.dag`/`airflow.dag_run` without `UndefinedTable` and dump/restore `warehouse` and `airflow` without duplicate whole-DB destination collisions.

---

### Task 1: CI Gate, Pytest Markers & Lint Scope Remediation (`H10` + `pyproject.toml`)

**Files:**
- Modify: `btl/pyproject.toml`
- Modify: `.github/workflows/ci.yml`
- Modify: `btl/tests/test_analytics_rollout_flags.py`
- Modify: `btl/tests/test_docker_owner_backup.py`
- Modify: `btl/tests/test_gold_empty_generation.py`
- Modify: `btl/tests/test_gold_engine_contract.py`
- Modify: `btl/tests/test_normalization_contract.py`
- Modify: `btl/tests/test_required_schema_validation.py`
- Modify: `btl/tests/test_statistical_sample_contract.py`
- Modify: `btl/tests/test_stream_checkpoint_drain.py`
- Create: `btl/tests/test_ci_marker_completeness.py`

**Interfaces:**
- Produces: `test_every_collected_test_belongs_to_a_declared_gate`, `test_ruff_config_does_not_exclude_storage_python_sources`, `test_ci_integration_gate_does_not_restrict_test_paths` in `btl/tests/test_ci_marker_completeness.py`.

- [ ] **Step 1: Write failing CI/marker/lint audit tests in `btl/tests/test_ci_marker_completeness.py`**
  Assert: (a) pytest collection with `-m "not unit and not spark and not integration and not airflow and not live and not docker"` collects `0` items; (b) `pyproject.toml` `[tool.ruff] exclude` does not contain bare `"storage"`; (c) `.github/workflows/ci.yml` runs integration tests across all `tests/` (no narrow path list skipping `tests/test_e2e.py`), installs `apache2-utils`, and validates `datasets-alerts.yml` with `promtool`.
- [ ] **Step 2: Run test to verify RED**
  Run: `cd btl && ../.runtime/de-project-venv/bin/python -m pytest tests/test_ci_marker_completeness.py -v`
  Expected: FAIL (56 unmarked tests collected, `"storage"` in ruff exclude, CI integration path mismatch).
- [ ] **Step 3: Fix `pyproject.toml`, `.github/workflows/ci.yml`, and add `pytest.mark.unit` to the 8 test files**
- [ ] **Step 4: Run test and `ruff check .` to verify GREEN**
  Run: `cd btl && ../.runtime/de-project-venv/bin/ruff check . && ../.runtime/de-project-venv/bin/python -m pytest tests/test_ci_marker_completeness.py -v`
  Expected: PASS (`0` unmarked tests, `storage/*.py` linted cleanly).
- [ ] **Step 5: Commit**
  `git commit -m "fix(ci): enforce full pytest marker routing, storage ruff linting and CI integration coverage"`

---

### Task 2: Kafka `RawConsumer` Deserialization/Offset Safety, DLQ Lake Mirroring & Cursor/Replay Fixes (`C1`, `C2`, `H1`, `H2`)

**Files:**
- Modify: `btl/kafka/consumers/raw_consumer.py`
- Modify: `btl/kafka/dlq/dead_letter.py`
- Modify: `btl/scripts/replay_dlq.py`
- Modify: `btl/ingestion/review_cursor.py`
- Modify: `btl/kafka/producers/replay_engine.py`
- Modify: `btl/tests/conftest.py`
- Modify: `btl/tests/test_dlq_replay_integrity.py`
- Modify: `btl/tests/test_review_cursor.py`
- Create: `btl/tests/test_raw_consumer_resilience.py`

**Interfaces:**
- Produces:
  - `RawConsumer._decode_wire_record(record)` decoding bytes inside `_consume_batch_once` and routing corrupt UTF-8/JSON payloads to `dlq_handler.send_to_dlq(error_type="DESERIALIZATION_ERROR", ...)` without crashing `poll()`, plus partition `seek()` rollback (with `close()` fallback) on Bronze/DLQ write exceptions.
  - `DeadLetterQueueHandler.send_to_dlq(..., mirror_to_storage=True)` persisting durable lake `bronze/dead-letter` JSON alongside Kafka `"dead-letter"` delivery in integration/production; `replay_dlq._json_safe_payload(item)` converting `pd.Timestamp` / `np.ndarray` cleanly.
  - `collect_review_delta` advancing safely past page-boundary anchors when `max_pages=1` without livelocking or losing shifted reviews.
  - `ReplayEngine.replay_dataset(..., override_timestamps: bool = False)` preserving observation timestamps by default and tagging `acquisition_method="snapshot_replay"` when replaying `"live"` records.

- [ ] **Step 1: Write failing unit tests in `btl/tests/test_raw_consumer_resilience.py`, `btl/tests/test_dlq_replay_integrity.py`, and `btl/tests/test_review_cursor.py`**
  Cover: (a) malformed UTF-8 / truncated JSON bytes in `poll()` routed to DLQ while sibling valid records write to Bronze and commit; (b) `save_raw_batch` failure rolls back `consumer.seek(tp, first_offset)` so retry re-processes the failed batch instead of skipping offsets; (c) integration-mode `DeadLetterQueueHandler` with live Kafka producer still writes durable `bronze/dead-letter` lake files discoverable by `replay_dlq_messages`, and Parquet quarantine rows containing `pd.Timestamp` and `np.ndarray` serialize without `TypeError`; (d) `collect_review_delta(..., max_pages=1)` makes forward progress across 3 pages to completion instead of livelocking on page 1; (e) `ReplayEngine.replay_dataset` preserves original `review_date` / deterministic `event_id` and relabels `"live"` -> `"snapshot_replay"`.
- [ ] **Step 2: Run tests to verify RED**
  Run: `cd btl && ../.runtime/de-project-venv/bin/python -m pytest tests/test_raw_consumer_resilience.py tests/test_dlq_replay_integrity.py tests/test_review_cursor.py -v`
  Expected: FAIL on all 5 new regression tests.
- [ ] **Step 3: Implement fixes in `raw_consumer.py`, `dead_letter.py`, `replay_dlq.py`, `review_cursor.py`, `replay_engine.py`, and reset `dlq_handler` in `tests/conftest.py`**
- [ ] **Step 4: Run tests to verify GREEN**
  Run: `cd btl && ../.runtime/de-project-venv/bin/python -m pytest tests/test_raw_consumer_resilience.py tests/test_dlq_replay_integrity.py tests/test_review_cursor.py tests/test_consumer_startup.py tests/test_stage2_consume_progress.py -v`
  Expected: PASS.
- [ ] **Step 5: Commit**
  `git commit -m "fix(kafka): isolate wire deserialization, rollback failed poll offsets and mirror DLQ to lake"`

---

### Task 3: Pandas `NaN`/`NaT` Normalization Parity, PostgreSQL `anomaly_events` Schema Safety & Advisory Write-Lock Hardening (`C3`, `C4`, `H6`)

**Files:**
- Modify: `btl/spark/etl/normalizer.py`
- Modify: `btl/analytics/currency.py`
- Modify: `btl/analytics/anomaly/price_anomaly.py`
- Modify: `btl/database/schema.sql`
- Modify: `btl/database/warehouse.py`
- Modify: `btl/storage/write_lock.py`
- Modify: `btl/tests/test_currency_integrity.py`
- Modify: `btl/tests/test_temporal_anomalies.py`
- Modify: `btl/tests/test_write_lock.py`

**Interfaces:**
- Produces:
  - `EntityNormalizer.normalize_currency` returning `fallback` (`None`) for `np.nan`, `pd.NA`, `pd.NaT`, and `"nan"`/`"nat"`/`"none"`/`"null"` strings; `normalize_timestamp` and `normalize_record` treating `pd.isna` values as missing (`None`) without `INVALID_*` errors or `NaTType` crashes.
  - `anomaly_events.score DOUBLE PRECISION NOT NULL` in `schema.sql` + PostgreSQL migration `ALTER TABLE anomaly_events ALTER COLUMN score TYPE DOUBLE PRECISION` in `WarehouseManager._migrate_anomaly_schema`; untimed price rows (`pd.isna(times)`) skipped in `PriceAnomalyDetector`.
  - `write_lock` setting `conn.autocommit = True` and locking via 64-bit two-int `pg_advisory_lock(hashtext('sentinel-write-lock'), hashtext(%s))`.

- [ ] **Step 1: Write failing tests in `btl/tests/test_currency_integrity.py`, `btl/tests/test_temporal_anomalies.py`, and `btl/tests/test_write_lock.py`**
  Cover: (a) `EntityNormalizer.normalize_currency(float('nan')) is None`, `require_single_currency` with mixed `[None, np.nan, pd.NA]` returns `None`, `GoldAggregator` stamps `currency=None` (not `"NAN"`), and `EntityNormalizer.normalize_record` handles `review_date=np.nan` and `review_date=pd.NaT` cleanly; (b) `PriceAnomalyDetector` skips untimed (`timestamp=None`/`np.nan`) rows instead of emitting `"None"`/`"NaT"` timestamps, handles `>= 20x` spikes (`score >= 1000`), and `schema.sql` / `_migrate_anomaly_schema` uses `DOUBLE PRECISION` rather than `NUMERIC(5, 2)`; (c) remote `s3a://` `write_lock` enables `autocommit = True` and uses two-key `pg_advisory_lock`.
- [ ] **Step 2: Run tests to verify RED**
  Run: `cd btl && ../.runtime/de-project-venv/bin/python -m pytest tests/test_currency_integrity.py tests/test_temporal_anomalies.py tests/test_write_lock.py -v`
  Expected: FAIL.
- [ ] **Step 3: Implement fixes in `normalizer.py`, `currency.py`, `price_anomaly.py`, `schema.sql`, `warehouse.py`, and `write_lock.py`**
- [ ] **Step 4: Run tests to verify GREEN**
  Run: `cd btl && ../.runtime/de-project-venv/bin/python -m pytest tests/test_currency_integrity.py tests/test_temporal_anomalies.py tests/test_write_lock.py tests/test_normalization_contract.py -m "unit" -v`
  Expected: PASS.
- [ ] **Step 5: Commit**
  `git commit -m "fix(etl): prevent NaN currency fabrication, anomaly score overflow and idle advisory-lock transactions"`

---

### Task 4: Multi-Schema Warehouse, Dashboard Empty-Schema Transaction Safety, SQL Pushdown & Serving Resilience (`C5`, `H3`, `H4`, `H5`, `H8`, `H9`)

**Files:**
- Modify: `btl/database/warehouse.py`
- Modify: `btl/database/export_gold.py`
- Modify: `btl/dashboard/db_connector.py`
- Modify: `btl/dashboard/views/home.py`
- Modify: `btl/dashboard/pages/10_Streaming.py`
- Modify: `btl/dashboard/pages/11_Search.py`
- Modify: `btl/serving/search.py`
- Modify: `btl/serving/store.py`
- Modify: `btl/serving/ownership.py`
- Modify: `btl/serving/price_stream.py`
- Modify: `btl/serving/notifications.py`
- Modify: `btl/tests/test_search_worker.py`
- Modify: `btl/tests/test_price_alert_stream.py`
- Modify: `btl/tests/test_business_notifications.py`
- Modify: `btl/tests/test_stream_serving.py`
- Create: `btl/tests/test_serving_warehouse_resilience.py`

**Interfaces:**
- Produces:
  - `DashboardDB.count_table(table: str) -> int`; empty-schema safe `get_kpi_summary()` & `get_data_quality_metrics()` with transaction rollback safety in `query()`.
  - `WarehouseManager.upsert_dataframe` filtering `information_schema.columns` by `table_schema = current_schema()`; `export_gold_to_db` acquiring `writer_admission` fence and archiving lineage receipts outside the SQL write lock where safe (or under `writer_admission`).
  - `SearchWorker` excluding `'superseded'` from polling, cleaning up failed/retired indices, and `11_Search.py` querying the `-read` alias with optional `min_rating` (`0.0` = all reviews including `NULL` ratings).
  - `ServingStore.stream_progress` preserving prior non-null `watermark` when omitted; `acquire_stream_owner` rolling back aborted transactions before `pg_advisory_unlock`; `price_stream.stage_observation` tolerating `<= 2 min` clock skew and UTC midnight transitions within `ALERT_MAX_AGE`; `deliver_notifications` bounding retries at `MAX_NOTIFICATION_ATTEMPTS = 5` per notification so poison events do not block other `event_id`s.

- [ ] **Step 1: Write failing tests across `btl/tests/test_serving_warehouse_resilience.py`, `test_search_worker.py`, `test_price_alert_stream.py`, `test_business_notifications.py`, and `test_stream_serving.py`**
- [ ] **Step 2: Run tests to verify RED**
  Run: `cd btl && ../.runtime/de-project-venv/bin/python -m pytest tests/test_serving_warehouse_resilience.py tests/test_search_worker.py tests/test_price_alert_stream.py tests/test_business_notifications.py tests/test_stream_serving.py -v`
  Expected: FAIL on all new regression tests.
- [ ] **Step 3: Implement the Warehouse, Dashboard, Search, Stream Store, Ownership, Price Stream, and Notification fixes**
- [ ] **Step 4: Run tests to verify GREEN**
  Run: `cd btl && ../.runtime/de-project-venv/bin/python -m pytest tests/test_serving_warehouse_resilience.py tests/test_search_worker.py tests/test_price_alert_stream.py tests/test_business_notifications.py tests/test_stream_serving.py tests/test_dashboard_smoke.py tests/test_dataset_dashboard.py -v`
  Expected: PASS.
- [ ] **Step 5: Commit**
  `git commit -m "fix(serving): harden multi-schema warehouse, empty-schema dashboard snapshots, search cleanup and alert delivery"`

---

### Task 5: Airflow Stage Checkpointing/Recovery, Schema-Isolated `backup_docker_owner.py`, Read-Only `operations_exporter` & Strict `health_check.py` (`C6`, `H7`)

**Files:**
- Modify: `btl/orchestration/dags/sentinel_daily_pipeline.py`
- Modify: `btl/operations/backup.py`
- Modify: `btl/scripts/backup_docker_owner.py`
- Modify: `btl/operations/status.py`
- Modify: `btl/monitoring/operations_exporter.py`
- Modify: `btl/scripts/health_check.py`
- Modify: `btl/tests/test_run_recovery.py`
- Modify: `btl/tests/test_docker_owner_backup.py`
- Modify: `btl/tests/test_ops_monitoring.py`
- Create: `btl/tests/test_health_check_cli.py`

**Interfaces:**
- Produces:
  - `sentinel_daily_pipeline.py` tasks writing verified stage checkpoints (`start`, `collect_and_publish`, `spark_batch`, `data_quality`, `gold_analytics`, `warehouse_upsert`, `finish`), terminal `m.status = "completed"`, and `report_run_failure` marking `m.status = "failed"` when a manifest exists, enabling mid-DAG `plan_recovery(..., action="resume")` + `apply_recovery(..., executor=recovery_stage_executor)`.
  - `operations/backup.py` supporting optional `schema` / `exclude_schema` on `"postgres"` components (`pg_dump --schema` / `--exclude-schema`, schema-scoped `_pg_fingerprint`, and distinct `(host, port, db, schema)` target validation in `restore_plan`), used by `scripts/backup_docker_owner.py` whenever `AIRFLOW_SQL_ALCHEMY_CONN` specifies `search_path=<schema>` on `POSTGRES_DB`.
  - `OperationStatus(..., read_only: bool = False)` skipping `writer_admission` and DDL/writes when `read_only=True`; `operations_exporter.collect()` using `read_only=True` and merging live probe metrics without mutating SQL so scrapes succeed (`200 OK`) during active `maintenance_guard` backups.
  - `scripts/health_check.py` exiting non-zero (`1`) whenever `not s_ok` or (`not args.optional_kafka and not k_ok` in non-local modes, while keeping `--require-kafka` backwards-compatible).

- [ ] **Step 1: Write failing tests in `btl/tests/test_run_recovery.py`, `btl/tests/test_docker_owner_backup.py`, `btl/tests/test_ops_monitoring.py`, and `btl/tests/test_health_check_cli.py`**
- [ ] **Step 2: Run tests to verify RED**
  Run: `cd btl && ../.runtime/de-project-venv/bin/python -m pytest tests/test_run_recovery.py tests/test_docker_owner_backup.py tests/test_ops_monitoring.py tests/test_health_check_cli.py -v`
  Expected: FAIL.
- [ ] **Step 3: Implement fixes in `sentinel_daily_pipeline.py`, `backup.py`, `backup_docker_owner.py`, `status.py`, `operations_exporter.py`, and `health_check.py`**
- [ ] **Step 4: Run tests to verify GREEN**
  Run: `cd btl && ../.runtime/de-project-venv/bin/python -m pytest tests/test_run_recovery.py tests/test_docker_owner_backup.py tests/test_ops_monitoring.py tests/test_health_check_cli.py tests/test_ops_backup.py -v`
  Expected: PASS.
- [ ] **Step 5: Commit**
  `git commit -m "fix(operations): support mid-DAG Airflow recovery, schema-isolated Docker backups and lock-free scrape exports"`

---

### Task 6: Phase 1 Operational Closeout Documentation, Git Root Cleanup, Full Suite Verification & Merge into `main`

**Files:**
- Create: `btl/docs/reports/phase1_final_closeout_2026-12-28.json`
- Create: `btl/docs/reports/phase1_final_closeout_2026-12-28.md`
- Modify: `btl/README.md`
- Modify: `btl/docs/non-ai-completion.md`
- Modify: `.gitignore`
- Track: `CLAUDE.md`, `btl/docs/reports/nonai_native_handback_backup-20261121T190017-1dc82c64d6bc.json`

**Interfaces:**
- Consumes: Final test counts & commit SHA from Tasks 1–5 and factual 633.01-hour measurement data from `.runtime/nonai-cutover-fe553490c737/acceptance/20261216T131511379232Z.json` and `.runtime/review-remediation-acceptance-final.json`.
- Produces: Clean `git status --short` (zero untracked clutter while keeping all `slide/`, `*.docx`, `*.pptx` intact on disk), closed Phase 1 defense documentation, whole-branch code review verification, and clean merge of `feat/de-completion` into `main`.

- [ ] **Step 1: Update `.gitignore` for local thesis artifacts (`slide/`, `/*.docx`, `/*.pptx`, `.~lock.*`, `.superpowers/`) and stage `CLAUDE.md` + `nonai_native_handback_backup-20261121T190017-1dc82c64d6bc.json`**
- [ ] **Step 2: Run full verification suite (`compileall`, `ruff check .`, `make test-unit`, `make test-spark`) and record exact counts & durations**
- [ ] **Step 3: Write `btl/docs/reports/phase1_final_closeout_2026-12-28.json` and `btl/docs/reports/phase1_final_closeout_2026-12-28.md`, and update `btl/README.md` and `btl/docs/non-ai-completion.md` to close out Phase 1 for the thesis defense**
- [ ] **Step 4: Commit documentation & repository hygiene changes on `feat/de-completion`, dispatch fresh whole-branch code-review subagent, and fix any Critical/Important findings via TDD**
- [ ] **Step 5: Merge `feat/de-completion` into `main` locally (`git checkout main && git merge --no-ff feat/de-completion`) and re-verify `make lint` + `make test-unit` + `git status` on `main`**
