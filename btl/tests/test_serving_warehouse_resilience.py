"""Regression tests for multi-schema WarehouseManager, empty-schema PostgreSQL DashboardDB, backup fence in export_gold, watermark retention, and stream owner lock cleanup."""

import sqlite3
import pandas as pd
import pytest

from dashboard.db_connector import DashboardDB
from database.export_gold import export_gold_to_db
from database.warehouse import WarehouseManager
from operations.backup import maintenance_guard
from serving.ownership import acquire_stream_owner
from serving.registry import DatasetRef
from serving.store import ServingStore
from storage.storage_manager import storage

pytestmark = pytest.mark.unit


def test_dashboard_kpi_and_dq_do_not_abort_postgres_repeatable_read_on_empty_schema():
    """Simulates a fresh PostgreSQL schema with 0 tables where any UndefinedTable puts psycopg2 in INERROR."""

    class StrictPgCursor:
        def __init__(self, conn):
            self.conn = conn
            self._rows = []

        def execute(self, sql, params=None):
            if self.conn.in_error:
                raise Exception("current transaction is aborted, commands ignored until end of transaction block")
            if "information_schema.columns" in sql:
                self._rows = []
                return
            # Any SELECT against an uninitialized table raises UndefinedTable and aborts transaction!
            self.conn.in_error = True
            raise Exception('relation "products" does not exist')

        def fetchall(self):
            return list(self._rows)

        def close(self):
            pass

    class StrictPgConn:
        def __init__(self):
            self.in_error = False
            self.rollbacks = 0

        def cursor(self):
            return StrictPgCursor(self)

        def rollback(self):
            self.in_error = False
            self.rollbacks += 1

        def close(self):
            pass

    db = object.__new__(DashboardDB)
    db._mode = "integration"
    db._use_postgres = True
    db._source = "postgres"
    db._conn = StrictPgConn()
    db._scope_columns = {}
    db.data_scope = "real"
    db.binding = None

    kpis = db.get_kpi_summary()
    assert kpis["total_products"] == 0
    assert kpis["total_reviews"] == 0
    assert kpis["avg_dq_score"] is None
    assert db._conn.in_error is False

    dq = db.get_data_quality_metrics()
    assert dq.empty
    assert db._conn.in_error is False
    assert db._conn.rollbacks == 0
    assert db.count_table("reviews") == 0


def test_warehouse_upsert_scopes_postgres_column_discovery_to_current_schema():
    executed_sql = []

    class FakePgCursor:
        def __init__(self):
            self.last_sql = ""
            self.created = False

        def execute(self, sql, params=None):
            self.last_sql = sql
            executed_sql.append(sql)
            if "CREATE TABLE" in sql:
                self.created = True

        def fetchall(self):
            if "information_schema.columns" in self.last_sql:
                # Only return columns if current_schema() filter is present AND table was created in this schema
                if "table_schema = current_schema()" not in self.last_sql and "table_schema=current_schema()" not in self.last_sql:
                    return [("product_id",), ("leaked_other_schema_col",)]
                return [("product_id",), ("product_name",)] if self.created else []
            return []

    class FakePgConn:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def cursor(self):
            return cur

    cur = FakePgCursor()
    wh = object.__new__(WarehouseManager)
    wh._engine_type = "postgres"
    wh._conn = FakePgConn()
    wh._export_transaction = True

    import psycopg2.extras as real_extras

    batches = []
    orig_exec_batch = real_extras.execute_batch
    real_extras.execute_batch = lambda cursor, sql, vals, page_size=1000: batches.append((sql, list(vals)))
    try:
        df = pd.DataFrame([{"product_id": "p1", "product_name": "Phone"}])
        rows = wh.upsert_dataframe("products", df, conflict_keys=["product_id"])
        assert rows == 1
        info_queries = [s for s in executed_sql if "information_schema.columns" in s]
        assert info_queries
        assert all("current_schema()" in q for q in info_queries)
        assert any('CREATE TABLE IF NOT EXISTS "products"' in s for s in executed_sql)
    finally:
        if orig_exec_batch is not None:
            real_extras.execute_batch = orig_exec_batch


def test_export_gold_to_db_respects_maintenance_guard_fence():
    product = {
        "product_id": "p1",
        "product_name": "Phone",
        "brand": "A",
        "category": "Phone",
        "price": 100.0,
        "currency": "USD",
        "source_group": "simulation",
        "acquisition_method": "generated",
    }
    storage.write_silver_parquet("products", pd.DataFrame([product]))
    with maintenance_guard("test"):
        with pytest.raises(RuntimeError, match="busy|admission|maintenance"):
            export_gold_to_db(marts=[], silver_tables=["products"], mode="test")


def test_stream_progress_preserves_existing_watermark_when_heartbeat_omits_it():
    with sqlite3.connect(":memory:") as conn:
        store = ServingStore(conn, "sim", "simulation")
        store.initialize()
        with conn:
            store.register_stream(
                "gen1",
                {
                    "serving_protocol": 3,
                    "cluster_id": "c1",
                    "checkpoint_root": "/tmp/cp",
                    "sinks": ["reviews_window"],
                    "output_mode": "update",
                },
            )
            store.write_windows("gen1", 0, [], window_seconds=60)
        assert store.stream_progress(
            "gen1",
            {"batchId": 0, "timestamp": "2026-11-26T10:00:00Z", "eventTime": {"watermark": "2026-11-26T09:55:00Z"}},
        )
        with conn:
            store.write_windows("gen1", 1, [], window_seconds=60)
        # Batch 1 omits eventTime.watermark (e.g., idle/no-data trigger)
        assert store.stream_progress("gen1", {"batchId": 1, "timestamp": "2026-11-26T10:00:30Z"})
        wm = conn.execute("SELECT watermark FROM stream_deployments WHERE generation='gen1'").fetchone()[0]
        assert wm == "2026-11-26T09:55:00+00:00"


def test_acquire_stream_owner_rolls_back_aborted_pg_transaction_before_unlock(tmp_path):
    class AbortingPgCursor:
        def __init__(self, conn):
            self.conn = conn

        def execute(self, sql, params=None):
            if self.conn.in_error:
                raise RuntimeError("InFailedSqlTransaction: unlock failed without rollback")
            self.conn.executed.append(sql)

        def fetchone(self):
            return (True,)

    class AbortingPgConn:
        def __init__(self):
            self.in_error = False
            self.rollbacks = 0
            self.executed = []

        def cursor(self):
            return AbortingPgCursor(self)

        def commit(self):
            if self.in_error:
                raise RuntimeError("Cannot commit aborted transaction")

        def rollback(self):
            self.in_error = False
            self.rollbacks += 1

    conn = AbortingPgConn()
    env_file = tmp_path / "pg.env"
    env_file.write_text("POSTGRES_PASSWORD=secret\n", encoding="utf-8")
    env_file.chmod(0o600)
    ref = DatasetRef(
        id="tiki",
        label="Tiki",
        kind="commerce",
        source_group="marketplace",
        schema="tiki",
        bucket="b",
        mode="integration",
        connection={"host": "localhost", "port": 5432, "dbname": "dw", "user": "u", "password": "p", "options": ""},
        sqlite_path=None,
        environment_file=env_file,
    )

    with pytest.raises(ValueError, match="inner SQL error"):
        with acquire_stream_owner(conn, ref):
            conn.in_error = True
            raise ValueError("inner SQL error")

    assert conn.rollbacks >= 1
    assert any("pg_advisory_unlock" in s for s in conn.executed)
