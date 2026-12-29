from pathlib import Path
import pandas as pd
import pytest
from database.warehouse import WarehouseManager

pytestmark = pytest.mark.unit


def test_dashboard_home_renders_unavailable_quality_and_percent_units():
    from streamlit.testing.v1 import AppTest

    wh = WarehouseManager(mode="test")
    wh.initialize_schema()
    wh.close()
    path = str(Path(__file__).resolve().parents[1] / "dashboard/app.py")
    empty = AppTest.from_file(path).run(timeout=20)
    assert not empty.exception
    assert any("Chưa có dữ liệu" in item.value for item in empty.markdown)
    wh = WarehouseManager(mode="test")
    wh.upsert_dataframe(
        "data_quality_metrics",
        pd.DataFrame(
            [
                {
                    "batch_id": "quality-1",
                    "dataset_name": "reviews",
                    "records_received": 10,
                    "records_valid": 9,
                    "records_invalid": 1,
                    "records_duplicate": 0,
                    "records_missing": 0,
                    "dq_score": 90.0,
                }
            ]
        ),
        ["batch_id"],
    )
    wh.close()
    populated = AppTest.from_file(path).run(timeout=20)
    assert not populated.exception
    cards = " ".join(item.value for item in populated.markdown)
    assert "90,0%" in cards
    assert "9.000,0%" not in cards


def test_products_page_renders_full_catalog_schema_without_exception():
    from streamlit.testing.v1 import AppTest

    wh = WarehouseManager(mode="test")
    wh.initialize_schema()
    wh.upsert_dataframe(
        "products",
        pd.DataFrame(
            [
                {
                    "product_id": "p1",
                    "product_name": "Actual phone",
                    "brand": "Apple",
                    "category": "Phone",
                    "price": 100,
                    "review_count": 420,
                }
            ]
        ),
        ["product_id"],
    )
    wh.upsert_dataframe(
        "reviews",
        pd.DataFrame(
            [
                {
                    "review_id": "r1",
                    "product_id": "p1",
                    "rating": 5,
                    "review_text": "real record",
                    "review_date": "2026-10-01",
                }
            ]
        ),
        ["review_id"],
    )
    wh.close()
    app = AppTest.from_file(str(Path(__file__).resolve().parents[1] / "dashboard/pages/3_Products.py")).run(timeout=20)
    app.segmented_control(key="catalog_view").set_value("Bảng").run(timeout=20)
    assert not app.exception
    assert len(app.dataframe) == 1
    assert app.dataframe[0].value.iloc[0]["review_count"] == 1


def test_quality_panel_renders_missing_time_and_catalog_fallback():
    from streamlit.testing.v1 import AppTest

    app = AppTest.from_string("""
import pandas as pd
from dashboard.utils import render_analytics_quality
render_analytics_quality(pd.DataFrame([
    {'time_available': False, 'price_source': 'catalog_fallback', 'rating_sample_size': 0}
]))
""").run(timeout=20)
    assert not app.exception
    warnings = " ".join(x.value for x in app.warning)
    assert "1 bản ghi không có thời gian quan sát hợp lệ" in warnings
    assert "1 bản ghi dùng giá danh mục" in warnings
    assert "Chưa có mẫu điểm hợp lệ" in warnings


def test_trends_page_exposes_insufficient_calendar_coverage():
    from streamlit.testing.v1 import AppTest

    wh = WarehouseManager(mode="test")
    wh.initialize_schema()
    wh.upsert_dataframe(
        "reviews",
        pd.DataFrame(
            [
                {
                    "review_id": "r1",
                    "product_id": "p1",
                    "rating": 5.0,
                    "review_text": "review",
                    "review_date": "2026-01-01",
                },
                {
                    "review_id": "r2",
                    "product_id": "p1",
                    "rating": 1.0,
                    "review_text": "review",
                    "review_date": "2026-10-01",
                },
            ]
        ),
        ["review_id"],
    )
    wh.close()
    app = AppTest.from_file(str(Path(__file__).resolve().parents[1] / "dashboard/pages/5_Trends.py")).run(timeout=20)
    assert not app.exception
    assert any("7 ngày gần nhất có chưa đến 2 ngày có đánh giá" in c.value for c in app.caption)
    assert any("missing_days" in frame.value.columns for frame in app.dataframe)


def test_anomalies_page_displays_persisted_run_and_baseline_units():
    from streamlit.testing.v1 import AppTest

    wh = WarehouseManager(mode="test")
    wh.initialize_schema()
    wh.upsert_dataframe(
        "anomaly_events",
        pd.DataFrame(
            [
                {
                    "event_id": "a1",
                    "entity_type": "PRODUCT",
                    "entity_id": "p1",
                    "anomaly_type": "RATING_DROP",
                    "score": 4.0,
                    "timestamp": "2026-10-03",
                    "run_id": "observed-run",
                    "data_quality_status": "valid",
                    "baseline_sample_size": 10,
                    "baseline_sample_unit": "reviews",
                    "baseline_method": "past_calendar_window",
                    "baseline_window_days": 7,
                    "baseline_start": "2026-09-26",
                    "baseline_end": "2026-10-03",
                    "current_sample_size": 3,
                }
            ]
        ),
        ["event_id"],
    )
    wh.close()
    app = AppTest.from_file(str(Path(__file__).resolve().parents[1] / "dashboard/pages/6_Anomalies.py")).run(timeout=20)
    assert not app.exception
    row = app.dataframe[0].value.iloc[0]
    assert row["run_id"] == "observed-run"
    assert row["baseline_sample_unit"] == "reviews"
    assert row["baseline_sample_size"] == 10
    assert row["current_sample_size"] == 3


def test_cold_start_deep_link_to_overview_never_emits_page_not_found():
    from unittest.mock import MagicMock
    import yaml
    from streamlit.components.v2.component_manager import BidiComponentManager
    from streamlit.runtime.caching.storage.dummy_cache_storage import MemoryCacheStorageManager
    from streamlit.runtime.dataframe_source_manager import DataframeSourceManager
    from streamlit.runtime.media_file_manager import MediaFileManager
    from streamlit.runtime.memory_media_file_storage import MemoryMediaFileStorage
    from streamlit.runtime.pages_manager import PagesManager
    from streamlit.runtime.runtime import Runtime
    from streamlit.runtime.scriptrunner import RerunData
    from streamlit.runtime.scriptrunner.script_cache import ScriptCache
    from streamlit.runtime.state import SafeSessionState, SessionState
    from streamlit.testing.v1.element_tree import parse_tree_from_messages
    from streamlit.testing.v1.local_script_runner import LocalScriptRunner, require_widgets_deltas
    from scripts.run_dashboard import build_streamlit_argv, disable_legacy_pages_directory

    wh = WarehouseManager(mode="test")
    wh.initialize_schema()
    wh.close()

    root = Path(__file__).resolve().parents[1]
    app_path = str(root / "dashboard/app.py")

    def run_cold_start(apply_fix: bool):
        mock_runtime = MagicMock(spec=Runtime)
        mock_runtime.media_file_mgr = MediaFileManager(MemoryMediaFileStorage("/mock/media"))
        mock_runtime.dataframe_source_mgr = DataframeSourceManager()
        mock_runtime.cache_storage_manager = MemoryCacheStorageManager()
        bidi = BidiComponentManager()
        bidi.discover_and_register_components(start_file_watching=False)
        mock_runtime.bidi_component_registry = bidi
        Runtime._instance = mock_runtime
        try:
            PagesManager.uses_pages_directory = None
            if apply_fix:
                disable_legacy_pages_directory()
            pm = PagesManager(app_path, ScriptCache())
            runner = LocalScriptRunner(app_path, SafeSessionState(SessionState(), lambda: None), pm)
            runner.request_rerun(RerunData(page_name="overview"))
            try:
                runner.start()
                require_widgets_deltas(runner, 20)
            finally:
                runner.join()
            msgs = list(runner.forward_msgs())
            return msgs, parse_tree_from_messages(msgs)
        finally:
            Runtime._instance = None

    # Negative control: without launcher initialization, legacy pages/ triggers page_not_found on cold start
    broken_msgs, _ = run_cold_start(apply_fix=False)
    assert len([m for m in broken_msgs if m.WhichOneof("type") == "page_not_found"]) == 1

    # With launcher initialization, cold-start deep-link to /overview emits zero page_not_found
    fixed_msgs, tree = run_cold_start(apply_fix=True)
    assert PagesManager.uses_pages_directory is False
    assert [m for m in fixed_msgs if m.WhichOneof("type") == "page_not_found"] == []
    assert any("Tổng quan phân tích" in t.value for t in tree.title)

    argv = build_streamlit_argv(["--server.port=8502"])
    assert argv[:3] == ["streamlit", "run", app_path]
    dockerfile = (root / "docker/application.Dockerfile").read_text()
    assert "scripts/run_dashboard.py" in dockerfile
    compose = yaml.safe_load((root / "docker-compose.yml").read_text())
    assert "scripts/run_dashboard.py" in " ".join(compose["services"]["dashboard"].get("command", []))


def test_anomalies_page_highlights_ml_isolation_forest_and_toned_kpi_cards():
    from streamlit.testing.v1 import AppTest

    wh = WarehouseManager(mode="test")
    wh.initialize_schema()
    wh.upsert_dataframe(
        "anomaly_events",
        pd.DataFrame(
            [
                {
                    "event_id": "ml_1",
                    "entity_type": "PRODUCT",
                    "entity_id": "tiki_p01",
                    "anomaly_type": "ML_ISOLATION_FOREST",
                    "score": 0.812,
                    "timestamp": "2026-12-25T00:00:00Z",
                    "run_id": "run-ml-ui",
                    "data_quality_status": "valid",
                    "baseline_sample_size": 300,
                    "baseline_sample_unit": "product_days",
                    "baseline_method": "isolation_forest_multivariate",
                    "description": "Isolation Forest ML outlier",
                },
                {
                    "event_id": "pr_1",
                    "entity_type": "PRODUCT",
                    "entity_id": "shopee_p02",
                    "anomaly_type": "PRICE_ANOMALY",
                    "score": 14.5,
                    "timestamp": "2026-12-25T00:00:00Z",
                    "run_id": "run-ml-ui",
                    "data_quality_status": "valid",
                    "baseline_sample_size": 30,
                    "baseline_sample_unit": "price_observations",
                    "baseline_method": "leave_one_out",
                    "description": "Price outlier",
                },
            ]
        ),
        ["event_id"],
    )
    wh.close()

    app = AppTest.from_file(str(Path(__file__).resolve().parents[1] / "dashboard/pages/6_Anomalies.py")).run(timeout=20)
    assert not app.exception
    html_blocks = " ".join(m.value for m in app.markdown)
    assert "Isolation Forest" in html_blocks
    assert "tone-" in html_blocks
