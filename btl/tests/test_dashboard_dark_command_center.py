"""Theme, home, pipeline and chart pages of the simplified dashboard."""

from pathlib import Path
import re
import pandas as pd
import pytest
import yaml
from database.warehouse import WarehouseManager

pytestmark = pytest.mark.unit
ROOT = Path(__file__).resolve().parents[1]


def test_dark_theme_config_css_and_docker_default_all_scope():
    cfg_toml = (ROOT / ".streamlit/config.toml").read_text(encoding="utf-8")
    assert 'base = "dark"' in cfg_toml
    assert "Be Vietnam Pro" in cfg_toml
    for font in re.findall(r"app/static/([\w.-]+)", cfg_toml):
        assert (ROOT / "dashboard/static" / font).is_file()

    css = (ROOT / "dashboard/assets/theme.css").read_text(encoding="utf-8")
    assert '[data-testid="stSidebar"] *{font-family:inherit}' not in css
    for cls_name in (".kpi-card", ".item-row", ".bar-fill", ".pipeline-stepper", ".source-line"):
        assert cls_name in css

    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    dash_env = compose["services"]["dashboard"]["environment"]
    assert dash_env.get("DASHBOARD_DATA_SCOPE") == "all"


def test_html_helpers_escape_untrusted_text_and_scale_bars():
    from dashboard import ui

    bad = "<script>x</script>"
    for html in (
        ui.metric_html(bad, bad, bad),
        ui.item_row_html("star", bad, bad, bad),
        ui.bar_row_html("star", bad, bad, 0.5),
        ui.pipeline_stepper_html([{"title": bad, "subtitle": bad, "badge": bad}]),
    ):
        assert "<script>" not in html and "&lt;script&gt;" in html
    assert "width:50.0%" in ui.bar_row_html("star", "a", "1", 0.5)


def test_numbers_use_vietnamese_format_and_keep_unknown_apart_from_zero():
    from dashboard import ui

    assert ui.number(14520) == "14.520"
    assert ui.number(4.356, 2) == "4,36"
    assert ui.number(0) == "0"
    assert ui.number(None) == ui.number(float("nan")) == "Chưa có dữ liệu"


def test_home_command_center_renders_multi_platform_stepper_alerts_and_historical_time_window():
    from streamlit.testing.v1 import AppTest

    wh = WarehouseManager(mode="test")
    wh.initialize_schema()
    wh.upsert_dataframe(
        "products",
        pd.DataFrame(
            [
                {"product_id": "tiki_p1", "product_name": "iPhone 15", "brand": "Apple", "category": "Điện thoại", "subcategory": "TIKI", "price": 25000000, "currency": "VND", "seller": "Tiki Trading", "source_name": "tiki"},
                {"product_id": "shopee_p1", "product_name": "Galaxy S24", "brand": "Samsung", "category": "Điện thoại", "subcategory": "SHOPEE", "price": 22000000, "currency": "VND", "seller": "Shopee Mall", "source_name": "shopee"},
                {"product_id": "lazada_p1", "product_name": "MacBook M3", "brand": "Apple", "category": "Laptop", "subcategory": "LAZADA", "price": 42000000, "currency": "VND", "seller": "LazMall", "source_name": "lazada"},
            ]
        ),
        ["product_id"],
    )
    wh.upsert_dataframe(
        "reviews",
        pd.DataFrame(
            [
                {"review_id": "r1", "product_id": "tiki_p1", "rating": 5.0, "review_text": "Pin trâu màn hình đẹp sạc nhanh", "review_date": "2026-10-10"},
                {"review_id": "r2", "product_id": "shopee_p1", "rating": 1.0, "review_text": "Pin yếu camera nóng", "review_date": "2026-10-12"},
                {"review_id": "r3", "product_id": "lazada_p1", "rating": 5.0, "review_text": "Màn hình xuất sắc hiệu năng mạnh", "review_date": "2026-10-14"},
            ]
        ),
        ["review_id"],
    )
    wh.upsert_dataframe(
        "product_daily_stats",
        pd.DataFrame(
            [
                {"date": "2026-10-01", "product_id": "tiki_p1", "review_count": 8, "avg_rating": 4.7, "rating_sample_size": 8},
                {"date": "2026-10-12", "product_id": "shopee_p1", "review_count": 15, "avg_rating": 1.8, "rating_sample_size": 15},
                {"date": "2026-10-14", "product_id": "lazada_p1", "review_count": 12, "avg_rating": 4.9, "rating_sample_size": 12},
            ]
        ),
        ["date", "product_id"],
    )
    wh.upsert_dataframe(
        "category_daily_stats",
        pd.DataFrame(
            [
                {"date": "2026-10-14", "category": "Điện thoại", "product_count": 2, "review_count": 23, "avg_rating": 3.2},
                {"date": "2026-10-14", "category": "Laptop", "product_count": 1, "review_count": 12, "avg_rating": 4.9},
            ]
        ),
        ["date", "category"],
    )
    wh.upsert_dataframe(
        "data_quality_metrics",
        pd.DataFrame(
            [
                {"batch_id": "b1", "dataset_name": "reviews", "records_received": 35, "records_valid": 35, "records_invalid": 0, "records_duplicate": 0, "records_missing": 0, "dq_score": 100.0}
            ]
        ),
        ["batch_id"],
    )
    wh.upsert_dataframe(
        "anomaly_events",
        pd.DataFrame(
            [
                {"event_id": "a1", "entity_type": "PRODUCT", "entity_id": "shopee_p1", "anomaly_type": "ML_ISOLATION_FOREST", "score": 0.79, "timestamp": "2026-10-12T14:00:00Z", "description": "Đa chiều bất thường"},
                {"event_id": "a2", "entity_type": "PRODUCT", "entity_id": "tiki_p1", "anomaly_type": "PRICE_ANOMALY", "score": -5.2, "timestamp": "2026-10-13T09:00:00Z", "description": "Giá giảm sâu"},
            ]
        ),
        ["event_id"],
    )
    wh.close()

    app = AppTest.from_file(str(ROOT / "dashboard/app.py")).run(timeout=25)
    assert not app.exception
    rendered_html = " ".join(m.value for m in app.markdown)
    assert "Nhiều dấu hiệu lạ cùng lúc" in rendered_html
    assert "ML_ISOLATION_FOREST" not in rendered_html
    assert "Galaxy S24" in rendered_html
    # The largest category fills its bar; the other is proportional to it (12 of 23).
    assert "width:100.0%" in rendered_html and "width:52.2%" in rendered_html

    # Switch time window to "7 ngày" -> anchored to max(date)=2026-10-14, so Oct 12 & Oct 14 remain visible!
    window = app.segmented_control(key="home_time_window")
    window.set_value("7 ngày").run(timeout=25)
    assert not app.exception


def test_pipeline_page_renders_schedule_center_and_medallion_funnel():
    from streamlit.testing.v1 import AppTest

    wh = WarehouseManager(mode="test")
    wh.initialize_schema()
    wh.upsert_dataframe(
        "data_quality_metrics",
        pd.DataFrame(
            [
                {"batch_id": "q1", "dataset_name": "reviews", "records_received": 100, "records_valid": 96, "records_invalid": 2, "records_duplicate": 2, "records_missing": 0, "dq_score": 96.0}
            ]
        ),
        ["batch_id"],
    )
    wh.close()

    app = AppTest.from_file(str(ROOT / "dashboard/pages/2_Pipeline.py")).run(timeout=25)
    assert not app.exception
    rendered = " ".join(m.value for m in app.markdown) + " " + " ".join(s.value for s in app.subheader)
    assert "Lịch thu thập" in rendered
    assert "pipeline-stepper" in rendered


def test_overview_renders_hierarchical_treemap_chart():
    from streamlit.testing.v1 import AppTest

    wh = WarehouseManager(mode="test")
    wh.initialize_schema()
    wh.upsert_dataframe(
        "products",
        pd.DataFrame(
            [
                {"product_id": "p1", "product_name": "iPhone 15", "brand": "Apple", "category": "Điện thoại", "price": 25000000, "currency": "VND"},
                {"product_id": "p2", "product_name": "MacBook M3", "brand": "Apple", "category": "Laptop", "price": 45000000, "currency": "VND"},
                {"product_id": "p3", "product_name": "Galaxy S24", "brand": "Samsung", "category": "Điện thoại", "price": 23000000, "currency": "VND"},
            ]
        ),
        ["product_id"],
    )
    wh.upsert_dataframe(
        "product_daily_stats",
        pd.DataFrame(
            [
                {"date": "2026-10-10", "product_id": "p1", "review_count": 20, "avg_rating": 4.8, "rating_sample_size": 20},
                {"date": "2026-10-10", "product_id": "p2", "review_count": 15, "avg_rating": 4.9, "rating_sample_size": 15},
                {"date": "2026-10-10", "product_id": "p3", "review_count": 18, "avg_rating": 4.5, "rating_sample_size": 18},
            ]
        ),
        ["date", "product_id"],
    )
    wh.close()

    app = AppTest.from_file(str(ROOT / "dashboard/pages/1_Overview.py")).run(timeout=25)
    assert not app.exception
    subs = " ".join(s.value for s in app.subheader)
    assert "Bản đồ phân cấp" in subs


def test_anomalies_renders_alerts_per_day():
    from streamlit.testing.v1 import AppTest

    wh = WarehouseManager(mode="test")
    wh.initialize_schema()
    wh.upsert_dataframe(
        "anomaly_events",
        pd.DataFrame(
            [
                {"event_id": "e1", "entity_type": "PRODUCT", "entity_id": "tiki_p1", "anomaly_type": "ML_ISOLATION_FOREST", "score": 0.78, "timestamp": "2026-12-20T10:00:00Z", "current_sample_size": 25},
                {"event_id": "e2", "entity_type": "PRODUCT", "entity_id": "shopee_p3", "anomaly_type": "PRICE_ANOMALY", "score": -12.4, "timestamp": "2026-12-21T14:00:00Z", "current_sample_size": 10},
                {"event_id": "e3", "entity_type": "PRODUCT", "entity_id": "lazada_p2", "anomaly_type": "RATING_DROP", "score": 2.1, "timestamp": "2026-12-21T15:00:00Z", "current_sample_size": 40},
            ]
        ),
        ["event_id"],
    )
    wh.close()

    app = AppTest.from_file(str(ROOT / "dashboard/pages/6_Anomalies.py")).run(timeout=25)
    assert not app.exception
    subs = " ".join(s.value for s in app.subheader)
    assert "Khi nào có nhiều cảnh báo" in subs


def test_products_and_quality_render_boxplot_and_rule_pass_bars():
    from streamlit.testing.v1 import AppTest

    wh = WarehouseManager(mode="test")
    wh.initialize_schema()
    wh.upsert_dataframe(
        "products",
        pd.DataFrame(
            [
                {"product_id": "p1", "product_name": "iPhone 15", "brand": "Apple", "category": "Điện thoại", "price": 25000000, "currency": "VND"},
                {"product_id": "p2", "product_name": "Galaxy S24", "brand": "Samsung", "category": "Điện thoại", "price": 21000000, "currency": "VND"},
            ]
        ),
        ["product_id"],
    )
    wh.upsert_dataframe(
        "reviews",
        pd.DataFrame(
            [
                {"review_id": "r1", "product_id": "p1", "rating": 5.0, "review_text": "Tốt", "review_date": "2026-10-10"},
                {"review_id": "r2", "product_id": "p2", "rating": 4.0, "review_text": "Ổn", "review_date": "2026-10-11"},
            ]
        ),
        ["review_id"],
    )
    wh.close()

    prod_app = AppTest.from_file(str(ROOT / "dashboard/pages/3_Products.py")).run(timeout=25)
    assert not prod_app.exception
    assert any("Khoảng giá theo ngành hàng" in s.value for s in prod_app.subheader)

    qual_app = AppTest.from_file(str(ROOT / "dashboard/pages/7_Data_Quality.py")).run(timeout=25)
    assert not qual_app.exception
    assert any("Tỷ lệ đạt từng tiêu chí" in s.value for s in qual_app.subheader)


def test_empty_scope_in_registry_renders_info_state_instead_of_false_db_connection_error(tmp_path, monkeypatch):
    import shutil
    import sqlite3
    from config.settings import settings
    from serving.registry import DatasetRegistry
    from serving.store import ServingStore
    from streamlit.testing.v1 import AppTest
    from tests.test_serving_registry import registry_file

    wh = WarehouseManager(mode="test")
    wh.initialize_schema()
    wh.close()
    config = registry_file(tmp_path)
    registry = DatasetRegistry.load(config)
    for key, item in registry.datasets.items():
        shutil.copyfile(settings.database.sqlite_path, item.sqlite_path)
        with sqlite3.connect(item.sqlite_path) as conn:
            ServingStore(conn, key, item.source_group).initialize()

    monkeypatch.setenv("SERVING_DATASETS_CONFIG", str(config))
    app = AppTest.from_file(str(ROOT / "dashboard/app.py")).run(timeout=25)
    assert not app.exception
    app.selectbox(key="dashboard_data_scope").set_value("simulation").run(timeout=25)
    assert any('badge simulation">Dữ liệu mô phỏng' in m.value for m in app.markdown)
    app.selectbox(key="dashboard_data_scope").set_value("unverified").run(timeout=25)
    assert not app.exception
    assert not app.error, f"Expected graceful empty-scope info instead of st.error, got {[e.value for e in app.error]}"
    rendered = " ".join(m.value for m in app.markdown)
    assert "Chưa có bộ dữ liệu trong phạm vi này" in rendered


def test_sidebar_opens_only_the_group_of_the_current_page():
    from streamlit.testing.v1 import AppTest

    wh = WarehouseManager(mode="test")
    wh.initialize_schema()
    wh.close()
    app = AppTest.from_file(str(ROOT / "dashboard/pages/7_Data_Quality.py")).run(timeout=25)
    assert not app.exception
    opened = {item.label: item.proto.expanded for item in app.sidebar.expander}
    assert opened == {"Phân tích thêm": False, "Quản trị": True, "Nguồn dữ liệu": False}


def test_weekly_change_needs_two_full_weeks_with_enough_events():
    from dashboard.views.home import weekly_change

    days = pd.date_range("2026-12-01", periods=14)
    frame = pd.DataFrame({"date": days, "n": [10] * 7 + [15] * 7})
    assert weekly_change(frame, "date", "n") == "▲ 50,0%"
    assert weekly_change(frame.tail(10), "date", "n") is None
    assert weekly_change(frame.assign(n=1), "date", "n") is None


def test_price_moves_compare_first_and_last_day_without_mixing_currencies():
    from dashboard.views.home import price_moves

    prices = pd.DataFrame(
        [
            ("2026-11-01", "p1", 1, "VND"),  # outside the 14-day window
            ("2026-12-10", "p1", 100, "VND"),
            ("2026-12-20", "p1", 80, "VND"),
            ("2026-12-10", "p1", 5, "USD"),
            ("2026-12-20", "p1", 6, "USD"),
            ("2026-12-20", "p2", None, "VND"),
            ("2026-12-20", "p3", 10, None),
        ],
        columns=["date", "product_id", "avg_price", "currency"],
    )
    moves = price_moves(prices).set_index("currency")
    assert set(moves["product_id"]) == {"p1"}
    assert moves["change"].round(6).to_dict() == {"USD": 20.0, "VND": -20.0}


def test_latest_reviews_skip_undated_blank_and_repeated_texts():
    from dashboard.views.home import latest_reviews

    reviews = pd.DataFrame(
        [("p1", "Tốt", "2026-12-01"), ("p1", "Tốt", "2026-12-03"), ("p1", " ", "2026-12-04"), ("p1", "Chậm", None)],
        columns=["product_id", "review_text", "review_date"],
    )
    shown = latest_reviews(reviews)
    assert shown["_text"].tolist() == ["Tốt"] and shown["review_date"].tolist() == ["2026-12-03"]


def test_product_cards_say_unknown_instead_of_zero_and_escape_names():
    from dashboard import ui

    page = ui.product_grid_html(
        pd.DataFrame([{"product_id": "p1", "product_name": "<b>x</b>", "price": None, "currency": "VND", "avg_rating": None}])
    )
    assert "Chưa rõ giá" in page and "Chưa có điểm" in page
    assert "<b>x</b>" not in page and "&lt;b&gt;x" in page
    assert ui.sparkline_html([None, 3]) == ""
    row = {"product_id": "p1", "product_name": "x", "source_url": "https://tiki.vn/x"}
    assert "<a href" in ui.product_grid_html(pd.DataFrame([{**row, "source_group": "marketplace"}]))
    assert "<a href" not in ui.product_grid_html(pd.DataFrame([{**row, "source_group": "simulation"}]))
    # Same phone on two marketplaces: the card says which one, and stays silent when unknown
    assert ">Shopee</span>" in ui.product_grid_html(pd.DataFrame([{**row, "product_id": "shopee_p1"}]))
    assert "product-shop" not in ui.product_grid_html(pd.DataFrame([row]))
    unsafe = {**row, "source_group": "marketplace", "source_url": "javascript:alert(1)"}
    assert "<a href" not in ui.product_grid_html(pd.DataFrame([unsafe]))


def test_long_histories_are_grouped_by_month():
    from dashboard import ui

    days, day_format, _ = ui.time_buckets(pd.Series(["2026-12-01", "2026-12-20"]))
    assert day_format == "%d/%m" and days.nunique() == 2
    months, month_format, unit = ui.time_buckets(pd.Series(["2023-01-05", "2026-12-01", "2026-12-20"]))
    assert (month_format, unit) == ("%m/%Y", "tháng")
    assert months.nunique() == 2


def test_paused_schedule_is_reported_without_a_next_run(monkeypatch):
    from dashboard import schedule_status
    from streamlit.testing.v1 import AppTest

    wh = WarehouseManager(mode="test")
    wh.initialize_schema()
    wh.close()
    job = {
        "id": "tiki",
        "schedule_vi": "Hằng ngày lúc 09:00 (ICT)",
        "next_run_local": "09:00 · 30/12",
        "last_captured_at": "2026-12-16T02:05:00+00:00",
        "latest_input_records": 74,
        "latest_state": "complete",
    }
    overview = {"jobs": [job], "scheduler_paused": True, "active_dataset_mode": "snapshot"}
    monkeypatch.setattr(schedule_status, "load_schedule_overview", lambda **_: overview)
    app = AppTest.from_file(str(ROOT / "dashboard/pages/2_Pipeline.py")).run(timeout=25)
    assert not app.exception
    assert any("Đang tạm dừng" in i.value for i in app.info)
    rendered = " ".join(m.value for m in app.markdown)
    assert "16/12/2026" in rendered and "09:00 · 30/12" not in rendered


def test_repeated_reviews_become_one_row_with_a_count():
    from dashboard.experience import group_repeated_reviews

    reviews = pd.DataFrame(
        [
            {"review_id": "a", "review_title": "Pin", "review_text": "Tụt nhanh", "rating": 1, "review_date": "2026-12-01"},
            {"review_id": "b", "review_title": "Pin", "review_text": "Tụt nhanh", "rating": 2, "review_date": "2026-12-03"},
            {"review_id": "c", "review_title": None, "review_text": None, "rating": 5, "review_date": None},
            {"review_id": "d", "review_title": None, "review_text": None, "rating": 4, "review_date": None},
        ]
    )
    grouped = group_repeated_reviews(reviews)
    assert grouped["repeat_count"].tolist() == [2, 1, 1]  # empty reviews are not repeats of each other
    assert grouped.loc[0, "avg_rating"] == 1.5
    assert ui_day(grouped.loc[0, "review_date"]) == "03/12/2026"
    # The same words about two products stay apart
    assert len(group_repeated_reviews(reviews.head(2).assign(product_id=["p1", "p2"]))) == 2


def ui_day(value):
    from dashboard import ui

    return ui.day(value)
