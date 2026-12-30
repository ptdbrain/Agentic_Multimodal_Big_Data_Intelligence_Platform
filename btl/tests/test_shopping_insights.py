"""Replayed price advice: computed by Spark, shown on the time machine page."""

from pathlib import Path

import pandas as pd
import pytest

from database.warehouse import WarehouseManager
from spark.analytics import shopping_insights as job

ROOT = Path(__file__).resolve().parents[1]


def daily(values, product_id="p1"):
    days = pd.date_range("2026-11-01", periods=len(values)).strftime("%Y-%m-%d")
    return pd.DataFrame({"product_id": product_id, "date": days, "avg_price": map(float, values), "currency": "VND"})


@pytest.mark.unit
def test_replay_never_looks_ahead_and_is_judged_by_the_next_week():
    # Ten usual days, five dear ones, then back to usual
    values = [100] * 10 + [110] * 5 + [100] * 15
    rows = job.replay(daily(values)).set_index("day")
    assert rows.loc["2026-11-03", "verdict"] == "unknown"
    dear = rows.loc["2026-11-12"]
    assert (dear["verdict"], dear["later_price"], dear["correct"]) == ("wait", 100.0, 1.0)
    # The same past with another future gives the same advice and the opposite mark
    other = job.replay(daily(values[:12] + [110] * 18)).set_index("day").loc["2026-11-12"]
    assert (other["verdict"], other["reason"], other["correct"]) == (dear["verdict"], dear["reason"], 0.0)
    # Days without a week behind them, and ordinary prices, are not judged
    assert pd.isna(rows.loc["2026-11-30", "later_price"]) and pd.isna(rows.loc["2026-11-09", "correct"])


@pytest.mark.unit
def test_pages_explain_missing_results_and_show_saved_ones():
    from streamlit.testing.v1 import AppTest

    def page(name, **state):
        app = AppTest.from_file(str(ROOT / "dashboard/pages" / name))
        for key, value in state.items():
            app.session_state[key] = value
        app.run(timeout=25)
        assert not app.exception
        return app, " ".join(item.value for item in app.markdown)

    assert "Chưa có kết quả tính sẵn" in page("15_Time_Machine.py")[1]

    key = {"dataset_id": "demo", "source_group": "simulation"}
    history = job.replay(daily([100] * 10 + [110] * 5 + [100] * 15, "tiki_a1"))
    history = history.assign(product_name="Máy <b>A</b>", category="Laptop", currency="VND")
    tables = {
        "insight_runs": pd.DataFrame(
            [{"generation": "g", "computed_at": "2026-12-30T00:00:00+00:00", "products": 3, "reviews": 9, "prices": 30}]
        ),
        "advice_history": history,
    }
    warehouse = WarehouseManager(mode="test")
    job.save(warehouse._conn, [{name: frame.assign(**key) for name, frame in tables.items()}], sqlite=True)
    warehouse.close()

    app, text = page("15_Time_Machine.py")
    assert "Khuyên đúng" in text and "Nên chờ" in text and "<b>A</b>" not in text
    app.select_slider(key="time_day").set_value("2026-11-20").run()
    assert not app.exception and app.query_params["day"] in ("2026-11-20", ["2026-11-20"])


@pytest.mark.spark
def test_spark_tables_match_the_plain_functions(spark_session):
    prices = pd.concat([daily([100] * 10 + [110] * 5 + [100] * 15), daily([50] * 12, "p2")])
    products = pd.DataFrame({"product_id": ["p1", "p2"], "product_name": ["A", None], "category": "Laptop"})
    reviews = pd.DataFrame(
        {
            "review_id": ["r1"], "product_id": ["p1"], "user_id": ["u"], "rating": [4], "review_date": ["2026-11-05"],
            "review_text": ["Camera nét. Điểm trừ là pin yếu."],
        }
    )  # fmt: skip
    tables = job.compute(spark_session, "demo", "simulation", "g1", products, reviews, prices)
    history = tables["advice_history"].sort_values(["product_id", "day"])
    assert len(history) == 42 and history["product_name"].isin(["A", "p2"]).all()
    expected = job.replay(daily([100] * 10 + [110] * 5 + [100] * 15))
    assert history.loc[history["product_id"].eq("p1"), "verdict"].tolist() == expected["verdict"].tolist()
    assert set(tables) == set(job.TABLES) and set(tables["advice_history"]["source_group"]) == {"simulation"}
