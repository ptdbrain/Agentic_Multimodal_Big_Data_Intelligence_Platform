"""The three shopper features: replayed advice, account rings and questions answered from reviews."""

from datetime import datetime, timezone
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
def test_groups_need_three_connected_accounts():
    links = pd.DataFrame({"a": ["u1", "u2", "x"], "b": ["u2", "u3", "y"]})
    assert job.components(links) == {"u1": 1, "u2": 1, "u3": 1}


PARTS = pd.DataFrame(
    [
        ("a1", "r1", 5.0, "2026-12-01", "Pin dùng cả ngày", "Pin dùng cả ngày", 1, "Pin"),
        ("a1", "r2", 2.0, "2026-12-02", "Pin tụt nhanh khi chơi game", "Pin tụt nhanh khi chơi game", 0, "Pin"),
        ("a1", "r3", 4.0, "2026-12-03", "Màu xanh rất đẹp", "Màu xanh rất đẹp", 1, ""),
    ],
    columns=["product_id", "review_id", "rating", "day", "sentence", "part", "liked", "aspects"],
)


@pytest.mark.unit
def test_questions_are_answered_only_with_what_buyers_wrote():
    from dashboard.insights import answer

    aspects, found = answer(PARTS, "Pin chơi game có trâu không?")
    assert aspects == ["Pin"] and found["review_id"].tolist() == ["r2", "r1"]  # the sentence about games comes first
    assert answer(PARTS, "mau xanh co dep khong")[1]["review_id"].tolist() == ["r3"]
    assert answer(PARTS, "chống nước không?")[1].empty and answer(PARTS, "có tốt không?")[1].empty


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

    names = ("15_Time_Machine.py", "16_Review_Network.py", "17_Ask_Buyers.py")
    for name in names:
        assert "Chưa có kết quả tính sẵn" in page(name)[1]

    key = {"dataset_id": "demo", "source_group": "simulation"}
    history = job.replay(daily([100] * 10 + [110] * 5 + [100] * 15, "tiki_a1"))
    history = history.assign(product_name="Máy <b>A</b>", category="Laptop", currency="VND")
    users = ["anon_1", "anon_2", "anon_3"]
    reviews = pd.DataFrame(
        [
            (f"{u}{p}", p, u, 5.0, "Máy đẹp như hình, giao nhanh, rất đáng tiền <i>x</i>", f"2026-12-0{d}T08:00:00Z")
            for u in users
            for d, p in enumerate(["tiki_a1", "tiki_a2", "tiki_a3"], 1)
        ],
        columns=["review_id", "product_id", "user_id", "rating", "review_text", "review_date"],
    )
    links = pd.DataFrame({"a": users[:2], "b": users[1:], "products": 3, "similarity": 0.9})
    tables = {
        "insight_runs": pd.DataFrame(
            [{"generation": "g", "computed_at": "2026-12-30T00:00:00+00:00", "products": 3, "reviews": 9, "prices": 30}]
        ),
        "advice_history": history,
        **job.ring_tables(links, reviews, {"tiki_a1": "Máy <b>A</b>"}),
        "review_parts": PARTS.assign(product_id="tiki_a1", in_ring=0),
    }
    warehouse = WarehouseManager(mode="test")
    job.save(warehouse._conn, [{name: frame.assign(**key) for name, frame in tables.items()}], sqlite=True)
    warehouse.close()

    app, text = page(names[0])
    assert "Khuyên đúng" in text and "Nên chờ" in text and "<b>A</b>" not in text
    app.select_slider(key="time_day").set_value("2026-11-20").run()
    assert not app.exception and app.query_params["day"] in ("2026-11-20", ["2026-11-20"])
    text = page(names[1])[1]
    assert "3 tài khoản cùng khen 3 sản phẩm" in text and "<i>x</i>" not in text
    text = page(names[2], ask_question="pin thế nào")[1]
    assert "<b>1</b> người khen, <b>1</b> người chê" in text and "Pin tụt nhanh" in text


@pytest.mark.spark
def test_planted_rings_are_found_without_accusing_ordinary_buyers(spark_session):
    from data import shopping_demo

    now = datetime(2026, 12, 30, tzinfo=timezone.utc)
    reviews = pd.DataFrame(shopping_demo.build(now)[1])
    planted = {
        shopping_demo.synthetic_user_id(f"ring-{ring}-{member}")
        for ring, (size, *_) in enumerate(shopping_demo.RINGS)
        for member in range(size)
    }
    groups = job.components(job.account_links(spark_session, reviews))
    assert set(groups) == planted and len(set(groups.values())) == len(shopping_demo.RINGS)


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
    parts = tables["review_parts"].set_index("aspects")["liked"]
    assert parts["Camera"] == 1 and parts["Pin"] == 0
    assert tables["ring_reviews"].empty and set(tables["advice_history"]["source_group"]) == {"simulation"}
