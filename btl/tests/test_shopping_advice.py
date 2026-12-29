"""Buying advice: verdict rules, praise/complaint summary, the simulated dataset and the advice page."""

from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pytest

from dashboard import advice
from database.warehouse import WarehouseManager

pytestmark = pytest.mark.unit
ROOT = Path(__file__).resolve().parents[1]


def prices(values, product_id="p1", currency="VND"):
    days = pd.date_range(end="2026-12-08", periods=len(values)).strftime("%Y-%m-%d")
    return pd.DataFrame({"date": days, "product_id": product_id, "avg_price": values, "currency": currency})


def reviews(ratings, product_id="p1", text="Pin tốt."):
    """One review every other hour, newest last."""
    times = pd.date_range(end="2026-12-08", periods=len(ratings), freq="17h")
    return pd.DataFrame({"product_id": product_id, "rating": ratings, "review_text": text, "review_date": times})


GOOD = [5, 5, 4, 5] * 10


def verdict(values, ratings=GOOD, **extra):
    return advice.advise(prices(values), extra.get("reviews", reviews(ratings)), "VND")


def test_a_price_that_only_returns_to_normal_is_called_a_fake_sale():
    # Observed on Tiki for iPhone 18 Pro Max, 13/11 to 08/12/2026, in million VND
    observed = (
        [39.99, 39.75, 39.75, 39.75, 40.25]
        + [39.99] * 12
        + [40.5, 40.5, 40.25, 40.25, 40.25, 46.99, 46.99, 46.5, 39.99]
    )
    result = verdict([v * 1e6 for v in observed])
    assert result["price"]["status"] == "normal" and result["price"]["spike"] == 46.99e6
    assert result["verdict"] == "ok"
    assert any("không phải giảm thật" in text for _, text in result["reasons"])


def test_price_and_reviews_decide_together():
    assert verdict([100] * 25 + [88] * 4)["verdict"] == "buy"
    assert verdict([100] * 25 + [112] * 4)["verdict"] == "wait"
    assert verdict([100] * 29)["verdict"] == "ok"
    assert verdict([100] * 28 + [45])["verdict"] == "caution"
    # A good price never outweighs bad or falling reviews
    assert verdict([100] * 25 + [88] * 4, [1, 2, 3, 2] * 10)["verdict"] == "caution"
    assert verdict([100] * 25 + [88] * 4, [5] * 40 + [2] * 9)["verdict"] == "caution"


def test_missing_evidence_is_said_not_guessed():
    assert verdict([100] * 3)["verdict"] == "unknown"
    assert verdict([100] * 29, [5] * 6)["verdict"] == "unknown"
    nothing = advice.advise(prices([]), reviews([]), None)
    assert nothing["verdict"] == "unknown" and nothing["price"]["current"] is None
    # Another currency is not comparable with the product's own price
    assert advice.advise(prices([100] * 29, currency="USD"), reviews(GOOD), "VND")["price"]["status"] == "unknown"


def test_a_burst_of_identical_stars_is_suspicious():
    burst = pd.DataFrame(
        {"product_id": "p1", "rating": 5, "review_text": "Tuyệt vời", "review_date": pd.Timestamp("2026-12-05 09:00")},
        index=range(30),
    )
    result = verdict([100] * 29, reviews=pd.concat([reviews([4, 4, 5, 3] * 8), burst], ignore_index=True))
    assert result["verdict"] == "caution"
    assert any("30 đánh giá 5 sao" in text for _, text in result["reasons"])


def test_praise_and_complaints_are_split_inside_one_review():
    frame = pd.DataFrame(
        {
            "rating": [4, 5, 2, 3],
            "review_text": [
                "Camera chụp đêm rõ. Điểm trừ là pin tụt nhanh.",
                "Camera nét, giá tốt",
                "Pin yếu. Được cái giao hàng nhanh.",
                "Đánh giá thật là bình thường",
            ],
        }
    )
    liked, disliked = advice.opinions(frame)
    assert [(o["aspect"], o["count"]) for o in liked][:1] == [("Camera", 2)]
    assert {o["aspect"] for o in liked} == {"Camera", "Giá", "Giao hàng"}
    assert [(o["aspect"], o["count"]) for o in disliked] == [("Pin", 2)]


def test_simulated_dataset_is_labelled_varied_and_reaches_every_verdict():
    from data.shopping_demo import build

    now = datetime(2026, 12, 30, tzinfo=timezone.utc)
    products, opinions, history = (pd.DataFrame(rows) for rows in build(now))
    assert len(products) == 324 and products["product_id"].is_unique and opinions["review_id"].is_unique
    for frame in (products, opinions, history):
        assert set(frame["source_group"]) == {"simulation"} and set(frame["acquisition_method"]) == {"generated"}
    assert opinions["review_text"].nunique() > 10_000
    daily = history.assign(date=history["timestamp"].str[:10], avg_price=history["price"])
    results = advice.advise_all(products, daily, opinions)
    counts = pd.Series({key: value["verdict"] for key, value in results.items()}).value_counts()
    assert set(counts.index) == set(advice.VERDICTS) and counts.min() >= 5
    assert pd.DataFrame(build(now)[1]).equals(opinions)


def test_advice_page_opens_the_linked_product_and_compares_marketplaces():
    from streamlit.testing.v1 import AppTest

    wh = WarehouseManager(mode="test")
    wh.initialize_schema()
    shops = {"tiki_p1": 100, "shopee_p1": 80}
    wh.upsert_dataframe(
        "products",
        pd.DataFrame(
            [
                {
                    "product_id": key,
                    "product_name": "Máy <b>A</b>",
                    "brand": "X",
                    "category": "Laptop",
                    "price": price * 1e5,
                    "currency": "VND",
                    "source_group": "simulation",
                }
                for key, price in shops.items()
            ]
        ),
        ["product_id"],
    )
    history = pd.concat([prices([price * 1e5] * 20, key) for key, price in shops.items()])
    wh.upsert_dataframe("price_daily_stats", history, ["date", "product_id"])
    said = pd.concat([reviews(GOOD, key, "Pin trâu. Điểm trừ là màn hình tối.") for key in shops], ignore_index=True)
    wh.upsert_dataframe(
        "reviews",
        said.assign(review_id=said.index.astype(str), review_date=said["review_date"].astype(str)),
        ["review_id"],
    )
    wh.close()

    app = AppTest.from_file(str(ROOT / "dashboard/pages/14_Advice.py"))
    app.query_params["id"] = "tiki_p1"
    app.run(timeout=25)
    assert not app.exception
    page = " ".join(m.value for m in app.markdown)
    assert "Có thể mua" in page and "Shopee đang rẻ hơn" in page
    assert any("ví dụ minh họa" in note.value for note in app.caption) and "<b>A</b>" not in page
    assert "Pin" in page and "Màn hình" in page
