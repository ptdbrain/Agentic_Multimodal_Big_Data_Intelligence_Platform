"""How much of the stored data is complete, valid and unique."""

import pandas as pd
import streamlit as st
from dashboard import ui
from dashboard.utils import load_catalog_data, load_reviews_data, render_analytics_quality
from spark.quality.metrics import DataQualityEvaluator
from spark.quality.rules import PRODUCT_QUALITY_RULES, REVIEW_QUALITY_RULES, RuleRegistry

RULE_LABELS = {
    "NonNullRule(review_id)": "Có mã đánh giá",
    "NonNullRule(product_id)": "Có mã sản phẩm",
    "NonNullRule(review_text)": "Có nội dung nhận xét",
    "RangeRule(rating [1.0, 5.0])": "Số sao từ 1 đến 5",
    "NonNullRule(product_name)": "Có tên sản phẩm",
    "NonNullRule(brand)": "Có thương hiệu",
    "NonNullRule(category)": "Có ngành hàng",
    "PositiveNumberRule(price, allow_zero=False)": "Giá lớn hơn 0",
}
ui.setup_page("Chất lượng dữ liệu", "Bao nhiêu dữ liệu đầy đủ, đúng định dạng và không bị trùng.", "quality")
with ui.warehouse() as db:
    reviews = load_reviews_data(db=db)
    products = load_catalog_data(db=db)
    reports = db.get_data_quality_metrics()
choice = st.radio("Tập dữ liệu", ["Đánh giá", "Sản phẩm"], horizontal=True)
dataset = "reviews" if choice == "Đánh giá" else "products"
frame = reviews if dataset == "reviews" else products
records = frame.to_dict("records") if not frame.empty else []
rules = RuleRegistry.get_rules(dataset) or (REVIEW_QUALITY_RULES if dataset == "reviews" else PRODUCT_QUALITY_RULES)
result = DataQualityEvaluator.evaluate_batch(
    dataset, records, rules, primary_key="review_id" if dataset == "reviews" else "product_id"
)
ui.metrics(
    [
        ("Điểm chất lượng", f"{ui.number(result['dq_score'], 1)}%" if records else "Chưa có dữ liệu"),
        ("Đã kiểm tra", ui.number(len(records))),
        ("Hợp lệ", ui.number(result["records_valid"])),
        ("Bị trùng", ui.number(result["records_duplicate"])),
    ]
)
evaluations = pd.DataFrame(result["rule_evaluations"])
left, right = st.columns([1, 1.25])
with left, ui.card("rules"):
    st.subheader("Tỷ lệ đạt từng tiêu chí")
    if evaluations.empty or not records:
        ui.empty_state("Chưa có kết quả", "Kết quả sẽ hiện khi có dữ liệu để kiểm tra.", "rule")
    else:
        evaluations["pct"] = pd.to_numeric(evaluations["Pass Rate"].str.rstrip("%"), errors="coerce")
        st.markdown(
            "".join(
                ui.bar_row_html(
                    "check_circle" if row["Failed Count"] == 0 else "error",
                    RULE_LABELS.get(row["Rule Name"], row["Rule Name"]),
                    f"{ui.number(row['pct'], 1)}%"
                    + (f" · {ui.number(row['Failed Count'])} lỗi" if row["Failed Count"] else ""),
                    row["pct"] / 100,
                )
                for _, row in evaluations.sort_values("pct").iterrows()
            ),
            unsafe_allow_html=True,
        )
with right, ui.card("history"):
    st.subheader("Các lần kiểm tra trước")
    shown = reports.loc[reports["dataset_name"].eq(dataset)] if not reports.empty else reports
    if shown.empty:
        ui.empty_state("Chưa có lần kiểm tra nào", "Kết quả được lưu lại mỗi khi hệ thống xử lý dữ liệu.", "history")
    else:
        ui.table(
            shown,
            ["timestamp", "records_received", "records_valid", "records_invalid", "records_duplicate", "dq_score"],
            detail=[
                "records_quarantined",
                "records_missing",
                "records_missing_observation_time",
                "untimed_silver_count",
                "normalization_error_counts",
                "batch_id",
                "run_id",
            ],
        )
render_analytics_quality(frame)
