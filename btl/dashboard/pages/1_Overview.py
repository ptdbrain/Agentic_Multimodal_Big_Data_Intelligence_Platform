"""How products and reviews are spread across categories and brands."""

import pandas as pd
import plotly.express as px
import streamlit as st
from analytics.trend.trends import TrendAnalyzer
from dashboard import ui

ui.setup_page("Tổng quan phân tích", "Ngành hàng và thương hiệu nào được khách quan tâm nhiều nhất.", "overview")
with ui.warehouse() as db:
    products_daily = db.get_product_daily_stats()
    catalog = db.read_table("products")


def reviewed_groups():
    """Reviews and review-weighted rating per category and brand; products without reviews are left out."""
    if not {"product_id", "category", "brand"}.issubset(catalog) or not {"product_id", "review_count"}.issubset(
        products_daily
    ):
        return pd.DataFrame()
    merged = products_daily.merge(catalog[["product_id", "category", "brand"]], on="product_id", suffixes=("", "_catalog"))
    merged["review_count"] = pd.to_numeric(merged["review_count"], errors="coerce")
    rating = pd.to_numeric(merged.get("avg_rating"), errors="coerce")
    merged["_stars"] = rating * merged["review_count"]
    merged["_rated"] = merged["review_count"].where(rating.notna())
    merged[["category", "brand"]] = merged[["category", "brand"]].fillna("Khác")
    grouped = merged.groupby(["category", "brand"], as_index=False)[["review_count", "_stars", "_rated"]].sum()
    grouped = grouped.loc[grouped["review_count"].gt(0)]
    return grouped.assign(avg_rating=(grouped["_stars"] / grouped["_rated"].where(grouped["_rated"].gt(0))))


groups = reviewed_groups()
with ui.card("map"):
    st.subheader("Bản đồ phân cấp ngành hàng và thương hiệu")
    if groups.empty:
        ui.empty_state("Chưa có đánh giá theo ngành hàng", "Cần sản phẩm có ngành hàng, thương hiệu và đánh giá.", "category")
    else:
        st.caption("Ô càng lớn càng nhiều đánh giá, màu càng sáng điểm càng cao. Bấm vào một ngành hàng để phóng to.")
        rated = groups["avg_rating"].notna().all()
        figure = px.treemap(
            groups,
            path=[px.Constant("Tất cả ngành hàng"), "category", "brand"],
            values="review_count",
            color="avg_rating" if rated else None,
            color_continuous_scale=["#1b3557", "#24558c", "#2a6fbe"],
            labels={"review_count": "Số đánh giá", "avg_rating": "Điểm trung bình"},
        )
        figure.update_traces(
            marker=dict(cornerradius=6, line=dict(width=2, color="#162136")),
            textfont=dict(size=14, color="#ffffff"),
            hovertemplate="<b>%{label}</b><br>%{value:,} đánh giá"
            + ("<br>%{color:.2f} ★" if rated else "")
            + "<extra></extra>",
        )
        # The scale sits below and tiny labels are hidden so the map stays readable on a phone
        figure.update_layout(
            coloraxis_colorbar=dict(
                title="", thickness=10, ticksuffix=" ★", orientation="h", y=0, yanchor="top", len=0.9, nticks=5
            ),
            uniformtext=dict(minsize=11, mode="hide"),
        )
        ui.chart(figure, 420)

left, right = st.columns([1.3, 1])
with left, ui.card("brands"):
    st.subheader("Thương hiệu được đánh giá nhiều")
    if groups.empty:
        ui.empty_state("Chưa có thương hiệu", "Danh sách sẽ hiện khi có đánh giá.", "sell")
    else:
        brands = groups.groupby("brand")[["review_count", "_stars", "_rated"]].sum().nlargest(8, "review_count")
        st.markdown(
            "".join(
                ui.bar_row_html(
                    "sell",
                    name,
                    ui.number(row["review_count"])
                    + (f" · {ui.number(row['_stars'] / row['_rated'], 2)} ★" if row["_rated"] else ""),
                    row["review_count"] / brands["review_count"].max(),
                )
                for name, row in brands.iterrows()
            ),
            unsafe_allow_html=True,
        )
with right, ui.card("share"):
    st.subheader("Số sản phẩm theo ngành hàng")
    if "category" not in catalog or catalog["category"].dropna().empty:
        ui.empty_state("Chưa có ngành hàng", "Biểu đồ sẽ hiện khi có sản phẩm.", "category")
    else:
        counts = catalog["category"].value_counts().rename("product_count").reset_index()
        figure = px.pie(counts, values="product_count", names="category", hole=0.62, color_discrete_sequence=ui.COLORS)
        figure.update_traces(
            textinfo="value",
            textfont=dict(color="#0b0b0b", size=13),
            marker=dict(line=dict(width=2, color="#162136")),
            hovertemplate="<b>%{label}</b><br>%{value} sản phẩm (%{percent})<extra></extra>",
        )
        figure.add_annotation(
            text=f"<b>{ui.number(counts['product_count'].sum())}</b><br>sản phẩm", showarrow=False, font=dict(size=16, color="#e8edf5")
        )
        ui.chart(figure, 440)

if not products_daily.empty and {"date", "review_count"}.issubset(products_daily):
    daily = TrendAnalyzer.daily_volume_trends(products_daily)
    with st.expander("Xem số đánh giá theo ngày"):
        if daily["trend_status"].eq("insufficient_data").any():
            st.caption("Cột trung bình chỉ có số ở những ngày có đủ dữ liệu của 7 ngày gần nhất.")
        ui.table(
            daily,
            ["date", "review_count", "rolling_avg_count", "missing_days"],
            detail=["observed_days", "baseline_start", "baseline_end", "trend_status"],
        )
