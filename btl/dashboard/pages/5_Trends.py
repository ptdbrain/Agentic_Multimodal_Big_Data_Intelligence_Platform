"""How ratings and prices move over time, with optional grouping by brand, category or seller."""

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from analytics.basic import build_basic_report, price_sample_by_day, source_groups
from analytics.trend.trends import TrendAnalyzer
from dashboard import ui
from dashboard.experience import options
from dashboard.utils import load_reviews_data

ui.setup_page("Xu hướng", "Khách hài lòng hơn hay kém đi, giá tăng hay giảm theo thời gian.", "trends")
with ui.warehouse() as db:
    reviews = load_reviews_data(db=db)
    products = db.read_table("products")
    prices = db.read_table("price_daily_stats")
if reviews.empty and prices.empty:
    ui.empty_state("Chưa có dữ liệu theo thời gian", "Mở Nguồn dữ liệu ở thanh bên trái rồi chọn một loại dữ liệu khác.")
    st.stop()
with ui.card("filters"):
    groups = source_groups(products, reviews, prices)
    source = (
        st.selectbox("Nhóm nguồn", groups, key="trend_source", format_func=lambda g: ui.SOURCE_GROUPS.get(g, g))
        if len(groups) > 1
        else next(iter(groups), None)
    )
    selected = {}
    for control, column, label in zip(st.columns(3), ("brand", "category", "seller"), ("Thương hiệu", "Danh mục", "Nhà bán")):
        selected[column] = control.multiselect(label, options(products, column), placeholder="Tất cả", key=f"trend_{column}")
    with st.expander("Tùy chỉnh cách tính"):
        a, b = st.columns(2)
        window = a.slider("Tính trung bình trên bao nhiêu ngày", 3, 30, 7, 1)
        threshold = b.slider("Từ mấy sao được xem là đánh giá cao", 3.0, 5.0, 4.0, 0.5)
if source is not None:
    review_groups = reviews.get("source_group", pd.Series("unverified", index=reviews.index, dtype=object))
    reviews = reviews.loc[review_groups.fillna("unverified").replace("", "unverified").eq(source)]
if any(selected.values()) and not reviews.empty:
    catalog_groups = products.get("source_group", pd.Series("unverified", index=products.index, dtype=object))
    catalog = products.loc[catalog_groups.fillna("unverified").replace("", "unverified").eq(source)]
    for dimension, values in selected.items():
        if values:
            catalog = catalog.loc[catalog[dimension].isin(values)]
    if "product_id" in reviews and "product_id" in catalog:
        reviews = reviews.loc[reviews["product_id"].isin(catalog["product_id"])]
    else:
        reviews = reviews.iloc[:0]

daily = TrendAnalyzer.daily_review_trends(
    reviews, rolling_window=window, positive_threshold=threshold, negative_threshold=2.0
)
if daily.empty:
    right = st.container()
    ui.empty_state("Chưa có đánh giá kèm ngày", "Thử bỏ bớt bộ lọc.", "show_chart")
else:
    buckets, date_format, unit = ui.time_buckets(daily["date"])
    insufficient = daily["trend_status"].eq("insufficient_data")
    with ui.card("rating"):
        st.subheader("Điểm đánh giá trung bình")
        figure = go.Figure()
        figure.add_scatter(
            x=daily["date"],
            y=daily["avg_rating"],
            name="Từng ngày",
            mode="markers",
            marker=dict(size=8, color=ui.COLORS[0], opacity=0.55),
        )
        figure.add_scatter(
            x=daily["date"],
            y=daily["rolling_avg_rating"].mask(insufficient),
            name=f"Trung bình {window} ngày",
            mode="lines",
            line=dict(color=ui.COLORS[1], width=3),
        )
        figure.update_layout(hovermode="x unified")
        figure.update_yaxes(ticksuffix=" ★")
        ui.chart(figure, 320, date_format=date_format)
        if insufficient.any():
            st.caption(f"Đường trung bình bị ngắt ở những ngày mà {window} ngày gần nhất có chưa đến 2 ngày có đánh giá.")
    left, right = st.columns(2)
    with left, ui.card("balance"):
        st.subheader(f"Đánh giá cao và đánh giá thấp mỗi {unit}")
        st.caption(f"Cột phía trên: từ {ui.number(threshold, int(threshold % 1 > 0))} sao. Cột phía dưới: từ 2 sao trở xuống.")
        balance = daily.groupby(buckets)[["positive_count", "negative_count"]].sum()
        figure = go.Figure()
        for column, name, color, sign in (
            ("positive_count", "Đánh giá cao", ui.COLORS[0], 1),
            ("negative_count", "Đánh giá thấp", ui.COLORS[1], -1),
        ):
            figure.add_bar(
                x=balance.index,
                y=balance[column] * sign,
                name=name,
                marker_color=color,
                customdata=balance[column],
                hovertemplate="%{customdata}",
            )
        figure.update_layout(barmode="relative", bargap=0.25, hovermode="x unified")
        figure.update_yaxes(showticklabels=False)
        ui.chart(figure, 300, date_format=date_format)

try:
    price_report = build_basic_report(
        products, None, prices, source_group=source, brands=selected["brand"],
        categories=selected["category"], sellers=selected["seller"],
    )
except ValueError as error:
    right.warning(str(error))
else:
    sampled = price_sample_by_day(price_report.price_daily)
    if not sampled.empty:
        with right, ui.card("price"):
            st.subheader("Giá trung bình mỗi ngày")
            figure = px.line(
                sampled,
                x="date",
                y="avg_price",
                facet_row="currency",
                color_discrete_sequence=[ui.COLORS[2]],
                hover_data=["product_count"],
                labels={"date": "Ngày", "avg_price": "Giá trung bình", "currency": "Tiền tệ", "product_count": "Số sản phẩm"},
            ).update_yaxes(matches=None)
            figure.update_traces(line_width=3)
            ui.chart(figure, 300, date_format=ui.time_buckets(sampled["date"])[1])
            with st.expander("Xem bảng số liệu"):
                st.caption("Giá trung bình có thể đổi do sản phẩm được thêm hoặc bớt, không chỉ do tăng giảm giá.")
                ui.table(sampled)
                ui.download(sampled, "xu-huong-gia-theo-nhom.csv")
if not daily.empty:
    with st.expander("Xem bảng số liệu đánh giá"):
        ui.table(
            daily,
            ["date", "avg_rating", "rating_sample_size", "positive_count", "negative_count", "missing_days"],
            detail=["rolling_rating_sample_size", "observed_days", "baseline_start", "baseline_end", "trend_status"],
        )
        ui.download(daily, "xu-huong.csv")
