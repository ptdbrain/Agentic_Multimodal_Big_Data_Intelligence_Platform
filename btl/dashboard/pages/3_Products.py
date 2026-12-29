"""Explore the catalog with explicit source scope, combinable filters, Price-vs-Rating Scatter & Price Box Plot."""

import pandas as pd
import plotly.express as px
import streamlit as st
from analytics.descriptive.stats import DescriptiveStats
from dashboard import advice, ui
from dashboard.experience import filter_catalog, options, page_slice, price_comparison, set_widgets
from dashboard.utils import load_catalog_data, load_reviews_data, render_analytics_quality

ui.setup_page("Sản phẩm", "Tìm sản phẩm, xem điểm đánh giá và so sánh giá.", "products")
with ui.warehouse() as db:
    products = load_catalog_data(db=db)
    reviews = load_reviews_data(db=db)
    results = advice.load(db)[2]
if products.empty:
    ui.empty_state(
        "Chưa có sản phẩm", "Mở Nguồn dữ liệu ở thanh bên trái rồi chọn một loại dữ liệu khác."
    )
    st.stop()
metrics = DescriptiveStats.compute_product_metrics(reviews, products)
with ui.card("1"):
    query = st.text_input(
        "Tìm sản phẩm",
        placeholder="Ví dụ: iPhone 15, Samsung",
        key="catalog_query",
        on_change=set_widgets,
        kwargs={"catalog_page": 1},
    )
    c1, c2, c3, c4, c5 = st.columns([1.2, 1.2, 1, 1.1, 0.8], vertical_alignment="bottom")
    brands = c1.multiselect(
        "Thương hiệu", options(metrics, "brand"), placeholder="Tất cả", key="catalog_brands", on_change=set_widgets, kwargs={"catalog_page": 1}
    )
    categories = c2.multiselect(
        "Danh mục", options(metrics, "category"), placeholder="Tất cả", key="catalog_categories", on_change=set_widgets, kwargs={"catalog_page": 1}
    )
    sources = c3.multiselect(
        "Nguồn", options(metrics, "source_name"), placeholder="Tất cả", key="catalog_sources", on_change=set_widgets, kwargs={"catalog_page": 1}
    )
    minimum = c4.slider(
        "Điểm từ",
        0.0,
        5.0,
        step=0.5,
        format="%.1f ★",
        key="catalog_minimum",
        help="Để ở 0 nếu muốn xem cả sản phẩm chưa có điểm.",
        on_change=set_widgets,
        kwargs={"catalog_page": 1},
    )
    c5.button(
        "Xóa bộ lọc",
        key="catalog_reset",
        on_click=set_widgets,
        kwargs={
            "catalog_query": "",
            "catalog_brands": [],
            "catalog_categories": [],
            "catalog_sources": [],
            "catalog_minimum": 0.0,
            "catalog_page": 1,
        },
        width="stretch",
    )
filtered = filter_catalog(
    metrics, query=query, brands=brands, categories=categories, sources=sources, minimum_rating=minimum
)
catalog_tab, position_tab, dist_tab = st.tabs(["Danh sách", "Giá và điểm đánh giá", "Khoảng giá"])
with catalog_tab:
    if filtered.empty:
        ui.empty_state("Không tìm thấy sản phẩm", "Thử từ khóa ngắn hơn hoặc xóa bộ lọc hiện tại.", "search_off")
    else:
        toolbar, switch, export = st.columns([4, 1.2, 1], vertical_alignment="center")
        with toolbar:
            st.markdown(f"**{ui.number(len(filtered))} sản phẩm** trong tổng số {ui.number(len(products))}")
        view = switch.segmented_control(
            "Cách hiển thị", ["Thẻ", "Bảng"], default="Thẻ", key="catalog_view", label_visibility="collapsed"
        )
        with export:
            ui.download(filtered, "san-pham.csv")
        size = 24
        _, current, pages = page_slice(filtered, st.session_state.get("catalog_page", 1), size)
        if st.session_state.get("catalog_page", 1) != current:
            st.session_state["catalog_page"] = current
        visible = page_slice(filtered, current, size)[0]
        if view == "Bảng":
            shops = [ui.platform_name(r.get("product_id"), r.get("subcategory"), r.get("source_name")) for r in visible.to_dict("records")]
            ui.table(
                visible.assign(
                    platform=[shop and shop.title() for shop in shops],
                    advice=[advice.VERDICTS[results[key]["verdict"]][0] if key in results else None for key in visible["product_id"]],
                ),
                ["product_name", "platform", "advice", "brand", "category", "price", "currency", "avg_rating", "review_count"],
                detail=["product_id", "catalog_review_count", "rating_sample_size", "source_name"],
            )
        else:
            advice.cards(visible, results, "catalog")
        a, b = st.columns([1, 5], vertical_alignment="bottom")
        with a:
            st.number_input("Trang", min_value=1, max_value=pages, step=1, key="catalog_page")
        with b:
            st.caption(f"trên {pages} trang")
with position_tab:
    if {"price", "avg_rating", "review_count", "brand"}.issubset(filtered):
        plotted = price_comparison(filtered)
        st.caption(
            "Mỗi chấm là một sản phẩm; chấm càng to càng có nhiều đánh giá. Đưa chuột vào chấm để xem tên."
        )
        if not plotted.empty:
            ui.chart(
                px.scatter(
                    plotted,
                    x="price",
                    y="avg_rating",
                    size="review_count",
                    size_max=16,
                    facet_col="currency",
                    hover_name="product_name",
                    hover_data=["brand"],
                    labels={
                        "price": "Giá",
                        "avg_rating": "Điểm trung bình",
                        "brand": "Thương hiệu",
                        "review_count": "Số đánh giá",
                        "currency": "Tiền tệ",
                    },
                    color_discrete_sequence=ui.COLORS,
                ).update_xaxes(matches=None),
                390,
            )
        else:
            ui.empty_state(
                "Chưa đủ dữ liệu để so sánh", "Cần sản phẩm có cả giá và điểm đánh giá."
            )
with dist_tab:
    st.subheader("Khoảng giá theo ngành hàng")
    st.caption("Vạch giữa hộp là mức giá ở giữa; hộp chứa một nửa số sản phẩm của ngành hàng.")
    if {"price", "currency"}.issubset(filtered.columns):
        valid_p = filtered.copy()
        valid_p["price"] = pd.to_numeric(valid_p["price"], errors="coerce")
        valid_p = valid_p.loc[valid_p["price"].gt(0) & valid_p["currency"].notna() & valid_p["currency"].astype(str).str.strip().ne("")]
        if not valid_p.empty:
            group_col = "category" if "category" in valid_p.columns else "brand"
            valid_p[group_col] = valid_p[group_col].fillna("Khác").astype(str)
            fig_box = px.box(
                valid_p,
                x=group_col,
                y="price",
                facet_col="currency",
                points="outliers",
                color_discrete_sequence=ui.COLORS,
                labels={group_col: "", "price": "Giá", "currency": "Tiền tệ"},
            ).update_yaxes(matches=None)
            fig_box.update_layout(showlegend=False)
            ui.chart(fig_box, 390)
        else:
            ui.empty_state("Chưa có giá", "Cần sản phẩm có giá và đơn vị tiền tệ.")
render_analytics_quality(metrics)
